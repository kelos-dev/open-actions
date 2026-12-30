package webhook

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/eventsnapshot"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/event"
)

func createWithUID(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.CreateOption) error {
	obj.SetUID(types.UID(obj.GetName() + "-uid"))
	return c.Create(ctx, obj, opts...)
}

func TestDeliveryEventSnapshotLifetime(t *testing.T) {
	const workflow = "on: push\njobs:\n  test:\n    runs-on: linux\n    steps:\n      - run: echo test\n"
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		switch req.URL.Path {
		case "/app/installations/2/access_tokens":
			fmt.Fprint(w, `{"token":"installation-token"}`)
		case "/repos/acme/example/contents/.open-actions/workflows":
			fmt.Fprint(w, `[{"path":".open-actions/workflows/ci.yaml","type":"file"}]`)
		case "/repos/acme/example/contents/.open-actions/workflows/ci.yaml":
			fmt.Fprintf(w, `{"encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString([]byte(workflow)))
		case "/repos/acme/example/contents/empty":
			fmt.Fprint(w, "[]")
		default:
			http.NotFound(w, req)
		}
	}))
	defer server.Close()
	for _, test := range []struct {
		name                                  string
		match, interrupt, inherited, starting bool
	}{
		{name: "no match"},
		{name: "matched", match: true},
		{name: "interrupted before snapshot owner then no match", match: true, interrupt: true},
		{name: "pending when leadership changes", inherited: true},
		{name: "completed before startup list returns", starting: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx := t.Context()
			now := time.Now().UTC().Truncate(time.Second)
			cluster, r, h, project := newPullRequestDeliveryTest(t, server, now)
			r.Namespace = project.Namespace
			if !test.inherited && !test.starting {
				if err := r.recordInheritedDeliveries(ctx); err != nil {
					t.Fatal(err)
				}
			}
			h.Client = interceptor.NewClient(cluster, interceptor.Funcs{Create: createWithUID})
			body := []byte(`{"ref":"refs/heads/main", "extra":1234567890123456789}`)
			p := &payload{}
			p.Repository.ID, p.Repository.Owner.Login, p.Repository.Name = 1, "acme", "example"
			push := normalizedEvent{Name: "push", Ref: "refs/heads/main", SHA: strings.Repeat("a", 40)}
			if err := h.enqueueDelivery(ctx, project, p, push, "delivery", body); err != nil {
				t.Fatal(err)
			}
			if test.inherited {
				if err := r.recordInheritedDeliveries(ctx); err != nil {
					t.Fatal(err)
				}
			}
			request := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: project.Namespace, Name: webhookDeliveryName(body)}}
			secretKey := client.ObjectKey{Namespace: project.Namespace, Name: eventSnapshotName(webhookReplayID(body))}
			queued := &corev1.ConfigMap{}
			if err := cluster.Get(ctx, request.NamespacedName, queued); err != nil {
				t.Fatal(err)
			}
			if test.interrupt {
				failure := errors.New("owner write interrupted")
				r.Client = interceptor.NewClient(cluster, interceptor.Funcs{
					Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
						if obj.GetName() == secretKey.Name {
							return failure
						}
						return c.Patch(ctx, obj, patch, opts...)
					},
				})
				if _, err := r.Reconcile(ctx, request); !errors.Is(err, failure) {
					t.Fatalf("first reconciliation error = %v", err)
				}
				r.Client = cluster
				if err := r.finish(ctx, queued.DeepCopy(), deliveryStateCompleted, 0, ""); !apierrors.IsConflict(err) {
					t.Fatalf("stale completion after run creation = %v", err)
				}
			}
			wantCount := "1"
			if !test.match || test.interrupt {
				wantCount = "0"
				project.Spec.WorkflowDirectory = "empty"
				if err := cluster.Update(ctx, project); err != nil {
					t.Fatal(err)
				}
			}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			// Resume from the persisted receipt, including after a controller restart.
			r = &DeliveryReconciler{Client: cluster, APIReader: cluster, Now: func() time.Time { return now }}
			result, err := r.Reconcile(ctx, request)
			if err != nil || result.RequeueAfter != 24*time.Hour {
				t.Fatalf("retention = %v, %v", result, err)
			}
			receipt := &corev1.ConfigMap{}
			if err := cluster.Get(ctx, request.NamespacedName, receipt); err != nil {
				t.Fatal(err)
			}
			if receipt.Data[deliveryStateKey] != deliveryStateCompleted || receipt.Data[deliveryRunCountKey] != wantCount {
				t.Fatalf("receipt = %v", receipt.Data)
			}
			snapshot := &corev1.Secret{}
			err = cluster.Get(ctx, secretKey, snapshot)
			if test.match || test.inherited || test.starting {
				if err != nil || !bytes.Equal(snapshot.Data[eventsnapshot.DataKey], body) {
					t.Fatalf("run lost the original payload, get error = %v", err)
				}
				return
			}
			if !apierrors.IsNotFound(err) {
				t.Fatalf("unused snapshot get error = %v", err)
			}
			if err := h.enqueueDelivery(ctx, project, p, push, "changed-id", body); err != nil {
				t.Fatal(err)
			}
			if err := cluster.Get(ctx, secretKey, snapshot); !apierrors.IsNotFound(err) {
				t.Fatalf("snapshot after replay = %v", err)
			}
			other := push
			other.Name = "merge_group"
			if err := h.enqueueDelivery(ctx, project, p, other, "changed-id", body); !apierrors.IsConflict(err) {
				t.Fatalf("conflicting replay = %v", err)
			}
			if err := h.ensureEventSnapshot(ctx, queued, secretKey.Name, body); err != nil {
				t.Fatal(err)
			}
			if err := cluster.Get(ctx, secretKey, snapshot); err != nil {
				t.Fatal(err)
			}
			if !isDeliverySnapshotCreate(event.CreateEvent{Object: &metav1.PartialObjectMetadata{ObjectMeta: snapshot.ObjectMeta}}) {
				t.Fatal("late snapshot did not trigger reconciliation")
			}
			h.APIReader = interceptor.NewClient(cluster, interceptor.Funcs{
				Get: func(ctx context.Context, c client.WithWatch, key client.ObjectKey, obj client.Object, opts ...client.GetOption) error {
					if key == secretKey {
						if _, err := r.Reconcile(ctx, request); err != nil {
							t.Fatal(err)
						}
					}
					return c.Get(ctx, key, obj, opts...)
				},
			})
			if err := h.ensureEventSnapshot(ctx, queued, secretKey.Name, body); err != nil {
				t.Fatalf("duplicate during cleanup: %v", err)
			}
			if err := cluster.Get(ctx, secretKey, snapshot); !apierrors.IsNotFound(err) {
				t.Fatalf("late snapshot get error = %v", err)
			}
			now = now.Add(24 * time.Hour)
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := cluster.Get(ctx, request.NamespacedName, receipt); !apierrors.IsNotFound(err) {
				t.Fatalf("expired receipt get error = %v", err)
			}
		})
	}
}

func TestDeliverySnapshotCleanupSafety(t *testing.T) {
	ctx := t.Context()
	project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "project", Namespace: "default", UID: "project-uid"}}
	body := []byte(`{"event":"unmatched"}`)
	p := &payload{}
	p.Repository.ID, p.Repository.Owner.Login, p.Repository.Name = 1, "acme", "example"
	scheme := deliveryTestScheme(t)
	cluster := fake.NewClientBuilder().WithScheme(scheme).WithInterceptorFuncs(interceptor.Funcs{Create: createWithUID}).Build()
	h := &GitHubHandler{Client: cluster, APIReader: cluster}
	if err := h.enqueueDelivery(ctx, project, p, normalizedEvent{Name: "push"}, "delivery", body); err != nil {
		t.Fatal(err)
	}
	receipt := &corev1.ConfigMap{}
	request := ctrl.Request{NamespacedName: client.ObjectKey{Namespace: project.Namespace, Name: webhookDeliveryName(body)}}
	if err := cluster.Get(ctx, request.NamespacedName, receipt); err != nil {
		t.Fatal(err)
	}
	snapshot := &corev1.Secret{}
	key := client.ObjectKey{Namespace: project.Namespace, Name: eventSnapshotName(webhookReplayID(body))}
	if err := cluster.Get(ctx, key, snapshot); err != nil {
		t.Fatal(err)
	}
	receipt.Data[deliveryStateKey] = deliveryStateCompleted
	receipt.Data[deliveryRunCountKey] = "0"
	receipt.Data[deliveryFinishedKey] = time.Now().UTC().Format(time.RFC3339)
	receipt.Data[deliveryUnusedSnapshotKey] = "true"
	delete(receipt.Labels, unclaimedSnapshotLabel)
	for _, name := range []string{"failed", "unknown history", "missing count", "project", "owner", "shared", "mutable", "payload", "concurrent owner"} {
		t.Run(name, func(t *testing.T) {
			object, secret := receipt.DeepCopy(), snapshot.DeepCopy()
			run := metav1.OwnerReference{Kind: "WorkflowRun", Name: "ci", UID: "run-uid", APIVersion: actionsv1alpha1.GroupVersion.String()}
			switch name {
			case "failed":
				object.Data[deliveryStateKey] = deliveryStateFailed
			case "unknown history":
				delete(object.Data, deliveryUnusedSnapshotKey)
			case "missing count":
				delete(object.Data, deliveryRunCountKey)
			case "project":
				object.OwnerReferences[0].UID = "other-project"
			case "owner":
				secret.OwnerReferences[0].UID = "other-delivery"
			case "shared":
				secret.OwnerReferences = append(secret.OwnerReferences, run)
				if isDeliverySnapshotCreate(event.CreateEvent{Object: secret}) {
					t.Fatal("shared snapshot triggered cleanup")
				}
			case "mutable":
				secret.Immutable = nil
			case "payload":
				secret.Data[eventsnapshot.DataKey] = []byte("{}")
			}
			c := fake.NewClientBuilder().WithScheme(scheme).WithObjects(object, secret).Build()
			r := &DeliveryReconciler{Client: c, APIReader: c}
			if name == "concurrent owner" {
				r.Client = interceptor.NewClient(c, interceptor.Funcs{
					Delete: func(ctx context.Context, c client.WithWatch, obj client.Object, opts ...client.DeleteOption) error {
						pre := (&client.DeleteOptions{}).ApplyOptions(opts).Preconditions
						if pre == nil || pre.UID == nil || *pre.UID != secret.UID || pre.ResourceVersion == nil || *pre.ResourceVersion != secret.ResourceVersion {
							t.Fatalf("missing delete preconditions: %#v", pre)
						}
						secret.OwnerReferences = append(secret.OwnerReferences, run)
						if err := c.Update(ctx, secret); err != nil {
							t.Fatal(err)
						}
						return c.Delete(ctx, obj, opts...)
					},
				})
				if _, err := r.Reconcile(ctx, request); !apierrors.IsConflict(err) {
					t.Fatalf("concurrent owner error = %v", err)
				}
			}
			if _, err := r.Reconcile(ctx, request); err != nil {
				t.Fatal(err)
			}
			if err := c.Get(ctx, key, &corev1.Secret{}); err != nil {
				t.Fatalf("snapshot missing: %v", err)
			}
		})
	}
}
