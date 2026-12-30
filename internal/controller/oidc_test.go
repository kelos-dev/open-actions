package controller

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/runner"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"
)

func testIssuer(t *testing.T) *OIDCIssuer {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	data := pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
	issuer, err := NewOIDCIssuer("https://issuer.example", data, []string{"api://cloud", "https://github.com/acme"})
	if err != nil {
		t.Fatal(err)
	}
	return issuer
}

func TestOIDCIssuer(t *testing.T) {
	t.Run("per job", func(t *testing.T) { testOIDCIssuer(t, false) })
	t.Run("packed", func(t *testing.T) { testOIDCIssuer(t, true) })
}

func testOIDCIssuer(t *testing.T, packed bool) {
	issuer := testIssuer(t)
	scheme := runnerTestScheme(t)
	job := &actionsv1alpha1.WorkflowJob{ObjectMeta: metav1.ObjectMeta{Name: "build", Namespace: "default", UID: "job-uid", Labels: map[string]string{actionsv1alpha1.LabelProjectUID: "project-uid"}}}
	var owner client.Object = job
	if packed {
		run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "ci", Namespace: job.Namespace, UID: "run-uid"}}
		job.Spec.WorkflowRunRef.Name = run.Name
		job.Spec.JobID = "build"
		job.Name = workflowJobNameForPlan(run.Name, job.Spec.JobID, true)
		job.Labels[actionsv1alpha1.LabelWorkflowRunUID] = string(run.UID)
		if err := controllerutil.SetControllerReference(run, job, scheme); err != nil {
			t.Fatal(err)
		}
		owner = run
	}
	planName, planKey := jobPlanLocation(job)
	native := &batchv1.Job{ObjectMeta: metav1.ObjectMeta{Name: job.Name, Namespace: job.Namespace, UID: "native-uid"}}
	config := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: planName, Namespace: job.Namespace, UID: "plan-uid"}, Immutable: pointerTo(true)}
	pod := &corev1.Pod{ObjectMeta: metav1.ObjectMeta{Name: "runner", Namespace: job.Namespace, Labels: map[string]string{actionsv1alpha1.LabelWorkflowJobUID: string(job.UID)}},
		Status: corev1.PodStatus{ContainerStatuses: []corev1.ContainerStatus{{Name: runner.ContainerName, State: corev1.ContainerState{Running: &corev1.ContainerStateRunning{}}}}}}
	if err := controllerutil.SetControllerReference(job, native, scheme); err != nil {
		t.Fatal(err)
	}
	if err := controllerutil.SetControllerReference(owner, config, scheme); err != nil {
		t.Fatal(err)
	}
	if err := controllerutil.SetControllerReference(native, pod, scheme); err != nil {
		t.Fatal(err)
	}
	plan, err := runner.DecodePlan([]byte(runnerControllerPlanData(t, map[string]string{})))
	if err != nil {
		t.Fatal(err)
	}
	token, err := issuer.requestToken(job, config, time.Now().Add(time.Hour))
	if err != nil {
		t.Fatal(err)
	}
	expired, err := issuer.requestToken(job, config, time.Now().Add(-time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	var interceptorFuncs interceptor.Funcs
	request := func(path, credential string, status int) []byte {
		t.Helper()
		data, err := json.Marshal(plan)
		if err != nil {
			t.Fatal(err)
		}
		config.Data = map[string]string{planKey: string(data)}
		if packed {
			sibling := *plan
			sibling.IDTokenWrite = !plan.IDTokenWrite
			other, err := json.Marshal(sibling)
			if err != nil {
				t.Fatal(err)
			}
			config.Data["sibling-uid"] = string(other)
		}
		reader := fake.NewClientBuilder().WithScheme(scheme).WithObjects(job, config, native, pod).WithInterceptorFuncs(interceptorFuncs).Build()
		mux := http.NewServeMux()
		issuer.Register(mux, reader, slog.New(slog.NewTextHandler(io.Discard, nil)))
		r := httptest.NewRequest(http.MethodGet, path, nil)
		if credential != "" {
			r.Header.Set("Authorization", "Bearer "+credential)
		}
		w := httptest.NewRecorder()
		mux.ServeHTTP(w, r)
		if w.Code != status {
			t.Fatalf("%s status %d, want %d", path, w.Code, status)
		}
		return w.Body.Bytes()
	}
	var discovery struct {
		Issuer string
		JWKS   string `json:"jwks_uri"`
	}
	if err := json.Unmarshal(request("/.well-known/openid-configuration", "", 200), &discovery); err != nil || discovery.Issuer != issuer.origin || discovery.JWKS != issuer.origin+"/oidc/jwks" {
		t.Fatalf("discovery: %+v, %v", discovery, err)
	}
	var jwks struct{ Keys []struct{ Kid, N, E string } }
	if err := json.Unmarshal(request("/oidc/jwks", "", 200), &jwks); err != nil || len(jwks.Keys) != 1 {
		t.Fatalf("keys: %+v, %v", jwks, err)
	}
	decode := func(encoded string) []byte {
		t.Helper()
		data, err := base64.RawURLEncoding.DecodeString(encoded)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	key := jwks.Keys[0]
	publicKey := &rsa.PublicKey{N: new(big.Int).SetBytes(decode(key.N)), E: int(new(big.Int).SetBytes(decode(key.E)).Int64())}
	request(oidcTokenPath, token, 401)
	plan.IDTokenWrite = true
	interceptorFuncs.Get = func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return apierrors.NewServiceUnavailable("unavailable")
	}
	request(oidcTokenPath, token, 503)
	interceptorFuncs.Get = func(context.Context, client.WithWatch, client.ObjectKey, client.Object, ...client.GetOption) error {
		return apierrors.NewNotFound(actionsv1alpha1.GroupVersion.WithResource("workflowjobs").GroupResource(), job.Name)
	}
	request(oidcTokenPath, token, 401)
	interceptorFuncs = interceptor.Funcs{List: func(context.Context, client.WithWatch, client.ObjectList, ...client.ListOption) error {
		return errors.New("cannot list pods")
	}}
	request(oidcTokenPath, token, 503)
	interceptorFuncs = interceptor.Funcs{}
	request(oidcTokenPath, "", 401)
	request(oidcTokenPath, "x"+token, 401)
	request(oidcTokenPath, expired, 401)
	if body := request(oidcTokenPath+"?audience=other", token, 400); !strings.Contains(string(body), "OIDC audience is not allowed") {
		t.Errorf("unexpected audience error %q", body)
	}
	request(oidcTokenPath+"?audience=api://cloud&audience=other", token, 400)
	for _, tt := range []struct{ event, query, aud, sub string }{
		{"push", "?audience=api%3A%2F%2Fcloud", "api://cloud", "repo:acme/example:ref:refs/heads/main"},
		{"pull_request", "", "https://github.com/acme", "repo:acme/example:pull_request"},
	} {
		plan.Event.Name = tt.event
		var response struct{ Value string }
		if err := json.Unmarshal(request(oidcTokenPath+tt.query, token, 200), &response); err != nil {
			t.Fatal(err)
		}
		parts := strings.Split(response.Value, ".")
		if len(parts) != 3 {
			t.Fatal("malformed JWT")
		}
		digest := sha256.Sum256([]byte(parts[0] + "." + parts[1]))
		if err := rsa.VerifyPKCS1v15(publicKey, crypto.SHA256, digest[:], decode(parts[2])); err != nil {
			t.Fatal(err)
		}
		var header map[string]string
		if err := json.Unmarshal(decode(parts[0]), &header); err != nil || header["kid"] != key.Kid || header["alg"] != "RS256" {
			t.Fatalf("header %v, %v", header, err)
		}
		var claims map[string]any
		if err := json.Unmarshal(decode(parts[1]), &claims); err != nil {
			t.Fatal(err)
		}
		for name, want := range map[string]string{"iss": issuer.origin, "aud": tt.aud, "sub": tt.sub, "project_uid": "project-uid", "repository_id": "1", "job_uid": "job-uid", "job": "build", "workflow_ref": "acme/example/.github/workflows/ci.yml@refs/heads/main", "sha": plan.Revision.SHA} {
			if claims[name] != want {
				t.Errorf("claim %s = %v, want %s", name, claims[name], want)
			}
		}
		if claims["exp"].(float64)-claims["iat"].(float64) != 300 {
			t.Fatal("unexpected token lifetime")
		}
		request(oidcTokenPath, response.Value, 401)
	}
	job.Labels[actionsv1alpha1.LabelProjectUID] = "other"
	request(oidcTokenPath, token, 401)
	job.Labels[actionsv1alpha1.LabelProjectUID] = "project-uid"
	config.UID = "replacement"
	request(oidcTokenPath, token, 401)
	config.UID = "plan-uid"
	pod.Status.ContainerStatuses = nil
	request(oidcTokenPath, token, 401)
}

func TestOIDCUnavailable(t *testing.T) {
	ctx := context.Background()
	scheme := runnerTestScheme(t)
	project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "project", Namespace: "default", UID: "project-uid"}}
	run := &actionsv1alpha1.WorkflowRun{ObjectMeta: metav1.ObjectMeta{Name: "ci", Namespace: project.Namespace, UID: "run-uid"},
		Spec: actionsv1alpha1.WorkflowRunSpec{ProjectRef: corev1.LocalObjectReference{Name: project.Name}}}
	job := &actionsv1alpha1.WorkflowJob{
		ObjectMeta: metav1.ObjectMeta{Name: "build", Namespace: run.Namespace, UID: "job-uid", Labels: workflowJobLabels(run, project, "build")},
		Spec:       actionsv1alpha1.WorkflowJobSpec{WorkflowRunRef: corev1.LocalObjectReference{Name: run.Name}, JobID: "build"},
		Status:     actionsv1alpha1.WorkflowJobStatus{RunnerRef: &corev1.LocalObjectReference{Name: "runner"}},
	}
	if err := controllerutil.SetControllerReference(run, job, scheme); err != nil {
		t.Fatal(err)
	}
	cluster := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(job).WithObjects(run, job).Build()
	plan, err := runner.DecodePlan([]byte(runnerControllerPlanData(t, map[string]string{})))
	if err != nil {
		t.Fatal(err)
	}
	plan.IDTokenWrite = true
	data, err := json.Marshal(plan)
	if err != nil {
		t.Fatal(err)
	}
	planner := &WorkflowRunReconciler{Client: cluster, APIReader: cluster}
	if err := planner.ensurePlanConfigMap(ctx, job, string(data)); err != nil {
		t.Fatal(err)
	}
	r := &RunnerReconciler{Client: cluster, APIReader: cluster}
	terminal, err := r.executeWorkflowJob(ctx, &actionsv1alpha1.Runner{}, job, project)
	if err != nil || !terminal {
		t.Fatalf("executeWorkflowJob() = %v, %v", terminal, err)
	}
	key := client.ObjectKeyFromObject(job)
	if err := cluster.Get(ctx, key, job); err != nil {
		t.Fatal(err)
	}
	condition := meta.FindStatusCondition(job.Status.Conditions, actionsv1alpha1.WorkflowJobConditionSucceeded)
	if condition == nil || condition.Status != metav1.ConditionFalse || condition.Reason != "OIDCUnavailable" {
		t.Fatalf("condition = %+v", condition)
	}
	if err := cluster.Get(ctx, key, &batchv1.Job{}); !apierrors.IsNotFound(err) {
		t.Errorf("expected no native Job, got %v", err)
	}
	key.Name = childName(job.Name, "auth")
	if err := cluster.Get(ctx, key, &corev1.Secret{}); !apierrors.IsNotFound(err) {
		t.Errorf("expected no authentication Secret, got %v", err)
	}
}
