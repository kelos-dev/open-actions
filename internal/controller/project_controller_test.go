package controller

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/pem"
	"strings"
	"testing"
	"time"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
)

func TestProjectConfiguredConditionDescribesLocalValidation(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	privateKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	project := &actionsv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "default"},
		Spec: actionsv1alpha1.ProjectSpec{
			Source: actionsv1alpha1.ProjectSource{
				Type: actionsv1alpha1.SourceTypeGitHub,
				GitHub: &actionsv1alpha1.GitHubAppConfiguration{
					AppID: 1, InstallationID: 2,
					PrivateKeySecretRef: corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "github"}, Key: "private-key"},
					WebhookSecretRef:    corev1.SecretKeySelector{LocalObjectReference: corev1.LocalObjectReference{Name: "github"}, Key: "webhook-secret"},
				},
			},
			Secrets:   &actionsv1alpha1.ProjectSecretSource{SecretRef: actionsv1alpha1.ProjectValueReference{Name: "workflow-secrets"}},
			Variables: &actionsv1alpha1.ProjectVariableSource{ConfigMapRef: actionsv1alpha1.ProjectValueReference{Name: "workflow-variables"}},
		},
	}
	secret := &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "github", Namespace: "default"},
		Data: map[string][]byte{
			"private-key":    pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(privateKey)}),
			"webhook-secret": []byte("secret"),
		},
	}
	workflowSecrets := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{Name: "workflow-secrets", Namespace: "default"}, Data: map[string][]byte{"WORKFLOW_TOKEN": []byte("workflow-secret")}}
	variables := &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "workflow-variables", Namespace: "default"}, Data: map[string]string{"NAMESPACE": "production"}}
	clusterClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(&actionsv1alpha1.Project{}).WithObjects(project, secret, workflowSecrets, variables).Build()
	reconciler := &ProjectReconciler{Client: clusterClient, APIReader: clusterClient}
	if _, err := reconciler.Reconcile(context.Background(), ctrl.Request{NamespacedName: types.NamespacedName{Namespace: "default", Name: "default"}}); err != nil {
		t.Fatal(err)
	}
	stored := &actionsv1alpha1.Project{}
	if err := clusterClient.Get(context.Background(), types.NamespacedName{Namespace: "default", Name: "default"}, stored); err != nil {
		t.Fatal(err)
	}
	configured := meta.FindStatusCondition(stored.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
	if configured == nil || configured.Status != metav1.ConditionTrue || configured.Reason != "ConfigurationValid" {
		t.Fatalf("configured condition = %#v", configured)
	}
	t.Run("webhook secret is only required when listening", func(t *testing.T) {
		withoutWebhook := project.DeepCopy()
		withoutWebhook.Spec.Source.GitHub.WebhookSecretRef = corev1.SecretKeySelector{}
		if reason, err := reconciler.validate(t.Context(), withoutWebhook); err == nil || reason != "CredentialsUnavailable" {
			t.Fatalf("enabled webhook validation = %q, %v", reason, err)
		}
		disabled := &ProjectReconciler{APIReader: clusterClient, WebhookDisabled: true}
		if reason, err := disabled.validate(t.Context(), withoutWebhook); err != nil {
			t.Fatalf("disabled webhook validation = %q, %v", reason, err)
		}
	})
	workflowSecrets.Data["invalid-name"] = []byte("invalid")
	if err := clusterClient.Update(context.Background(), workflowSecrets); err != nil {
		t.Fatal(err)
	}
	reason, err := reconciler.validate(context.Background(), project)
	if reason != "ProjectValuesUnavailable" || err == nil || !strings.Contains(err.Error(), `Secret "workflow-secrets" key "invalid-name"`) {
		t.Fatalf("validate() = reason %q, error %v", reason, err)
	}
	delete(workflowSecrets.Data, "invalid-name")
	if err := clusterClient.Update(context.Background(), workflowSecrets); err != nil {
		t.Fatal(err)
	}
	variables.Data["invalid-name"] = "invalid"
	if err := clusterClient.Update(context.Background(), variables); err != nil {
		t.Fatal(err)
	}
	reason, err = reconciler.validate(context.Background(), project)
	if reason != "ProjectValuesUnavailable" || err == nil || !strings.Contains(err.Error(), `ConfigMap "workflow-variables" key "invalid-name"`) {
		t.Fatalf("validate() = reason %q, error %v", reason, err)
	}
}

func TestProjectWithMissingSourceIsUnconfigured(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	project := &actionsv1alpha1.Project{ObjectMeta: metav1.ObjectMeta{Name: "missing-source", Namespace: "team-ci"}}
	clusterClient := fake.NewClientBuilder().WithScheme(scheme).WithStatusSubresource(project).WithObjects(project).Build()
	reconciler := &ProjectReconciler{Client: clusterClient, APIReader: clusterClient}
	key := types.NamespacedName{Namespace: project.Namespace, Name: project.Name}
	if _, err := reconciler.Reconcile(t.Context(), ctrl.Request{NamespacedName: key}); err != nil {
		t.Fatal(err)
	}
	if err := clusterClient.Get(t.Context(), key, project); err != nil {
		t.Fatal(err)
	}
	configured := meta.FindStatusCondition(project.Status.Conditions, actionsv1alpha1.ProjectConditionConfigured)
	if configured == nil || configured.Status != metav1.ConditionFalse || configured.Reason != "InvalidSource" {
		t.Fatalf("configured condition = %#v", configured)
	}
}

func TestProjectValueSourceChangesEnqueueReferencingProjects(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := corev1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	project := &actionsv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: "default", Namespace: "team"},
		Spec: actionsv1alpha1.ProjectSpec{
			Source:    actionsv1alpha1.ProjectSource{Type: actionsv1alpha1.SourceTypeGitHub, GitHub: &actionsv1alpha1.GitHubAppConfiguration{}},
			Secrets:   &actionsv1alpha1.ProjectSecretSource{SecretRef: actionsv1alpha1.ProjectValueReference{Name: "workflow-secrets"}},
			Variables: &actionsv1alpha1.ProjectVariableSource{ConfigMapRef: actionsv1alpha1.ProjectValueReference{Name: "workflow-variables"}},
		},
	}
	other := project.DeepCopy()
	other.Name = "other"
	other.Spec.Secrets.SecretRef.Name = "other-secrets"
	other.Spec.Variables.ConfigMapRef.Name = "other-variables"
	reconciler := &ProjectReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(project, other).Build()}

	secret := &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "Secret"},
		ObjectMeta: metav1.ObjectMeta{Name: "workflow-secrets", Namespace: "team"},
	}
	secretRequests := reconciler.projectsForValueSource(context.Background(), secret)
	if len(secretRequests) != 1 || secretRequests[0].NamespacedName != (types.NamespacedName{Namespace: "team", Name: "default"}) {
		t.Fatalf("Secret requests = %#v", secretRequests)
	}
	configMap := &metav1.PartialObjectMetadata{
		TypeMeta:   metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{Name: "workflow-variables", Namespace: "team"},
	}
	variableRequests := reconciler.projectsForValueSource(context.Background(), configMap)
	if len(variableRequests) != 1 || variableRequests[0].NamespacedName != (types.NamespacedName{Namespace: "team", Name: "default"}) {
		t.Fatalf("ConfigMap requests = %#v", variableRequests)
	}
}

func TestEarlierProjectOwnsInstallationAcrossNamespaces(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := actionsv1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	project := &actionsv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: "first", Namespace: "first", UID: types.UID("first"), CreationTimestamp: metav1.NewTime(time.Unix(100, 0))},
		Spec: actionsv1alpha1.ProjectSpec{Source: actionsv1alpha1.ProjectSource{
			Type:   actionsv1alpha1.SourceTypeGitHub,
			GitHub: &actionsv1alpha1.GitHubAppConfiguration{AppID: 1, InstallationID: 3},
		}},
	}
	other := &actionsv1alpha1.Project{
		ObjectMeta: metav1.ObjectMeta{Name: "second", Namespace: "second", UID: types.UID("second"), CreationTimestamp: metav1.NewTime(time.Unix(200, 0))},
		Spec: actionsv1alpha1.ProjectSpec{Source: actionsv1alpha1.ProjectSource{
			Type:   actionsv1alpha1.SourceTypeGitHub,
			GitHub: &actionsv1alpha1.GitHubAppConfiguration{AppID: 2, InstallationID: 3},
		}},
	}
	invalid := project.DeepCopy()
	invalid.Name = "missing-app-id"
	invalid.UID = "invalid"
	invalid.CreationTimestamp = metav1.NewTime(time.Unix(50, 0))
	invalid.Spec.Source.GitHub.AppID = 0
	reconciler := &ProjectReconciler{Client: fake.NewClientBuilder().WithScheme(scheme).WithObjects(invalid, project, other).Build()}

	owner, err := reconciler.installationOwner(context.Background(), other)
	if err != nil {
		t.Fatal(err)
	}
	if owner.UID != project.UID {
		t.Fatalf("installation owner = %s/%s, want %s/%s", owner.Namespace, owner.Name, project.Namespace, project.Name)
	}
}
