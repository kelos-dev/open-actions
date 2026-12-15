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
	"errors"
	"fmt"
	"log/slog"
	"math/big"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"time"
	"unicode"

	actionsv1alpha1 "github.com/kelos-dev/open-actions/api/v1alpha1"
	"github.com/kelos-dev/open-actions/internal/endpointurl"
	"github.com/kelos-dev/open-actions/internal/runner"
	"github.com/kelos-dev/open-actions/internal/workflowcontext"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/util/keyutil"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

const oidcTokenPath = "/oidc/token"
const oidcSecretKey = "oidc-request-token"

// OIDCIssuer signs job identities with a key shared by controller replicas.
type OIDCIssuer struct {
	origin    string
	key       *rsa.PrivateKey
	kid       string
	audiences []string
}

func NewOIDCIssuer(origin string, keyPEM []byte, audiences []string) (*OIDCIssuer, error) {
	normalized, err := endpointurl.NormalizeOrigin(origin, "OIDC issuer")
	if err != nil || !strings.HasPrefix(normalized, "https://") {
		return nil, errors.New("OIDC issuer must be an HTTPS origin")
	}
	if len(audiences) == 0 {
		return nil, errors.New("OIDC requires at least one audience")
	}
	for _, a := range audiences {
		if a == "" || len(a) > 1024 || strings.IndexFunc(a, unicode.IsSpace) >= 0 || strings.IndexFunc(a, unicode.IsControl) >= 0 {
			return nil, errors.New("invalid OIDC audience")
		}
	}
	parsed, err := keyutil.ParsePrivateKeyPEM(keyPEM)
	key, ok := parsed.(*rsa.PrivateKey)
	if err != nil || !ok || key.N.BitLen() < 2048 {
		return nil, errors.New("OIDC signing key must be a PEM RSA private key of at least 2048 bits")
	}
	fingerprint := sha256.Sum256(x509.MarshalPKCS1PublicKey(&key.PublicKey))
	return &OIDCIssuer{origin: normalized, key: key, kid: base64.RawURLEncoding.EncodeToString(fingerprint[:]), audiences: slices.Clone(audiences)}, nil
}

// Register serves discovery, public keys and authenticated token exchange.
func (i *OIDCIssuer) Register(mux *http.ServeMux, reader client.Reader, logger *slog.Logger) {
	mux.HandleFunc("GET /.well-known/openid-configuration", func(w http.ResponseWriter, r *http.Request) {
		writeOIDCJSON(w, map[string]any{
			"issuer": i.origin, "jwks_uri": i.origin + "/oidc/jwks",
			"id_token_signing_alg_values_supported": []string{"RS256"},
			"subject_types_supported":               []string{"public"},
			"response_types_supported":              []string{"id_token"},
		})
	})
	mux.HandleFunc("GET /oidc/jwks", func(w http.ResponseWriter, r *http.Request) {
		key := map[string]string{
			"kty": "RSA", "use": "sig", "alg": "RS256", "kid": i.kid,
			"n": base64.RawURLEncoding.EncodeToString(i.key.N.Bytes()),
			"e": base64.RawURLEncoding.EncodeToString(big.NewInt(int64(i.key.E)).Bytes()),
		}
		writeOIDCJSON(w, map[string]any{"keys": []any{key}})
	})
	mux.HandleFunc("GET "+oidcTokenPath, func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		scheme, token, _ := strings.Cut(r.Header.Get("Authorization"), " ")
		if !strings.EqualFold(scheme, "Bearer") {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		grant, ok := i.verifyGrant(token)
		if !ok {
			logger.Debug("Denied OIDC request", "reason", "invalid_credential")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		log := logger.With("namespace", grant.Namespace, "workflowJob", grant.Name)
		job, plan, err := grant.authorize(r.Context(), reader, log)
		if apierrors.IsNotFound(err) {
			log.Warn("Denied OIDC request", "reason", "resource_missing")
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		if err != nil {
			log.Error("Failed to verify OIDC job identity", "error", err)
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		if job == nil {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		query, err := url.ParseQuery(r.URL.RawQuery)
		if err != nil || len(query["audience"]) > 1 {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		audience := query.Get("audience")
		if !query.Has("audience") {
			audience = strings.TrimSuffix(plan.Repository.ServerURL, "/") + "/" + plan.Repository.Owner
		}
		if !slices.Contains(i.audiences, audience) {
			log.Warn("Denied OIDC request", "reason", "audience_not_allowed")
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			_ = json.NewEncoder(w).Encode(map[string]string{"message": "OIDC audience is not allowed"})
			return
		}
		value, err := i.idToken(job, plan, audience, time.Now())
		if err != nil {
			w.WriteHeader(http.StatusInternalServerError)
			return
		}
		writeOIDCJSON(w, map[string]string{"value": value})
	})
}

func writeOIDCJSON(w http.ResponseWriter, value any) {
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(value)
}

type oidcGrant struct {
	Namespace, Name, UID string
	ProjectUID, PlanUID  string
	Expires              int64
}

func (i *OIDCIssuer) requestToken(job *actionsv1alpha1.WorkflowJob, plan *corev1.ConfigMap, expires time.Time) (string, error) {
	grant := oidcGrant{
		Namespace: job.Namespace, Name: job.Name, UID: string(job.UID), Expires: expires.Unix(),
		ProjectUID: job.Labels[actionsv1alpha1.LabelProjectUID], PlanUID: string(plan.UID),
	}
	data, err := json.Marshal(grant)
	if err != nil {
		return "", err
	}
	payload := base64.RawURLEncoding.EncodeToString(data)
	digest := i.grantDigest(payload)
	sig, err := rsa.SignPKCS1v15(nil, i.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return payload + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// Separate the signed request credential from JWTs and bind it to this issuer.
func (i *OIDCIssuer) grantDigest(payload string) [32]byte {
	return sha256.Sum256([]byte("open-actions:oidc-request:" + i.origin + ":" + payload))
}

func (i *OIDCIssuer) verifyGrant(credential string) (oidcGrant, bool) {
	payload, encoded, _ := strings.Cut(credential, ".")
	sig, err := base64.RawURLEncoding.DecodeString(encoded)
	digest := i.grantDigest(payload)
	if err != nil || rsa.VerifyPKCS1v15(&i.key.PublicKey, crypto.SHA256, digest[:], sig) != nil {
		return oidcGrant{}, false
	}
	data, err := base64.RawURLEncoding.DecodeString(payload)
	var grant oidcGrant
	if err != nil || json.Unmarshal(data, &grant) != nil || time.Now().Unix() >= grant.Expires {
		return oidcGrant{}, false
	}
	return grant, true
}

func (grant oidcGrant) authorize(ctx context.Context, reader client.Reader, logger *slog.Logger) (*actionsv1alpha1.WorkflowJob, *runner.Plan, error) {
	deny := func(reason string) (*actionsv1alpha1.WorkflowJob, *runner.Plan, error) {
		logger.Warn("Denied OIDC request", "reason", reason)
		return nil, nil, nil
	}
	key := client.ObjectKey{Namespace: grant.Namespace, Name: grant.Name}
	job := &actionsv1alpha1.WorkflowJob{}
	if err := reader.Get(ctx, key, job); err != nil {
		return nil, nil, fmt.Errorf("get WorkflowJob %q: %w", key.Name, err)
	}
	if string(job.UID) != grant.UID || grant.ProjectUID == "" || job.Labels[actionsv1alpha1.LabelProjectUID] != grant.ProjectUID {
		return deny("identity_mismatch")
	}
	if job.DeletionTimestamp != nil || workflowJobTerminal(job) || workflowJobCancellationCondition(job) != nil {
		return deny("workflow_job_inactive")
	}
	native := &batchv1.Job{}
	if err := reader.Get(ctx, key, native); err != nil {
		return nil, nil, fmt.Errorf("get Job %q: %w", key.Name, err)
	}
	if !metav1.IsControlledBy(native, job) || native.DeletionTimestamp != nil || jobTerminal(native) {
		return deny("job_inactive")
	}
	pod, err := workflowJobPod(ctx, reader, job, native)
	if err != nil {
		return nil, nil, err
	}
	if pod == nil || pod.DeletionTimestamp != nil {
		return deny("pod_inactive")
	}
	if !slices.ContainsFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool { return s.Name == runner.ContainerName && s.State.Running != nil }) {
		return deny("runner_inactive")
	}
	config := &corev1.ConfigMap{}
	key.Name = childName(job.Name, "plan")
	if err := reader.Get(ctx, key, config); err != nil {
		return nil, nil, fmt.Errorf("get ConfigMap %q: %w", key.Name, err)
	}
	if string(config.UID) != grant.PlanUID || !metav1.IsControlledBy(config, job) || config.Immutable == nil || !*config.Immutable {
		return deny("plan_mismatch")
	}
	plan, err := runner.DecodePlan([]byte(config.Data[jobPlanKey]))
	if err != nil || !plan.IDTokenWrite {
		return deny("permission_missing")
	}
	return job, plan, nil
}

func (i *OIDCIssuer) idToken(job *actionsv1alpha1.WorkflowJob, plan *runner.Plan, audience string, now time.Time) (string, error) {
	repo := plan.Repository.Owner + "/" + plan.Repository.Name
	subject := "repo:" + repo + ":ref:" + strings.ReplaceAll(plan.Revision.Ref, ":", "%3A")
	if plan.Event.Name == "pull_request" || plan.Event.Name == "pull_request_target" {
		subject = "repo:" + repo + ":pull_request"
	}
	claims := map[string]any{
		"iss": i.origin, "sub": subject, "aud": audience, "iat": now.Unix(), "nbf": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(), "jti": rand.Text(),
		"project_uid": job.Labels[actionsv1alpha1.LabelProjectUID], "job_uid": string(job.UID), "job": plan.JobID,
		"repository": repo, "repository_id": strconv.FormatInt(plan.Repository.ID, 10), "repository_owner": plan.Repository.Owner,
		"workflow": plan.WorkflowName, "workflow_ref": workflowcontext.WorkflowRef(repo, plan.WorkflowPath, plan.Revision.Ref), "workflow_sha": plan.Revision.SHA,
		"ref": plan.Revision.Ref, "ref_type": workflowcontext.RefType(plan.Revision.Ref), "sha": plan.Revision.SHA, "head_ref": plan.Revision.HeadRef, "base_ref": plan.Revision.BaseRef,
		"event_name": plan.Event.Name, "actor": plan.Run.Actor, "runner_environment": "self-hosted",
		"run_id": strconv.FormatInt(plan.Run.ID, 10), "run_number": strconv.FormatInt(plan.Run.Number, 10), "run_attempt": fmt.Sprint(plan.Run.Attempt),
	}
	header, err := json.Marshal(map[string]string{"alg": "RS256", "kid": i.kid, "typ": "JWT"})
	if err != nil {
		return "", err
	}
	data, err := json.Marshal(claims)
	if err != nil {
		return "", err
	}
	message := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(data)
	digest := sha256.Sum256([]byte(message))
	signature, err := rsa.SignPKCS1v15(nil, i.key, crypto.SHA256, digest[:])
	if err != nil {
		return "", err
	}
	return message + "." + base64.RawURLEncoding.EncodeToString(signature), nil
}
