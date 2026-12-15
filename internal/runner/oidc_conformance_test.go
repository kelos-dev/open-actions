//go:build oidcconformance

package runner

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os/exec"
	"sync/atomic"
	"testing"
)

// Run the published google-github-actions/auth@v2 bundle against a local STS.
func TestGoogleAuthOIDC(t *testing.T) {
	const revision = "c200f3691d83b41bf9bbd8638997a462592937ed"
	files := map[string]string{}
	for _, path := range []string{"action.yml", "dist/main/index.js", "dist/post/index.js"} {
		data, err := exec.Command("gh", "api", "-H", "Accept: application/vnd.github.raw+json", "repos/google-github-actions/auth/contents/"+path+"?ref="+revision).Output()
		if err != nil {
			t.Fatal(err)
		}
		files[path] = string(data)
	}
	repos := t.TempDir()
	createActionRepository(t, repos, "google-github-actions", "auth", "v2", files)
	const provider = "projects/123/locations/global/workloadIdentityPools/ci/providers/open-actions"
	var exchanged atomic.Bool
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data struct {
			SubjectToken string
			Audience     string
		}
		if err := json.NewDecoder(r.Body).Decode(&data); err != nil || data.SubjectToken != "signed-job-identity" || data.Audience != "//iam.googleapis.com/"+provider {
			t.Errorf("invalid token exchange: %v", err)
			w.WriteHeader(400)
			return
		}
		exchanged.Store(true)
		w.Header().Set("Content-Type", "application/json")
		fmt.Fprint(w, `{"access_token":"federated-token","expires_in":300,"token_type":"Bearer"}`)
	}))
	defer sts.Close()
	plan := testPlan()
	plan.Repository.ActionCloneBaseURL = "file://" + repos
	plan.IDTokenWrite = true
	plan.Steps = []Step{{Uses: "google-github-actions/auth@v2", Env: map[string]string{"GHA_ENDPOINT_OVERRIDE_sts": sts.URL}, With: map[string]string{"workload_identity_provider": provider, "project_id": "example", "create_credentials_file": "false"}}}
	var logs bytes.Buffer
	executor := oidcExecutor(t, &logs, "https://iam.googleapis.com/"+provider)
	if err := executor.Execute(context.Background(), plan, t.TempDir()); err != nil || !exchanged.Load() {
		t.Fatalf("auth exchange failed: %v, %s", err, &logs)
	}
}
