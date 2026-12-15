package runner

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

func oidcExecutor(t *testing.T, log io.Writer, audience string) *Executor {
	t.Helper()
	server := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("audience") == "disallowed" {
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(http.StatusBadRequest)
			fmt.Fprint(w, `{"message":"OIDC audience is not allowed"}`)
			return
		}
		if r.Header.Get("Authorization") != "Bearer job-credential" || r.URL.Query().Get("audience") != audience {
			t.Error("unexpected OIDC token request")
			w.WriteHeader(401)
			return
		}
		fmt.Fprint(w, `{"value":"signed-job-identity"}`)
	}))
	t.Cleanup(server.Close)
	e, err := NewExecutor(ExecutorConfig{Logger: slog.New(slog.NewTextHandler(io.Discard, nil)), RunnerName: "runner", GitHubToken: "job-token", OIDCURL: server.URL, OIDCToken: "job-credential", Environment: []string{"PATH=" + os.Getenv("PATH"), "HOME=" + t.TempDir()}, Stdout: log, Stderr: log})
	if err != nil {
		t.Fatal(err)
	}
	e.oidcClient.Transport = server.Client().Transport
	return e
}

func TestOIDCJob(t *testing.T) {
	var logs bytes.Buffer
	e := oidcExecutor(t, &logs, "api://test")
	plan := testPlan()
	plan.IDTokenWrite = true
	plan.Steps = []Step{{ID: "get", Env: map[string]string{idTokenCredential: "override"}, Run: `set -eu
url="$ACTIONS_ID_TOKEN_REQUEST_URL&audience=api%3A%2F%2Ftest"
test "$(curl -s -o /dev/null -w '%{http_code}' "$url")" = 401
error=$(curl -sS -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN" "$ACTIONS_ID_TOKEN_REQUEST_URL&audience=disallowed")
test "$error" = '{"message":"OIDC audience is not allowed"}'
value=$(curl -fsS -H "Authorization: bearer $ACTIONS_ID_TOKEN_REQUEST_TOKEN" "$url")
echo "$ACTIONS_ID_TOKEN_REQUEST_TOKEN"
echo "$value"
echo "result=$value" >>"$GITHUB_OUTPUT"`}}
	plan.Outputs = map[string]string{"identity": "${{ steps.get.outputs.result }}"}
	result, err := e.ExecuteResult(context.Background(), plan, t.TempDir())
	if err != nil || len(result.Outputs) != 0 || strings.TrimSpace(logs.String()) != "***\n{\"value\":\"***\"}" {
		t.Fatalf("result %v, err %v, logs %q", result, err, logs.String())
	}
}

func TestOIDCRequiresPermissionAndCredentials(t *testing.T) {
	plan := testPlan()
	plan.Steps = []Step{{Run: `test -z "${ACTIONS_ID_TOKEN_REQUEST_TOKEN+x}" && test -z "${ACTIONS_ID_TOKEN_REQUEST_URL+x}"`}}
	e := testExecutorWithEnvironment(t, append(os.Environ(), idTokenURL+"=ambient", idTokenCredential+"=ambient"), io.Discard, io.Discard)
	if err := e.Execute(context.Background(), plan, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	plan.IDTokenWrite = true
	if err := e.Execute(context.Background(), plan, t.TempDir()); err == nil || !strings.Contains(err.Error(), "missing OIDC") {
		t.Fatalf("missing credentials error = %v", err)
	}
}
