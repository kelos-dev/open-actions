package github

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/base64"
	"encoding/json"
	"encoding/pem"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestInstallationAndRepositoryContents(t *testing.T) {
	const workflowPath = ".open-actions/workflow files/CI + checks?.yaml"
	workflow := []byte("name: CI\non: push\njobs: {}\n")
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Header.Get("Authorization") == "" {
			http.Error(writer, "missing authorization", http.StatusUnauthorized)
			return
		}
		switch request.URL.Path {
		case "/app/installations/2/access_tokens":
			body := struct {
				Repositories []string          `json:"repositories"`
				Permissions  map[string]string `json:"permissions"`
			}{}
			if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body.Repositories) != 1 || body.Repositories[0] != "example" || body.Permissions["contents"] != "read" {
				http.Error(writer, "token request is not repository scoped", http.StatusBadRequest)
				return
			}
			fmt.Fprint(writer, `{"token":"installation-token"}`)
		case "/repos/acme/example/contents/.open-actions/workflow files":
			fmt.Fprint(writer, `[{"name":"CI + checks?.yaml","path":".open-actions/workflow files/CI + checks?.yaml","type":"file"}]`)
		case "/repos/acme/example/contents/" + workflowPath:
			fmt.Fprintf(writer, `{"encoding":"base64","content":%q}`, base64.StdEncoding.EncodeToString(workflow))
		case "/repos/acme/example/commits":
			if request.URL.Query().Get("sha") != "main" || request.URL.Query().Get("per_page") != "1" {
				http.Error(writer, "unexpected revision query", http.StatusBadRequest)
				return
			}
			fmt.Fprintf(writer, `[{"sha":%q}]`, strings.Repeat("b", 40))
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()

	client, err := NewClient(server.URL+"/", server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation, err := client.Installation(context.Background(), 1, 2, testPrivateKey(t), "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatalf("installation client: %v", err)
	}
	contents, err := installation.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflow files", strings.Repeat("a", 40))
	if err != nil {
		t.Fatalf("list directory: %v", err)
	}
	if len(contents) != 1 || contents[0].Name != "CI + checks?.yaml" {
		t.Fatalf("contents = %#v", contents)
	}
	data, err := installation.GetFile(context.Background(), "acme", "example", contents[0].Path, strings.Repeat("a", 40))
	if err != nil {
		t.Fatalf("get file: %v", err)
	}
	if string(data) != string(workflow) {
		t.Errorf("workflow = %q", data)
	}
	resolved, err := installation.ResolveRevision(context.Background(), "acme", "example", "main")
	if err != nil {
		t.Fatalf("resolve revision: %v", err)
	}
	if resolved != strings.Repeat("b", 40) {
		t.Errorf("resolved revision = %q", resolved)
	}
}

func TestInstallationRequestsOnlySelectedPermissions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body := struct {
			Permissions map[string]string `json:"permissions"`
		}{}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			http.Error(writer, "invalid request", http.StatusBadRequest)
			return
		}
		if len(body.Permissions) != 1 || body.Permissions["checks"] != "write" {
			http.Error(writer, "unexpected permissions", http.StatusBadRequest)
			return
		}
		fmt.Fprint(writer, `{"token":"checks-token"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation, err := client.Installation(context.Background(), 1, 2, testPrivateKey(t), "example", InstallationPermissions{"checks": "write"})
	if err != nil {
		t.Fatal(err)
	}
	if installation.Token() != "checks-token" {
		t.Fatalf("token = %q", installation.Token())
	}
	if _, err := client.Installation(context.Background(), 1, 2, testPrivateKey(t), "example", nil); err == nil {
		t.Fatal("Installation() accepted unspecified permissions")
	}
}

func TestInstallationRequestsMetadataForEmptyPermissions(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body := struct {
			Permissions map[string]string `json:"permissions"`
		}{}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil || len(body.Permissions) != 1 || body.Permissions["metadata"] != "read" {
			http.Error(writer, "unexpected permissions", http.StatusBadRequest)
			return
		}
		fmt.Fprint(writer, `{"token":"metadata-token"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation, err := client.Installation(context.Background(), 1, 2, testPrivateKey(t), "example", InstallationPermissions{})
	if err != nil {
		t.Fatal(err)
	}
	if installation.Token() != "metadata-token" {
		t.Fatalf("token = %q", installation.Token())
	}
}

func TestRevokeInstallationToken(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if request.Method != http.MethodDelete || request.URL.Path != "/installation/token" || request.Header.Get("Authorization") != "Bearer installation-token" {
			http.Error(writer, "unexpected revoke request", http.StatusBadRequest)
			return
		}
		if requests == 1 {
			writer.WriteHeader(http.StatusNoContent)
			return
		}
		writer.WriteHeader(http.StatusUnauthorized)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if err := client.RevokeInstallationToken(context.Background(), "installation-token"); err != nil {
			t.Fatal(err)
		}
	}
	if requests != 2 {
		t.Fatalf("revoke requests = %d", requests)
	}
}

func TestInstallationForAllRepositoriesOmitsRepositorySelection(t *testing.T) {
	expiresAt := time.Date(2026, time.September, 3, 1, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		body := map[string]any{}
		if err := json.NewDecoder(request.Body).Decode(&body); err != nil {
			http.Error(writer, "invalid request", http.StatusBadRequest)
			return
		}
		if _, found := body["repositories"]; found {
			http.Error(writer, "repository selection was included", http.StatusBadRequest)
			return
		}
		permissions, ok := body["permissions"].(map[string]any)
		if !ok || permissions["contents"] != "read" {
			http.Error(writer, "unexpected permissions", http.StatusBadRequest)
			return
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"token": "action-installation-token", "expires_at": expiresAt})
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation, err := client.InstallationForAllRepositories(context.Background(), 1, 2, testPrivateKey(t), InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	if installation.Token() != "action-installation-token" {
		t.Fatalf("token = %q", installation.Token())
	}
	if !installation.ExpiresAt().Equal(expiresAt) {
		t.Fatalf("expiry = %s, want %s", installation.ExpiresAt(), expiresAt)
	}
}

func TestCachedInstallationReusesTokenUntilExpiry(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.Method != http.MethodPost || request.URL.Path != "/app/installations/2/access_tokens" {
			http.NotFound(writer, request)
			return
		}
		requests++
		_ = json.NewEncoder(writer).Encode(map[string]any{
			"token": fmt.Sprintf("token-%d", requests), "expires_at": now.Add(time.Hour),
		})
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	privateKey := testPrivateKey(t)
	first, err := client.CachedInstallation(context.Background(), 1, 2, privateKey, "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := client.CachedInstallation(context.Background(), 1, 2, privateKey, "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	if first.Token() != "token-1" || second.Token() != first.Token() || requests != 1 {
		t.Fatalf("cached tokens = %q, %q; requests = %d", first.Token(), second.Token(), requests)
	}

	now = now.Add(55*time.Minute + time.Second)
	refreshed, err := client.CachedInstallation(context.Background(), 1, 2, privateKey, "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	if refreshed.Token() != "token-2" || requests != 2 {
		t.Fatalf("refreshed token = %q; requests = %d", refreshed.Token(), requests)
	}
}

func TestCachedInstallationInvalidatesUnauthorizedToken(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	tokenRequests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch request.URL.Path {
		case "/app/installations/2/access_tokens":
			tokenRequests++
			_ = json.NewEncoder(writer).Encode(map[string]any{
				"token": fmt.Sprintf("token-%d", tokenRequests), "expires_at": now.Add(time.Hour),
			})
		case "/repos/acme/example/contents/.open-actions/workflows/ci.yaml":
			if request.Header.Get("Authorization") == "Bearer token-1" {
				writer.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprint(writer, `{"encoding":"base64","content":"bmFtZTogQ0kK"}`)
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	privateKey := testPrivateKey(t)
	installation, err := client.CachedInstallation(context.Background(), 1, 2, privateKey, "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := installation.GetFile(context.Background(), "acme", "example", ".open-actions/workflows/ci.yaml", strings.Repeat("a", 40)); err == nil {
		t.Fatal("cached installation accepted an unauthorized response")
	}
	installation, err = client.CachedInstallation(context.Background(), 1, 2, privateKey, "example", InstallationPermissions{"contents": "read"})
	if err != nil {
		t.Fatal(err)
	}
	if installation.Token() != "token-2" || tokenRequests != 2 {
		t.Fatalf("replacement token = %q; token requests = %d", installation.Token(), tokenRequests)
	}
}

func TestRateLimitCooldownIsScopedToInstallation(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	requests := map[string]int{}
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		token := strings.TrimPrefix(request.Header.Get("Authorization"), "Bearer ")
		requests[token]++
		if token == "limited" && requests[token] == 1 {
			writer.Header().Set("X-RateLimit-Remaining", "0")
			writer.Header().Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(30*time.Second).Unix(), 10))
			writer.WriteHeader(http.StatusForbidden)
			fmt.Fprint(writer, `{"message":"API rate limit exceeded"}`)
			return
		}
		fmt.Fprint(writer, `[]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	limited := &InstallationClient{client: client, token: "limited", installationID: 1}
	other := &InstallationClient{client: client, token: "other", installationID: 2}
	_, firstError := limited.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40))
	if delay, found := RetryDelay(firstError, now); !found || delay != 30*time.Second {
		t.Fatalf("first retry delay = %v, %v; error = %v", delay, found, firstError)
	}
	_, cooldownError := limited.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40))
	if delay, found := RetryDelay(cooldownError, now); !found || delay != 30*time.Second {
		t.Fatalf("cooldown retry delay = %v, %v; error = %v", delay, found, cooldownError)
	}
	if _, err := other.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40)); err != nil {
		t.Fatalf("other installation was rate limited: %v", err)
	}
	if requests["limited"] != 1 || requests["other"] != 1 {
		t.Fatalf("requests = %#v", requests)
	}
	now = now.Add(31 * time.Second)
	if _, err := limited.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40)); err != nil {
		t.Fatalf("request after cooldown: %v", err)
	}
	if requests["limited"] != 2 {
		t.Fatalf("limited requests = %d", requests["limited"])
	}
}

func TestUnknownInstallationPrimaryRateLimitDoesNotSetGlobalCooldown(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		if request.Method == http.MethodDelete && request.URL.Path == "/installation/token" {
			writer.Header().Set("X-RateLimit-Remaining", "0")
			writer.Header().Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(30*time.Second).Unix(), 10))
			writer.WriteHeader(http.StatusForbidden)
			fmt.Fprint(writer, `{"message":"API rate limit exceeded"}`)
			return
		}
		fmt.Fprint(writer, `[]`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	if err := client.RevokeInstallationToken(context.Background(), "limited"); err == nil {
		t.Fatal("token revocation succeeded during primary rate limit")
	}
	other := &InstallationClient{client: client, token: "other", installationID: 2}
	if _, err := other.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40)); err != nil {
		t.Fatalf("other installation was rate limited: %v", err)
	}
	if requests != 2 {
		t.Fatalf("GitHub requests = %d, want 2", requests)
	}
}

func TestSecondaryRateLimitCooldownAppliesGlobally(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		requests++
		writer.Header().Set("Retry-After", "30")
		writer.WriteHeader(http.StatusTooManyRequests)
		fmt.Fprint(writer, `{"message":"secondary rate limit exceeded"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	limited := &InstallationClient{client: client, token: "limited", installationID: 1}
	other := &InstallationClient{client: client, token: "other", installationID: 2}
	_, firstError := limited.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40))
	if delay, found := RetryDelay(firstError, now); !found || delay != 30*time.Second {
		t.Fatalf("first retry delay = %v, %v; error = %v", delay, found, firstError)
	}
	_, cooldownError := other.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40))
	if delay, found := RetryDelay(cooldownError, now); !found || delay != 30*time.Second {
		t.Fatalf("global retry delay = %v, %v; error = %v", delay, found, cooldownError)
	}
	if requests != 1 {
		t.Fatalf("GitHub requests = %d", requests)
	}
}

func TestRetryDelayRecognizesRateLimitResponses(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	remaining := 0
	for _, test := range []struct {
		name  string
		err   error
		want  time.Duration
		found bool
	}{
		{name: "retry after", err: &APIError{StatusCode: http.StatusForbidden, RetryAfter: 30 * time.Second}, want: 30 * time.Second, found: true},
		{name: "primary reset", err: &APIError{StatusCode: http.StatusForbidden, RateLimitRemaining: &remaining, RateLimitReset: now.Add(10 * time.Minute)}, want: 10 * time.Minute, found: true},
		{name: "secondary message", err: &APIError{StatusCode: http.StatusForbidden, Message: "secondary rate limit exceeded"}, want: time.Minute, found: true},
		{name: "ordinary forbidden", err: &APIError{StatusCode: http.StatusForbidden, Message: "Resource not accessible by integration"}},
		{name: "not found at zero remaining", err: &APIError{StatusCode: http.StatusNotFound, RateLimitRemaining: &remaining, RateLimitReset: now.Add(10 * time.Minute)}},
		{name: "joined rate limits", err: errors.Join(&APIError{StatusCode: http.StatusTooManyRequests, RetryAfter: 10 * time.Second}, &RateLimitError{RetryAt: now.Add(30 * time.Second)}), want: 30 * time.Second, found: true},
		{name: "joined rate limit and ordinary error", err: errors.Join(&APIError{StatusCode: http.StatusTooManyRequests, RetryAfter: 30 * time.Second}, errors.New("reconcile workflow"))},
	} {
		t.Run(test.name, func(t *testing.T) {
			got, found := RetryDelay(test.err, now)
			if got != test.want || found != test.found {
				t.Fatalf("RetryDelay() = %v, %v; want %v, %v", got, found, test.want, test.found)
			}
		})
	}
}

func TestListRepositoriesStopsAtLimit(t *testing.T) {
	requests := 0
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		requests++
		page := request.URL.Query().Get("page")
		pageSize := request.URL.Query().Get("per_page")
		var repositories []Repository
		switch page {
		case "1":
			if pageSize != "100" {
				t.Errorf("first page size = %q", pageSize)
			}
			for index := range 100 {
				repositories = append(repositories, Repository{ID: int64(index + 1)})
			}
		case "2":
			if pageSize != "100" {
				t.Errorf("second page size = %q", pageSize)
			}
			for index := range 100 {
				repositories = append(repositories, Repository{ID: int64(index + 101)})
			}
		default:
			t.Fatalf("unexpected repository page %q", page)
		}
		_ = json.NewEncoder(writer).Encode(map[string]any{"total_count": 10_000, "repositories": repositories})
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	repositories, err := installation.ListRepositories(context.Background(), 101)
	if err != nil {
		t.Fatal(err)
	}
	if len(repositories) != 101 || repositories[100].ID != 101 || requests != 2 {
		t.Fatalf("repositories = %#v, requests = %d", repositories, requests)
	}
}

func TestCommitStatusAndRepositoryAccess(t *testing.T) {
	revision := strings.Repeat("a", 40)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		switch {
		case request.Method == http.MethodGet && request.URL.Path == "/app":
			fmt.Fprint(writer, `{"id":1,"slug":"open-actions"}`)
		case request.Method == http.MethodGet && request.URL.Path == "/repos/acme/example/commits/"+revision+"/statuses":
			if request.URL.Query().Get("page") != "1" || request.URL.Query().Get("per_page") != "100" {
				http.Error(writer, "unexpected status query", http.StatusBadRequest)
				return
			}
			fmt.Fprint(writer, `[{"id":11,"state":"pending","context":"Open Actions / ci.yaml","creator":{"login":"open-actions[bot]"}}]`)
		case request.Method == http.MethodPost && request.URL.Path == "/repos/acme/example/statuses/"+revision:
			requestBody := CreateCommitStatusRequest{}
			if err := json.NewDecoder(request.Body).Decode(&requestBody); err != nil || requestBody.State != "success" || requestBody.TargetURL != "https://actions.example/runs/default/ci" || requestBody.Description != "The workflow succeeded" || requestBody.Context != "Open Actions / ci.yaml" {
				http.Error(writer, "unexpected status request", http.StatusBadRequest)
				return
			}
			fmt.Fprint(writer, `{"id":12,"state":"success","target_url":"https://actions.example/runs/default/ci","description":"The workflow succeeded","context":"Open Actions / ci.yaml"}`)
		default:
			http.NotFound(writer, request)
		}
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	botLogin, err := client.AppBotLogin(context.Background(), 1, testPrivateKey(t))
	if err != nil || botLogin != "open-actions[bot]" {
		t.Fatalf("AppBotLogin() = %q, %v", botLogin, err)
	}
	statuses, err := installation.ListLatestCommitStatuses(context.Background(), "acme", "example", revision, []string{"Open Actions / ci.yaml"})
	if err != nil || len(statuses) != 1 || statuses[0].ID != 11 || statuses[0].State != "pending" || statuses[0].Creator.Login != "open-actions[bot]" {
		t.Fatalf("ListLatestCommitStatuses() = %#v, %v", statuses, err)
	}
	created, err := installation.CreateCommitStatus(context.Background(), "acme", "example", revision, CreateCommitStatusRequest{
		State: "success", TargetURL: "https://actions.example/runs/default/ci", Description: "The workflow succeeded", Context: "Open Actions / ci.yaml",
	})
	if err != nil || created.ID != 12 || created.State != "success" {
		t.Fatalf("CreateCommitStatus() = %#v, %v", created, err)
	}
}

func TestGetFileErrorIncludesRepositoryIdentity(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	revision := strings.Repeat("a", 40)
	_, err = installation.GetFile(context.Background(), "acme", "example", ".open-actions/workflows/ci.yaml", revision)
	if err == nil || !strings.Contains(err.Error(), "acme/example") || !strings.Contains(err.Error(), ".open-actions/workflows/ci.yaml") || !strings.Contains(err.Error(), revision) {
		t.Fatalf("GetFile() error = %v", err)
	}
}

func TestListDirectoryErrorIncludesRepositoryIdentity(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	revision := strings.Repeat("a", 40)
	_, err = installation.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", revision)
	if err == nil || !strings.Contains(err.Error(), "acme/example") || !strings.Contains(err.Error(), ".open-actions/workflows") || !strings.Contains(err.Error(), revision) {
		t.Fatalf("ListDirectory() error = %v", err)
	}
}

func TestResolveRevisionErrorIncludesRepositoryIdentity(t *testing.T) {
	server := httptest.NewServer(http.NotFoundHandler())
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	_, err = installation.ResolveRevision(context.Background(), "acme", "example", "main")
	if err == nil || !strings.Contains(err.Error(), "acme/example") || !strings.Contains(err.Error(), "main") {
		t.Fatalf("ResolveRevision() error = %v", err)
	}
}

func TestResolveMergeBase(t *testing.T) {
	baseSHA := strings.Repeat("a", 40)
	headSHA := strings.Repeat("b", 40)
	mergeBaseSHA := strings.Repeat("c", 40)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, request *http.Request) {
		if request.URL.Path != "/repos/acme/example/compare/"+baseSHA+"..."+headSHA || request.URL.Query().Get("per_page") != "1" {
			http.NotFound(writer, request)
			return
		}
		fmt.Fprintf(writer, `{"merge_base_commit":{"sha":%q}}`, mergeBaseSHA)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token"}
	got, err := installation.ResolveMergeBase(context.Background(), "project", 1, "acme", "example", baseSHA, headSHA)
	if err != nil {
		t.Fatal(err)
	}
	if got != mergeBaseSHA {
		t.Fatalf("merge base = %q, want %q", got, mergeBaseSHA)
	}
}

func TestAPIErrorPreservesStatusAndMessage(t *testing.T) {
	now := time.Date(2026, time.August, 23, 12, 0, 0, 0, time.UTC)
	server := httptest.NewServer(http.HandlerFunc(func(writer http.ResponseWriter, _ *http.Request) {
		writer.Header().Set("X-RateLimit-Remaining", "0")
		writer.Header().Set("X-RateLimit-Reset", strconv.FormatInt(now.Add(10*time.Minute).Unix(), 10))
		writer.WriteHeader(http.StatusNotFound)
		fmt.Fprint(writer, `{"message":"Not Found"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	client.now = func() time.Time { return now }
	installation := &InstallationClient{client: client, token: "token"}
	_, err = installation.ListDirectory(context.Background(), "acme", "example", ".open-actions/workflows", strings.Repeat("a", 40))
	apiError := &APIError{}
	if !errors.As(err, &apiError) {
		t.Fatalf("error type = %T, want *APIError", err)
	}
	if apiError.StatusCode != http.StatusNotFound || apiError.Message != "Not Found" || apiError.RateLimitRemaining == nil || *apiError.RateLimitRemaining != 0 || !apiError.RateLimitReset.Equal(now.Add(10*time.Minute)) {
		t.Errorf("API error = %#v", apiError)
	}
}

func TestNormalizeEndpointURLs(t *testing.T) {
	for _, tt := range []struct {
		name      string
		normalize func(string) (string, error)
		value     string
		want      string
	}{
		{name: "GitHub API root", normalize: NormalizeAPIURL, value: "https://api.github.com", want: "https://api.github.com/"},
		{name: "GitHub Enterprise API path", normalize: NormalizeAPIURL, value: "https://github.example/api/v3", want: "https://github.example/api/v3/"},
		{name: "GitHub server root", normalize: NormalizeServerURL, value: "https://github.com/", want: "https://github.com"},
		{name: "GitHub server path", normalize: NormalizeServerURL, value: "https://github.example/git/", want: "https://github.example/git"},
		{name: "action clone path", normalize: NormalizeActionCloneBaseURL, value: "https://github.example/git/", want: "https://github.example/git"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, err := tt.normalize(tt.value)
			if err != nil {
				t.Fatal(err)
			}
			if got != tt.want {
				t.Errorf("normalized URL = %q, want %q", got, tt.want)
			}
		})
	}

	for _, value := range []string{
		"ssh://github.example",
		"https:///api/v3",
		"https://user:password@github.example",
		"https://github.example/api/v3?token=secret",
		"https://github.example/api/v3#fragment",
		"https://github.example/api/../v3",
		"https://github.example/api//v3",
		"https://github.example/api path",
		"https://github.example/api%2Fv3",
	} {
		t.Run(value, func(t *testing.T) {
			if _, err := NormalizeAPIURL(value); err == nil {
				t.Fatal("NormalizeAPIURL() accepted an invalid URL")
			}
			if _, err := NormalizeServerURL(value); err == nil {
				t.Fatal("NormalizeServerURL() accepted an invalid URL")
			}
			if _, err := NormalizeActionCloneBaseURL(value); err == nil {
				t.Fatal("NormalizeActionCloneBaseURL() accepted an invalid URL")
			}
		})
	}
	if _, err := NormalizeServerURL("git://github.example:9418"); err == nil {
		t.Fatal("NormalizeServerURL() accepted the git protocol")
	}
	if _, err := NormalizeActionCloneBaseURL("git://github.example:9418"); err == nil {
		t.Fatal("NormalizeActionCloneBaseURL() accepted the git protocol")
	}
}

func TestRefName(t *testing.T) {
	for _, tt := range []struct {
		ref  string
		want string
	}{
		{ref: "refs/heads/main", want: "main"},
		{ref: "refs/tags/v1.0.0", want: "v1.0.0"},
		{ref: "refs/pull/42/merge", want: "42/merge"},
		{ref: "refs/heads/gh-readonly-queue/main/pr-42", want: "gh-readonly-queue/main/pr-42"},
	} {
		if got := RefName(tt.ref); got != tt.want {
			t.Errorf("RefName(%q) = %q, want %q", tt.ref, got, tt.want)
		}
	}
}

func testPrivateKey(t *testing.T) []byte {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	return pem.EncodeToMemory(&pem.Block{Type: "RSA PRIVATE KEY", Bytes: x509.MarshalPKCS1PrivateKey(key)})
}

func TestGitHubAPIRequestMetrics(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodGet {
			fmt.Fprint(w, "[]")
			return
		}
		w.Header().Set("Retry-After", "60")
		http.Error(w, "slow down", http.StatusTooManyRequests)
	}))
	defer server.Close()
	var requests []string
	client, err := NewClientWithMetrics(server.URL, server.Client(), func(operation, method string, statusCode int) {
		requests = append(requests, fmt.Sprintf("%s %s %d", operation, method, statusCode))
	})
	if err != nil {
		t.Fatal(err)
	}
	installation := &InstallationClient{client: client, token: "token", installationID: 1}
	ctx := t.Context()
	revision := strings.Repeat("a", 40)
	if _, err := installation.ListLatestCommitStatuses(ctx, "acme", "example", revision, []string{"CI"}); err != nil {
		t.Fatal(err)
	}
	for range 2 {
		if _, err := installation.CreateCommitStatus(ctx, "acme", "example", revision, CreateCommitStatusRequest{State: "success"}); err == nil {
			t.Fatal("expected rate limit")
		}
	}
	client.now = func() time.Time { return time.Now().Add(2 * time.Minute) }
	server.Close()
	if err := installation.Revoke(ctx); err == nil {
		t.Fatal("expected transport error")
	}
	want := "list_commit_statuses GET 200, create_commit_status POST 429, revoke_installation_token DELETE 0"
	if got := strings.Join(requests, ", "); got != want {
		t.Fatalf("recorded requests = %q, want %q", got, want)
	}
}

func TestMergeBaseCacheScopeAndRetries(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if calls.Add(1) == 1 {
			fmt.Fprint(w, `{"merge_base_commit":{"sha":"invalid"}}`)
			return
		}
		fmt.Fprintf(w, `{"merge_base_commit":{"sha":%q}}`, strings.Repeat("c", 40))
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	base, head := strings.Repeat("a", 40), strings.Repeat("b", 40)
	resolve := func(project string, installationID, repoID int64, baseSHA, headSHA string) error {
		installation := &InstallationClient{client: client, installationID: installationID, token: "token"}
		_, err := installation.ResolveMergeBase(t.Context(), project, repoID, "acme", "example", baseSHA, headSHA)
		return err
	}
	if err := resolve("one", 1, 1, base, head); err == nil {
		t.Fatal("invalid merge base was accepted")
	}
	for _, err := range []error{
		resolve("one", 1, 1, base, head),
		resolve("one", 1, 1, base, head),
		resolve("two", 1, 1, base, head),
		resolve("one", 2, 1, base, head),
		resolve("one", 1, 2, base, head),
		resolve("one", 1, 1, head, base),
	} {
		if err != nil {
			t.Fatal(err)
		}
	}
	if calls.Load() != 6 {
		t.Fatalf("compare requests = %d, want 6", calls.Load())
	}
}

func TestConcurrentMergeBaseLookups(t *testing.T) {
	var c lookupCache[mergeBaseKey]
	key := mergeBaseKey{repositoryKey: repositoryKey{projectUID: "project", repositoryID: 1}, baseSHA: strings.Repeat("a", 40), headSHA: strings.Repeat("b", 40)}
	started, release := make(chan struct{}), make(chan struct{})
	var calls atomic.Int32
	fetch := func() (string, error) {
		if calls.Add(1) == 1 {
			close(started)
			<-release
		}
		return strings.Repeat("c", 40), nil
	}
	done := make(chan error, 1)
	go func() {
		_, err := c.load(t.Context(), key, time.Hour, nil, fetch)
		done <- err
	}()
	<-started
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	_, err := c.load(ctx, key, time.Hour, nil, fetch)
	close(release)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("cancelled waiter: %v", err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	got, err := c.load(t.Context(), key, time.Hour, nil, fetch)
	if err != nil || got != strings.Repeat("c", 40) || calls.Load() != 1 {
		t.Fatalf("merge base = %q, error = %v, calls = %d", got, err, calls.Load())
	}
}

func TestJobDefaultBranchValidatesGrantsAndLimitsReuse(t *testing.T) {
	var calls atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		calls.Add(1)
		if r.URL.Path != "/repos/acme/example" {
			t.Errorf("unexpected request %s", r.URL)
		}
		fmt.Fprint(w, `{"id":1,"default_branch":"main"}`)
	}))
	defer server.Close()
	client, err := NewClient(server.URL, server.Client())
	if err != nil {
		t.Fatal(err)
	}
	check := func(project, readable string, grant *Repository, want string, wantCalls int32) {
		t.Helper()
		job := &InstallationClient{client: client, installationID: 2, token: "job", selectedRepository: grant}
		branch, err := job.JobDefaultBranch(t.Context(), project, 1, "acme", "example", readable)
		if branch != want || (err != nil) != (want == "") || calls.Load() != wantCalls {
			t.Fatalf("grant %#v, readable %q: branch = %q, err = %v, lookups = %d, want %q and %d lookups", grant, readable, branch, err, calls.Load(), want, wantCalls)
		}
	}
	partial := &Repository{ID: 1}
	check("one", "main", partial, "main", 1)
	check("one", "main", partial, "main", 1)
	check("one", "main", &Repository{ID: 2}, "", 1)
	check("one", "main", &Repository{ID: 1, DefaultBranch: "stable"}, "stable", 1)
	check("one", "other", partial, "main", 2)
	check("one", "", partial, "main", 3)
	check("one", "main", nil, "main", 4)
	check("two", "main", partial, "main", 5)
	client.InvalidateDefaultBranches("one")
	check("two", "main", partial, "main", 5)
	check("one", "main", partial, "main", 6)
}
