package artifact

import (
	"bytes"
	"context"
	"crypto/md5"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/kelos-dev/open-actions/internal/cache"
	"github.com/kelos-dev/open-actions/internal/joblog"
	"github.com/kelos-dev/open-actions/internal/objectstore"
	"github.com/minio/minio-go/v7"
)

// The fixture implements the S3 operations the SDK sends, including ETag
// preconditions, byte ranges, and listing objects by prefix.
func objectEndpoint(t *testing.T) string {
	t.Helper()
	var mu sync.Mutex
	objects := map[string][]byte{}
	type item struct {
		Key, ETag, LastModified string
		Size                    int
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		tag := func(data []byte) string { return fmt.Sprintf("\"%x\"", md5.Sum(data)) }
		fail := func(status int, code string) {
			w.Header().Set("Content-Type", "application/xml")
			w.WriteHeader(status)
			fmt.Fprintf(w, "<Error><Code>%s</Code></Error>", code)
		}
		var value []byte
		if r.Method == http.MethodPut {
			var body io.Reader = r.Body
			if strings.HasPrefix(r.Header.Get("X-Amz-Content-Sha256"), "STREAMING-") {
				body = httputil.NewChunkedReader(r.Body)
			}
			var err error
			value, err = io.ReadAll(body)
			if err != nil {
				fail(400, "InvalidRequest")
				return
			}
		}
		mu.Lock()
		defer mu.Unlock()
		key := strings.TrimPrefix(r.URL.Path, "/ci-data/")
		data, exists := objects[key]
		switch r.Method {
		case http.MethodPut:
			if (r.Header.Get("If-None-Match") == "*" && exists) || (r.Header.Get("If-Match") != "" && (!exists || tag(data) != r.Header.Get("If-Match"))) {
				fail(412, "PreconditionFailed")
				return
			}
			objects[key] = value
			w.Header().Set("ETag", tag(value))
		case http.MethodGet, http.MethodHead:
			if r.URL.Query().Get("list-type") == "2" {
				result := struct {
					XMLName  xml.Name                  `xml:"ListBucketResult"`
					Contents []item                    `xml:"Contents"`
					Prefixes []struct{ Prefix string } `xml:"CommonPrefixes"`
				}{}
				seen := map[string]bool{}
				for k, v := range objects {
					prefix := r.URL.Query().Get("prefix")
					if strings.HasPrefix(k, prefix) {
						if r.URL.Query().Get("delimiter") == "/" {
							if name, _, ok := strings.Cut(strings.TrimPrefix(k, prefix), "/"); ok {
								group := prefix + name + "/"
								if !seen[group] {
									result.Prefixes = append(result.Prefixes, struct{ Prefix string }{group})
									seen[group] = true
								}
								continue
							}
						}
						result.Contents = append(result.Contents, item{Key: k, ETag: tag(v), LastModified: "2025-01-01T00:00:00.000Z", Size: len(v)})
					}
				}
				w.Header().Set("Content-Type", "application/xml")
				_ = xml.NewEncoder(w).Encode(result)
				return
			}
			if !exists {
				fail(404, "NoSuchKey")
				return
			}
			w.Header().Set("ETag", tag(data))
			http.ServeContent(w, r, key, time.Unix(1735689600, 0), bytes.NewReader(data))
		case http.MethodDelete:
			if match := r.Header.Get("If-Match"); match != "" && match != tag(data) {
				fail(412, "PreconditionFailed")
				return
			}
			delete(objects, key)
			w.WriteHeader(http.StatusNoContent)
		default:
			t.Errorf("unexpected S3 method %s", r.Method)
			fail(405, "MethodNotAllowed")
		}
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func replicaStorage(t *testing.T, endpoint string) *ObjectStorage {
	t.Helper()
	b, err := objectstore.NewBucket(t.Context(), endpoint, "us-east-1", "ci-data", "installation", "access", "test-secret")
	if err != nil {
		t.Fatal(err)
	}
	return &ObjectStorage{Bucket: b, Scratch: t.TempDir(), Limits: DefaultLimits(), CacheEnabled: true, CacheLimits: cache.DefaultLimits(), LogRetention: time.Hour, MaxLogBytes: 1024, MaxLogChunks: 5}
}

func TestS3ArtifactConcurrentReplicas(t *testing.T) {
	endpoint := objectEndpoint(t)
	ctx := t.Context()
	a := objectArtifacts{ctx, replicaStorage(t, endpoint)}
	b := objectArtifacts{ctx, replicaStorage(t, endpoint)}
	scope := testClaims("job").Scope
	const count = 8
	type outcome struct {
		artifact Artifact
		err      error
	}
	results := make(chan outcome, count)
	for i := range count {
		go func() {
			store := []*objectArtifacts{&a, &b}[i%2]
			r, err := store.Create(scope, "job", "output", "text/plain", 4, nil)
			results <- outcome{r, err}
		}()
	}
	var winner Artifact
	won := 0
	for range count {
		r := <-results
		if r.err == nil {
			winner = r.artifact
			won++
		} else if !errors.Is(r.err, ErrArtifactExists) {
			t.Fatal(r.err)
		}
	}
	if won != 1 {
		t.Fatalf("concurrent creates succeeded %d times", won)
	}
	parts := []string{"0", "1", "2", "3"}
	errs := make(chan error, len(parts))
	for i, k := range parts {
		go func() {
			s := []*objectArtifacts{&a, &b}[i%2]
			errs <- s.StageBlock(scope, "job", winner.ID, k, 1, strings.NewReader(k))
		}()
	}
	for range parts {
		if err := <-errs; err != nil {
			t.Fatal(err)
		}
	}
	joined, err := b.Commit(scope, "job", winner.ID, parts)
	if err != nil {
		t.Fatal(err)
	}
	finalized, err := a.Finalize(scope, "job", "output", 4, joined.Digest)
	if err != nil {
		t.Fatal(err)
	}
	if err := b.Cleanup(); err != nil {
		t.Fatal(err)
	}
	f, err := b.OpenBlob(finalized)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err = f.Seek(1, io.SeekStart); err != nil {
		t.Fatal(err)
	}
	data, err := io.ReadAll(f)
	if err != nil || string(data) != "123" {
		t.Fatalf("read range: %q, %v", data, err)
	}
	if _, err = a.Delete(scope, "job", "output"); err != nil {
		t.Fatal(err)
	}
	if _, err = b.Get(scope, winner.ID); !errors.Is(err, ErrArtifactNotFound) {
		t.Fatalf("deleted artifact: %v", err)
	}
	if err := a.Cleanup(); err != nil {
		t.Fatal(err)
	}
}

func TestS3CacheRangesAndEviction(t *testing.T) {
	endpoint := objectEndpoint(t)
	ctx := t.Context()
	limits := cache.DefaultLimits()
	limits.MaxEntryBytes = 4
	limits.MaxRepositoryBytes = 4
	limits.MaxTotalBytes = 4
	stores := []*cache.ObjectStore{}
	for range 2 {
		stores = append(stores, cache.NewObjectStore(ctx, replicaStorage(t, endpoint).Bucket, limits))
	}
	tenant := cache.Tenant{ProjectUID: "p", RepositoryID: 1}
	ref := "refs/heads/main"
	for i := range 2 {
		key := "cache-" + strconv.Itoa(i)
		entry, err := stores[0].Create(tenant, ref, "job", key, "v")
		if err != nil {
			t.Fatal(err)
		}
		if err = stores[1].StageRange(tenant, entry.ID, 2, 2, strings.NewReader("cd")); err != nil {
			t.Fatal(err)
		}
		if err = stores[0].CommitRanges(tenant, entry.ID, 4); !errors.Is(err, cache.ErrInvalid) {
			t.Fatalf("incomplete ranges: %v", err)
		}
		if err = stores[0].StageRange(tenant, entry.ID, 0, 2, strings.NewReader("ab")); err != nil {
			t.Fatal(err)
		}
		if err = stores[1].CommitRanges(tenant, entry.ID, 4); err != nil {
			t.Fatal(err)
		}
		if _, err = stores[0].Finalize(tenant, ref, "job", key, "v", 4); err != nil {
			t.Fatal(err)
		}
		match, err := stores[1].Lookup(tenant, []string{ref}, key, "v", nil)
		if err != nil || match.ID != entry.ID {
			t.Fatalf("lookup: %#v, %v", match, err)
		}
		f, _, err := stores[0].Open(tenant, entry.ID)
		if err != nil {
			t.Fatal(err)
		}
		data, err := io.ReadAll(f)
		f.Close()
		if err != nil || string(data) != "abcd" {
			t.Fatalf("cache data: %q, %v", data, err)
		}
	}
	if _, err := stores[1].Lookup(tenant, []string{ref}, "cache-0", "v", nil); !errors.Is(err, cache.ErrNotFound) {
		t.Fatalf("evicted cache: %v", err)
	}
}

func TestS3LogOrderingReplayAndRetention(t *testing.T) {
	endpoint := objectEndpoint(t)
	ctx := t.Context()
	a := objectLogs{ctx, replicaStorage(t, endpoint)}
	b := objectLogs{ctx, replicaStorage(t, endpoint)}
	first := joblog.Chunk{Data: []byte("first")}
	if err := a.Append("job", first); err != nil {
		t.Fatal(err)
	}
	if err := b.Append("job", first); err != nil {
		t.Fatal(err)
	}
	if err := b.Append("job", joblog.Chunk{Data: []byte("conflict")}); !errors.Is(err, joblog.ErrConflict) {
		t.Fatalf("conflicting retry: %v", err)
	}
	if err := a.Append("job", joblog.Chunk{Sequence: 2, Complete: true}); !errors.Is(err, joblog.ErrConflict) {
		t.Fatalf("gap: %v", err)
	}
	if err := b.Append("job", joblog.Chunk{Sequence: 1, Complete: true}); err != nil {
		t.Fatal(err)
	}
	if err := b.Cleanup(); err != nil {
		t.Fatal(err)
	}
	chunk, err := a.Read("job", 0)
	if err != nil || !slices.Equal(chunk.Data, first.Data) {
		t.Fatalf("chunk = %#v, %v", chunk, err)
	}
	var generation string
	err = a.index("job").Edit(ctx, func(d *logCatalog) (bool, error) {
		head := d.Records["head"]
		generation = head.Generation
		head.Expires = time.Unix(1, 0)
		d.Records["head"] = head
		return true, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err = b.Read("job", 0); !errors.Is(err, joblog.ErrNotFound) {
		t.Fatalf("expired read: %v", err)
	}
	if err := a.Cleanup(); err != nil {
		t.Fatal(err)
	}
	if _, err := a.index("job").ReadChunk(ctx, generation+"/0"); minio.ToErrorResponse(err).Code != "NoSuchKey" {
		t.Fatalf("read collected chunk: %v", err)
	}
	if err := b.Append("job", joblog.Chunk{Data: []byte("fresh")}); err != nil {
		t.Fatal(err)
	}
}

func TestS3ArtifactReplicasShareRunQuota(t *testing.T) {
	endpoint := objectEndpoint(t)
	scope := testClaims("job").Scope
	errs := make(chan error, 2)
	for _, name := range []string{"first", "second"} {
		config := replicaStorage(t, endpoint)
		config.Limits.MaxFileBytes, config.Limits.MaxArtifactBytes, config.Limits.MaxRunBytes = 3, 3, 3
		store := objectArtifacts{t.Context(), config}
		record, err := store.Create(scope, "job", name, "text/plain", 4, nil)
		if err != nil {
			t.Fatal(err)
		}
		go func() { errs <- store.StageBlock(scope, "job", record.ID, "part", 3, strings.NewReader("abc")) }()
	}
	a, b := <-errs, <-errs
	if !(a == nil && errors.Is(b, ErrLimitExceeded) || b == nil && errors.Is(a, ErrLimitExceeded)) {
		t.Fatalf("concurrent uploads under a shared 3-byte quota returned %v and %v", a, b)
	}
}

func TestS3RequiresConditionalCreates(t *testing.T) {
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("ETag", `"ignored-precondition"`)
	}))
	defer server.Close()
	_, err := objectstore.NewBucket(t.Context(), server.URL, "us-east-1", "ci-data", "test", "access", "test-secret")
	if err == nil || !strings.Contains(err.Error(), "reject duplicate conditional creates") {
		t.Fatalf("unconditional provider returned %v", err)
	}
}

func TestS3ServerConfiguration(t *testing.T) {
	readTokens, err := joblog.NewReadTokenCodec(bytes.Repeat([]byte("r"), 32))
	if err != nil {
		t.Fatal(err)
	}
	config := ServerConfig{Address: ":0", PublicURL: "http://artifacts.example", Tokens: testTokenCodec(t), Logger: slog.Default(), LogReads: readTokens, ObjectStorage: &ObjectStorage{}}
	if _, err := NewServer(config); err == nil || !strings.Contains(err.Error(), "S3 storage configuration is incomplete") {
		t.Fatalf("incomplete S3 configuration: %v", err)
	}
	config.Store = &Store{}
	if _, err := NewServer(config); err == nil || !strings.Contains(err.Error(), "select one artifact storage backend") {
		t.Fatalf("ambiguous backend: %v", err)
	}
}

func s3ProtocolServer(t *testing.T) (*httptest.Server, *TokenCodec, *joblog.ReadTokenCodec) {
	t.Helper()
	server := httptest.NewUnstartedServer(nil)
	t.Cleanup(server.Close)
	readTokens, err := joblog.NewReadTokenCodec(bytes.Repeat([]byte("r"), 32))
	if err != nil {
		t.Fatal(err)
	}
	config := ServerConfig{
		Address: ":0", PublicURL: "http://" + server.Listener.Addr().String(), Tokens: testTokenCodec(t),
		Logger: slog.Default(), LogReads: readTokens, ObjectStorage: replicaStorage(t, objectEndpoint(t)),
	}
	service, err := NewServer(config)
	if err != nil {
		t.Fatal(err)
	}
	server.Config.Handler = service.Handler()
	server.Start()
	return server, config.Tokens, readTokens
}

func TestS3ServerProtocols(t *testing.T) {
	server, tokens, readTokens := s3ProtocolServer(t)
	t.Run("artifacts", func(t *testing.T) { checkArtifactProtocol(t, server.URL, tokens, time.Now()) })
	t.Run("logs", func(t *testing.T) { checkLogProtocol(t, server, tokens, readTokens) })
}

func TestS3CacheRetryAfterCanceledUpload(t *testing.T) {
	config := replicaStorage(t, objectEndpoint(t))
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	writer := cache.NewObjectStore(ctx, config.Bucket, config.CacheLimits)
	survivor := cache.NewObjectStore(t.Context(), config.Bucket, config.CacheLimits)
	tenant := cache.Tenant{ProjectUID: "p", RepositoryID: 1}
	const ref = "refs/heads/main"
	entry, err := writer.Create(tenant, ref, "job", "key", "v")
	if err != nil {
		t.Fatal(err)
	}

	r, w := io.Pipe()
	defer w.Close()
	done := make(chan error, 1)
	go func() {
		defer r.Close()
		done <- writer.StageRange(tenant, entry.ID, 0, 4, r)
	}()
	if _, err := w.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	cancel()
	w.CloseWithError(context.Canceled)
	if err := <-done; err == nil {
		t.Fatal("canceled upload succeeded")
	}
	if err := survivor.StageRange(tenant, entry.ID, 0, 4, strings.NewReader("abcd")); err != nil {
		t.Fatal(err)
	}
	if err := survivor.CommitRanges(tenant, entry.ID, 4); err != nil {
		t.Fatalf("commit after retry: %v", err)
	}
}

func TestS3LargeBlockUsesSinglePut(t *testing.T) {
	// The fixture only accepts single PUT uploads. This exceeds the SDK's
	// default multipart threshold for streaming request bodies.
	const size = 17 << 20
	config := replicaStorage(t, objectEndpoint(t))
	store := objectArtifacts{t.Context(), config}
	scope := testClaims("job").Scope
	entry, err := store.Create(scope, "job", "bundle", "application/octet-stream", 4, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := store.StageBlock(scope, "job", entry.ID, "part", size, bytes.NewReader(make([]byte, size))); err != nil {
		t.Fatal(err)
	}
}

func TestS3CacheReplicaTakesOverInterruptedBlock(t *testing.T) {
	endpoint := objectEndpoint(t)
	limits := cache.DefaultLimits()
	limits.MaxEntryBytes, limits.MaxRepositoryBytes, limits.MaxTotalBytes = 4, 4, 4
	ctx := t.Context()
	first := cache.NewObjectStore(ctx, replicaStorage(t, endpoint).Bucket, limits)
	second := cache.NewObjectStore(ctx, replicaStorage(t, endpoint).Bucket, limits)
	tenant := cache.Tenant{ProjectUID: "project", RepositoryID: 1}
	const ref = "refs/heads/main"
	entry, err := first.Create(tenant, ref, "job", "key", "v")
	if err != nil {
		t.Fatal(err)
	}

	r, w := io.Pipe()
	defer w.Close()
	done := make(chan error, 1)
	go func() {
		defer r.Close()
		done <- first.StageRange(tenant, entry.ID, 0, 4, r)
	}()
	if _, err := w.Write([]byte("a")); err != nil {
		t.Fatal(err)
	}
	if err := second.StageRange(tenant, entry.ID, 0, 4, strings.NewReader("live")); err != nil {
		t.Fatal(err)
	}
	if err := second.CommitRanges(tenant, entry.ID, 4); err != nil {
		t.Fatal(err)
	}
	if _, err := second.Finalize(tenant, ref, "job", "key", "v", 4); err != nil {
		t.Fatal(err)
	}
	if _, err := w.Write([]byte("bcd")); err != nil {
		t.Fatal(err)
	}
	w.Close()
	if err := <-done; err == nil {
		t.Fatal("superseded writer published its block")
	}
	if err := first.Cleanup(); err != nil {
		t.Fatal(err)
	}
	file, _, err := first.Open(tenant, entry.ID)
	if err != nil {
		t.Fatal(err)
	}
	defer file.Close()
	data, err := io.ReadAll(file)
	if err != nil || string(data) != "live" {
		t.Fatalf("read = %q, %v", data, err)
	}
}
