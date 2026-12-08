package artifact

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/kelos-dev/open-actions/internal/cache"
	"github.com/kelos-dev/open-actions/internal/joblog"
	"github.com/kelos-dev/open-actions/internal/objectstore"
)

type artifactStorage interface {
	Create(scope Scope, jobBackendID, name, mimeType string, version int32, requestedExpiration *time.Time) (Artifact, error)
	StageBlock(scope Scope, jobBackendID string, artifactID int64, blockID string, contentLength int64, body io.Reader) error
	Commit(scope Scope, jobBackendID string, artifactID int64, blocks []string) (Artifact, error)
	Finalize(scope Scope, jobBackendID, name string, size int64, digest string) (Artifact, error)
	List(scope Scope, name string, id int64) ([]Artifact, error)
	Get(scope Scope, artifactID int64) (Artifact, error)
	Delete(scope Scope, jobBackendID, name string) (Artifact, error)
	OpenBlob(record Artifact) (io.ReadSeekCloser, error)
	Cleanup() error
}

type cacheStorage interface {
	MaxEntryBytes() int64
	Create(tenant cache.Tenant, ref, owner, key, version string) (cache.Entry, error)
	Get(tenant cache.Tenant, id int64) (cache.Entry, error)
	Stage(tenant cache.Tenant, id int64, block string, size int64, body io.Reader) error
	Commit(tenant cache.Tenant, id int64, blocks []string) error
	StageRange(tenant cache.Tenant, id, offset, size int64, body io.Reader) error
	CommitRanges(tenant cache.Tenant, id, size int64) error
	Finalize(tenant cache.Tenant, ref, owner, key, version string, size int64) (cache.Entry, error)
	Lookup(tenant cache.Tenant, refs []string, key, version string, restore []string) (cache.Entry, error)
	List(tenant cache.Tenant, refs []string, prefix string) ([]cache.Entry, error)
	Open(tenant cache.Tenant, id int64) (io.ReadSeekCloser, cache.Entry, error)
	Cleanup() error
}

type logStorage interface {
	Append(job string, chunk joblog.Chunk) error
	Read(job string, sequence uint64) (joblog.Chunk, error)
	Cleanup() error
}

type ObjectStorage struct {
	Bucket                    *objectstore.Bucket
	Scratch                   string
	Limits                    Limits
	CacheEnabled              bool
	CacheLimits               cache.Limits
	LogRetention              time.Duration
	MaxLogBytes, MaxLogChunks int64
}

type storage struct {
	artifacts artifactStorage
	cache     cacheStorage
	logs      logStorage
}

func (s *Server) stores(ctx context.Context) storage {
	o := s.objects
	if o == nil {
		return s.local
	}
	st := storage{artifacts: &objectArtifacts{ctx: ctx, config: o}, logs: &objectLogs{ctx: ctx, config: o}}
	if o.CacheEnabled {
		st.cache = cache.NewObjectStore(ctx, o.Bucket, o.CacheLimits)
	}
	return st
}

func (st storage) cleanup() error {
	var errs []error
	if err := st.artifacts.Cleanup(); err != nil {
		errs = append(errs, fmt.Errorf("clean artifact storage: %w", err))
	}
	if st.cache != nil {
		if err := st.cache.Cleanup(); err != nil {
			errs = append(errs, fmt.Errorf("clean cache storage: %w", err))
		}
	}
	if st.logs != nil {
		if err := st.logs.Cleanup(); err != nil {
			errs = append(errs, fmt.Errorf("clean job log storage: %w", err))
		}
	}
	return errors.Join(errs...)
}
