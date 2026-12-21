package github

import (
	"context"
	"sync"
	"time"

	"k8s.io/apimachinery/pkg/util/cache"
)

type repositoryKey struct {
	projectUID     string
	installationID int64
	repositoryID   int64
}

type mergeBaseKey struct {
	repositoryKey
	baseSHA, headSHA string
}

type lookupCache[K comparable] struct {
	mutex   sync.Mutex
	entries *cache.LRUExpireCache
	pending map[K]*lookupRequest
}

type lookupRequest struct {
	done  chan struct{}
	value string
	err   error
}

func (c *lookupCache[K]) load(ctx context.Context, key K, ttl time.Duration, usable func(string) bool, fetch func() (string, error)) (string, error) {
	c.mutex.Lock()
	if c.entries == nil {
		c.entries = cache.NewLRUExpireCache(1024)
		c.pending = make(map[K]*lookupRequest)
	}
	if value, ok := c.entries.Get(key); ok && (usable == nil || usable(value.(string))) {
		c.mutex.Unlock()
		return value.(string), nil
	}
	if request := c.pending[key]; request != nil {
		c.mutex.Unlock()
		select {
		case <-ctx.Done():
			return "", ctx.Err()
		case <-request.done:
			return request.value, request.err
		}
	}
	request := &lookupRequest{done: make(chan struct{})}
	c.pending[key] = request
	c.mutex.Unlock()

	request.value, request.err = fetch()
	c.mutex.Lock()
	defer c.mutex.Unlock()
	if c.pending[key] == request {
		if request.err == nil {
			c.entries.Add(key, request.value, ttl)
		}
		delete(c.pending, key)
	}
	close(request.done)
	return request.value, request.err
}

// InvalidateDefaultBranches discards branch metadata for one Project, including
// lookups started before the repository change was delivered.
func (c *Client) InvalidateDefaultBranches(projectUID string) {
	branches := &c.defaultBranches
	branches.mutex.Lock()
	defer branches.mutex.Unlock()
	if branches.entries != nil {
		branches.entries.RemoveAll(func(key any) bool { return key.(repositoryKey).projectUID == projectUID })
	}
	for key := range branches.pending {
		if key.projectUID == projectUID {
			delete(branches.pending, key)
		}
	}
}
