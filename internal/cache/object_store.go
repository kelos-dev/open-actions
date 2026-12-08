package cache

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"io"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kelos-dev/open-actions/internal/objectstore"
)

type objectEntry struct {
	Entry
	Parts   map[string]objectstore.Blob `json:"parts,omitempty"`
	Content []objectstore.Blob          `json:"content,omitempty"`
}

type catalog = objectstore.Catalog[objectEntry]
type ObjectStore struct {
	ctx    context.Context
	index  objectstore.Index[objectEntry]
	limits Limits
}

func NewObjectStore(ctx context.Context, b *objectstore.Bucket, limits Limits) *ObjectStore {
	return &ObjectStore{ctx: ctx, index: objectstore.Index[objectEntry]{Bucket: b, Group: "cache/entries"}, limits: limits}
}

func (s *ObjectStore) MaxEntryBytes() int64 { return s.limits.MaxEntryBytes }
func (s *ObjectStore) prune(d *catalog) bool {
	changed := false
	for k, e := range d.Records {
		if (!e.Finalized && time.Since(e.CreatedAt) >= s.limits.UploadRetention) || (e.Finalized && time.Since(e.AccessedAt) >= s.limits.Retention) {
			delete(d.Records, k)
			changed = true
		}
	}
	return changed
}

func (s *ObjectStore) Create(t Tenant, ref, owner, key, version string) (result Entry, err error) {
	if t.ProjectUID == "" || t.RepositoryID < 1 || !strings.HasPrefix(ref, "refs/") || owner == "" {
		return result, ErrInvalid
	}
	if err := ValidateKey(key, version); err != nil {
		return result, err
	}
	err = s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		s.prune(d)
		for _, e := range d.Records {
			if e.Tenant == t && e.Ref == ref && e.Key == key && e.Version == version {
				return false, ErrExists
			}
		}
		var buf [8]byte
		if _, err := rand.Read(buf[:]); err != nil {
			return false, err
		}
		id := max(int64(binary.BigEndian.Uint64(buf[:])&((1<<53)-1)), 1)
		k := strconv.FormatInt(id, 10)
		if _, ok := d.Records[k]; ok {
			return false, ErrExists
		}
		now := time.Now().UTC()
		result = Entry{ID: id, Tenant: t, Ref: ref, Owner: owner, Key: key, Version: version, CreatedAt: now, AccessedAt: now}
		d.Records[k] = objectEntry{Entry: result}
		return true, nil
	})
	return result, err
}

func entryFor(d *catalog, t Tenant, id int64) (objectEntry, error) {
	e, ok := d.Records[strconv.FormatInt(id, 10)]
	if !ok || e.Tenant != t {
		return e, ErrNotFound
	}
	return e, nil
}

func (s *ObjectStore) Get(t Tenant, id int64) (result Entry, err error) {
	err = s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		changed := s.prune(d)
		e, err := entryFor(d, t, id)
		result = e.Entry
		return changed, err
	})
	return result, err
}

func records(d *catalog) map[int64]Entry {
	entries := make(map[int64]Entry, len(d.Records))
	for _, r := range d.Records {
		entries[r.ID] = r.Entry
	}
	return entries
}

func (s *ObjectStore) Stage(t Tenant, id int64, block string, size int64, body io.Reader) error {
	if len(block) > 1024 || size < 0 || size > s.limits.MaxEntryBytes {
		return ErrInvalid
	}
	existing, err := s.Get(t, id)
	if err != nil {
		return err
	}
	if existing.Uploaded {
		if !existing.Finalized && block == "" && size == existing.Size && existing.Digest != "" {
			h := sha256.New()
			n, err := io.Copy(h, io.LimitReader(body, size+1))
			if err != nil {
				return err
			}
			if n == size && existing.Digest == hex.EncodeToString(h.Sum(nil)) {
				return nil
			}
		}
		return ErrExists
	}
	k := strconv.FormatInt(id, 10)
	check := func(d *catalog) error {
		s.prune(d)
		e, err := entryFor(d, t, id)
		if err != nil {
			return err
		}
		if e.Uploaded {
			return ErrExists
		}
		if block == "" && len(e.Blocks) > 0 {
			return ErrInvalid
		}
		if _, ok := e.Blocks[block]; !ok && len(e.Blocks) >= 50000 {
			return ErrLimit
		}
		reserved := map[int64]int64{}
		for _, p := range d.Pending {
			if r, ok := d.Records[p.Owner]; ok {
				reserved[r.ID] += p.Size
			}
		}
		growth := size - e.Blocks[block]
		if growth > s.limits.MaxEntryBytes-stagedSize(e.Entry)-reserved[id] {
			return ErrLimit
		}
		victims, err := evictionVictims(records(d), reserved, s.limits, t, growth, id, func(i int64) bool { return reserved[i] > 0 })
		if err != nil {
			return err
		}
		for _, victim := range victims {
			delete(d.Records, strconv.FormatInt(victim, 10))
		}
		return nil
	}
	return s.index.Upload(s.ctx, k, block, size, body, check, func(d *catalog, b objectstore.Blob, digest string) error {
		if err := check(d); err != nil {
			return err
		}
		e := d.Records[k]
		if block == "" {
			e.Content = []objectstore.Blob{b}
			e.Uploaded = true
			e.Size = size
			e.Digest = digest
		} else {
			if e.Blocks == nil {
				e.Blocks = map[string]int64{}
				e.Parts = map[string]objectstore.Blob{}
			}
			e.Blocks[block] = size
			e.Parts[block] = b
		}
		d.Records[k] = e
		return nil
	})
}

func (s *ObjectStore) StageRange(t Tenant, id, offset, size int64, r io.Reader) error {
	if offset < 0 || size <= 0 || offset > s.limits.MaxEntryBytes-size {
		return ErrInvalid
	}
	return s.Stage(t, id, "range:"+strconv.FormatInt(offset, 10), size, r)
}

func (s *ObjectStore) Commit(t Tenant, id int64, blocks []string) error {
	return s.commit(t, id, blocks, nil)
}

func (s *ObjectStore) CommitRanges(t Tenant, id, size int64) error {
	return s.commit(t, id, nil, &size)
}

func (s *ObjectStore) commit(t Tenant, id int64, blocks []string, rangeSize *int64) error {
	return s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		s.prune(d)
		e, err := entryFor(d, t, id)
		if err != nil {
			return false, err
		}
		if rangeSize != nil && (*rangeSize < 0 || *rangeSize > s.limits.MaxEntryBytes || e.Uploaded && *rangeSize != e.Size) {
			return false, ErrInvalid
		}
		if e.Uploaded {
			return false, nil
		}
		k := strconv.FormatInt(id, 10)
		for _, p := range d.Pending {
			if p.Owner == k {
				return false, ErrInvalid
			}
		}
		if rangeSize != nil {
			blocks, err = orderedRanges(e.Blocks, *rangeSize)
			if err != nil {
				return false, err
			}
		} else if len(blocks) == 0 || len(blocks) > 50000 {
			return false, ErrInvalid
		}
		seen := map[string]bool{}
		for _, key := range blocks {
			b, ok := e.Parts[key]
			if !ok || seen[key] {
				return false, ErrInvalid
			}
			seen[key] = true
			if b.Size > s.limits.MaxEntryBytes-e.Size {
				return false, ErrLimit
			}
			e.Content = append(e.Content, b)
			e.Size += b.Size
		}
		e.Uploaded = true
		e.Parts = nil
		e.Blocks = nil
		d.Records[k] = e
		return true, nil
	})
}

func (s *ObjectStore) Finalize(t Tenant, ref, owner, key, version string, size int64) (result Entry, err error) {
	err = s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		s.prune(d)
		for k, e := range d.Records {
			if e.Tenant != t || e.Ref != ref || e.Key != key || e.Version != version {
				continue
			}
			if e.Owner != owner {
				return false, ErrExists
			}
			if !e.Uploaded || size != e.Size {
				return false, ErrInvalid
			}
			result = e.Entry
			if e.Finalized {
				return false, nil
			}
			e.Finalized = true
			e.AccessedAt = time.Now().UTC()
			d.Records[k] = e
			result = e.Entry
			return true, nil
		}
		return false, ErrNotFound
	})
	return result, err
}

// A touch committed during this request already records the overlapping access.
// Sequential reads still advance the timestamp used for expiration and eviction.
func touch(d *catalog, e *objectEntry, started time.Time) bool {
	if !e.AccessedAt.Before(started) {
		return false
	}
	e.AccessedAt = time.Now().UTC()
	d.Records[strconv.FormatInt(e.ID, 10)] = *e
	return true
}

func (s *ObjectStore) Lookup(t Tenant, refs []string, key, version string, restore []string) (result Entry, err error) {
	if err := validateLookup(key, version, restore); err != nil {
		return result, err
	}
	started := time.Now()
	err = s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		pruned := s.prune(d)
		match, err := matchEntry(records(d), t, refs, key, version, restore)
		if err != nil {
			return false, err
		}
		k := strconv.FormatInt(match.ID, 10)
		e := d.Records[k]
		touched := touch(d, &e, started)
		result = e.Entry
		return touched || pruned, nil
	})
	return result, err
}

func (s *ObjectStore) List(t Tenant, refs []string, prefix string) (result []Entry, err error) {
	err = s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		changed := s.prune(d)
		result = []Entry{}
		for _, e := range d.Records {
			if e.Tenant == t && e.Finalized && slices.Contains(refs, e.Ref) && strings.HasPrefix(e.Key, prefix) {
				result = append(result, e.Entry)
			}
		}
		sort.Slice(result, func(i, j int) bool { return result[i].CreatedAt.After(result[j].CreatedAt) })
		return changed, nil
	})
	return result, err
}

func (s *ObjectStore) Open(t Tenant, id int64) (io.ReadSeekCloser, Entry, error) {
	var e objectEntry
	started := time.Now()
	err := s.index.Edit(s.ctx, func(d *catalog) (bool, error) {
		pruned := s.prune(d)
		var err error
		e, err = entryFor(d, t, id)
		if err != nil || !e.Finalized {
			return false, ErrNotFound
		}
		return touch(d, &e, started) || pruned, nil
	})
	if err != nil {
		return nil, Entry{}, err
	}
	return s.index.Open(s.ctx, e.Content), e.Entry, nil
}

func (s *ObjectStore) Cleanup() error {
	return s.index.Collect(s.ctx, s.prune, func(e objectEntry, keep func(objectstore.Blob)) {
		for _, b := range e.Content {
			keep(b)
		}
		for _, b := range e.Parts {
			keep(b)
		}
	})
}
