package artifact

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"os"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/kelos-dev/open-actions/internal/objectstore"
)

type storedArtifact struct {
	Artifact
	Blocks  map[string]objectstore.Blob `json:"blocks,omitempty"`
	Content []objectstore.Blob          `json:"content,omitempty"`
}

type artifactCatalog = objectstore.Catalog[storedArtifact]
type objectArtifacts struct {
	ctx    context.Context
	config *ObjectStorage
}

func (s *objectArtifacts) index(scope Scope) objectstore.Index[storedArtifact] {
	data, _ := json.Marshal(scope)
	return objectstore.Index[storedArtifact]{Bucket: s.config.Bucket, Group: "artifacts/" + objectstore.Hash(data)}
}

func (s *objectArtifacts) prune(d *artifactCatalog) bool {
	changed := false
	for id, r := range d.Records {
		if artifactExpired(r.Artifact, time.Now(), s.config.Limits) {
			delete(d.Records, id)
			changed = true
		}
	}
	return changed
}

func (s *objectArtifacts) Create(scope Scope, job, name, mime string, version int32, expires *time.Time) (result Artifact, err error) {
	if err := validateArtifactName(name); err != nil {
		return result, err
	}
	if job == "" || version < 4 || version > 7 || len(mime) > 255 || strings.ContainsAny(mime, "\r\n") {
		return result, ErrInvalidArtifact
	}
	err = s.index(scope).Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		s.prune(d)
		var records []Artifact
		count := 0
		for _, r := range d.Records {
			if r.Name == name {
				return false, ErrArtifactExists
			}
			if r.JobBackendID == job {
				count++
			}
			records = append(records, r.Artifact)
		}
		limits := s.config.Limits
		if count >= limits.MaxArtifactsPerJob {
			return false, ErrLimitExceeded
		}
		id, err := newArtifactID(records)
		if err != nil {
			return false, err
		}
		now := time.Now().UTC()
		expiration := now.Add(limits.DefaultRetention)
		if expires != nil && expires.After(now) {
			expiration = expires.UTC()
		}
		if maxDate := now.Add(limits.MaxRetention); expiration.After(maxDate) {
			expiration = maxDate
		}
		result = Artifact{ID: id, Scope: scope, JobBackendID: job, Name: name, MIMEType: mime, Version: version, State: artifactStatePending, CreatedAt: now, ExpiresAt: expiration}
		d.Records[strconv.FormatInt(id, 10)] = storedArtifact{Artifact: result}
		return true, nil
	})
	return result, err
}

func (s *objectArtifacts) StageBlock(scope Scope, job string, id int64, block string, size int64, body io.Reader) error {
	limits := s.config.Limits
	if block == "" || len(block) > 256 {
		return ErrInvalidArtifact
	}
	if size < 0 || size > limits.MaxArtifactBytes {
		return ErrLimitExceeded
	}
	key := strconv.FormatInt(id, 10)
	check := func(d *artifactCatalog) error {
		s.prune(d)
		r, ok := d.Records[key]
		if !ok || r.JobBackendID != job || r.State != artifactStatePending {
			return ErrArtifactNotFound
		}
		var total, entry int64
		for k, a := range d.Records {
			total += a.Size
			for _, b := range a.Blocks {
				total += b.Size
				if k == key {
					entry += b.Size
				}
			}
		}
		for _, p := range d.Pending {
			total += p.Size
			if p.Owner == key {
				entry += p.Size
			}
		}
		growth := size - r.Blocks[block].Size
		if growth > limits.MaxArtifactBytes-entry || growth > limits.MaxRunBytes-total {
			return ErrLimitExceeded
		}
		return nil
	}
	return s.index(scope).Upload(s.ctx, key, block, size, body, check, func(d *artifactCatalog, b objectstore.Blob, _ string) error {
		if err := check(d); err != nil {
			return err
		}
		r := d.Records[key]
		if r.Blocks == nil {
			r.Blocks = map[string]objectstore.Blob{}
		}
		r.Blocks[block] = b
		d.Records[key] = r
		return nil
	})
}

func (s *objectArtifacts) Commit(scope Scope, job string, id int64, blocks []string) (result Artifact, err error) {
	index := s.index(scope)
	key := strconv.FormatInt(id, 10)
	if len(blocks) == 0 || len(blocks) > 50000 {
		return result, ErrInvalidArtifact
	}
	selected := func(d *artifactCatalog) (storedArtifact, []objectstore.Blob, int64, error) {
		r, ok := d.Records[key]
		if !ok || r.JobBackendID != job || artifactExpired(r.Artifact, time.Now(), s.config.Limits) {
			return r, nil, 0, ErrArtifactNotFound
		}
		if r.State != artifactStatePending {
			return r, nil, 0, nil
		}
		var size int64
		parts := make([]objectstore.Blob, 0, len(blocks))
		for _, name := range blocks {
			b, ok := r.Blocks[name]
			if !ok {
				return r, nil, 0, ErrInvalidArtifact
			}
			if b.Size > s.config.Limits.MaxArtifactBytes-size {
				return r, nil, 0, ErrLimitExceeded
			}
			size += b.Size
			parts = append(parts, b)
		}
		return r, parts, size, nil
	}
	var parts []objectstore.Blob
	var size int64
	err = index.Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		r, p, n, err := selected(d)
		result, parts, size = r.Artifact, p, n
		return false, err
	})
	if err != nil || result.State != artifactStatePending {
		return result, err
	}
	f, err := os.CreateTemp(s.config.Scratch, "artifact-")
	if err != nil {
		return result, err
	}
	defer f.Close()
	// Unlink the scratch file while it is open so a process exit releases its space.
	if err := os.Remove(f.Name()); err != nil {
		return result, err
	}
	reader := index.Open(s.ctx, parts)
	hash := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, hash), reader)
	if err = errors.Join(err, reader.Close()); err != nil {
		return result, err
	}
	if n != size {
		return result, io.ErrUnexpectedEOF
	}
	if err = validateFile(f, result.MIMEType, s.config.Limits); err != nil {
		return result, err
	}
	err = index.Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		r, current, _, err := selected(d)
		if err != nil {
			return false, err
		}
		result = r.Artifact
		if r.State != artifactStatePending {
			return false, nil
		}
		if !slices.Equal(parts, current) {
			return false, ErrInvalidArtifact
		}
		var other int64
		for k, a := range d.Records {
			if k != key {
				other += a.Size
				for _, b := range a.Blocks {
					other += b.Size
				}
			}
		}
		for _, p := range d.Pending {
			other += p.Size
		}
		if size > s.config.Limits.MaxRunBytes-other {
			return false, ErrLimitExceeded
		}
		r.Size = size
		r.Content = parts
		r.Blocks = nil
		r.State = artifactStateUploaded
		r.Digest = "sha256:" + hex.EncodeToString(hash.Sum(nil))
		d.Records[key] = r
		result = r.Artifact
		return true, nil
	})
	return result, err
}

func (s *objectArtifacts) Finalize(scope Scope, job, name string, size int64, digest string) (result Artifact, err error) {
	err = s.index(scope).Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		s.prune(d)
		for id, r := range d.Records {
			if r.Name == name && r.JobBackendID == job {
				if r.Size != size || r.Digest != digest || r.State == artifactStatePending {
					return false, ErrInvalidArtifact
				}
				result = r.Artifact
				if r.State == artifactStateFinalized {
					return false, nil
				}
				r.State = artifactStateFinalized
				r.FinalizedAt = time.Now().UTC()
				d.Records[id] = r
				result = r.Artifact
				return true, nil
			}
		}
		return false, ErrArtifactNotFound
	})
	return result, err
}

func (s *objectArtifacts) List(scope Scope, name string, id int64) (result []Artifact, err error) {
	err = s.index(scope).Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		changed := s.prune(d)
		result = []Artifact{}
		for _, r := range d.Records {
			if r.State == artifactStateFinalized && (name == "" || name == r.Name) && (id == 0 || id == r.ID) {
				result = append(result, r.Artifact)
			}
		}
		sort.Slice(result, func(i, j int) bool { return result[i].ID < result[j].ID })
		return changed, nil
	})
	return result, err
}

func (s *objectArtifacts) Get(scope Scope, id int64) (result Artifact, err error) {
	err = s.index(scope).Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		r, ok := d.Records[strconv.FormatInt(id, 10)]
		if !ok || artifactExpired(r.Artifact, time.Now(), s.config.Limits) {
			return false, ErrArtifactNotFound
		}
		result = r.Artifact
		return false, nil
	})
	return result, err
}

func (s *objectArtifacts) Delete(scope Scope, job, name string) (result Artifact, err error) {
	err = s.index(scope).Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		for id, r := range d.Records {
			if r.Name == name && r.JobBackendID == job && r.State == artifactStateFinalized {
				result = r.Artifact
				delete(d.Records, id)
				return true, nil
			}
		}
		return false, ErrArtifactNotFound
	})
	return result, err
}

func (s *objectArtifacts) OpenBlob(a Artifact) (io.ReadSeekCloser, error) {
	index := s.index(a.Scope)
	var parts []objectstore.Blob
	err := index.Edit(s.ctx, func(d *artifactCatalog) (bool, error) {
		r, ok := d.Records[strconv.FormatInt(a.ID, 10)]
		if !ok || r.State != artifactStateFinalized || artifactExpired(r.Artifact, time.Now(), s.config.Limits) {
			return false, ErrArtifactNotFound
		}
		parts = r.Content
		return false, nil
	})
	if err != nil {
		return nil, err
	}
	return index.Open(s.ctx, parts), nil
}

func (s *objectArtifacts) Cleanup() error {
	return s.config.Bucket.Groups(s.ctx, "artifacts", func(group string) error {
		index := objectstore.Index[storedArtifact]{Bucket: s.config.Bucket, Group: group}
		return index.Collect(s.ctx, s.prune, func(r storedArtifact, keep func(objectstore.Blob)) {
			for _, b := range r.Content {
				keep(b)
			}
			for _, b := range r.Blocks {
				keep(b)
			}
		})
	})
}
