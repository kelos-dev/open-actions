package artifact

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"strconv"
	"time"

	"github.com/kelos-dev/open-actions/internal/joblog"
	"github.com/kelos-dev/open-actions/internal/objectstore"
)

type objectLogs struct {
	ctx    context.Context
	config *ObjectStorage
}

// The head stays constant in size as output grows. A generation prevents a
// delayed upload from attaching a chunk to an archive recreated after expiry.
type logHead struct {
	Generation string    `json:"generation"`
	Count      uint64    `json:"count"`
	Bytes      int64     `json:"bytes"`
	Complete   bool      `json:"complete"`
	Expires    time.Time `json:"expires"`
}

type logCatalog = objectstore.Catalog[logHead]

func (s *objectLogs) index(job string) objectstore.Index[logHead] {
	return objectstore.Index[logHead]{Bucket: s.config.Bucket, Group: "logs/" + objectstore.Hash([]byte(job))}
}

func (s *objectLogs) Append(job string, chunk joblog.Chunk) error {
	if job == "" || len(chunk.Data) > joblog.MaxChunkBytes || len(chunk.Data) == 0 && !chunk.Complete {
		return errors.New("log chunk is invalid")
	}
	index := s.index(job)
	var head logHead
	check := func(h logHead) error {
		if !time.Now().Before(h.Expires) {
			return joblog.ErrNotFound
		}
		if chunk.Sequence < h.Count {
			return nil
		}
		if chunk.Sequence != h.Count || h.Complete {
			return joblog.ErrConflict
		}
		if chunk.Sequence >= uint64(s.config.MaxLogChunks) || int64(len(chunk.Data)) > s.config.MaxLogBytes-h.Bytes {
			return joblog.ErrLimit
		}
		return nil
	}
	err := index.Edit(s.ctx, func(d *logCatalog) (bool, error) {
		var ok bool
		head, ok = d.Records["head"]
		if !ok {
			head = logHead{Generation: rand.Text(), Expires: time.Now().Add(s.config.LogRetention)}
			d.Records["head"] = head
		}
		return !ok, check(head)
	})
	if err != nil {
		return err
	}
	key := head.Generation + "/" + strconv.FormatUint(chunk.Sequence, 10)
	data, err := json.Marshal(chunk)
	if err != nil {
		return err
	}
	matches, err := index.CreateChunk(s.ctx, key, data)
	if err != nil {
		return err
	}
	if !matches {
		return joblog.ErrConflict
	}
	return index.Edit(s.ctx, func(d *logCatalog) (bool, error) {
		current := d.Records["head"]
		if current.Generation != head.Generation {
			return false, joblog.ErrNotFound
		}
		if err := check(current); err != nil {
			return false, err
		}
		if chunk.Sequence < current.Count {
			return false, nil
		}
		current.Count++
		current.Bytes += int64(len(chunk.Data))
		current.Complete = chunk.Complete
		current.Expires = time.Now().UTC().Add(s.config.LogRetention)
		d.Records["head"] = current
		return true, nil
	})
}

func (s *objectLogs) Read(job string, seq uint64) (chunk joblog.Chunk, err error) {
	index := s.index(job)
	var head logHead
	err = index.Edit(s.ctx, func(d *logCatalog) (bool, error) {
		head = d.Records["head"]
		if seq >= head.Count || !time.Now().Before(head.Expires) {
			return false, joblog.ErrNotFound
		}
		return false, nil
	})
	if err != nil {
		return chunk, err
	}
	data, err := index.ReadChunk(s.ctx, head.Generation+"/"+strconv.FormatUint(seq, 10))
	if err != nil {
		return chunk, err
	}
	err = json.Unmarshal(data, &chunk)
	return chunk, err
}

func (s *objectLogs) Cleanup() error {
	return s.config.Bucket.Groups(s.ctx, "logs", func(group string) error {
		i := objectstore.Index[logHead]{Bucket: s.config.Bucket, Group: group}
		err := i.Edit(s.ctx, func(d *logCatalog) (bool, error) {
			head, ok := d.Records["head"]
			if !ok || time.Now().Before(head.Expires) {
				return false, nil
			}
			delete(d.Records, "head")
			return true, nil
		})
		if err != nil {
			return err
		}
		return i.SweepGeneration(s.ctx, func(d logCatalog) string { return d.Records["head"].Generation })
	})
}
