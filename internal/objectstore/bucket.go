// Package objectstore coordinates immutable payloads and conditional metadata updates in S3.
package objectstore

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"sort"
	"strings"
	"time"

	"github.com/minio/minio-go/v7"
	"github.com/minio/minio-go/v7/pkg/credentials"
	"github.com/minio/minio-go/v7/pkg/s3utils"
)

type Bucket struct {
	client *minio.Client
	name   string
	prefix string
}

func NewBucket(ctx context.Context, endpoint, region, name, prefix, accessKey, secretKey string) (*Bucket, error) {
	u, err := url.Parse(endpoint)
	if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.RawQuery != "" || u.Fragment != "" || (u.Path != "" && u.Path != "/") {
		return nil, errors.New("S3 endpoint must be an HTTP or HTTPS origin")
	}
	if err := s3utils.CheckValidBucketNameStrict(name); err != nil {
		return nil, fmt.Errorf("invalid S3 bucket %q: %w", name, err)
	}
	if region == "" || accessKey == "" || secretKey == "" {
		return nil, errors.New("S3 region, access key and secret key are required")
	}
	if prefix == "" || strings.HasPrefix(prefix, "/") || strings.HasSuffix(prefix, "/") {
		return nil, errors.New("S3 prefix must be nonempty with no leading or trailing slash")
	}
	c, err := minio.New(u.Host, &minio.Options{Region: region, Secure: u.Scheme == "https", BucketLookup: minio.BucketLookupPath, Creds: credentials.NewStaticV4(accessKey, secretKey, "")})
	if err != nil {
		return nil, err
	}
	b := &Bucket{client: c, name: name, prefix: prefix + "/"}
	// A provider that silently ignores preconditions would allow two writers to lose data.
	key := b.prefix + "probe/" + rand.Text()
	tag, err := b.putIndex(ctx, key, "", []byte("probe"))
	if err != nil {
		return nil, fmt.Errorf("probe S3 bucket %q: %w", name, err)
	}
	removed := false
	defer func() {
		if !removed {
			_ = c.RemoveObject(ctx, name, key, minio.RemoveObjectOptions{})
		}
	}()
	if _, err = b.putIndex(ctx, key, "", []byte("duplicate")); !conflict(err) {
		return nil, fmt.Errorf("S3 bucket %q must reject duplicate conditional creates (got %v)", name, err)
	}
	staleTag := tag
	if tag, err = b.putIndex(ctx, key, tag, []byte("ready")); err != nil {
		return nil, fmt.Errorf("conditional update in S3 bucket %q: %w", name, err)
	}
	if _, err = b.putIndex(ctx, key, staleTag, []byte("stale")); !conflict(err) {
		return nil, fmt.Errorf("S3 bucket %q must reject stale conditional writes (got %v)", name, err)
	}
	info, err := c.StatObject(ctx, name, key, minio.StatObjectOptions{})
	if err != nil || info.ETag != tag {
		return nil, fmt.Errorf("read S3 probe in bucket %q (error %v)", name, err)
	}
	listed := false
	for obj := range c.ListObjects(ctx, name, minio.ListObjectsOptions{Prefix: key, Recursive: true}) {
		if obj.Err != nil {
			return nil, fmt.Errorf("list S3 bucket %q: %w", name, obj.Err)
		}
		listed = listed || obj.Key == key
	}
	if !listed {
		return nil, fmt.Errorf("S3 bucket %q must list a newly written object", name)
	}
	if status, err := b.deleteIfMatch(ctx, key, staleTag); err != nil || status != http.StatusPreconditionFailed {
		return nil, fmt.Errorf("S3 bucket %q must reject stale conditional deletes (status %d, error %v)", name, status, err)
	}
	if status, err := b.deleteIfMatch(ctx, key, tag); err != nil || status != http.StatusNoContent && status != http.StatusOK {
		return nil, fmt.Errorf("conditional delete in S3 bucket %q failed (status %d, error %v)", name, status, err)
	}
	removed = true
	return b, nil
}

// RemoveObject does not expose If-Match. Bind the precondition to the signed
// request so collection cannot erase a catalog recreated by another replica.
func (b *Bucket) deleteIfMatch(ctx context.Context, key, tag string) (int, error) {
	headers := http.Header{}
	headers.Set("If-Match", fmt.Sprintf("%q", tag))
	u, err := b.client.PresignHeader(ctx, http.MethodDelete, b.name, key, time.Minute, nil, headers)
	if err != nil {
		return 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodDelete, u.String(), nil)
	if err != nil {
		return 0, errors.New("invalid signed S3 delete request")
	}
	req.Header = headers
	client := http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		var urlErr *url.Error
		if errors.As(err, &urlErr) {
			err = urlErr.Err
		}
		return 0, err
	}
	defer resp.Body.Close()
	return resp.StatusCode, nil
}

func Hash(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func conflict(err error) bool {
	status := minio.ToErrorResponse(err).StatusCode
	return status == 409 || status == 412
}

func (b *Bucket) putIndex(ctx context.Context, key, etag string, data []byte) (string, error) {
	opt := minio.PutObjectOptions{ContentType: "application/json", DisableMultipart: true}
	if etag == "" {
		opt.SetMatchETagExcept("*")
	} else {
		opt.SetMatchETag(etag)
	}
	info, err := b.client.PutObject(ctx, b.name, key, bytes.NewReader(data), int64(len(data)), opt)
	return info.ETag, err
}

type Blob struct {
	ID   string `json:"id"`
	Size int64  `json:"size"`
}

type Reservation struct {
	Expires time.Time `json:"expires"`
	Owner   string    `json:"owner"`
	Block   string    `json:"block"`
	Size    int64     `json:"size"`
}

type Catalog[T any] struct {
	Revision string                 `json:"revision"`
	Records  map[string]T           `json:"records"`
	Pending  map[string]Reservation `json:"pending,omitempty"`
}

type Index[T any] struct {
	Bucket *Bucket
	Group  string
}

func (i Index[T]) read(ctx context.Context) (Catalog[T], string, error) {
	d := Catalog[T]{Records: map[string]T{}, Pending: map[string]Reservation{}}
	core := minio.Core{Client: i.Bucket.client}
	r, info, _, err := core.GetObject(ctx, i.Bucket.name, i.Bucket.prefix+"index/"+i.Group, minio.GetObjectOptions{})
	if minio.ToErrorResponse(err).Code == "NoSuchKey" {
		return d, "", nil
	}
	if err != nil {
		return d, "", err
	}
	defer r.Close()
	err = json.NewDecoder(r).Decode(&d)
	if err == nil && (info.ETag == "" || d.Revision == "" || d.Records == nil) {
		err = errors.New("invalid S3 catalog")
	}
	return d, info.ETag, err
}

// Edit retries the metadata-only callback against the winner of a concurrent write.
// A fresh revision also distinguishes changes that restore identical record values.
func (i Index[T]) Edit(ctx context.Context, fn func(*Catalog[T]) (bool, error)) error {
	for attempt := 0; ; attempt++ {
		d, tag, err := i.read(ctx)
		if err != nil {
			return err
		}
		changed, err := fn(&d)
		if err != nil || !changed {
			return err
		}
		d.Revision = rand.Text()
		data, err := json.Marshal(d)
		if err != nil {
			return err
		}
		_, err = i.Bucket.putIndex(ctx, i.Bucket.prefix+"index/"+i.Group, tag, data)
		if !conflict(err) && !(tag != "" && minio.ToErrorResponse(err).Code == "NoSuchKey") {
			return err
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(time.Duration(min(attempt+1, 25)) * time.Millisecond):
		}
	}
}

func (i Index[T]) Upload(ctx context.Context, owner, block string, size int64, body io.Reader, reserve func(*Catalog[T]) error, publish func(*Catalog[T], Blob, string) error) (err error) {
	blob := Blob{ID: rand.Text(), Size: size}
	var attempted bool
	defer func() {
		if err == nil || !attempted {
			return
		}
		// The client may have disconnected or lost the response to a committed
		// write. Release only this reservation and leave payload deletion to GC.
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), 10*time.Second)
		defer cancel()
		_ = i.Edit(cleanup, func(d *Catalog[T]) (bool, error) {
			_, ok := d.Pending[blob.ID]
			delete(d.Pending, blob.ID)
			return ok, nil
		})
	}()
	err = i.Edit(ctx, func(d *Catalog[T]) (bool, error) {
		// A retry claims the same logical block even if its first Pod never
		// released it. Only the holder of the new reservation can publish.
		for id, pending := range d.Pending {
			if pending.Owner == owner && pending.Block == block {
				delete(d.Pending, id)
			}
		}
		if err := reserve(d); err != nil {
			return false, err
		}
		attempted = true
		d.Pending[blob.ID] = Reservation{Owner: owner, Block: block, Size: size, Expires: time.Now().Add(time.Hour)}
		return true, nil
	})
	if err != nil {
		return err
	}
	digest := sha256.New()
	// A single PUT streams the request body. Multipart uploads buffer a part per upload.
	const maxSinglePutSize = 5 << 30
	opts := minio.PutObjectOptions{DisableMultipart: size <= maxSinglePutSize}
	info, err := i.Bucket.client.PutObject(ctx, i.Bucket.name, i.blobKey(blob.ID), io.TeeReader(body, digest), size, opts)
	if err == nil && info.Size != size {
		err = io.ErrUnexpectedEOF
	}
	if err == nil {
		err = i.Edit(ctx, func(d *Catalog[T]) (bool, error) {
			if _, ok := d.Pending[blob.ID]; !ok {
				return false, errors.New("S3 upload reservation is no longer active")
			}
			delete(d.Pending, blob.ID)
			return true, publish(d, blob, hex.EncodeToString(digest.Sum(nil)))
		})
	}
	return err
}

func (i Index[T]) blobKey(id string) string { return i.Bucket.prefix + "data/" + i.Group + "/" + id }

func (b *Bucket) Groups(ctx context.Context, kind string, visit func(string) error) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	// A stalled upload can leave a payload after its expired catalog was removed.
	// Include data prefixes so a later collection can recover these objects.
	seen := map[string]bool{}
	for _, root := range []string{"index/", "data/"} {
		prefix := b.prefix + root
		for obj := range b.client.ListObjects(ctx, b.name, minio.ListObjectsOptions{Prefix: prefix + kind + "/"}) {
			if obj.Err != nil {
				return obj.Err
			}
			group := strings.TrimSuffix(strings.TrimPrefix(obj.Key, prefix), "/")
			if seen[group] {
				continue
			}
			if err := visit(group); err != nil {
				return err
			}
			seen[group] = true
		}
	}
	return ctx.Err()
}

func (i Index[T]) Collect(ctx context.Context, prune func(*Catalog[T]) bool, live func(T, func(Blob))) error {
	if err := i.Edit(ctx, func(d *Catalog[T]) (bool, error) {
		changed := prune(d)
		for id, p := range d.Pending {
			if !time.Now().Before(p.Expires) {
				delete(d.Pending, id)
				changed = true
			}
		}
		return changed, nil
	}); err != nil {
		return err
	}
	// List before reading references. A blob is reserved before it becomes
	// visible in S3 and its unique ID can never be reused after deletion.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	var ids []string
	prefix := i.blobKey("")
	for obj := range i.Bucket.client.ListObjects(ctx, i.Bucket.name, minio.ListObjectsOptions{Prefix: prefix, Recursive: true}) {
		if obj.Err != nil {
			return obj.Err
		}
		ids = append(ids, strings.TrimPrefix(obj.Key, prefix))
	}
	d, tag, err := i.read(ctx)
	if err != nil {
		return err
	}
	keep := map[string]bool{}
	for id := range d.Pending {
		keep[id] = true
	}
	for _, record := range d.Records {
		live(record, func(b Blob) { keep[b.ID] = true })
	}
	for _, id := range ids {
		if !keep[id] {
			if err := i.Bucket.client.RemoveObject(ctx, i.Bucket.name, i.blobKey(id), minio.RemoveObjectOptions{}); err != nil {
				return err
			}
		}
	}
	return i.deleteIfEmpty(ctx, d, tag)
}

// SweepGeneration lists generation prefixes so retaining a live archive costs
// one listing regardless of the number of log chunks it contains.
func (i Index[T]) SweepGeneration(ctx context.Context, generation func(Catalog[T]) string) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	prefix := i.blobKey("")
	var generations []string
	for obj := range i.Bucket.client.ListObjects(ctx, i.Bucket.name, minio.ListObjectsOptions{Prefix: prefix}) {
		if obj.Err != nil {
			return obj.Err
		}
		generations = append(generations, obj.Key)
	}
	catalog, tag, err := i.read(ctx)
	if err != nil {
		return err
	}
	live := prefix + generation(catalog) + "/"
	for _, group := range generations {
		if group == live {
			continue
		}
		for obj := range i.Bucket.client.ListObjects(ctx, i.Bucket.name, minio.ListObjectsOptions{Prefix: group, Recursive: true}) {
			if obj.Err != nil {
				return obj.Err
			}
			if err := i.Bucket.client.RemoveObject(ctx, i.Bucket.name, obj.Key, minio.RemoveObjectOptions{}); err != nil {
				return err
			}
		}
	}
	return i.deleteIfEmpty(ctx, catalog, tag)
}

func (i Index[T]) deleteIfEmpty(ctx context.Context, d Catalog[T], tag string) error {
	if tag == "" || len(d.Records) > 0 || len(d.Pending) > 0 {
		return nil
	}
	status, err := i.Bucket.deleteIfMatch(ctx, i.Bucket.prefix+"index/"+i.Group, tag)
	if err != nil {
		return err
	}
	switch status {
	case http.StatusOK, http.StatusNoContent, http.StatusNotFound, http.StatusConflict, http.StatusPreconditionFailed:
		return nil
	default:
		return fmt.Errorf("delete empty S3 catalog %q: HTTP %d", i.Group, status)
	}
}

// Open exposes a sequence of immutable blocks as one seekable HTTP download.
func (i Index[T]) Open(ctx context.Context, blobs []Blob) io.ReadSeekCloser {
	r := &reader{ctx: ctx, bucket: i.Bucket, prefix: i.blobKey(""), blobs: slices.Clone(blobs)}
	for _, b := range blobs {
		r.size += b.Size
		r.ends = append(r.ends, r.size)
	}
	return r
}

type reader struct {
	ctx               context.Context
	bucket            *Bucket
	prefix            string
	blobs             []Blob
	ends              []int64
	size, offset, end int64
	object            *minio.Object
}

func (r *reader) Close() error {
	if r.object == nil {
		return nil
	}
	err := r.object.Close()
	r.object = nil
	return err
}

func (r *reader) Seek(offset int64, whence int) (int64, error) {
	switch whence {
	case io.SeekCurrent:
		offset += r.offset
	case io.SeekEnd:
		offset += r.size
	case io.SeekStart:
	default:
		return 0, errors.New("invalid seek")
	}
	if offset < 0 {
		return 0, errors.New("negative offset")
	}
	if offset != r.offset {
		if err := r.Close(); err != nil {
			return 0, err
		}
		r.offset = offset
	}
	return r.offset, nil
}

func (r *reader) Read(p []byte) (int, error) {
	if r.offset >= r.size {
		return 0, io.EOF
	}
	if r.object == nil {
		index := sort.Search(len(r.ends), func(j int) bool { return r.ends[j] > r.offset })
		blob := r.blobs[index]
		o, err := r.bucket.client.GetObject(r.ctx, r.bucket.name, r.prefix+blob.ID, minio.GetObjectOptions{})
		if err != nil {
			return 0, err
		}
		r.end = r.ends[index]
		if _, err = o.Seek(r.offset-(r.end-blob.Size), io.SeekStart); err != nil {
			o.Close()
			return 0, err
		}
		r.object = o
	}
	n, err := r.object.Read(p[:min(int64(len(p)), r.end-r.offset)])
	r.offset += int64(n)
	if r.offset == r.end {
		closeErr := r.Close()
		if err == io.EOF {
			err = nil
		}
		if err == nil {
			err = closeErr
		}
	} else if err == io.EOF {
		err = io.ErrUnexpectedEOF
	}
	return n, err
}

// CreateChunk atomically assigns a sequence number to one immutable log chunk.
// A retry after losing the response can finish publishing the same chunk.
func (i Index[T]) CreateChunk(ctx context.Context, key string, data []byte) (bool, error) {
	_, err := i.Bucket.putIndex(ctx, i.blobKey(key), "", data)
	if !conflict(err) {
		return err == nil, err
	}
	stored, err := i.ReadChunk(ctx, key)
	return bytes.Equal(data, stored), err
}

func (i Index[T]) ReadChunk(ctx context.Context, key string) ([]byte, error) {
	c := minio.Core{Client: i.Bucket.client}
	r, _, _, err := c.GetObject(ctx, i.Bucket.name, i.blobKey(key), minio.GetObjectOptions{})
	if err != nil {
		return nil, err
	}
	defer r.Close()
	return io.ReadAll(r)
}
