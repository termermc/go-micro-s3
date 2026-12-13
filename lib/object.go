package client

import (
	"context"
	"errors"
	"iter"
	"net/http"
	"time"

	"pkg.termer.net/micro-s3/api"
)

// ObjectInfo describes an object.
type ObjectInfo struct {
	Key          string
	Size         int64
	ETag         string
	ContentType  string
	LastModified time.Time

	// Metadata holds object custom metadata.
	// It will always be nil in results from Client.List.
	Metadata api.ObjectCustomMetadata
}

func objectInfoFromMeta(key string, m api.ObjectMeta) ObjectInfo {
	return ObjectInfo{
		Key:          key,
		Size:         m.ContentLength,
		ETag:         m.ETag,
		ContentType:  m.ContentType,
		LastModified: m.LastModified,
		Metadata:     m.Metadata,
	}
}

// StatOptions are optional parameters for Stat.
type StatOptions struct {
	// SseC is the key the object was encrypted with, if any.
	SseC *api.SseCustomerKey

	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// Stat returns an object's metadata.
// A missing object yields an error matching ErrNotFound. opts may be nil.
func (c *Client) Stat(ctx context.Context, bucket string, key string, opts *StatOptions) (ObjectInfo, error) {
	if opts == nil {
		opts = &StatOptions{}
	}
	out, err := c.api.HeadObject(ctx, &api.HeadObjectInput{
		Bucket:       bucket,
		Key:          key,
		SseC:         opts.SseC,
		ExtraHeaders: opts.ExtraHeaders,
	})
	if err != nil {
		return ObjectInfo{}, err
	}
	return objectInfoFromMeta(key, out.ObjectMeta), nil
}

// ExistsOptions are optional parameters for Client.Exists.
type ExistsOptions struct {
	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// Exists reports whether an object exists.
// For SSE-C objects, use Stat with the SSE-C key instead, since S3 rejects HEAD requests without it.
// opts may be nil.
func (c *Client) Exists(ctx context.Context, bucket string, key string, opts *ExistsOptions) (bool, error) {
	if opts == nil {
		opts = &ExistsOptions{}
	}

	_, err := c.Stat(ctx, bucket, key, &StatOptions{ExtraHeaders: opts.ExtraHeaders})
	if err != nil {
		if api.IsNotFound(err) {
			return false, nil
		}

		return false, err
	}

	return true, nil
}

// DeleteOptions are optional parameters for Client.Delete.
type DeleteOptions struct {
	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// Delete deletes an object.
// Deleting an object that does not exist is a no-op.
// opts may be nil.
func (c *Client) Delete(ctx context.Context, bucket, key string, opts *DeleteOptions) error {
	if opts == nil {
		opts = &DeleteOptions{}
	}

	return c.api.DeleteObject(ctx, &api.DeleteObjectInput{
		Bucket:       bucket,
		Key:          key,
		ExtraHeaders: opts.ExtraHeaders,
	})
}

// DeleteManyOptions are optional parameters for Client.DeleteMany.
type DeleteManyOptions struct {
	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// DeleteMany deletes the specified keys in batches.
// Per-key failures are joined into the returned error.
// opts may be nil.
func (c *Client) DeleteMany(ctx context.Context, bucket string, keys []string, opts *DeleteManyOptions) error {
	if opts == nil {
		opts = &DeleteManyOptions{}
	}

	var errs []error
	for len(keys) > 0 {
		n := min(len(keys), api.MaxDeleteObjects)

		out, err := c.api.DeleteObjects(ctx, &api.DeleteObjectsInput{
			Bucket:       bucket,
			Keys:         keys[:n],
			ExtraHeaders: opts.ExtraHeaders,
		})
		if err != nil {
			return errors.Join(append(errs, err)...)
		}

		for _, e := range out.Errors {
			errs = append(errs, e)
		}

		keys = keys[n:]
	}

	return errors.Join(errs...)
}

// ObjectRef names an object.
type ObjectRef struct {
	Bucket string
	Key    string
}

// CopyOptions are optional parameters for Copy.
type CopyOptions struct {
	// SrcSseC is the key the source object is encrypted with, if any.
	SrcSseC *api.SseCustomerKey

	// SseC is the key to encrypt the destination object with, if any.
	SseC *api.SseCustomerKey

	// If true, the content type and user metadata will be replaced with ContentType and Metadata instead of copying
	// them from the source.
	ReplaceMetadata bool

	ContentType string
	Metadata    map[string]string

	// MaxCopyObjectSize is the size above which the object is copied in parts instead of with a single CopyObject
	// request.
	// 0 uses the client's setting (see WithMaxCopyObjectSize), and NoCopyObjectLimit (or any negative value) always
	// uses a single request.
	MaxCopyObjectSize int64

	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// Copy copies an object server-side.
//
// Objects up to the maximum CopyObject size (see WithMaxCopyObjectSize and CopyOptions.MaxCopyObjectSize) are copied
// with a single CopyObject request. Larger objects are copied as a multipart upload whose parts are copied
// server-side with UploadPartCopy, using the client's part size and concurrency (see WithPartSize and
// WithConcurrency); a failed multipart copy is aborted.
//
// When a maximum size is set, Copy first sends a HeadObject request for the source's size. With NoCopyObjectLimit,
// it sends only the CopyObject request.
//
// A multipart copy keeps only the source's content type and user metadata; other headers, such as Cache-Control
// and Content-Encoding, are not copied.
//
// opts may be nil.
func (c *Client) Copy(ctx context.Context, src, dst ObjectRef, opts *CopyOptions) error {
	if opts == nil {
		opts = &CopyOptions{}
	}

	maxSize := opts.MaxCopyObjectSize
	if maxSize == 0 {
		maxSize = c.maxCopyObjectSize
	}
	if maxSize < 0 {
		return c.copyObject(ctx, src, dst, opts)
	}

	head, err := c.api.HeadObject(ctx, &api.HeadObjectInput{
		Bucket:       src.Bucket,
		Key:          src.Key,
		SseC:         opts.SrcSseC,
		ExtraHeaders: opts.ExtraHeaders,
	})
	if err != nil {
		return err
	}
	if head.ContentLength <= maxSize {
		return c.copyObject(ctx, src, dst, opts)
	}

	return c.copyMultipart(ctx, src, dst, head.ObjectMeta, opts)
}

// copyObject copies an object with a single CopyObject request.
func (c *Client) copyObject(ctx context.Context, src, dst ObjectRef, opts *CopyOptions) error {
	in := &api.CopyObjectInput{
		SrcBucket:    src.Bucket,
		SrcKey:       src.Key,
		Bucket:       dst.Bucket,
		Key:          dst.Key,
		SrcSseC:      opts.SrcSseC,
		SseC:         opts.SseC,
		ExtraHeaders: opts.ExtraHeaders,
	}
	if opts.ReplaceMetadata {
		in.MetadataDirective = api.MetadataDirectiveReplace
		in.ContentType = opts.ContentType
		in.Metadata = opts.Metadata
	}

	_, err := c.api.CopyObject(ctx, in)
	return err
}

// copyMultipart copies an object of known metadata as a multipart upload of UploadPartCopy parts.
func (c *Client) copyMultipart(ctx context.Context, src, dst ObjectRef, srcMeta api.ObjectMeta, opts *CopyOptions) error {
	size := srcMeta.ContentLength
	partSize, numParts, err := partLayout(size, c.partSize)
	if err != nil {
		return err
	}

	contentType, metadata := srcMeta.ContentType, srcMeta.Metadata
	if opts.ReplaceMetadata {
		contentType, metadata = opts.ContentType, opts.Metadata
	}

	created, err := c.api.CreateMultipartUpload(ctx, &api.CreateMultipartUploadInput{
		Bucket:       dst.Bucket,
		Key:          dst.Key,
		ContentType:  contentType,
		Metadata:     metadata,
		SseC:         opts.SseC,
		ExtraHeaders: opts.ExtraHeaders,
	})
	if err != nil {
		return err
	}

	parts := make([]api.CompletedPart, numParts)
	err = c.uploadPartsParallel(ctx, numParts, func(ctx context.Context, i int) error {
		offset := int64(i) * partSize
		out, err := c.api.UploadPartCopy(ctx, &api.UploadPartCopyInput{
			Bucket:       dst.Bucket,
			Key:          dst.Key,
			UploadId:     created.UploadId,
			PartNumber:   i + 1,
			SrcBucket:    src.Bucket,
			SrcKey:       src.Key,
			SrcRange:     &api.CopySourceRange{Offset: offset, End: min(offset+partSize, size) - 1},
			SrcSseC:      opts.SrcSseC,
			SseC:         opts.SseC,
			ExtraHeaders: opts.ExtraHeaders,
		})
		if err != nil {
			return err
		}

		parts[i] = api.CompletedPart{PartNumber: i + 1, ETag: out.ETag}
		return nil
	})
	if err == nil {
		_, err = c.api.CompleteMultipartUpload(ctx, &api.CompleteMultipartUploadInput{
			Bucket:       dst.Bucket,
			Key:          dst.Key,
			UploadId:     created.UploadId,
			Parts:        parts,
			ExtraHeaders: opts.ExtraHeaders,
		})
	}
	if err != nil {
		return withAbortErr(err, c.abortMultipart(ctx, dst.Bucket, dst.Key, created.UploadId, opts.ExtraHeaders))
	}

	return nil
}

// ListOptions are optional parameters for Client.List.
type ListOptions struct {
	Prefix string

	// Delimiter groups keys sharing a prefix up to the delimiter into a single Entry with IsPrefix set, e.g. "/" for
	// directory-style listing.
	Delimiter string

	StartAfter string

	// PageSize is the number of keys requested per page; 0 uses the server default.
	PageSize int

	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header
}

// Entry is an item yielded by Client.List.
// It is either an object or, when a delimiter is used, a common prefix (with only Key set).
type Entry struct {
	ObjectInfo
	IsPrefix bool
}

// List iterates over the objects in a bucket, fetching pages as needed.
// Iteration stops after the first error.
// opts may be nil.
func (c *Client) List(ctx context.Context, bucket string, opts *ListOptions) iter.Seq2[Entry, error] {
	if opts == nil {
		opts = &ListOptions{}
	}

	return func(yield func(Entry, error) bool) {
		in := &api.ListObjectsV2Input{
			Bucket:       bucket,
			Prefix:       opts.Prefix,
			Delimiter:    opts.Delimiter,
			StartAfter:   opts.StartAfter,
			MaxKeys:      opts.PageSize,
			ExtraHeaders: opts.ExtraHeaders,
		}

		for {
			out, err := c.api.ListObjectsV2(ctx, in)
			if err != nil {
				yield(Entry{}, err)
				return
			}

			for _, obj := range out.Contents {
				entry := Entry{
					Key:          obj.Key,
					Size:         obj.Size,
					ETag:         obj.ETag,
					LastModified: obj.LastModified,
				}
				if !yield(entry, nil) {
					return
				}
			}

			for _, p := range out.CommonPrefixes {
				entry := Entry{
					Key:      p,
					IsPrefix: true,
				}
				if !yield(entry, nil) {
					return
				}
			}

			if !out.IsTruncated || out.NextContinuationToken == "" {
				return
			}

			in.ContinuationToken = out.NextContinuationToken
		}
	}
}
