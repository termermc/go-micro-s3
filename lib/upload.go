package client

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"time"

	"pkg.termer.net/micro-s3/api"
)

// UploadOptions are optional parameters for uploading an object.
type UploadOptions struct {
	ContentType string
	Metadata    api.ObjectCustomMetadata

	// SseC is the SSE-C key to use for encrypting the object, if any.
	SseC *api.SseCustomerKey

	// ExtraHeaders are additional headers to send with every request the call makes, if any.
	// Headers set by the call itself take precedence over extra headers with the same name.
	ExtraHeaders http.Header

	// AbortTimeout bounds the request that aborts a multipart upload.
	// Zero uses the default of one minute. A negative value expires immediately.
	AbortTimeout time.Duration
}

// UploadResult is the result of Client.Upload.
type UploadResult struct {
	ETag string
}

// UnknownSize can be passed as the size to Client.Upload and Client.CreateUploadWriter when the size of the content is
// not known.
const UnknownSize int64 = -1

var (
	errWriterClosed   = errors.New("s3: upload writer is closed")
	errWriterAborted  = errors.New("s3: upload writer was aborted")
	errWriterTooLarge = errors.New("s3: upload writer exceeded the maximum number of parts")
)

// UploadAborter is implemented by uploads that can be stopped before they complete.
type UploadAborter interface {
	// AbortUpload stops the upload and discards any data uploaded so far.
	// It does nothing if the upload has already been completed or aborted, so it is safe to defer.
	AbortUpload() error
}

// UploadWriter writes the content of an object being uploaded.
// Close completes the upload, and AbortUpload discards it.
type UploadWriter interface {
	io.WriteCloser
	UploadAborter

	// Result returns the result of the upload.
	// It is only meaningful after Close has returned nil.
	Result() UploadResult
}

// UploadWriterOptions are optional parameters for Client.CreateUploadWriter and Client.CreateMultipartWriter.
type UploadWriterOptions struct {
	UploadOptions

	// PartSize is the size of every part except the last, for uploads that are done in parts.
	// Defaults to the client's part size (see WithPartSize).
	// It is clamped to [api.MinPartSize, api.MaxPartSize].
	//
	// When the size is unknown, each part is buffered in memory, so this is also the size of each part buffer.
	// Because a multipart upload can have at most api.MaxParts parts, it then also limits the object size to
	// PartSize * api.MaxParts.
	// When the size is known, the part size is raised as needed to fit the object in api.MaxParts parts.
	PartSize int64

	// Concurrency is the maximum number of parts uploaded at once when the size is unknown.
	// Defaults to the client's concurrency (see WithConcurrency).
	// Uploads of a known size are written sequentially and do not use it.
	Concurrency int
}

func (o *UploadWriterOptions) partSize(c *Client) int64 {
	partSize := o.PartSize
	if partSize <= 0 {
		partSize = c.partSize
	}
	return min(max(partSize, api.MinPartSize), api.MaxPartSize)
}

type uploadWriterState int

const (
	writerOpen uploadWriterState = iota
	writerClosed
	writerAborted
)

func (s uploadWriterState) err() error {
	switch s {
	case writerClosed:
		return errWriterClosed
	case writerAborted:
		return errWriterAborted
	default:
		return nil
	}
}

// withAbortErr returns err, joined with abortErr if the abort also failed.
func withAbortErr(err error, abortErr error) error {
	if abortErr != nil {
		return errors.Join(err, abortErr)
	}
	return err
}

// abortMultipart aborts a multipart upload, even if ctx has been canceled.
func (c *Client) abortMultipart(ctx context.Context, bucket, key, uploadId string, opts UploadOptions) error {
	timeout := opts.AbortTimeout
	if timeout == 0 {
		timeout = time.Minute
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), timeout)
	defer cancel()

	err := c.api.AbortMultipartUpload(ctx, &api.AbortMultipartUploadInput{
		Bucket:       bucket,
		Key:          key,
		UploadId:     uploadId,
		ExtraHeaders: opts.ExtraHeaders,
	})
	if err != nil {
		return fmt.Errorf("s3: aborting multipart upload %s: %w", uploadId, err)
	}

	return nil
}

// CreateUploadWriter returns an UploadWriter for uploading an object of the specified size.
// If the size is not known, pass UnknownSize (or any negative value).
//
// When the size is known, nothing is buffered; written data is streamed directly into upload requests.
// Objects larger than the multipart threshold are uploaded in parts, one at a time.
// Exactly size bytes must be written: writing more fails the writer, and closing it after writing fewer fails the
// upload.
// Objects at or below the threshold are uploaded with a single request, which completes as soon as the last byte is
// written; past that point, AbortUpload cannot undo the upload.
//
// When the size is unknown, this is the same as Client.CreateMultipartWriter.
//
// ctx applies to the whole upload, not just this call; cancelling it fails the writer.
// The writer must be closed to complete the upload. The usual pattern is to defer AbortUpload right after creating
// the writer, since it does nothing after a successful Close.
//
// opts may be nil.
func (c *Client) CreateUploadWriter(
	ctx context.Context,
	bucket string,
	key string,
	size int64,
	opts *UploadWriterOptions,
) (UploadWriter, error) {
	if size < 0 {
		w, err := c.CreateMultipartWriter(ctx, bucket, key, opts)
		if err != nil {
			return nil, err
		}
		return w, nil
	}

	w, err := c.newSizedUploadWriter(ctx, bucket, key, size, opts)
	if err != nil {
		return nil, err
	}
	return w, nil
}

// Upload uploads an object.
// Objects larger than the multipart threshold are uploaded in parts.
// If you already have the content you want to upload in memory, use Client.UploadBytes instead.
//
// Important: this method does not close the content reader!
//
// If the size of the content is known, pass it as contentLen.
// Content is then streamed directly into upload requests without being buffered.
// If content implements io.ReaderAt (e.g. os.File, bytes.Reader), parts are read with io.SectionReader and uploaded
// concurrently, starting at content's current offset if it also implements io.Seeker (content is then left positioned
// after the uploaded data). Otherwise, parts are read from content sequentially.
// Exactly contentLen bytes are read from content and uploaded.
// If content yields fewer bytes, the upload fails.
// If content yields more, the extra bytes are not read: the object is truncated to contentLen bytes, and remaining
// content is left positioned right after the uploaded data.
//
// If the size of the content is not known, pass UnknownSize (or any negative value) as contentLen.
// content is then read until EOF and uploaded with a MultipartWriter using the client's part size and concurrency,
// which buffers parts in memory (see MultipartWriter for details).
// The upload is always multipart in this case, even for small objects (except empty ones), and the object size is
// limited to the part size * api.MaxParts.
// Prefer passing the size if it is known.
//
// If the upload fails, any multipart upload it started is aborted.
//
// opts may be nil.
func (c *Client) Upload(
	ctx context.Context,
	bucket string,
	key string,
	content io.Reader,
	contentLen int64,
	opts *UploadOptions,
) (UploadResult, error) {
	if content == nil && contentLen != 0 {
		return UploadResult{}, errors.New("s3: nil reader with non-zero or unknown size")
	}

	wOpts := &UploadWriterOptions{}
	if opts != nil {
		wOpts.UploadOptions = *opts
	}

	// send writes all of content to w.
	var w UploadWriter
	var send func() error

	if contentLen < 0 {
		mw, err := c.CreateMultipartWriter(ctx, bucket, key, wOpts)
		if err != nil {
			return UploadResult{}, err
		}

		w = mw
		send = func() error {
			_, err := io.Copy(mw, content)
			return err
		}
	} else {
		sw, err := c.newSizedUploadWriter(ctx, bucket, key, contentLen, wOpts)
		if err != nil {
			return UploadResult{}, err
		}

		w = sw
		send = func() error {
			return sw.readFrom(content)
		}
	}

	if err := send(); err != nil {
		return UploadResult{}, withAbortErr(err, w.AbortUpload())
	}
	if err := w.Close(); err != nil {
		return UploadResult{}, err
	}

	return w.Result(), nil
}

// partLayout returns the part size and count for an object of the specified size, starting from the preferred part
// size and raising it as needed to stay within api.MaxParts.
func partLayout(size int64, preferredPartSize int64) (partSize int64, numParts int, err error) {
	partSize = preferredPartSize
	if size > partSize*api.MaxParts {
		partSize = (size + api.MaxParts - 1) / api.MaxParts
	}
	if partSize > api.MaxPartSize {
		return 0, 0, fmt.Errorf("s3: object of %d bytes exceeds the multipart size limit", size)
	}

	numParts = int((size + partSize - 1) / partSize)

	return partSize, max(numParts, 1), nil
}

// asReaderAt reports whether r can be read concurrently at arbitrary offsets, returning it as an io.ReaderAt along with
// the offset to start reading at.
// Files that cannot seek, such as pipes, are read sequentially.
func (c *Client) asReaderAt(r io.Reader) (io.ReaderAt, int64, bool) {
	if c.concurrency <= 1 {
		return nil, 0, false
	}

	ra, is := r.(io.ReaderAt)
	if !is {
		return nil, 0, false
	}

	var base int64
	if seeker, is := r.(io.Seeker); is {
		off, err := seeker.Seek(0, io.SeekCurrent)
		if err != nil {
			return nil, 0, false
		}

		base = off
	}

	return ra, base, true
}

// uploadPartsParallel runs upload for parts [0, numParts) on up to c.concurrency workers, stopping at the first error.
func (c *Client) uploadPartsParallel(
	ctx context.Context,
	numParts int,
	upload func(context.Context, int) error,
) error {
	ctx, cancel := context.WithCancelCause(ctx)
	defer cancel(nil)

	jobs := make(chan int)

	var wg sync.WaitGroup
	for range min(c.concurrency, numParts) {
		wg.Go(func() {
			for i := range jobs {
				if err := upload(ctx, i); err != nil {
					cancel(err)
				}
			}
		})
	}

feed:
	for i := range numParts {
		select {
		case jobs <- i:
		case <-ctx.Done():
			break feed
		}
	}
	close(jobs)
	wg.Wait()

	if ctx.Err() != nil {
		return context.Cause(ctx)
	}

	return nil
}

// UploadBytes uploads an object from a byte slice.
// Objects larger than the multipart threshold are uploaded in parts.
// If your content comes from an io.Reader, use Client.Upload instead.
//
// opts may be nil.
func (c *Client) UploadBytes(
	ctx context.Context,
	bucket string,
	key string,
	content []byte,
	opts *UploadOptions,
) (UploadResult, error) {
	return c.Upload(ctx, bucket, key, bytes.NewReader(content), int64(len(content)), opts)
}

// UploadFile uploads a file from disk.
// opts may be nil.
func (c *Client) UploadFile(
	ctx context.Context,
	bucket string,
	key string,
	path string,
	opts *UploadOptions,
) (UploadResult, error) {
	file, err := os.OpenFile(path, os.O_RDONLY, 0666)
	if err != nil {
		return UploadResult{}, err
	}
	defer func() {
		_ = file.Close()
	}()

	info, err := file.Stat()
	if err != nil {
		return UploadResult{}, err
	}

	return c.Upload(ctx, bucket, key, file, info.Size(), opts)
}

// sizedUploadWriter is the UploadWriter for content of a known size.
// The content is split into segments: a single segment uploaded with PutObject, or one segment per part of a
// multipart upload. Each segment is streamed into its request through a pipe as it is written, without buffering.
type sizedUploadWriter struct {
	c      *Client
	bucket string
	key    string
	opts   UploadOptions
	size   int64

	// multipart is whether the upload is done in parts.
	// If true, uploadId, partSize and parts are set.
	multipart bool
	uploadId  string
	partSize  int64
	// parts has an entry for every part, filled in as each one is uploaded.
	parts []api.CompletedPart

	// ctx is cancelled with the cause of the first failure, or when the writer is done.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// written is the number of bytes written so far.
	written int64

	// seg is the index of the segment being written, or of the next one to start if pw is nil.
	seg int
	// pw is the write side of the pipe to the current segment's request, or nil if none is in progress.
	pw *io.PipeWriter
	// segLeft is the number of bytes left to write to the current segment.
	segLeft int64
	// segDone receives the result of the current segment's request.
	segDone chan error

	state  uploadWriterState
	result UploadResult
}

func (c *Client) newSizedUploadWriter(
	ctx context.Context,
	bucket string,
	key string,
	size int64,
	opts *UploadWriterOptions,
) (*sizedUploadWriter, error) {
	if opts == nil {
		opts = &UploadWriterOptions{}
	}

	w := &sizedUploadWriter{
		c:      c,
		bucket: bucket,
		key:    key,
		opts:   opts.UploadOptions,
		size:   size,
	}

	if size > c.multipartThreshold {
		partSize, numParts, err := partLayout(size, opts.partSize(c))
		if err != nil {
			return nil, err
		}

		created, err := c.api.CreateMultipartUpload(ctx, &api.CreateMultipartUploadInput{
			Bucket:       bucket,
			Key:          key,
			ContentType:  opts.ContentType,
			Metadata:     opts.Metadata,
			SseC:         opts.SseC,
			ExtraHeaders: opts.ExtraHeaders,
		})
		if err != nil {
			return nil, err
		}

		w.multipart = true
		w.uploadId = created.UploadId
		w.partSize = partSize
		w.parts = make([]api.CompletedPart, numParts)
	}

	w.ctx, w.cancel = context.WithCancelCause(ctx)

	return w, nil
}

func (w *sizedUploadWriter) numSegments() int {
	if w.multipart {
		return len(w.parts)
	}
	return 1
}

func (w *sizedUploadWriter) segmentLen(i int) int64 {
	if w.multipart {
		return min(w.partSize, w.size-int64(i)*w.partSize)
	}
	return w.size
}

// uploadSegment uploads segment i, reading its content from body.
// body must yield at least the length of the segment.
func (w *sizedUploadWriter) uploadSegment(ctx context.Context, i int, body io.Reader) error {
	n := w.segmentLen(i)
	if n == 0 {
		body = nil
	}

	if !w.multipart {
		out, err := w.c.api.PutObject(ctx, &api.PutObjectInput{
			Bucket:        w.bucket,
			Key:           w.key,
			Body:          body,
			ContentLength: n,
			ContentType:   w.opts.ContentType,
			Metadata:      w.opts.Metadata,
			SseC:          w.opts.SseC,
			ExtraHeaders:  w.opts.ExtraHeaders,
		})
		if err != nil {
			return err
		}

		w.result = UploadResult{ETag: out.ETag}
		return nil
	}

	out, err := w.c.api.UploadPart(ctx, &api.UploadPartInput{
		Bucket:        w.bucket,
		Key:           w.key,
		UploadId:      w.uploadId,
		PartNumber:    i + 1,
		Body:          body,
		ContentLength: n,
		SseC:          w.opts.SseC,
		ExtraHeaders:  w.opts.ExtraHeaders,
	})
	if err != nil {
		return fmt.Errorf("s3: uploading part %d: %w", i+1, err)
	}

	w.parts[i] = api.CompletedPart{PartNumber: i + 1, ETag: out.ETag}
	return nil
}

// fail fails the writer with err, unless it has already failed, and returns the cause of the failure.
func (w *sizedUploadWriter) fail(err error) error {
	w.cancel(err)
	return context.Cause(w.ctx)
}

// startSegment starts the request for the current segment, which will read its content from a pipe.
func (w *sizedUploadWriter) startSegment() {
	pr, pw := io.Pipe()
	done := make(chan error, 1)
	i := w.seg

	go func() {
		err := w.uploadSegment(w.ctx, i, pr)
		// Unblock any pending write if the request ended early.
		_ = pr.CloseWithError(err)
		done <- err
	}()

	w.pw = pw
	w.segLeft = w.segmentLen(i)
	w.segDone = done
}

// endSegment ends the current segment's content and waits for its request to finish.
// If the segment is not complete, closeErr is passed to the request as the cause.
func (w *sizedUploadWriter) endSegment(closeErr error) error {
	_ = w.pw.CloseWithError(closeErr)
	err := <-w.segDone
	w.pw = nil
	w.seg++

	if err != nil {
		return w.fail(err)
	}
	return nil
}

func (w *sizedUploadWriter) Result() UploadResult {
	return w.result
}

// Write streams p into the upload. It fails the writer if it would exceed the declared size.
func (w *sizedUploadWriter) Write(p []byte) (int, error) {
	if err := w.state.err(); err != nil {
		return 0, err
	}
	if w.ctx.Err() != nil {
		return 0, context.Cause(w.ctx)
	}
	if int64(len(p)) > w.size-w.written {
		return 0, w.fail(fmt.Errorf("s3: write exceeds the declared upload size of %d bytes", w.size))
	}

	written := 0
	for len(p) > 0 {
		if w.pw == nil {
			w.startSegment()
		}

		n, err := w.pw.Write(p[:min(int64(len(p)), w.segLeft)])
		written += n
		w.written += int64(n)
		w.segLeft -= int64(n)
		p = p[n:]

		if err != nil {
			// The request ended before reading its whole segment; report why.
			if segErr := w.endSegment(err); segErr != nil {
				return written, segErr
			}
			return written, w.fail(err)
		}

		if w.segLeft == 0 {
			if err = w.endSegment(nil); err != nil {
				return written, err
			}
		}
	}

	return written, nil
}

// readFrom uploads the whole content from r, reading exactly the declared size.
// It must be called before any Write.
// If r implements io.ReaderAt, parts are read and uploaded concurrently.
func (w *sizedUploadWriter) readFrom(r io.Reader) error {
	if err := w.state.err(); err != nil {
		return err
	}
	if w.written != 0 {
		return errors.New("s3: readFrom called after Write")
	}

	var err error
	if ra, base, parallel := w.c.asReaderAt(r); w.multipart && parallel && len(w.parts) > 1 {
		err = w.c.uploadPartsParallel(w.ctx, len(w.parts), func(ctx context.Context, i int) error {
			off := int64(i) * w.partSize
			return w.uploadSegment(ctx, i, io.NewSectionReader(ra, base+off, w.segmentLen(i)))
		})
		if err == nil {
			if s, ok := r.(io.Seeker); ok {
				_, err = s.Seek(base+w.size, io.SeekStart)
			}
		}
	} else {
		for i := range w.numSegments() {
			if err = w.uploadSegment(w.ctx, i, io.LimitReader(r, w.segmentLen(i))); err != nil {
				break
			}
		}
	}
	if err != nil {
		return w.fail(err)
	}

	w.written = w.size
	w.seg = w.numSegments()
	return nil
}

// Close completes the upload.
// If anything fails, including if fewer bytes than the declared size were written, the upload is aborted and the
// error is returned.
// Calling Close again, or after AbortUpload, returns an error.
func (w *sizedUploadWriter) Close() error {
	if err := w.state.err(); err != nil {
		return err
	}
	w.state = writerClosed

	if err := w.complete(); err != nil {
		return withAbortErr(err, w.abort())
	}

	w.cancel(errWriterClosed)
	return nil
}

func (w *sizedUploadWriter) complete() error {
	if w.ctx.Err() == nil && w.written < w.size {
		w.cancel(fmt.Errorf("s3: upload closed after writing %d of %d bytes", w.written, w.size))
	}
	if w.ctx.Err() != nil {
		return context.Cause(w.ctx)
	}

	// Only empty segments can remain, which happens when the object is empty.
	for ; w.seg < w.numSegments(); w.seg++ {
		if err := w.uploadSegment(w.ctx, w.seg, nil); err != nil {
			return w.fail(err)
		}
	}

	if !w.multipart {
		return nil
	}

	out, err := w.c.api.CompleteMultipartUpload(w.ctx, &api.CompleteMultipartUploadInput{
		Bucket:       w.bucket,
		Key:          w.key,
		UploadId:     w.uploadId,
		Parts:        w.parts,
		ExtraHeaders: w.opts.ExtraHeaders,
	})
	if err != nil {
		return err
	}

	w.result = UploadResult{ETag: out.ETag}
	return nil
}

// AbortUpload stops the upload and discards any parts uploaded so far.
// It does nothing if the writer has already been closed or aborted.
// It cannot undo a single-request upload whose last byte has already been written.
func (w *sizedUploadWriter) AbortUpload() error {
	if w.state != writerOpen {
		return nil
	}
	w.state = writerAborted

	return w.abort()
}

func (w *sizedUploadWriter) abort() error {
	w.cancel(errWriterAborted)

	// Stop the request in progress, if any.
	if w.pw != nil {
		_ = w.endSegment(context.Cause(w.ctx))
	}

	if !w.multipart {
		return nil
	}
	return w.c.abortMultipart(w.ctx, w.bucket, w.key, w.uploadId, w.opts)
}

// MultipartWriter uploads an object of unknown size as a multipart upload.
//
// Written data is buffered in memory into parts, which are uploaded in the background while more data is written.
// Each part buffer is UploadWriterOptions.PartSize bytes, or the client's part size if that is not set, and at most
// Concurrency+1 part buffers are held at once.
//
// Close must be called to complete the upload, and the object only exists once Close has returned nil.
// If the writer is not closed or aborted, the incomplete upload remains in the bucket (and may incur storage costs)
// until it is aborted or removed by a lifecycle rule.
// The usual pattern is to defer AbortUpload right after creating the writer, since it does nothing after a successful
// Close.
//
// If uploading a part fails, the writer is failed: later Write calls return the error, and Close aborts the upload
// and returns it.
//
// A MultipartWriter is not safe for concurrent use. To interrupt a blocked Write from another goroutine, cancel the
// context passed to Client.CreateMultipartWriter.
type MultipartWriter struct {
	c        *Client
	bucket   string
	key      string
	uploadId string
	opts     UploadOptions
	partSize int64

	// ctx is cancelled with the cause of the first failure, or when the writer is done.
	ctx    context.Context
	cancel context.CancelCauseFunc

	// buf is the part currently being filled, or nil if none has been started.
	buf []byte
	// nextPart is the part number that buf will be uploaded as.
	nextPart int

	freeBufs chan []byte
	inFlight chan struct{}
	wg       sync.WaitGroup

	// mu guards parts, which background part uploads write ETags into.
	mu    sync.Mutex
	parts []api.CompletedPart

	state  uploadWriterState
	result UploadResult
}

// CreateMultipartWriter starts a multipart upload and returns a MultipartWriter for writing the object's content.
// Use it when the size of the content is not known in advance; otherwise, Client.CreateUploadWriter or Client.Upload
// avoid buffering.
//
// ctx applies to the whole upload, not just this call: cancelling it fails the writer.
//
// Note that the upload is always multipart, even for small objects.
// The exception is an empty object: since some servers reject empty parts, it is uploaded with a single PutObject
// request when the writer is closed, and the multipart upload is discarded.
//
// opts may be nil.
func (c *Client) CreateMultipartWriter(
	ctx context.Context,
	bucket string,
	key string,
	opts *UploadWriterOptions,
) (*MultipartWriter, error) {
	if opts == nil {
		opts = &UploadWriterOptions{}
	}

	concurrency := opts.Concurrency
	if concurrency <= 0 {
		concurrency = c.concurrency
	}

	created, err := c.api.CreateMultipartUpload(ctx, &api.CreateMultipartUploadInput{
		Bucket:       bucket,
		Key:          key,
		ContentType:  opts.ContentType,
		Metadata:     opts.Metadata,
		SseC:         opts.SseC,
		ExtraHeaders: opts.ExtraHeaders,
	})
	if err != nil {
		return nil, err
	}

	wctx, cancel := context.WithCancelCause(ctx)

	return &MultipartWriter{
		c:        c,
		bucket:   bucket,
		key:      key,
		uploadId: created.UploadId,
		opts:     opts.UploadOptions,
		partSize: opts.partSize(c),
		ctx:      wctx,
		cancel:   cancel,
		nextPart: 1,
		freeBufs: make(chan []byte, concurrency+1),
		inFlight: make(chan struct{}, concurrency),
	}, nil
}

// UploadId returns the ID of the underlying multipart upload.
func (w *MultipartWriter) UploadId() string {
	return w.uploadId
}

// Result returns the result of the upload.
// It is only meaningful after Close has returned nil.
func (w *MultipartWriter) Result() UploadResult {
	return w.result
}

// Write buffers p, uploading parts as they fill up.
// It blocks while the maximum number of parts are being uploaded.
func (w *MultipartWriter) Write(p []byte) (int, error) {
	if err := w.state.err(); err != nil {
		return 0, err
	}
	if w.ctx.Err() != nil {
		return 0, context.Cause(w.ctx)
	}

	written := 0
	for len(p) > 0 {
		// A full part is only uploaded once more data arrives, so the last part is never empty unless the whole
		// object is.
		if int64(len(w.buf)) == w.partSize {
			if w.nextPart >= api.MaxParts {
				w.cancel(errWriterTooLarge)
				return written, errWriterTooLarge
			}
			if err := w.flush(); err != nil {
				return written, err
			}
		}
		if w.buf == nil {
			w.buf = w.takeBuf()
		}

		n := copy(w.buf[len(w.buf):cap(w.buf)], p)
		w.buf = w.buf[:len(w.buf)+n]
		p = p[n:]
		written += n
	}

	return written, nil
}

// takeBuf returns an empty part buffer, reusing one from a finished part upload if possible.
func (w *MultipartWriter) takeBuf() []byte {
	select {
	case b := <-w.freeBufs:
		return b
	default:
		return make([]byte, 0, w.partSize)
	}
}

// flush starts uploading buf as the next part, waiting for an upload slot if necessary.
func (w *MultipartWriter) flush() error {
	if w.ctx.Err() != nil {
		return context.Cause(w.ctx)
	}

	select {
	case w.inFlight <- struct{}{}:
	case <-w.ctx.Done():
		return context.Cause(w.ctx)
	}

	buf, num := w.buf, w.nextPart
	w.buf = nil
	w.nextPart++

	w.mu.Lock()
	w.parts = append(w.parts, api.CompletedPart{PartNumber: num})
	w.mu.Unlock()

	w.wg.Go(func() {
		defer func() {
			// The buffer is returned before the slot is released, so no more than Concurrency+1 buffers exist.
			if cap(buf) > 0 {
				w.freeBufs <- buf[:0]
			}
			<-w.inFlight
		}()

		out, err := w.c.api.UploadPart(w.ctx, &api.UploadPartInput{
			Bucket:        w.bucket,
			Key:           w.key,
			UploadId:      w.uploadId,
			PartNumber:    num,
			Body:          bytes.NewReader(buf),
			ContentLength: int64(len(buf)),
			SseC:          w.opts.SseC,
			ExtraHeaders:  w.opts.ExtraHeaders,
		})
		if err != nil {
			w.cancel(fmt.Errorf("s3: uploading part %d: %w", num, err))
			return
		}

		w.mu.Lock()
		w.parts[num-1].ETag = out.ETag
		w.mu.Unlock()
	})

	return nil
}

// Close uploads the remaining buffered data and completes the upload.
// If anything fails, the upload is aborted and the error is returned.
// Calling Close again, or after AbortUpload, returns an error.
func (w *MultipartWriter) Close() error {
	if err := w.state.err(); err != nil {
		return err
	}
	w.state = writerClosed

	if w.nextPart == 1 && len(w.buf) == 0 {
		return w.closeEmpty()
	}

	if err := w.complete(); err != nil {
		return withAbortErr(err, w.abort())
	}

	w.cancel(errWriterClosed)
	return nil
}

// closeEmpty discards the unused multipart upload and uploads an empty object with PutObject instead.
// This is necessary because some servers reject empty parts.
// The multipart upload is discarded first because some servers also discard it themselves once an object is put at
// the same key, which would make aborting it afterward fail.
func (w *MultipartWriter) closeEmpty() error {
	if w.ctx.Err() != nil {
		return withAbortErr(context.Cause(w.ctx), w.abort())
	}

	// No parts have been uploaded, so there is nothing to wait for before aborting.
	if err := w.c.abortMultipart(w.ctx, w.bucket, w.key, w.uploadId, w.opts); err != nil {
		w.cancel(err)
		return err
	}

	out, err := w.c.api.PutObject(w.ctx, &api.PutObjectInput{
		Bucket:       w.bucket,
		Key:          w.key,
		ContentType:  w.opts.ContentType,
		Metadata:     w.opts.Metadata,
		SseC:         w.opts.SseC,
		ExtraHeaders: w.opts.ExtraHeaders,
	})
	if err != nil {
		w.cancel(err)
		return err
	}

	w.result = UploadResult{ETag: out.ETag}
	w.cancel(errWriterClosed)
	return nil
}

func (w *MultipartWriter) complete() error {
	// Upload the last part, which is never empty because Close handles empty objects separately.
	err := w.flush()
	w.wg.Wait()
	if err != nil {
		return err
	}
	if w.ctx.Err() != nil {
		return context.Cause(w.ctx)
	}

	out, err := w.c.api.CompleteMultipartUpload(w.ctx, &api.CompleteMultipartUploadInput{
		Bucket:       w.bucket,
		Key:          w.key,
		UploadId:     w.uploadId,
		Parts:        w.parts,
		ExtraHeaders: w.opts.ExtraHeaders,
	})
	if err != nil {
		return err
	}

	w.result = UploadResult{ETag: out.ETag}
	return nil
}

// AbortUpload stops the upload and discards any parts uploaded so far.
// It does nothing if the writer has already been closed or aborted, so it is safe to defer.
func (w *MultipartWriter) AbortUpload() error {
	if w.state != writerOpen {
		return nil
	}
	w.state = writerAborted

	return w.abort()
}

func (w *MultipartWriter) abort() error {
	w.cancel(errWriterAborted)
	w.wg.Wait()

	return w.c.abortMultipart(w.ctx, w.bucket, w.key, w.uploadId, w.opts)
}
