package test

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	client "pkg.termer.net/micro-s3"
)

// oddChunk is a write size that does not divide the part size, so writes straddle part boundaries.
const oddChunk = 777_777

// writeChunks copies r into w in oddChunk-sized writes.
func writeChunks(t *testing.T, w io.Writer, r io.Reader) {
	t.Helper()
	buf := make([]byte, oddChunk)
	for {
		n, err := io.ReadFull(r, buf)
		if n > 0 {
			if _, werr := w.Write(buf[:n]); werr != nil {
				t.Fatalf("Write: %v", werr)
			}
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			return
		}
		if err != nil {
			t.Fatal(err)
		}
	}
}

// checkParts checks that an ETag is that of a multipart upload with the specified number of parts, or of a
// single-request upload if parts is 0.
func checkParts(t *testing.T, etag string, parts int) {
	t.Helper()
	etag = strings.Trim(etag, `"`)
	if parts == 0 {
		if etag == "" || strings.Contains(etag, "-") {
			t.Errorf("ETag = %q, want a single-request upload", etag)
		}
		return
	}
	if !strings.HasSuffix(etag, "-"+strconv.Itoa(parts)) {
		t.Errorf("multipart ETag = %q, want %d parts", etag, parts)
	}
}

func checkNotExists(t *testing.T, c *client.Client, key string) {
	t.Helper()
	ok, err := c.Exists(context.Background(), env.Bucket, key, nil)
	if err != nil {
		t.Fatal(err)
	}
	if ok {
		t.Errorf("object %q exists after failed or aborted upload", key)
	}
}

// failPartTransport rejects UploadPart requests for one part number without reading their bodies.
type failPartTransport struct {
	part int
}

func (f failPartTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.URL.Query().Get("partNumber") == strconv.Itoa(f.part) {
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return &http.Response{
			StatusCode: http.StatusInternalServerError,
			Header:     http.Header{},
			Body:       io.NopCloser(strings.NewReader("")),
			Request:    r,
		}, nil
	}
	return http.DefaultTransport.RoundTrip(r)
}

func newFailingClient(t *testing.T, part int, opts ...client.Option) *client.Client {
	t.Helper()
	cfg := env.Config()
	cfg.HttpClient = &http.Client{Transport: failPartTransport{part: part}}
	c, err := client.New(cfg, opts...)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

type abortDeadlineTransport struct {
	deadline time.Time
}

func (a *abortDeadlineTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if r.Method == http.MethodDelete && r.URL.Query().Has("uploadId") {
		a.deadline, _ = r.Context().Deadline()
	}
	return http.DefaultTransport.RoundTrip(r)
}

// errAtEnd yields the content of r, then fails instead of returning io.EOF.
type errAtEnd struct {
	r   io.Reader
	err error
}

func (e *errAtEnd) Read(p []byte) (int, error) {
	n, err := e.r.Read(p)
	if err == io.EOF {
		return n, e.err
	}
	return n, err
}

func TestClientUploadExtraBytes(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)
	const extra = 10

	cases := []struct {
		name string
		size int64
		// plain hides io.ReaderAt, forcing sequential part reads.
		plain bool
	}{
		{"single", 100, true},
		{"sequential", 12*mib + 3, true},
		{"parallel", 12*mib + 3, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, append(multipartOpts, client.WithConcurrency(3))...)
			seed := byte(20 + i)
			key := p + tc.name

			br := bytes.NewReader(append(genBytes(seed, tc.size), make([]byte, extra)...))
			var r io.Reader = br
			if tc.plain {
				r = onlyReader{br}
			}

			if _, err := c.Upload(ctx, env.Bucket, key, r, tc.size, nil); err != nil {
				t.Fatalf("Upload: %v", err)
			}
			if br.Len() != extra {
				t.Errorf("%d bytes left unread, want %d", br.Len(), extra)
			}
			checkDownload(t, c, key, seed, tc.size, nil)
		})
	}
}

func TestClientUploadUnknownSize(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)

	cases := []struct {
		name  string
		size  int64
		parts int // 0 for a single-request upload
		plain bool
	}{
		{"empty", 0, 0, true},
		{"small", 100, 1, true},
		{"one-part", 5 * mib, 1, true},
		{"multi-plain", 17*mib + 123, 4, true},
		{"multi-readerat", 17*mib + 123, 4, false},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, append(multipartOpts, client.WithConcurrency(3))...)
			seed := byte(30 + i)
			key := p + tc.name

			var r io.Reader = newGenReader(seed, tc.size)
			if !tc.plain {
				r = bytes.NewReader(genBytes(seed, tc.size))
			}

			res, err := c.Upload(ctx, env.Bucket, key, r, client.UnknownSize, nil)
			if err != nil {
				t.Fatalf("Upload: %v", err)
			}
			checkParts(t, res.ETag, tc.parts)
			checkDownload(t, c, key, seed, tc.size, nil)
			noUploadsLeft(t, c, key)
		})
	}
}

func TestClientUploadUnknownSizeErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)

	t.Run("read-error", func(t *testing.T) {
		t.Parallel()
		c := newClient(t, multipartOpts...)
		key := p + "read-error"
		readErr := errors.New("read failed")

		r := &errAtEnd{r: newGenReader(40, 12*mib), err: readErr}
		_, err := c.Upload(ctx, env.Bucket, key, r, client.UnknownSize, nil)
		if !errors.Is(err, readErr) {
			t.Fatalf("Upload error = %v, want %v", err, readErr)
		}
		noUploadsLeft(t, c, key)
		checkNotExists(t, c, key)
	})
	t.Run("canceled", func(t *testing.T) {
		t.Parallel()
		c := newClient(t, multipartOpts...)
		key := p + "canceled"

		cctx, cancel := context.WithCancel(ctx)
		r := &cancelAfter{r: newGenReader(41, 20*mib), n: 8 * mib, cancel: cancel}
		_, err := c.Upload(cctx, env.Bucket, key, r, client.UnknownSize, nil)
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("Upload error = %v, want context.Canceled", err)
		}
		noUploadsLeft(t, c, key)
		checkNotExists(t, c, key)
	})
	t.Run("nil-reader", func(t *testing.T) {
		t.Parallel()
		c := newClient(t)
		if _, err := c.Upload(ctx, env.Bucket, p+"nil", nil, client.UnknownSize, nil); err == nil {
			t.Fatal("Upload with nil reader and unknown size succeeded")
		}
	})
}

func TestClientUploadAbortTimeout(t *testing.T) {
	t.Parallel()
	const abortTimeout = 5 * time.Second
	opts := &client.UploadOptions{AbortTimeout: abortTimeout}
	failedReader := &errAtEnd{r: strings.NewReader(""), err: errors.New("read failed")}

	cases := []struct {
		name        string
		content     io.Reader
		size        int64
		opts        *client.UploadOptions
		wantTimeout time.Duration
		wantError   bool
	}{
		{"default", strings.NewReader(""), client.UnknownSize, &client.UploadOptions{}, time.Minute, false},
		{"failed-sized-upload", strings.NewReader(""), 1, opts, abortTimeout, true},
		{"failed-unknown-size-upload", failedReader, client.UnknownSize, opts, abortTimeout, true},
		{"empty-unknown-size-upload", strings.NewReader(""), client.UnknownSize, opts, abortTimeout, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			transport := &abortDeadlineTransport{}
			cfg := env.Config()
			cfg.HttpClient = &http.Client{Transport: transport}
			c, err := client.New(cfg, client.WithMultipartThreshold(0))
			if err != nil {
				t.Fatal(err)
			}
			key := prefix(t) + "upload"

			started := time.Now()
			_, err = c.Upload(context.Background(), env.Bucket, key, tc.content, tc.size, tc.opts)
			finished := time.Now()
			if (err != nil) != tc.wantError {
				t.Fatalf("Upload error = %v, want error: %t", err, tc.wantError)
			}
			if transport.deadline.IsZero() {
				t.Fatal("multipart abort request did not have a deadline")
			}
			if transport.deadline.Before(started.Add(tc.wantTimeout)) || transport.deadline.After(finished.Add(tc.wantTimeout)) {
				t.Errorf("abort deadline = %v, want %v after cleanup started", transport.deadline, tc.wantTimeout)
			}
			noUploadsLeft(t, c, key)
		})
	}
}

func TestClientMultipartWriter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)

	cases := []struct {
		name  string
		size  int64
		parts int // 0 for a single-request upload
	}{
		{"empty", 0, 0},
		{"one-byte", 1, 1},
		{"exact-part", 5 * mib, 1},
		{"part-plus-one", 5*mib + 1, 2},
		{"multi", 17*mib + 123, 4},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t)
			seed := byte(50 + i)
			key := p + tc.name

			w, err := c.CreateMultipartWriter(ctx, env.Bucket, key, &client.UploadWriterOptions{
				UploadOptions: client.UploadOptions{ContentType: "application/x-test"},
				PartSize:      5 * mib,
				Concurrency:   3,
			})
			if err != nil {
				t.Fatalf("CreateMultipartWriter: %v", err)
			}
			defer func() {
				_ = w.AbortUpload()
			}()

			writeChunks(t, w, newGenReader(seed, tc.size))
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}
			if err := w.AbortUpload(); err != nil {
				t.Errorf("AbortUpload after Close: %v", err)
			}
			if err := w.Close(); err == nil {
				t.Error("second Close succeeded")
			}

			checkParts(t, w.Result().ETag, tc.parts)
			checkDownload(t, c, key, seed, tc.size, nil)
			noUploadsLeft(t, c, key)

			info, err := c.Stat(ctx, env.Bucket, key, nil)
			if err != nil {
				t.Fatal(err)
			}
			if info.ContentType != "application/x-test" {
				t.Errorf("ContentType = %q, want application/x-test", info.ContentType)
			}
		})
	}
}

func TestClientMultipartWriterAbort(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	c := newClient(t)
	key := prefix(t) + "aborted"

	w, err := c.CreateMultipartWriter(ctx, env.Bucket, key, &client.UploadWriterOptions{PartSize: 5 * mib})
	if err != nil {
		t.Fatalf("CreateMultipartWriter: %v", err)
	}
	writeChunks(t, w, newGenReader(60, 12*mib))

	if err := w.AbortUpload(); err != nil {
		t.Fatalf("AbortUpload: %v", err)
	}
	if err := w.AbortUpload(); err != nil {
		t.Errorf("second AbortUpload: %v", err)
	}
	if _, err := w.Write([]byte("x")); err == nil {
		t.Error("Write after AbortUpload succeeded")
	}
	if err := w.Close(); err == nil {
		t.Error("Close after AbortUpload succeeded")
	}
	noUploadsLeft(t, c, key)
	checkNotExists(t, c, key)
}

func TestClientMultipartWriterCanceled(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	key := prefix(t) + "canceled"

	ctx, cancel := context.WithCancel(context.Background())
	w, err := c.CreateMultipartWriter(ctx, env.Bucket, key, &client.UploadWriterOptions{PartSize: 5 * mib})
	if err != nil {
		t.Fatalf("CreateMultipartWriter: %v", err)
	}
	writeChunks(t, w, newGenReader(61, 7*mib))
	cancel()

	if _, err := w.Write([]byte("x")); !errors.Is(err, context.Canceled) {
		t.Errorf("Write error = %v, want context.Canceled", err)
	}
	if err := w.Close(); !errors.Is(err, context.Canceled) {
		t.Errorf("Close error = %v, want context.Canceled", err)
	}
	noUploadsLeft(t, c, key)
	checkNotExists(t, c, key)
}

func TestClientMultipartWriterPartFailure(t *testing.T) {
	t.Parallel()
	c := newFailingClient(t, 2)
	key := prefix(t) + "failed"

	w, err := c.CreateMultipartWriter(context.Background(), env.Bucket, key, &client.UploadWriterOptions{
		PartSize:    5 * mib,
		Concurrency: 2,
	})
	if err != nil {
		t.Fatalf("CreateMultipartWriter: %v", err)
	}

	// The failure surfaces in a later Write, or at the latest in Close.
	r := newGenReader(62, 30*mib)
	buf := make([]byte, mib)
	var writeErr error
	for writeErr == nil {
		n, rerr := r.Read(buf)
		if rerr != nil {
			break
		}
		_, writeErr = w.Write(buf[:n])
	}
	closeErr := w.Close()
	if closeErr == nil {
		t.Fatal("Close succeeded despite a failed part")
	}
	if writeErr != nil && !strings.Contains(writeErr.Error(), "part 2") {
		t.Errorf("Write error = %v, want it to mention part 2", writeErr)
	}
	noUploadsLeft(t, c, key)
	checkNotExists(t, c, key)
}

// TestClientMultipartWriterMemory is deliberately not parallel so that other tests don't skew the allocation count.
func TestClientMultipartWriterMemory(t *testing.T) {
	c := newClient(t)
	key := prefix(t) + "big"
	size := int64(64 * mib)
	const partSize, concurrency = 5 * mib, 2

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	w, err := c.CreateMultipartWriter(context.Background(), env.Bucket, key, &client.UploadWriterOptions{
		PartSize:    partSize,
		Concurrency: concurrency,
	})
	if err != nil {
		t.Fatalf("CreateMultipartWriter: %v", err)
	}
	writeChunks(t, w, newGenReader(63, size))
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	limit := uint64((concurrency+1)*partSize + 4*mib)
	t.Logf("allocated %d KiB while uploading %d MiB", allocated>>10, size>>20)
	if allocated > limit {
		t.Errorf("MultipartWriter allocated %d bytes, want at most %d", allocated, limit)
	}
	checkDownload(t, c, key, 63, size, nil)
}

func TestClientUploadWriter(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)

	cases := []struct {
		name  string
		size  int64
		parts int // 0 for a single-request upload
	}{
		{"empty", 0, 0},
		{"small", 100, 0},
		{"threshold", 5 * mib, 0},
		{"multi", 17*mib + 123, 4},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, multipartOpts...)
			seed := byte(70 + i)
			key := p + tc.name

			w, err := c.CreateUploadWriter(ctx, env.Bucket, key, tc.size, nil)
			if err != nil {
				t.Fatalf("CreateUploadWriter: %v", err)
			}
			defer func() {
				_ = w.AbortUpload()
			}()
			if _, ok := w.(*client.MultipartWriter); ok {
				t.Error("CreateUploadWriter with a known size returned a MultipartWriter")
			}

			writeChunks(t, w, newGenReader(seed, tc.size))
			if err := w.Close(); err != nil {
				t.Fatalf("Close: %v", err)
			}

			checkParts(t, w.Result().ETag, tc.parts)
			checkDownload(t, c, key, seed, tc.size, nil)
		})
	}
}

func TestClientUploadWriterUnknownSize(t *testing.T) {
	t.Parallel()
	c := newClient(t)
	key := prefix(t) + "unknown"

	w, err := c.CreateUploadWriter(context.Background(), env.Bucket, key, client.UnknownSize, nil)
	if err != nil {
		t.Fatalf("CreateUploadWriter: %v", err)
	}
	if _, ok := w.(*client.MultipartWriter); !ok {
		t.Errorf("CreateUploadWriter with unknown size returned %T, want *client.MultipartWriter", w)
	}

	writeChunks(t, w, newGenReader(80, 100))
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}
	checkDownload(t, c, key, 80, 100, nil)
}

func TestClientUploadWriterErrors(t *testing.T) {
	t.Parallel()
	ctx := context.Background()
	p := prefix(t)

	for _, size := range []int64{100, 12 * mib} {
		name := "single"
		if size > 5*mib {
			name = "multipart"
		}

		t.Run("overflow-"+name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, multipartOpts...)
			key := p + "overflow-" + name

			w, err := c.CreateUploadWriter(ctx, env.Bucket, key, size, nil)
			if err != nil {
				t.Fatalf("CreateUploadWriter: %v", err)
			}
			writeChunks(t, w, newGenReader(90, size-1))
			if _, err := w.Write([]byte("xy")); err == nil {
				t.Fatal("Write past the declared size succeeded")
			}
			if _, err := w.Write([]byte("x")); err == nil {
				t.Error("Write after a failed Write succeeded")
			}
			if err := w.Close(); err == nil {
				t.Error("Close after a failed Write succeeded")
			}
			noUploadsLeft(t, c, key)
			checkNotExists(t, c, key)
		})

		t.Run("short-"+name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, multipartOpts...)
			key := p + "short-" + name

			w, err := c.CreateUploadWriter(ctx, env.Bucket, key, size, nil)
			if err != nil {
				t.Fatalf("CreateUploadWriter: %v", err)
			}
			writeChunks(t, w, newGenReader(91, size-10))
			if err := w.Close(); err == nil {
				t.Fatal("Close after a short write succeeded")
			}
			noUploadsLeft(t, c, key)
			checkNotExists(t, c, key)
		})

		t.Run("abort-"+name, func(t *testing.T) {
			t.Parallel()
			c := newClient(t, multipartOpts...)
			key := p + "abort-" + name

			w, err := c.CreateUploadWriter(ctx, env.Bucket, key, size, nil)
			if err != nil {
				t.Fatalf("CreateUploadWriter: %v", err)
			}
			writeChunks(t, w, newGenReader(92, size/2))
			if err := w.AbortUpload(); err != nil {
				t.Fatalf("AbortUpload: %v", err)
			}
			if err := w.Close(); err == nil {
				t.Error("Close after AbortUpload succeeded")
			}
			noUploadsLeft(t, c, key)
			checkNotExists(t, c, key)
		})
	}

	t.Run("part-failure", func(t *testing.T) {
		t.Parallel()
		c := newFailingClient(t, 2, multipartOpts...)
		key := p + "part-failure"

		w, err := c.CreateUploadWriter(ctx, env.Bucket, key, 17*mib, nil)
		if err != nil {
			t.Fatalf("CreateUploadWriter: %v", err)
		}

		r := newGenReader(93, 17*mib)
		buf := make([]byte, mib)
		var writeErr error
		for writeErr == nil {
			n, rerr := r.Read(buf)
			if rerr != nil {
				break
			}
			_, writeErr = w.Write(buf[:n])
		}
		if writeErr == nil || !strings.Contains(writeErr.Error(), "part 2") {
			t.Errorf("Write error = %v, want it to mention part 2", writeErr)
		}
		if err := w.Close(); err == nil {
			t.Error("Close succeeded despite a failed part")
		}
		noUploadsLeft(t, c, key)
		checkNotExists(t, c, key)
	})
}

// TestClientUploadWriterNoBuffering is deliberately not parallel so that other tests don't skew the allocation
// count.
func TestClientUploadWriterNoBuffering(t *testing.T) {
	c := newClient(t, multipartOpts...)
	key := prefix(t) + "big"
	size := int64(128 * mib)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)

	w, err := c.CreateUploadWriter(context.Background(), env.Bucket, key, size, nil)
	if err != nil {
		t.Fatalf("CreateUploadWriter: %v", err)
	}
	if _, err := io.Copy(w, onlyReader{newGenReader(94, size)}); err != nil {
		t.Fatalf("Copy: %v", err)
	}
	if err := w.Close(); err != nil {
		t.Fatalf("Close: %v", err)
	}

	runtime.ReadMemStats(&after)
	allocated := after.TotalAlloc - before.TotalAlloc
	t.Logf("allocated %d KiB while uploading %d MiB", allocated>>10, size>>20)
	if allocated > 4*mib {
		t.Errorf("UploadWriter allocated %d bytes for a %d byte object; it appears to buffer", allocated, size)
	}
	checkDownload(t, c, key, 94, size, nil)
}
