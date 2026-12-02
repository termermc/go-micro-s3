package test

import (
	"bytes"
	"context"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
)

// TestExample builds the example program, runs it against the Garage
// instance, and checks that it exits successfully and uploads the file.
func TestExample(t *testing.T) {
	dir := t.TempDir()

	bin := filepath.Join(dir, "example")
	build := exec.Command("go", "build", "-o", bin, ".")
	build.Dir = filepath.Join("..", "example")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("building example: %v\n%s", err, out)
	}

	content := []byte("example avatar " + randomHex(16))
	name := "avatar-" + randomHex(4) + ".jpg"
	file := filepath.Join(dir, name)
	if err := os.WriteFile(file, content, 0o600); err != nil {
		t.Fatal(err)
	}

	bucket := bucketName()
	c := newClient(t)
	ctx := context.Background()
	t.Cleanup(func() {
		_ = c.Delete(ctx, bucket, name, nil)
		_ = c.DeleteBucket(ctx, bucket, nil)
	})

	run := exec.Command(bin, bucket, file)
	run.Env = append(os.Environ(),
		"AWS_ENDPOINT="+env.Endpoint,
		"AWS_REGION="+env.Region,
		"AWS_ACCESS_KEY_ID="+env.AccessKey,
		"AWS_SECRET_ACCESS_KEY="+env.SecretKey,
	)
	out, err := run.CombinedOutput()
	if err != nil {
		t.Fatalf("running example: %v\n%s", err, out)
	}
	if !strings.Contains(string(out), "ETag: ") {
		t.Errorf("example output missing ETag line:\n%s", out)
	}

	body, _, err := c.GetObject(ctx, bucket, name, nil)
	if err != nil {
		t.Fatalf("GetObject: %v", err)
	}
	defer body.Close()
	got, err := io.ReadAll(body)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(got, content) {
		t.Errorf("uploaded content = %q, want %q", got, content)
	}
}
