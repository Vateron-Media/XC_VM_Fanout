package clusteragent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

type ioZeroReader struct{ left int64 }

func (r *ioZeroReader) Read(b []byte) (int, error) {
	if r.left == 0 {
		return 0, io.EOF
	}
	n := len(b)
	if int64(n) > r.left {
		n = int(r.left)
	}
	clear(b[:n])
	r.left -= int64(n)
	return n, nil
}

func ioResponse(code int, body io.Reader, length int64) *http.Client {
	return &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: code, Header: http.Header{}, Body: io.NopCloser(body), ContentLength: length}, nil
	})}
}

func TestCoverageIOSelfHealRequests(t *testing.T) {
	ctx := context.Background()
	hc := ioResponse(200, strings.NewReader("[]"), 2)
	if _, err := listReleases(ctx, hc, ":bad", "stable"); err == nil {
		t.Fatal("bad releases URL")
	}
	hc = ioResponse(200, ioBadReader{}, -1)
	if _, err := listReleases(ctx, hc, "http://github/releases", "stable"); err == nil {
		t.Fatal("read failure ignored")
	}
	hc = ioResponse(200, strings.NewReader("{"), 1)
	if _, err := listReleases(ctx, hc, "http://github/releases", "stable"); err == nil {
		t.Fatal("bad json ignored")
	}
	if _, err := ghGet(ctx, hc, ":bad"); err == nil {
		t.Fatal("bad GET URL")
	}
	hc = &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) { return nil, os.ErrPermission })}
	if _, err := listReleases(ctx, hc, "http://github/releases", "stable"); err == nil {
		t.Fatal("transport failure ignored")
	}
	if _, err := ghGet(ctx, hc, "http://github/asset"); err == nil {
		t.Fatal("transport failure ignored")
	}
	if err := fetchAsset(ctx, hc, "http://github", "asset", "", filepath.Join(t.TempDir(), "asset")); err == nil {
		t.Fatal("asset transport failure ignored")
	}
	hc = ioResponse(500, strings.NewReader("error"), 5)
	if _, err := ghGet(ctx, hc, "http://github/asset"); err == nil {
		t.Fatal("HTTP failure ignored")
	}
}

func TestCoverageIOSelfHealDownloadBounds(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	dest := filepath.Join(dir, "asset")
	sum := sha256.Sum256([]byte("asset"))
	digest := hex.EncodeToString(sum[:])
	hc := ioResponse(200, strings.NewReader(""), maxSelfHealAssetBytes+1)
	if err := fetchAsset(ctx, hc, "http://github", "asset", digest, dest); err == nil {
		t.Fatal("large Content-Length accepted")
	}
	hc = ioResponse(200, strings.NewReader("asset"), 5)
	if err := fetchAsset(ctx, hc, "http://github", "asset", digest, filepath.Join(dir, "missing", "asset")); err == nil {
		t.Fatal("open failure ignored")
	}
	hc = ioResponse(200, ioBadReader{}, -1)
	if err := fetchAsset(ctx, hc, "http://github", "asset", digest, dest); err == nil {
		t.Fatal("read failure ignored")
	}
	if _, err := os.Stat(dest + ".part"); !os.IsNotExist(err) {
		t.Fatal("failed download retained")
	}
	if err := os.Mkdir(dest, 0700); err != nil {
		t.Fatal(err)
	}
	hc = ioResponse(200, strings.NewReader("asset"), 5)
	if err := fetchAsset(ctx, hc, "http://github", "asset", digest, dest); err == nil {
		t.Fatal("rename failure ignored")
	}
	if err := os.Remove(dest); err != nil {
		t.Fatal(err)
	}
	// Exercise the real stream bound without allocating a 256 MiB temporary file.
	if err := os.Symlink(os.DevNull, dest+".part"); err != nil {
		t.Fatal(err)
	}
	reader := &ioZeroReader{left: maxSelfHealAssetBytes + 8}
	hc = ioResponse(200, reader, -1)
	if err := fetchAsset(ctx, hc, "http://github", "asset", digest, dest); err == nil {
		t.Fatal("stream without Content-Length exceeded bound")
	}
	if reader.left != 7 {
		t.Fatalf("read beyond bound: %d bytes left", reader.left)
	}
	if _, err := os.Stat(dest + ".part"); !os.IsNotExist(err) {
		t.Fatal("oversized download retained")
	}
}

func TestCoverageIOSelfHealInstallFailures(t *testing.T) {
	dir := t.TempDir()
	src, dst := filepath.Join(dir, "src"), filepath.Join(dir, "dst")
	if err := linkOrCopy(src, dst); err == nil {
		t.Fatal("missing source copied")
	}
	ioWrite(t, src, "binary")
	ioWrite(t, dst, "old")
	if err := linkOrCopy(src, dst); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(dst); err != nil || string(b) != "binary" {
		t.Fatal(string(b), err)
	}
	if err := linkOrCopy(src, dir); err == nil {
		t.Fatal("directory destination accepted")
	}
	if err := linkOrCopy(dir, dst); err == nil {
		t.Fatal("directory source copied")
	}
	if err := installFanout(dir, filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing fanout installed")
	}
	if err := os.Mkdir(filepath.Join(dir, "xc_fanout"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := installFanout(dir, src); err == nil {
		t.Fatal("directory fanout target overwritten")
	}
	if err := installAgentBinary(dst, filepath.Join(dir, "missing"), false); err == nil {
		t.Fatal("missing agent installed")
	}
	// A directory rollback target cannot be replaced with a hardlink or copy.
	if err := os.Mkdir(dst+".prev", 0700); err != nil {
		t.Fatal(err)
	}
	ioWrite(t, filepath.Join(dst+".prev", "keep"), "data")
	if err := installAgentBinary(dst, src, false); err == nil {
		t.Fatal("rollback failure ignored")
	}
	if err := os.RemoveAll(dst + ".prev"); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(dst); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(dst, 0700); err != nil {
		t.Fatal(err)
	}
	// The target directory has no replacement; rollback link/copy must fail.
	if err := installAgentBinary(dst, src, false); err == nil {
		t.Fatal("directory agent target accepted")
	}
}

func TestCoverageIOSelfHealLoop(t *testing.T) {
	a := &Agent{}
	if err := a.selfHeal(context.Background()); err != nil {
		t.Fatal(err)
	}
	a.RunSelfHeal(context.Background())
	old := SelfHealEvery
	SelfHealEvery = time.Nanosecond
	defer func() { SelfHealEvery = old }()
	ctx, cancel := context.WithCancel(context.Background())
	logs := 0
	a.SelfHealRepo = "trusted/required"
	a.Logf = func(string, ...any) {
		logs++
		if logs == 2 {
			cancel()
		}
	}
	a.RunSelfHeal(ctx)
	if logs < 2 {
		t.Fatal("self-heal loop did not tick")
	}
}
