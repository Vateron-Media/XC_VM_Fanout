package clusteragent

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func extraFfmpegArchive(t *testing.T, data []byte) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), "data.gz")
	var b bytes.Buffer
	g := gzip.NewWriter(&b)
	if _, err := g.Write(data); err != nil {
		t.Fatal(err)
	}
	if err := g.Close(); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b.Bytes(), 0600); err != nil {
		t.Fatal(err)
	}
	return p
}

func TestCoverageIOExtraFfmpegReadAndDownloadFailures(t *testing.T) {
	ctx := context.Background()
	good := func(body io.Reader) *http.Client {
		return &http.Client{Transport: ioRoundTrip(func(*http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: 200, Body: io.NopCloser(body), Header: make(http.Header)}, nil
		})}
	}
	if ffmpegBinDir("/node/") != "/node/bin/ffmpeg_bin/" {
		t.Fatal("wrong bin directory")
	}
	if _, err := ffmpegAssetMD5(ctx, good(ioBadReader{}), "https://fixture/hashes", "x"); err == nil {
		t.Fatal("ignored hashes read error")
	}
	if _, err := ffmpegAssetMD5(ctx, good(strings.NewReader("")), ":bad", "x"); err == nil {
		t.Fatal("ignored URL error")
	}
	base := t.TempDir()
	dest := filepath.Join(base, "archive")
	sum := md5.Sum([]byte("data"))
	digest := hex.EncodeToString(sum[:])
	if err := fetchFfmpegArchive(ctx, good(strings.NewReader("data")), ":bad", "x", digest, dest); err == nil {
		t.Fatal("bad URL accepted")
	}
	if err := fetchFfmpegArchive(ctx, good(strings.NewReader("data")), "https://fixture", "x", digest, filepath.Join(dest, "missing", "archive")); err == nil {
		t.Fatal("missing parent accepted")
	}
	if err := fetchFfmpegArchive(ctx, good(ioBadReader{}), "https://fixture", "x", digest, dest); err == nil {
		t.Fatal("read failure accepted")
	}
	original := ffmpegClose
	defer func() { ffmpegClose = original }()
	ffmpegClose = func(f *os.File) error { f.Close(); return os.ErrPermission }
	if err := fetchFfmpegArchive(ctx, good(strings.NewReader("data")), "https://fixture", "x", digest, dest); err == nil {
		t.Fatal("close failure accepted")
	}
	ffmpegClose = original
	if err := os.Mkdir(dest, 0700); err != nil {
		t.Fatal(err)
	}
	if err := fetchFfmpegArchive(ctx, good(strings.NewReader("data")), "https://fixture", "x", digest, dest); err == nil {
		t.Fatal("rename failure accepted")
	}
	if _, err := os.Stat(dest + ".part"); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("partial download survives: %v", err)
	}
}

func TestCoverageIOExtraFfmpegExtractorFailures(t *testing.T) {
	dir := t.TempDir()
	block := filepath.Join(dir, "block")
	if err := os.WriteFile(block, nil, 0600); err != nil {
		t.Fatal(err)
	}
	if err := extractFfmpeg("missing", filepath.Join(block, "dir")); err == nil {
		t.Fatal("invalid output directory")
	}
	if err := extractFfmpeg("missing", filepath.Join(dir, "out")); err == nil {
		t.Fatal("missing archive")
	}
	if err := extractFfmpeg(block, filepath.Join(dir, "out")); err == nil {
		t.Fatal("invalid gzip")
	}
	for _, raw := range [][]byte{[]byte("broken tar header"), nil} {
		if err := extractFfmpeg(extraFfmpegArchive(t, raw), filepath.Join(t.TempDir(), "out")); err == nil {
			t.Fatal("invalid or empty tar")
		}
	}
	var b bytes.Buffer
	tw := tar.NewWriter(&b)
	if err := tw.WriteHeader(&tar.Header{Name: "ffmpeg", Mode: 0755, Size: 100, Typeflag: tar.TypeReg}); err != nil {
		t.Fatal(err)
	}
	// The declared body is absent; the extractor must report truncation.
	archive := extraFfmpegArchive(t, b.Bytes())
	if err := extractFfmpeg(archive, filepath.Join(t.TempDir(), "out")); err == nil {
		t.Fatal("truncated entry accepted")
	}
	good := filepath.Join(t.TempDir(), "good.tar.gz")
	writeFfmpegTarGz(t, good, "#!/bin/sh\necho 'ffmpeg version 7.1'\n", "#!/bin/sh\nexit 0\n")
	out := t.TempDir()
	if err := os.Mkdir(filepath.Join(out, "ffmpeg"), 0700); err != nil {
		t.Fatal(err)
	}
	if err := extractFfmpeg(good, out); err == nil {
		t.Fatal("output directory accepted as binary")
	}
	original := ffmpegClose
	defer func() { ffmpegClose = original }()
	ffmpegClose = func(f *os.File) error { f.Close(); return os.ErrPermission }
	if err := extractFfmpeg(good, t.TempDir()); err == nil {
		t.Fatal("ignored extracted file close failure")
	}
	ffmpegClose = original
	var special bytes.Buffer
	tarWriter := tar.NewWriter(&special)
	tarWriter.WriteHeader(&tar.Header{Name: "directory", Typeflag: tar.TypeDir, Mode: 0755})
	tarWriter.Close()
	if err := extractFfmpeg(extraFfmpegArchive(t, special.Bytes()), t.TempDir()); err == nil {
		t.Fatal("archive lacks binaries")
	}
}

func TestCoverageIOExtraFfmpegSwapRollback(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "good.tar.gz")
	writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1'\n", "#!/bin/sh\nexit 0\n")
	for _, failure := range []string{"old", "new", "none"} {
		t.Run(failure, func(t *testing.T) {
			base := t.TempDir()
			old := filepath.Join(base, "7.1")
			if err := os.Mkdir(old, 0700); err != nil {
				t.Fatal(err)
			}
			marker := filepath.Join(old, "kept")
			os.WriteFile(marker, []byte("old"), 0600)
			rename := ffmpegRename
			defer func() { ffmpegRename = rename }()
			ffmpegRename = func(from, to string) error {
				if failure == "old" && from == old || failure == "new" && strings.Contains(filepath.Base(from), ".new.") {
					return os.ErrPermission
				}
				return rename(from, to)
			}
			err := placeFfmpeg(archive, base, "7.1")
			if failure == "none" {
				if err != nil {
					t.Fatal(err)
				}
				if _, err := os.Stat(marker); !errors.Is(err, os.ErrNotExist) {
					t.Fatal("old build survived successful replacement")
				}
			} else {
				if err == nil {
					t.Fatal("swap failure ignored")
				}
				if b, err := os.ReadFile(marker); err != nil || string(b) != "old" {
					t.Fatalf("last known good lost: %q %v", b, err)
				}
			}
		})
	}
	if err := placeFfmpeg("missing", t.TempDir(), "7.1"); err == nil {
		t.Fatal("missing archive accepted")
	}
}

func TestCoverageIOExtraRefreshLabel(t *testing.T) {
	archive := filepath.Join(t.TempDir(), "good.tar.gz")
	writeFfmpegTarGz(t, archive, "#!/bin/sh\necho 'ffmpeg version 7.1'\n", "#!/bin/sh\nexit 0\n")
	blob, err := os.ReadFile(archive)
	if err != nil {
		t.Fatal(err)
	}
	sum := md5.Sum(blob)
	digest := hex.EncodeToString(sum[:])
	ctx := context.Background()
	for _, failure := range []string{"none", "hash", "mkdir", "fetch", "extract"} {
		t.Run(failure, func(t *testing.T) {
			client := ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.HasSuffix(r.URL.Path, "hashes.md5") {
					if failure == "hash" {
						http.Error(w, "absent", 404)
						return
					}
					expected := digest
					if failure == "extract" {
						badSum := md5.Sum([]byte("bad"))
						expected = hex.EncodeToString(badSum[:])
					}
					fmt.Fprintf(w, "%s  ffmpeg_7.1_debian_12.tar.gz\n", expected)
					return
				}
				if failure == "fetch" {
					http.Error(w, "absent", 404)
					return
				}
				if failure == "extract" {
					w.Write([]byte("bad"))
					return
				}
				w.Write(blob)
			}))
			base := t.TempDir()
			if failure == "mkdir" {
				file := filepath.Join(base, "block")
				os.WriteFile(file, nil, 0600)
				base = filepath.Join(file, "child")
			}
			changed, err := refreshLabel(ctx, client, "https://fixture", "https://fixture/hashes.md5", "v1", "7.1", "debian_12", base, true)
			if failure == "none" {
				if err != nil || !changed {
					t.Fatalf("refresh %t %v", changed, err)
				}
				if readFfmpegIndex(ffmpegIndexPath(base))["7.1"].MD5 != digest {
					t.Fatal("index not saved")
				}
			} else if failure == "hash" {
				if err != nil || changed {
					t.Fatal("missing asset changed build")
				}
			} else if err == nil {
				t.Fatal("failed refresh accepted")
			}
		})
	}
}

func TestCoverageIOExtraFfmpegRefreshLoop(t *testing.T) {
	oldRead, oldClient, oldEvery := ffmpegReadOSRelease, http.DefaultClient, ffmpegRefreshEvery
	defer func() { ffmpegReadOSRelease, http.DefaultClient, ffmpegRefreshEvery = oldRead, oldClient, oldEvery }()
	ctx := context.Background()
	a := &Agent{FfmpegRepo: "fixture/repo", FfmpegBinDir: t.TempDir()}
	ffmpegReadOSRelease = func(string) ([]byte, error) { return nil, os.ErrPermission }
	if nodeFfmpegDistro() != "" {
		t.Fatal("read error ignored")
	}
	ffmpegReadOSRelease = func(string) ([]byte, error) { return []byte("ID=unsupported\n"), nil }
	if err := a.ffmpegRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	ffmpegReadOSRelease = func(string) ([]byte, error) { return []byte("malformed\nID=debian\nVERSION_ID=\"12\"\n"), nil }
	for _, failure := range []string{"api", "empty", "label", "none"} {
		t.Run(failure, func(t *testing.T) {
			http.DefaultClient = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if strings.Contains(r.URL.Path, "/releases") && !strings.Contains(r.URL.Path, "/download/") {
					if failure == "api" {
						http.Error(w, "fail", 500)
						return
					}
					if failure == "empty" {
						io.WriteString(w, "[]")
						return
					}
					io.WriteString(w, `[{"tag_name":"v1.0.0"}]`)
					return
				}
				if strings.HasSuffix(r.URL.Path, "hashes.md5") && failure == "label" {
					fmt.Fprintf(w, "%s  ffmpeg_4.4_debian_12.tar.gz\n", strings.Repeat("a", 32))
					return
				}
				http.Error(w, "no asset", 404)
			}))
			err := a.ffmpegRefresh(ctx)
			if (failure == "api" || failure == "label") != (err != nil) {
				t.Fatalf("%s: %v", failure, err)
			}
		})
	}
	if err := (&Agent{}).ffmpegRefresh(ctx); err != nil {
		t.Fatal(err)
	}
	ffmpegRefreshEvery = time.Millisecond
	http.DefaultClient = ioHTTP(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { http.Error(w, "fail", 500) }))
	logs := 0
	stop, cancel := context.WithCancel(ctx)
	a.Logf = func(string, ...any) {
		logs++
		if logs >= 2 {
			cancel()
		}
	}
	a.RunFfmpegRefresh(stop)
	if logs < 2 {
		t.Fatal("refresh ticker did not retry")
	}
}

func TestCoverageIOExtraFfmpegBootstrap(t *testing.T) {
	a := &Agent{FfmpegBin: "/fixture/ffmpeg"}
	if got := a.configuredNode(); got.ffmpegCpu != a.FfmpegBin {
		t.Fatalf("bootstrap fallback %q", got.ffmpegCpu)
	}
}
