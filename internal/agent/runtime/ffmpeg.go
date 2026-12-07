package clusteragent

import (
	"archive/tar"
	"compress/gzip"
	"context"
	"crypto/md5"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Node maintenance (P4): a PHP-free serve-only node refreshes its own ffmpeg
// builds, porting console.php's FfmpegBuildsCommand (which cron:root_signals
// runs daily). maxmind is dropped on a node (no licence key is shipped there and
// the gateway reads country_code from MAIN, never a local GeoLite2 DB); the
// cron:cleanup serve-only residue is already kept by the agent (audit.go,
// rtmpoffline.go). See docs/superpowers/plans/2026-10-23-lb-p4-node-maintenance.md.

// ffmpegLabels are the FFmpeg versions a node keeps a build of, one per label
// (FfmpegBuildsCommand::LABELS).
var ffmpegLabels = []string{"4.4", "7.1", "8.1"}

var (
	ffmpegRename        = os.Rename
	ffmpegClose         = (*os.File).Close
	ffmpegReadOSRelease = os.ReadFile
)

// ffmpegDistro ports ReleaseAsset::bundleFor (minus the ".tar.gz"): the
// XC_VM_FFMPEG asset distro tag for this node's /etc/os-release id+version,
// "" for a distribution with no builds — where the installed ones are kept.
func ffmpegDistro(id, version string) string {
	major, err := strconv.Atoi(strings.SplitN(version, ".", 2)[0])
	if err != nil {
		logRuntimeError(nil, "parse ffmpeg distribution version", err)
		return ""
	}
	switch {
	case id == "ubuntu" && (major == 20 || major == 22 || major == 24):
		return "ubuntu_" + strconv.Itoa(major)
	case id == "debian" && (major == 12 || major == 13):
		return "debian_" + strconv.Itoa(major)
	default:
		return ""
	}
}

// ffmpegBinDir is <home>/bin/ffmpeg_bin/, where each label's build lives as
// <label>/{ffmpeg,ffprobe,BUILD_INFO} (BIN_PATH . 'ffmpeg_bin/').
func ffmpegBinDir(home string) string {
	return strings.TrimRight(home, "/") + "/bin/ffmpeg_bin/"
}

// ffmpegAssetMD5 reads asset's hex MD5 from the release's hashes.md5 at hashesURL
// (md5sum format "<hex>  <name>"). Ports
// FfmpegBuildsCommand's getAssetHash. "" + error when the asset has no line.
func ffmpegAssetMD5(ctx context.Context, client *http.Client, hashesURL, asset string) (digest string, result error) {
	resp, err := ghGet(ctx, client, hashesURL)
	if err != nil {
		return "", err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(resp.Body, "close HTTP response")) }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", err
	}
	for _, line := range strings.Split(string(body), "\n") {
		f := strings.Fields(line)
		if len(f) == 2 && f[1] == asset && len(f[0]) == 32 {
			return f[0], nil
		}
	}
	return "", fmt.Errorf("clusteragent: %s has no hashes.md5 line", asset)
}

// fetchFfmpegArchive downloads baseURL/asset to dest, streaming it through MD5;
// dest is written (via a .part rename) only when the digest equals md5Hex, else
// nothing is left. The release ships only hashes.md5 over the same HTTPS, so
// this is a check against a corrupt or truncated download, not a signature
// (FfmpegBuildsCommand::install). Mirrors fetchAsset, md5 not sha256.
func fetchFfmpegArchive(ctx context.Context, client *http.Client, baseURL, asset, md5Hex, dest string) (result error) {
	resp, err := ghGet(ctx, client, strings.TrimRight(baseURL, "/")+"/"+asset)
	if err != nil {
		return err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(resp.Body, "close HTTP response")) }()
	part := dest + ".part"
	f, err := os.OpenFile(part, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o644)
	if err != nil {
		return err
	}
	h := md5.New()
	_, err = io.Copy(io.MultiWriter(f, h), resp.Body)
	closeErr := ffmpegClose(f)
	err = errors.Join(err, runtimeError("close ffmpeg download", closeErr))
	if err != nil {
		return errors.Join(runtimeError("download ffmpeg archive", err), removeRuntimeFile(part))
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != md5Hex {
		return errors.Join(fmt.Errorf("clusteragent: %s MD5 %s, want %s", asset, got, md5Hex), removeRuntimeFile(part))
	}
	if err := ffmpegRename(part, dest); err != nil {
		return errors.Join(runtimeError("rename ffmpeg archive", err), removeRuntimeFile(part))
	}
	return nil
}

// randHex is 8 hex chars for a temp build dir, like FfmpegBuildsCommand's bin2hex(random_bytes(4)).
func randHex() (string, error) {
	var b [4]byte
	if _, err := randomBytes(b[:]); err != nil {
		return "", runtimeError("generate ffmpeg staging id", err)
	}
	return hex.EncodeToString(b[:]), nil
}

// extractFfmpeg pulls exactly ffmpeg, ffprobe and BUILD_INFO out of the tar.gz
// into dir (whatever else the archive holds is ignored, like the PHP's
// `tar … ffmpeg ffprobe BUILD_INFO`). Only those three known names are ever
// written, so a crafted entry name cannot escape dir.
func extractFfmpeg(archive, dir string) (result error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	f, err := os.Open(archive)
	if err != nil {
		return err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(f, "close ffmpeg archive")) }()
	gz, err := gzip.NewReader(f)
	if err != nil {
		return err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(gz, "close gzip ffmpeg archive")) }()
	tr := tar.NewReader(gz)
	want := map[string]bool{"ffmpeg": true, "ffprobe": true, "BUILD_INFO": true}
	found := map[string]bool{}
	for {
		hdr, err := tr.Next()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		if hdr.Typeflag != tar.TypeReg {
			continue
		}
		name := path.Base(strings.TrimRight(hdr.Name, "/"))
		if !want[name] || found[name] {
			continue
		}
		out, err := os.OpenFile(strings.TrimRight(dir, "/")+"/"+name, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
		if err != nil {
			return err
		}
		_, err = io.Copy(out, io.LimitReader(tr, 256<<20))
		cerr := ffmpegClose(out)
		if err = errors.Join(runtimeError("extract ffmpeg binary "+name, err), runtimeError("close extracted ffmpeg binary "+name, cerr)); err != nil {
			return err
		}
		found[name] = true
	}
	if len(found) < len(want) {
		return fmt.Errorf("the archive does not hold ffmpeg, ffprobe and BUILD_INFO")
	}
	return nil
}

// bannerMatchesLabel is FfmpegBuildsCommand's `^ffmpeg version n?<label>(?![0-9])`:
// a 4.4.5 banner counts as label 4.4, but 7.10 never passes as 7.1.
func bannerMatchesLabel(banner, label string) bool {
	return regexp.MustCompile(`^ffmpeg version n?` + regexp.QuoteMeta(label) + `([^0-9]|$)`).MatchString(banner)
}

// placeFfmpeg extracts the build aside, proves both binaries run on this node
// and the ffmpeg banner names the label, then swaps it into <binDir>/<label>/
// atomically. The installed build is kept on every failure (last-known-good);
// a crash leaves only a .new/.old temp dir, never a partial <label>/.
var ffmpegVersionOutput = func(binary string) ([]byte, error) { return exec.Command(binary, "-hide_banner", "-version").Output() }

func placeFfmpeg(archive, binDir, label string) (result error) {
	base := strings.TrimRight(binDir, "/") + "/"
	id, err := randHex()
	if err != nil {
		return err
	}
	newDir := base + "." + label + ".new." + id
	defer func() {
		result = joinIOErrors(result, runtimeError("remove ffmpeg staging directory", removeRuntimeTree(newDir)))
	}()
	if err := extractFfmpeg(archive, newDir); err != nil {
		return err
	}
	for _, name := range []string{"ffmpeg", "ffprobe"} {
		p := newDir + "/" + name
		if err := chmodRuntimePath(p, 0o755); err != nil {
			return runtimeError("chmod ffmpeg binary "+p, err)
		}
		if err := exec.Command(p, "-hide_banner", "-version").Run(); err != nil {
			return fmt.Errorf("%s does not run on this node: %w", name, err)
		}
	}
	out, err := ffmpegVersionOutput(newDir + "/ffmpeg")
	if err != nil {
		return runtimeError("read ffmpeg version", err)
	}
	if !bannerMatchesLabel(string(out), label) {
		return fmt.Errorf("its ffmpeg is not FFmpeg %s", label)
	}
	dst := base + label
	id, err = randHex()
	if err != nil {
		return err
	}
	oldDir := base + "." + label + ".old." + id
	movedOld := false
	if _, err := os.Stat(dst); err == nil {
		if err := ffmpegRename(dst, oldDir); err != nil {
			return fmt.Errorf("cannot move the installed build aside: %w", err)
		}
		movedOld = true
	} else if !os.IsNotExist(err) {
		return runtimeError("stat installed ffmpeg build", err)
	}
	if err := ffmpegRename(newDir, dst); err != nil {
		if movedOld {
			err = errors.Join(err, runtimeError("restore installed ffmpeg build", ffmpegRename(oldDir, dst)))
		}
		return fmt.Errorf("cannot install the build: %w", err)
	}
	if movedOld {
		return runtimeError("remove previous ffmpeg build", removeRuntimeTree(oldDir))
	}
	return nil
}

// ffmpegIndexEntry is one label's line in ffmpeg_version.json.
type ffmpegIndexEntry struct {
	Version string `json:"version"`
	MD5     string `json:"md5"`
}

func ffmpegIndexPath(binDir string) string {
	return strings.TrimRight(binDir, "/") + "/" + "ffmpeg_version.json"
}

// readFfmpegIndex loads ffmpeg_version.json ({label:{version,md5}}); an absent
// or unreadable index is an empty map, so every label is then re-checked.
func readFfmpegIndex(p string) map[string]ffmpegIndexEntry {
	out := map[string]ffmpegIndexEntry{}
	b, err := os.ReadFile(p)
	if err != nil {
		if !os.IsNotExist(err) {
			logRuntimeError(nil, "read ffmpeg index", err)
		}
		return out
	}
	if err := json.Unmarshal(b, &out); err != nil {
		logRuntimeError(nil, "decode ffmpeg index", err)
		return map[string]ffmpegIndexEntry{}
	}
	return out
}

var marshalFfmpegIndex = json.MarshalIndent

func writeFfmpegIndex(p string, idx map[string]ffmpegIndexEntry) error {
	b, err := marshalFfmpegIndex(idx, "", "  ")
	if err != nil {
		return runtimeError("encode ffmpeg index", err)
	}
	return runtimeError("write ffmpeg index", writeFileMode(p, append(b, '\n'), 0o644))
}

// refreshLabel brings one label up to release `version` for `distro`: it skips
// when the index already names it and the build is present (unless force), keeps
// the installed build when the release has no asset or its hashes.md5 cannot be
// read, and otherwise fetches, md5-verifies, installs and records it. Ports
// FfmpegBuildsCommand::label. Returns whether the build changed.
func refreshLabel(ctx context.Context, client *http.Client, baseURL, hashesURL, version, label, distro, binDir string, force bool) (changed bool, result error) {
	base := strings.TrimRight(binDir, "/") + "/"
	labelDir := base + label
	idxPath := ffmpegIndexPath(binDir)
	idx := readFfmpegIndex(idxPath)
	if !force && idx[label].Version == version && fileExists(labelDir+"/ffmpeg") && fileExists(labelDir+"/BUILD_INFO") {
		return false, nil
	}
	asset := "ffmpeg_" + label + "_" + distro + ".tar.gz"
	md5Hex, err := ffmpegAssetMD5(ctx, client, hashesURL, asset)
	if err != nil {
		// Keep the installed build when a release has no usable hash.
		logRuntimeError(nil, "read ffmpeg release hash for "+label, err)
		return false, nil
	}
	if err := os.MkdirAll(base, 0o755); err != nil {
		return false, err
	}
	id, err := randHex()
	if err != nil {
		return false, err
	}
	tmp := base + ".dl." + id + ".tar.gz"
	defer func() { result = joinIOErrors(result, removeRuntimeFile(tmp)) }()
	if err := fetchFfmpegArchive(ctx, client, baseURL, asset, md5Hex, tmp); err != nil {
		return false, err
	}
	if err := placeFfmpeg(tmp, binDir, label); err != nil {
		return false, err
	}
	idx[label] = ffmpegIndexEntry{Version: version, MD5: md5Hex}
	return true, writeFfmpegIndex(idxPath, idx)
}

// ffmpegRefreshEvery is how often a PHP-free node refreshes its ffmpeg builds —
// cron:root_signals runs console.php ffmpeg daily.
var ffmpegRefreshEvery = 24 * time.Hour

// nodeFfmpegDistro reads /etc/os-release and returns this node's XC_VM_FFMPEG
// distro tag, "" for one with no builds (FfmpegBuildsCommand's os-release read).
func nodeFfmpegDistro() string {
	b, err := ffmpegReadOSRelease("/etc/os-release")
	if err != nil {
		return ""
	}
	var id, ver string
	for _, line := range strings.Split(string(b), "\n") {
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		v = strings.Trim(strings.TrimSpace(v), `"`)
		switch strings.TrimSpace(k) {
		case "ID":
			id = strings.ToLower(v)
		case "VERSION_ID":
			ver = v
		}
	}
	return ffmpegDistro(id, ver)
}

// ffmpegRefresh brings every label up to the latest XC_VM_FFMPEG release for this
// node's distribution. An unsupported distribution or no release yet keeps the
// installed builds; one label's failure is logged and the rest still refresh.
func (a *Agent) ffmpegRefresh(ctx context.Context) error {
	if a.FfmpegRepo == "" {
		return nil
	}
	distro := nodeFfmpegDistro()
	if distro == "" {
		return nil
	}
	api := "https://api.github.com/repos/" + a.FfmpegRepo + "/releases?per_page=100"
	tags, err := listReleases(ctx, http.DefaultClient, api, a.FfmpegChannel)
	if err != nil {
		return err
	}
	tag := releaseFor(tags, 0, 0, "")
	if tag == "" {
		return nil
	}
	base := "https://github.com/" + a.FfmpegRepo + "/releases/download/" + tag + "/"
	hashes := base + "hashes.md5"
	var firstErr error
	for _, label := range ffmpegLabels {
		if _, err := refreshLabel(ctx, http.DefaultClient, base, hashes, tag, label, distro, a.FfmpegBinDir, false); err != nil {
			a.logf("cluster: ffmpeg %s: %v", label, err)
			if firstErr == nil {
				firstErr = err
			}
		}
	}
	return firstErr
}

// RunFfmpegRefresh refreshes the ffmpeg builds once at start and then daily, only
// on a PHP-free serve-only node (FfmpegRepo set by ffmpegRepoFor); dormant
// otherwise so it never races cron:root_signals' console.php ffmpeg.
func (a *Agent) RunFfmpegRefresh(ctx context.Context) {
	if a.FfmpegRepo == "" {
		return
	}
	t := time.NewTicker(ffmpegRefreshEvery)
	defer t.Stop()
	for {
		if err := a.ffmpegRefresh(ctx); err != nil && ctx.Err() == nil {
			a.logf("cluster: ffmpeg refresh: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
