package clusteragent

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"time"
)

const maxSelfHealAssetBytes = 256 << 20

// Binary self-heal (plan P2): a serve-only node keeps its own xc_node binary
// current with no PHP (replacing console.php fanout_binary + the root_signals
// self-heal). It resolves the release the fleet allows, downloads the arch
// asset from GitHub, SHA-256 verifies it, and installs — the fanout by atomic
// rename + supervisor respawn, its own binary by staging .xc_agent.new for
// run.sh's existing trial / .prev rollback. Faithful to FanoutBinaryCommand +
// ArtefactStage::installAgent; the trial→.prev rollback (run.sh) is unchanged.

// trimV drops a leading v/V, as PHP's ltrim($tag, 'vV').
func trimV(s string) string { return strings.TrimLeft(strings.TrimSpace(s), "vV") }

// compareVersions compares two numeric dotted versions (0.15.6 style, the
// release-tag format — tags match '[0-9]*'), part by part numerically, shorter
// padded with zeros: -1 if a<b, 0 if equal, 1 if a>b. It mirrors PHP
// version_compare for this format (numeric, so 0.15.10 > 0.15.9).
// ponytail: numeric dotted only; pre-release suffixes are not handled, which
// the tag convention never produces — revisit if tags gain -rc style suffixes.
func compareVersions(a, b string) int {
	pa, pb := strings.Split(trimV(a), "."), strings.Split(trimV(b), ".")
	for i := 0; i < len(pa) || i < len(pb); i++ {
		var x, y int
		if i < len(pa) {
			var err error
			x, err = strconv.Atoi(pa[i])
			if err != nil {
				logRuntimeError(nil, "parse release version", err)
				x = 0
			}
		}
		if i < len(pb) {
			var err error
			y, err = strconv.Atoi(pb[i])
			if err != nil {
				logRuntimeError(nil, "parse installed release version", err)
				y = 0
			}
		}
		if x != y {
			if x < y {
				return -1
			}
			return 1
		}
	}
	return 0
}

// releaseFor is FanoutBinaryCommand::releaseFor: the tag this server installs
// from tags (newest first). Not held by the fleet canary → the newest. Held
// (a canary is set and it is not this server) → the newest tag at or below the
// pin, or "" while no pin is set.
func releaseFor(tags []string, canaryServer, serverID int64, pin string) string {
	held := canaryServer > 0 && canaryServer != serverID
	if !held {
		if len(tags) > 0 {
			return tags[0]
		}
		return ""
	}
	pin = trimV(pin)
	if pin == "" {
		return ""
	}
	for _, t := range tags {
		if compareVersions(t, pin) <= 0 {
			return t
		}
	}
	return ""
}

// ghRelease is a GitHub release object (only the fields the channel filter reads).
type ghRelease struct {
	TagName    string `json:"tag_name"`
	Prerelease bool   `json:"prerelease"`
	Draft      bool   `json:"draft"`
}

// listReleases GETs the GitHub releases API at apiURL and returns the tag names
// the channel allows, newest first: drafts are never returned; `stable` drops
// prereleases, `beta`/`dev` keep them (GitHubReleases' channel filter). apiURL
// is the full .../releases endpoint so tests can point it at a stub.
// ponytail: the `dev` channel's separate nightly repo (GitHubReleases devRepo)
// is not merged here — a dev-channel LB is a rare config; revisit if needed.
func listReleases(ctx context.Context, client *http.Client, apiURL, channel string) (tags []string, result error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, apiURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "XC_VM")
	req.Header.Set("Accept", "application/vnd.github+json")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(resp.Body, "close HTTP response")) }()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("clusteragent: releases: HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	var rels []ghRelease
	if err := json.Unmarshal(body, &rels); err != nil {
		return nil, fmt.Errorf("clusteragent: releases: %w", err)
	}
	keepPre := channel == "beta" || channel == "dev"
	out := make([]string, 0, len(rels))
	for _, r := range rels {
		if r.Draft || (r.Prerelease && !keepPre) || r.TagName == "" {
			continue
		}
		out = append(out, r.TagName)
	}
	return out, nil
}

// ghGet opens a GitHub response; its caller bounds and closes the body.
func ghGet(ctx context.Context, client *http.Client, url string) (*http.Response, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "XC_VM")
	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, errors.Join(fmt.Errorf("clusteragent: GET: HTTP %d", resp.StatusCode), closeRuntimeResource(resp.Body, "close failed HTTP response"))
	}
	return resp, nil
}

// expectedSHA reads the asset's checksum from the release's SHA256SUMS.
func expectedSHA(ctx context.Context, client *http.Client, sumsURL, asset string) (digest string, result error) {
	resp, err := ghGet(ctx, client, sumsURL)
	if err != nil {
		return "", err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(resp.Body, "close checksums response")) }()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return "", runtimeError("read release checksums", err)
	}
	for _, line := range strings.Split(string(body), "\n") {
		f := strings.Fields(line)
		if len(f) != 2 || strings.TrimPrefix(f[1], "*") != asset {
			continue
		}
		if len(f[0]) != sha256.Size*2 {
			return "", fmt.Errorf("clusteragent: invalid SHA-256 length for %s", asset)
		}
		if _, err := hex.DecodeString(f[0]); err != nil {
			return "", fmt.Errorf("clusteragent: invalid SHA-256 for %s: %w", asset, err)
		}
		return strings.ToLower(f[0]), nil
	}
	return "", fmt.Errorf("clusteragent: %s has no SHA256SUMS line", asset)
}

// fetchAsset downloads baseURL/asset to dest, streaming it through SHA-256; it
// writes dest only when the digest equals sha256Hex, else leaves nothing. The
// download goes to dest+".part" and is renamed in on success (no half file at
// dest). dest is a staged name (e.g. .xc_agent.new) the caller then installs.
func fetchAsset(ctx context.Context, client *http.Client, baseURL, asset, sha256Hex, dest string) (result error) {
	resp, err := ghGet(ctx, client, strings.TrimRight(baseURL, "/")+"/"+asset)
	if err != nil {
		return err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(resp.Body, "close HTTP response")) }()
	if resp.ContentLength > maxSelfHealAssetBytes {
		return fmt.Errorf("clusteragent: %s exceeds %d bytes", asset, maxSelfHealAssetBytes)
	}
	part := dest + ".part"
	f, err := os.OpenFile(part, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	h := sha256.New()
	n, err := io.Copy(io.MultiWriter(f, h), io.LimitReader(resp.Body, maxSelfHealAssetBytes+1))
	closeErr := f.Close()
	err = errors.Join(runtimeError("write staged binary", err), runtimeError("close staged binary", closeErr))
	if err != nil {
		return errors.Join(err, removeRuntimeFile(part))
	}
	if n > maxSelfHealAssetBytes {
		return errors.Join(fmt.Errorf("clusteragent: %s exceeds %d bytes", asset, maxSelfHealAssetBytes), removeRuntimeFile(part))
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sha256Hex {
		return errors.Join(fmt.Errorf("clusteragent: %s SHA-256 %s, want %s", asset, got, sha256Hex), removeRuntimeFile(part))
	}
	if err := os.Rename(part, dest); err != nil {
		return errors.Join(err, removeRuntimeFile(part))
	}
	return nil
}

// linkOrCopy makes dst a copy of src — a hard link when it can, else a byte
// copy (ArtefactStage's `@link || @copy`).
func linkOrCopy(src, dst string) (result error) {
	if os.Link(src, dst) == nil {
		return nil
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer func() { result = joinIOErrors(result, closeRuntimeResource(in, "close binary source "+src)) }()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_TRUNC|os.O_WRONLY, 0o755)
	if err != nil {
		return err
	}
	_, err = io.Copy(out, in)
	err = errors.Join(runtimeError("copy binary", err), runtimeError("close binary destination", out.Close()))
	return err
}

// installFanout places the verified fanout binary (newPath) and forces the
// supervisor (run.sh) to respawn it: atomic rename onto <dir>/xc_fanout, then
// pkill the running daemon. No trial — the fanout is not self; run.sh respawns
// it. pkill is best effort (none running at first install).
var stopInstalledFanout = func() error { return exec.Command("pkill", "-u", "xc_vm", "-x", "xc_fanout").Run() }

func installFanout(dir, newPath string) error {
	target := strings.TrimRight(dir, "/") + "/xc_fanout"
	if err := os.Chmod(newPath, 0o755); err != nil {
		return err
	}
	if err := os.Rename(newPath, target); err != nil {
		return err
	}
	err := stopInstalledFanout()
	var exited *exec.ExitError
	if errors.As(err, &exited) && exited.ExitCode() == 1 {
		return nil
	}
	return runtimeError("restart installed fanout", err)
}

// installAgentBinary places the agent's own verified new binary (newPath) onto
// target and stages it for run.sh's trial: it saves the current binary as
// target.prev (so a bad new one rolls back) and writes target.trial as
// "<unix> 0[ reach]". The .prev is NOT overwritten while a trial is already in
// flight — the last PROVEN binary stays the rollback target, never an unproven
// one (ArtefactStage::installAgent). `reach` is whether the new binary reports
// the `reached` feature (the caller probes it): then lasting is not enough, the
// trial ends only once it has reached MAIN. The agent never execs the new binary
// in-process — the supervisor + run.sh trial it.
func installAgentBinary(target, newPath string, reach bool) error {
	if err := os.Chmod(newPath, 0o755); err != nil {
		return err
	}
	_, trialErr := os.Stat(target + ".trial")
	_, prevErr := os.Stat(target + ".prev")
	if trialErr != nil && !os.IsNotExist(trialErr) {
		return runtimeError("stat agent trial marker", trialErr)
	}
	if prevErr != nil && !os.IsNotExist(prevErr) {
		return runtimeError("stat previous agent binary", prevErr)
	}
	onTrial := trialErr == nil && prevErr == nil
	if !onTrial {
		if _, err := os.Stat(target); err == nil {
			if err := removeRuntimeFile(target + ".prev"); err != nil {
				return err
			}
			if err := linkOrCopy(target, target+".prev"); err != nil {
				return err
			}
			if err := chmodRuntimePath(target+".prev", 0o755); err != nil {
				return runtimeError("chmod previous agent binary", err)
			}
		} else if !os.IsNotExist(err) {
			return runtimeError("stat installed agent binary", err)
		}
	}
	if err := os.Rename(newPath, target); err != nil {
		return err
	}
	marker := strconv.FormatInt(time.Now().Unix(), 10) + " 0"
	if reach {
		marker += " reach"
	}
	return os.WriteFile(target+".trial", []byte(marker+"\n"), 0o644)
}

// targetRelease is the self-heal decision: the tag to install now, or "" — the
// release the fleet allows (releaseFor), unless it is not newer than installed
// (no downgrade, no reinstall of the same).
func targetRelease(tags []string, canary, server int64, pin, installed string) string {
	tag := releaseFor(tags, canary, server, pin)
	if tag == "" || compareVersions(tag, installed) <= 0 {
		return ""
	}
	return tag
}

// healTarget is the full self-heal decision: the tag to install and whether to
// re-stage the agent's own binary too. A newer release is an upgrade — install
// both. Otherwise, if the fanout binary is MISSING (a serve-only install ships
// bin/xc_fanout/run.sh but not the daemon, and the PHP fanout_binary updater is
// gone, so the version gate would leave the node daemon-less forever), install
// the fleet's current release as the fanout only — the agent is current, so it
// is not re-trialed. "" tag means nothing to do.
func healTarget(tags []string, canary, server int64, pin, installed string, fanoutMissing bool) (tag string, alsoAgent bool) {
	if up := targetRelease(tags, canary, server, pin, installed); up != "" {
		return up, true
	}
	if fanoutMissing {
		return releaseFor(tags, canary, server, pin), false
	}
	return "", false
}

// SelfHealEvery is how often a serve-only node checks for a newer binary (the
// root_signals fanout_binary cadence it replaces).
var SelfHealEvery = time.Hour

// probeBinary runs `<path> version` to confirm the downloaded binary runs on
// this node (ArtefactStage's `runs`), and reports whether it advertises the
// `reached` feature (then its trial waits for it to reach MAIN, not just last).
func probeBinary(ctx context.Context, path string) (reach bool, err error) {
	// `agent version`: cmd/xc_node routes that to the agent, whose version prints
	// the `features:` line (a bare `version` on the merged binary prints none).
	out, err := exec.CommandContext(ctx, path, "agent", "version").CombinedOutput()
	if err != nil {
		return false, fmt.Errorf("probe downloaded binary: %w", err)
	}
	return strings.Contains(string(out), FeatureReached), nil
}

var selfHealExecutable = os.Executable

// selfHeal resolves, downloads, verifies and installs a newer node binary from
// GitHub, with no PHP — the Go port of `console.php fanout_binary`. A no-op when
// not configured (not a serve-only node). The same xc_node asset installs under
// both the fanout path (rename + respawn) and the agent's own (stage + run.sh
// trial / .prev rollback); canary/pin come from the replica settings.
func (a *Agent) selfHeal(ctx context.Context) (result error) {
	if a.SelfHealRepo == "" {
		return nil
	}
	s := a.replicaSettings()
	var canary int64
	if v, exists := s["lb_binary_canary_server"]; exists {
		var ok bool
		canary, ok = settingInt(v)
		if !ok {
			return errors.New("clusteragent: invalid binary canary server setting")
		}
	}
	pin, pinOK := s["lb_release_pin"].(string)
	if s["lb_release_pin"] != nil && !pinOK {
		return errors.New("clusteragent: invalid binary release pin setting")
	}
	serverIDText := a.node.serverID
	if serverIDText == "" && a.Client != nil && a.Client.State != nil {
		serverIDText = strconv.FormatInt(a.Client.State.ServerID, 10)
	}
	serverID, err := strconv.ParseInt(serverIDText, 10, 64)
	if err != nil {
		return runtimeError("parse self-heal server ID", err)
	}
	if a.node.binary == "" {
		return errors.New("clusteragent: self-heal fanout binary path is empty")
	}
	api := "https://api.github.com/repos/" + a.SelfHealRepo + "/releases?per_page=100"
	tags, err := listReleases(ctx, http.DefaultClient, api, a.SelfHealChannel)
	if err != nil {
		return runtimeError("list self-heal releases", err)
	}
	_, statErr := os.Stat(a.node.binary)
	if statErr != nil && !errors.Is(statErr, os.ErrNotExist) {
		return runtimeError("stat installed fanout", statErr)
	}
	tag, alsoAgent := healTarget(tags, canary, serverID, pin, a.Version, errors.Is(statErr, os.ErrNotExist))
	if tag == "" {
		return nil
	}
	base := "https://github.com/" + a.SelfHealRepo + "/releases/download/" + tag + "/"
	asset := "xc_node-linux-" + releaseArch(a.SelfHealArch)
	sha, err := expectedSHA(ctx, http.DefaultClient, base+"SHA256SUMS", asset)
	if err != nil {
		return err
	}
	tmp := filepath.Join(filepath.Dir(a.node.binary), ".xc_node.dl")
	defer func() { result = joinIOErrors(result, removeRuntimeFile(tmp)) }()
	if err := fetchAsset(ctx, http.DefaultClient, base, asset, sha, tmp); err != nil {
		return runtimeError("download self-heal binary", err)
	}
	reach, err := probeBinary(ctx, tmp)
	if err != nil {
		return fmt.Errorf("clusteragent: self-heal release %s: %w", tag, err)
	}
	self, err := selfHealExecutable()
	if err != nil {
		return runtimeError("locate running agent binary", err)
	}
	fdir := filepath.Dir(a.node.binary)
	fnew := filepath.Join(fdir, ".xc_fanout.new")
	defer func() { result = joinIOErrors(result, removeRuntimeFile(fnew)) }()
	if err := linkOrCopy(tmp, fnew); err != nil {
		return runtimeError("stage self-heal fanout", err)
	}
	if err := installFanout(fdir, fnew); err != nil {
		return runtimeError("install self-heal fanout", err)
	}
	if !alsoAgent {
		a.logf("cluster: self-heal: installed the missing fanout binary %s", tag)
		return nil
	}
	anew := filepath.Join(filepath.Dir(self), ".xc_agent.new")
	defer func() { result = joinIOErrors(result, removeRuntimeFile(anew)) }()
	if err := linkOrCopy(tmp, anew); err != nil {
		return runtimeError("stage self-heal agent", err)
	}
	a.logf("cluster: self-heal: installing %s", tag)
	return runtimeError("install self-heal agent", installAgentBinary(self, anew, reach))
}

// RunSelfHeal checks for a newer node binary on the self-heal cadence until ctx
// ends. A no-op (returns at once) when self-heal is not configured.
func (a *Agent) RunSelfHeal(ctx context.Context) {
	if a.SelfHealRepo == "" {
		return
	}
	t := time.NewTicker(SelfHealEvery)
	defer t.Stop()
	for {
		if err := a.selfHeal(ctx); err != nil && ctx.Err() == nil {
			a.logf("cluster: self-heal: %v", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}
