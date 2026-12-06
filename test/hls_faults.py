"""Deterministic faults over a bounded local HLS fixture window."""
from pathlib import Path
import threading
import time


HLS_MODES = ("normal", "playlist_freeze", "segment_missing", "segment_delay", "segment_repeat")


class HLSFaults:
    def __init__(self, directory, delay_seconds=3):
        self.directory = Path(directory)
        self.delay_seconds = delay_seconds
        self.lock = threading.Lock()
        self.states = {}

    def set(self, fmt, mode):
        if fmt not in ("ts", "fmp4") or mode not in HLS_MODES:
            raise ValueError("unknown HLS format or fault")
        snapshot = {}
        if mode in ("playlist_freeze", "segment_repeat"):
            root = self.directory / fmt
            playlist = (root / "index.m3u8").read_bytes()
            names = ["index.m3u8"]
            for line in playlist.decode().splitlines():
                if line and not line.startswith("#"):
                    names.append(line)
                if line.startswith('#EXT-X-MAP:URI="'):
                    names.append(line.split('"')[1])
            for name in names:
                if name != Path(name).name or name in (".", ".."):
                    raise ValueError("unsafe HLS fixture path")
                snapshot[name] = playlist if name == "index.m3u8" else (root / name).read_bytes()
                if sum(map(len, snapshot.values())) > 10_000_000:
                    raise ValueError("HLS fault snapshot exceeds 10 MB")
            if not any(n.endswith((".ts", ".m4s")) for n in snapshot):
                raise ValueError("HLS fixture has no completed segment yet")
        with self.lock:
            self.states[fmt] = mode, snapshot

    def stats(self):
        with self.lock:
            return {fmt: {"mode": self.states.get(fmt, ("normal", {}))[0],
                          "snapshot_bytes": sum(map(len, self.states.get(fmt, ("normal", {}))[1].values()))}
                    for fmt in ("ts", "fmp4")}

    def read(self, fmt, name):
        if fmt not in ("ts", "fmp4") or name != Path(name).name or name in (".", ".."):
            raise FileNotFoundError("invalid HLS fixture path")
        with self.lock:
            mode, snapshot = self.states.get(fmt, ("normal", {}))
        segment = name.endswith((".ts", ".m4s"))
        if mode == "playlist_freeze":
            if name not in snapshot:
                raise FileNotFoundError(name)
            return snapshot[name]
        if segment:
            if mode == "segment_missing":
                raise FileNotFoundError(name)
            if mode == "segment_delay":
                time.sleep(self.delay_seconds)
            if mode == "segment_repeat":
                return next(data for key, data in snapshot.items() if key.endswith((".ts", ".m4s")))
        return (self.directory / fmt / name).read_bytes()
