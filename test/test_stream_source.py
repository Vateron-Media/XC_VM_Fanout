"""Socket-free checks of the real catalog encoder and bounded reader buffers."""

import json
import argparse
from pathlib import Path
import shutil
import subprocess
import time
import unittest
import tempfile
import sys
import queue

from bench import media_command, environment
from stream_source import StreamSource
from hls_faults import HLSFaults
from bench_output import data_file


class SourceTests(unittest.TestCase):
    def test_delivery_faults_do_not_restart_encoder(self):
        producer = "import sys,time\nwhile True:\n sys.stdout.buffer.write(b'G'+b'x'*1315);sys.stdout.buffer.flush();time.sleep(.01)"
        source = StreamSource(
            lambda mode: [sys.executable, "-c", producer], lambda *a, **kw: None
        )
        reader = source.subscribe()
        source.start()

        def receive(expected):
            deadline = time.monotonic() + 2
            while time.monotonic() < deadline:
                data = reader.get(timeout=2)
                if data == expected:
                    return
            self.fail("fault did not affect published bytes")

        try:
            receive(b"G" + b"x" * 1315)
            pid = source.stats()["pid"]
            source.mode = "pause"
            time.sleep(0.05)
            while True:
                try:
                    reader.get_nowait()
                except queue.Empty:
                    break
            count = source.stats()["blocks"]
            time.sleep(0.05)
            self.assertTrue(reader.empty())
            self.assertGreater(source.stats()["blocks"], count)
            source.mode = "corrupt"
            receive(b"\x00" + b"x" * 1315)
            source.mode = "drop"
            receive(None)
            source.mode = "normal"
            while True:
                try:
                    reader.get_nowait()
                except queue.Empty:
                    break
            receive(b"G" + b"x" * 1315)
            self.assertEqual(source.stats()["pid"], pid)
            self.assertEqual(source.stats()["epoch"], 1)
        finally:
            source.close()

    def test_slow_reader_does_not_hold_fast_reader(self):
        source = StreamSource(None, lambda *a, **kw: None, queue_chunks=2)
        slow, fast = source.subscribe(), source.subscribe()
        for i in range(3):
            source._publish(bytes([i]))
            self.assertEqual(fast.get_nowait(), bytes([i]))
        self.assertIsNone(slow.get_nowait())
        self.assertEqual(source.stats()["dropped_readers"], 1)
        self.assertEqual(source.stats()["readers"], 1)
        source.unsubscribe(fast)
        self.assertEqual(source.stats()["readers"], 0)

    @unittest.skipUnless(
        shutil.which("ffmpeg") and shutil.which("ffprobe"), "FFmpeg/FFprobe required"
    )
    def test_reconnect_keeps_encoder_and_media_clock(self):
        events = []
        source = StreamSource(
            lambda mode: media_command("control", mode, "ts"),
            lambda kind, **kw: events.append({"kind": kind, **kw}),
        )

        def capture(reader, seconds):
            end = time.monotonic() + seconds
            data = bytearray()
            while time.monotonic() < end:
                block = reader.get(timeout=3)
                self.assertIsNotNone(block)
                data.extend(block)
            return bytes(data)

        def clock(data):
            p = subprocess.run(
                [
                    "ffprobe",
                    "-v",
                    "error",
                    "-select_streams",
                    "v:0",
                    "-show_entries",
                    "frame=best_effort_timestamp_time",
                    "-of",
                    "json",
                    "pipe:0",
                ],
                input=data,
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(p.returncode, 0, p.stderr)
            times = [
                float(f["best_effort_timestamp_time"])
                for f in json.loads(p.stdout)["frames"]
                if "best_effort_timestamp_time" in f
            ]
            self.assertGreater(len(times), 4)
            self.assertTrue(all(b > a for a, b in zip(times, times[1:])), times)
            return times

        source.start()
        try:
            first = source.subscribe()
            early = capture(first, 2.5)
            pid = source.stats()["pid"]
            source.unsubscribe(first)
            time.sleep(0.5)  # source keeps running while nobody reads
            second = source.subscribe()
            peer = source.subscribe()
            late = bytearray()
            end = time.monotonic() + 2.5
            while time.monotonic() < end:
                a, b = second.get(timeout=3), peer.get(timeout=3)
                self.assertEqual(a, b)
                self.assertIsNotNone(a)
                late.extend(a)
            source.unsubscribe(second)
            source.unsubscribe(peer)
            self.assertEqual(source.stats()["pid"], pid)
            self.assertEqual(source.stats()["epoch"], 1)
            early_times, late_times = clock(early), clock(bytes(late))
            self.assertGreater(late_times[0], early_times[-1])
            self.observation = {
                "early_frames": len(early_times),
                "early_pts": [early_times[0], early_times[-1]],
                "late_frames": len(late_times),
                "late_pts": [late_times[0], late_times[-1]],
                "same_pid": True,
                "epoch": source.stats()["epoch"],
                "early_pts_samples": early_times,
                "late_pts_samples": late_times,
            }
            print("CLOCK_OBSERVATION", json.dumps(self.observation), flush=True)
        finally:
            source.close()
        self.assertFalse(source.thread.is_alive())
        self.assertIsNotNone(source.process.poll())


class HLSFaultTests(unittest.TestCase):
    def test_snapshot_repeat_missing_delay_and_restore(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory) / "ts"
            root.mkdir()
            old = b"#EXTM3U\n#EXT-X-MEDIA-SEQUENCE:1\n#EXTINF:2,\none.ts\n"
            (root / "index.m3u8").write_bytes(old)
            (root / "one.ts").write_bytes(b"first segment")
            faults = HLSFaults(directory, delay_seconds=0.03)
            faults.set("ts", "playlist_freeze")
            (root / "one.ts").unlink()
            (root / "index.m3u8").write_bytes(b"new playlist")
            self.assertEqual(faults.read("ts", "index.m3u8"), old)
            self.assertEqual(faults.read("ts", "one.ts"), b"first segment")
            faults.set("ts", "normal")
            self.assertEqual(faults.read("ts", "index.m3u8"), b"new playlist")
            (root / "index.m3u8").write_bytes(old)
            (root / "one.ts").write_bytes(b"first segment")
            faults.set("ts", "segment_repeat")
            (root / "two.ts").write_bytes(b"second segment")
            self.assertEqual(faults.read("ts", "two.ts"), b"first segment")
            faults.set("ts", "segment_missing")
            with self.assertRaises(FileNotFoundError):
                faults.read("ts", "two.ts")
            faults.set("ts", "segment_delay")
            start = time.monotonic()
            self.assertEqual(faults.read("ts", "two.ts"), b"second segment")
            self.assertGreaterEqual(time.monotonic() - start, 0.03)
            faults.set("ts", "normal")
            self.assertEqual(faults.read("ts", "two.ts"), b"second segment")
            with self.assertRaises(FileNotFoundError):
                faults.read("ts", "../index.m3u8")

    @unittest.skipUnless(shutil.which("ffmpeg"), "FFmpeg required")
    def test_real_hls_ts_and_fmp4_snapshot(self):
        with tempfile.TemporaryDirectory() as directory:
            processes = []
            try:
                for fmt in ("ts", "fmp4"):
                    root = Path(directory) / fmt
                    root.mkdir()
                    cmd = media_command(
                        "control", "normal", "hls", root / "index.m3u8", fmt
                    )
                    cmd[-1:-1] = ["-t", "5"]
                    processes.append(
                        subprocess.Popen(
                            cmd, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE
                        )
                    )
                for process in processes:
                    _, error = process.communicate(timeout=12)
                    self.assertEqual(process.returncode, 0, error)
                faults = HLSFaults(directory)
                counts = {}
                for fmt in ("ts", "fmp4"):
                    faults.set(fmt, "playlist_freeze")
                    state = faults.states[fmt][1]
                    self.assertIn(b"#EXTM3U", faults.read(fmt, "index.m3u8"))
                    self.assertTrue(
                        any(name.endswith((".ts", ".m4s")) for name in state)
                    )
                    if fmt == "fmp4":
                        self.assertTrue(any(name.endswith(".mp4") for name in state))
                    counts[fmt] = len(state)
                self.observation = {"real_hls_snapshot_files": counts}
            finally:
                for process in processes:
                    if process.poll() is None:
                        process.kill()
                        process.wait()
                    process.stderr.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--out", required=True)
    args = parser.parse_args()
    tests = [
        cls(name)
        for cls in (SourceTests, HLSFaultTests)
        for name in unittest.defaultTestLoader.getTestCaseNames(cls)
    ]
    result = unittest.TextTestRunner(verbosity=2).run(unittest.TestSuite(tests))
    directory = Path(args.out)
    directory.mkdir(parents=True, exist_ok=True)
    data_file(directory, "catalog-selftest.json").write_text(
        json.dumps(
            {
                "scope": "real source encoder without sockets; not daemon delivery",
                "environment": environment(),
                "tests_run": result.testsRun,
                "failures": [(str(t), s) for t, s in result.failures],
                "errors": [(str(t), s) for t, s in result.errors],
                "skipped": [(str(t), s) for t, s in result.skipped],
                "observations": [
                    t.observation for t in tests if hasattr(t, "observation")
                ],
            },
            indent=2,
        )
        + "\n"
    )
    raise SystemExit(1 if not result.wasSuccessful() else 2 if result.skipped else 0)
