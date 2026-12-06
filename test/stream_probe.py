"""Decode the actual HTTP session while it is being read; never reconnect it."""

from collections import deque
from fractions import Fraction
import subprocess
import threading
import time


PROCESSES = set()
PROCESS_LOCK = threading.Lock()


class FrameProbe:
    def __init__(self, started, record=None):
        self.started = started
        self.record = record or (lambda **fields: None)
        self.first = None
        self.last_change = None
        self.last_hash = None
        self.max_gap = 0
        self.samples = 0
        self.decoded = 0
        self.errors = deque(maxlen=40)
        self.process = subprocess.Popen(
            ['ffmpeg', '-hide_banner', '-loglevel', 'error', '-nostdin',
             '-threads', '2',
             '-probesize', '65536', '-analyzeduration', '1000000', '-i', 'pipe:0',
             '-map', '0:v:0', '-an', '-vf', 'scale=160:-1',
             '-flush_packets', '1', '-f', 'framemd5', 'pipe:1'],
            stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.PIPE,
        )
        with PROCESS_LOCK:
            PROCESSES.add(self.process)
        self.threads = [threading.Thread(target=self._frames, daemon=True),
                        threading.Thread(target=self._errors, daemon=True)]
        for thread in self.threads:
            thread.start()

    def _frames(self):
        timebase, next_sample = 0, float('-inf')
        for line in self.process.stdout:
            if line.startswith(b'#tb 0:'):
                timebase = float(Fraction(line.decode().split(':', 1)[1].strip()))
            if line.startswith(b'#') or not line.strip():
                continue
            fields = line.decode(errors='replace').split(',')
            if len(fields) != 6:
                continue
            stamp = time.monotonic()
            self.decoded += 1
            digest = fields[-1].strip()
            if self.first is None:
                self.first = stamp
                self.last_change = stamp
            gap = stamp - self.last_change
            self.max_gap = max(self.max_gap, gap)
            if digest != self.last_hash:
                self.last_change = stamp
                self.last_hash = digest
            pts = int(fields[2]) * timebase
            if pts >= next_sample:
                self.samples += 1
                next_sample = (int(pts * 2) + 1) / 2
                self.record(kind='frame', elapsed_s=stamp - self.started,
                            frame_hash=digest, frame_sample=self.samples,
                            fresh_gap_s=gap)

    def _errors(self):
        for line in self.process.stderr:
            self.errors.append(line.decode(errors='replace').rstrip())

    def write(self, data):
        self.process.stdin.write(data)

    def finish(self, ended):
        try:
            self.process.stdin.close()
        except BrokenPipeError:
            pass
        try:
            self.process.wait(timeout=15)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait()
            self.errors.append('live decoder did not finish within 15s')
        for thread in self.threads:
            thread.join(timeout=3)
        self.process.stdout.close()
        self.process.stderr.close()
        with PROCESS_LOCK:
            PROCESSES.discard(self.process)
        if self.last_change is not None:
            self.max_gap = max(self.max_gap, ended - self.last_change)
        return {'first_frame_ms': None if self.first is None else (self.first - self.started) * 1000,
                'live_frame_samples': self.samples,
                'live_decoded_frames': self.decoded,
                'max_fresh_gap_s': max(0, self.max_gap),
                'live_decoder_exit': self.process.returncode,
                'live_decoder_diagnostics': '\n'.join(self.errors)}
