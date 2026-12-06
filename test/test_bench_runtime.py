"""Checks of benchmark client behavior without opening a listening socket."""
import io
import bisect
import hashlib
import json
import os
from pathlib import Path
import pty
import shutil
import subprocess
import sys
import termios
import tempfile
import time
import unittest
from unittest.mock import patch

import bench


class SessionVerdictTests(unittest.TestCase):
    def test_motion_after_a_freeze_does_not_hide_the_interruption(self):
        value = {'decoded_frames': 100, 'tail_unique_frames': 5,
                 'decode_error': '', 'max_fresh_gap_s': 8, 'max_gap_limit_s': 3}
        self.assertFalse(bench.fresh(value))

    def test_early_eof_does_not_pass_because_the_prefix_decodes(self):
        value = {'decoded_frames': 100, 'tail_unique_frames': 5,
                 'decode_error': '', 'capture_complete': False}
        self.assertFalse(bench.fresh(value))


class HLSClock:
    def __init__(self, frozen=False):
        self.seconds = 0
        self.last_access = 0
        self.started = -8
        self.frozen = frozen
        self.requests = []

    def monotonic(self):
        return self.seconds

    def time(self):
        return 10000 + self.seconds

    def sleep(self, seconds):
        self.seconds += seconds

    def request(self, sock, method, path, **kwargs):
        # HLS holds no ref: Stream.idleStopLocked flushes after grace=2.
        if self.seconds - self.last_access >= 2:
            self.started = self.seconds
        self.last_access = self.seconds
        self.requests.append((self.seconds, path))
        age = self.seconds - self.started
        if path.endswith('index.m3u8'):
            status = 200 if age >= 2 else 404
            seq = 4 if self.frozen else int(age / 2)
            body = f'#EXTM3U\n#EXT-X-TARGETDURATION:2\n#EXT-X-MEDIA-SEQUENCE:{seq}\n#EXTINF:2,\n{seq}.ts\n'.encode() if status == 200 else b'no segments yet'
        else:
            status, body = 200, b'valid segment'
        response = io.BytesIO(body)
        response.status = status
        return io.BytesIO(), response


class HLSClientTests(unittest.TestCase):
    def test_long_window_rejects_old_content_with_new_segment_numbers(self):
        clock = HLSClock()
        values = iter(('A', 'B', 'A'))

        def step(*args):
            clock.seconds += 2
            return {'segment': f'{int(clock.seconds)}.ts', 'frames': 4,
                    'last_frame_hashes': [next(values)]}

        with patch.object(bench, 'time', clock), patch.object(bench, 'check_hls_step', side_effect=step):
            with self.assertRaisesRegex(RuntimeError, 'old frames'):
                bench.check_hls('test.sock', lambda **r: None, seconds=60)

    def check(self, clock):
        with patch.object(bench, 'time', clock), patch.object(bench, 'request', clock.request), \
                patch.object(bench, 'decode', side_effect=[(['frame A'], ''), (['frame B'], '')]):
            return bench.check_hls('test.sock', lambda **fields: None)

    def test_playlist_polling_keeps_short_grace_source_alive(self):
        clock = HLSClock()
        self.check(clock)
        self.assertTrue(all(b[0] - a[0] < 2 for a, b in zip(clock.requests, clock.requests[1:])))

    def test_stale_playlist_fails_with_live_http(self):
        with self.assertRaisesRegex(RuntimeError, 'playlist did not advance'):
            self.check(HLSClock(frozen=True))

    def test_cold_playlist_warms_while_polled(self):
        clock = HLSClock()
        clock.started = 0
        self.check(clock)
        self.assertGreaterEqual(clock.seconds, 4)

    def test_repeated_segment_frames_fail(self):
        clock = HLSClock()
        with patch.object(bench, 'time', clock), patch.object(bench, 'request', clock.request), \
                patch.object(bench, 'decode', return_value=(['old frame'], '')):
            with self.assertRaisesRegex(RuntimeError, 'repeat old frames'):
                bench.check_hls('test.sock', lambda **fields: None)

    @unittest.skipUnless(shutil.which('ffmpeg'), 'FFmpeg required')
    def test_real_generated_segments_decode_and_change(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory)
            command = [arg for arg in bench.media_command('control', 'normal', 'hls', path / 'index.m3u8')
                       if arg != '-re']
            command[-1:-1] = ['-t', '6']
            encoded = subprocess.run(command, capture_output=True, timeout=15)
            self.assertEqual(encoded.returncode, 0, encoded.stderr)
            segments = sorted(path.glob('seg_*.ts'))
            self.assertGreaterEqual(len(segments), 2)
            clock = HLSClock()

            def request(sock, method, url, **kwargs):
                connection, response = clock.request(sock, method, url, **kwargs)
                if url.endswith('.ts'):
                    response = io.BytesIO(segments[int(Path(url).stem) - 4].read_bytes())
                    response.status = 200
                return connection, response

            records = []
            with patch.object(bench, 'time', clock), patch.object(bench, 'request', request):
                result = bench.check_hls('test.sock', lambda **fields: records.append(fields))
            self.assertGreater(result['frames'], 2)
            self.assertEqual(len([r for r in records if r['kind'] == 'hls']), 2)


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'FFmpeg/FFprobe required')
class CaptureTests(unittest.TestCase):
    def test_cold_long_gop_capture_has_enough_fresh_frames(self):
        command = [arg for arg in bench.media_command('silent', 'normal', 'ts') if arg != '-re']
        command[-3:-3] = ['-t', '9']
        encoded = subprocess.run(command, capture_output=True, timeout=15)
        self.assertEqual(encoded.returncode, 0, encoded.stderr)
        probed = subprocess.run(['ffprobe', '-v', 'error', '-select_streams', 'v:0',
                                 '-show_entries', 'packet=pts_time,pos', '-of', 'json', 'pipe:0'],
                                input=encoded.stdout, capture_output=True, timeout=15)
        self.assertEqual(probed.returncode, 0, probed.stderr)
        packets = json.loads(probed.stdout)['packets']
        times = [float(p['pts_time']) for p in packets]
        positions = [int(p['pos']) for p in packets]
        start = bisect.bisect_left(times, times[0] + 0.5)
        offset, origin = positions[start], times[start]
        clock = HLSClock()

        class Response(io.BytesIO):
            status = 200

            def read1(self, size):
                data = self.read(size)
                index = max(start, bisect.bisect_right(positions, offset + self.tell()) - 1)
                clock.seconds = times[index] - origin
                return data

        probe = bench.FrameProbe
        with patch.object(bench, 'time', clock), \
                patch.object(bench, 'FrameProbe', side_effect=lambda started, record: probe(time.monotonic(), record)), \
                patch.object(bench, 'request', return_value=(io.BytesIO(), Response(encoded.stdout[offset:]))):
            value = bench.capture('test.sock', '/live/silent?prebuffer=0', 3)
        self.assertTrue(bench.fresh(value), value)

    def test_freshness_uses_tail_of_whole_capture(self):
        command = [arg for arg in bench.media_command('silent', 'normal', 'ts') if arg != '-re']
        source_index = command.index('-i') + 1
        command[source_index] += ':duration=5'
        filter_index = command.index('-vf') + 1
        command[filter_index] += ',tpad=stop_mode=clone:stop_duration=3'
        # Lossless coding keeps cloned frames byte-identical after decoding.
        command[-3:-3] = ['-qp', '0', '-t', '8']
        encoded = subprocess.run(command, capture_output=True, timeout=15)
        self.assertEqual(encoded.returncode, 0, encoded.stderr)
        hashes, error = bench.decode(encoded.stdout)
        value = {'decoded_frames': len(hashes), 'tail_unique_frames': len(set(hashes[-5:]))}
        self.assertGreater(value['decoded_frames'], 5, error)
        self.assertFalse(bench.fresh(value), value)


@unittest.skipUnless(shutil.which('ffmpeg') and shutil.which('ffprobe'), 'FFmpeg/FFprobe required')
class DecodeIntegrityTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        command = [arg for arg in bench.media_command('control', 'normal', 'ts') if arg != '-re']
        command[-3:-3] = ['-t', '7']
        encoded = subprocess.run(command, capture_output=True, timeout=15)
        if encoded.returncode:
            raise RuntimeError(encoded.stderr)
        cls.data = encoded.stdout
        probe = subprocess.run(['ffprobe', '-v', 'error', '-select_streams', 'v:0',
                                '-show_entries', 'packet=pos', '-of', 'json', 'pipe:0'],
                               input=cls.data, capture_output=True, timeout=15)
        cls.positions = [int(p['pos']) for p in json.loads(probe.stdout)['packets'] if 'pos' in p]

    def test_parallel_file_decodes_preserve_terminal_settings(self):
        script = """
import concurrent.futures, sys, termios, time
from pathlib import Path
from unittest.mock import patch
sys.path.insert(0, sys.argv[1])
import bench
run = bench.subprocess.run
def paced(command, **kwargs):
    command = list(command)
    at = command.index('-i')
    command[at:at] = ['-re', '-t', '2']
    kwargs['timeout'] = 8
    return run(command, **kwargs)
with patch.object(bench.subprocess, 'run', side_effect=paced):
    with concurrent.futures.ThreadPoolExecutor(max_workers=2) as pool:
        first = pool.submit(bench.decode, Path(sys.argv[2]))
        deadline = time.monotonic() + 1
        while time.monotonic() < deadline and termios.tcgetattr(0)[3] & termios.ECHO:
            time.sleep(.01)
        second = pool.submit(bench.decode, Path(sys.argv[2]))
        results = [first.result(), second.result()]
assert all(frames and not error for frames, error in results), results
"""
        master, slave = pty.openpty()
        try:
            before = termios.tcgetattr(slave)
            self.assertTrue(before[3] & termios.ECHO)
            with tempfile.TemporaryDirectory() as directory:
                source = Path(directory) / 'source.ts'
                source.write_bytes(self.data)
                result = subprocess.run(
                    [sys.executable, '-c', script, str(Path(bench.__file__).parent), str(source)],
                    stdin=slave, capture_output=True, timeout=10,
                )
            self.assertEqual(result.returncode, 0, result.stderr.decode(errors='replace'))
            self.assertEqual(termios.tcgetattr(slave), before,
                             'Parallel decoders changed terminal input settings')
        finally:
            os.close(master)
            os.close(slave)

    def capture_bytes(self, data, **kwargs):
        clock = HLSClock()

        class Response(io.BytesIO):
            def read1(self, size):
                chunk = self.read(size)
                clock.seconds = 4 * self.tell() / len(data)
                return chunk

        response = Response(data)
        response.status = 200
        probe = bench.FrameProbe
        with patch.object(bench, 'time', clock), \
                patch.object(bench, 'FrameProbe', side_effect=lambda started, record: probe(time.monotonic(), record)), \
                patch.object(bench, 'request', return_value=(io.BytesIO(), response)):
            return bench.capture('test.sock', '/live/control?prebuffer=0', 4, **kwargs)

    def test_partial_capture_is_separate_from_core_decode_errors(self):
        partial = self.data[self.positions[6]:self.positions[-1] + 188]
        value = self.capture_bytes(partial)
        self.assertEqual(value['decode_error'], '', value)
        self.assertTrue(value['raw_decode_error'])
        self.assertEqual(value['decode_class'], 'capture_boundary')
        self.assertTrue(bench.fresh(value), value)

    def test_packet_loss_inside_capture_cannot_pass_with_moving_frames(self):
        damaged = bytearray(self.data)
        pos = self.positions[36] + 188
        del damaged[pos:pos + 188]
        raw_hashes, raw_error = bench.decode(bytes(damaged))
        self.assertGreaterEqual(len(raw_hashes), 5)
        self.assertGreaterEqual(len(set(raw_hashes[-5:])), 3)
        self.assertTrue(raw_error)
        value = self.capture_bytes(bytes(damaged))
        self.assertTrue(value['decode_error'], value)
        self.assertEqual(value['decode_class'], 'core_error')
        self.assertFalse(bench.fresh(value), value)

    def test_latest_diagnostic_capture_is_bounded_and_matches_its_hash(self):
        with tempfile.TemporaryDirectory() as directory:
            first = self.data[self.positions[6]:self.positions[-1] + 188]
            second = self.data[self.positions[8]:self.positions[-2] + 188]
            self.capture_bytes(first, artifact_dir=directory)
            value = self.capture_bytes(second, artifact_dir=directory)
            files = list((Path(directory) / 'media').iterdir())
            self.assertEqual(len(files), 2)
            self.assertEqual((Path(directory) / value['capture_artifact']).read_bytes(), second)
            self.assertEqual(value['capture_sha256'], hashlib.sha256(second).hexdigest())
            self.capture_bytes(self.data[self.positions[4]:self.positions[8]], artifact_dir=directory)
            self.assertEqual(len(list((Path(directory) / 'media').iterdir())), 1,
                             'Incomplete recording left a stale complete-video export')

    def test_capture_without_complete_keyframe_interval_fails(self):
        value = self.capture_bytes(self.data[self.positions[4]:self.positions[8]])
        self.assertEqual(value['decode_class'], 'insufficient_video')
        self.assertFalse(bench.fresh(value), value)

    def test_partial_capture_keeps_a_replayable_complete_video(self):
        partial = self.data[self.positions[6]:self.positions[-1] + 188]
        with tempfile.TemporaryDirectory() as directory:
            value = self.capture_bytes(partial, artifact_dir=directory)
            validation = value['video_validation']
            complete = Path(directory) / validation['artifact']
            self.assertEqual(validation['sha256'], hashlib.sha256(complete.read_bytes()).hexdigest())
            self.assertEqual(complete.stat().st_size, validation['validated_bytes'])
            checked = subprocess.run(['ffmpeg', '-v', 'error', '-xerror', '-i', str(complete),
                                      '-map', '0:v:0', '-an', '-f', 'null', '-'],
                                     capture_output=True, timeout=15)
            self.assertEqual(checked.returncode, 0, checked.stderr)
            self.assertFalse(checked.stderr)
            self.assertEqual((Path(directory) / value['capture_artifact']).read_bytes(), partial)

    def test_capture_checker_reports_strict_damage_and_scope(self):
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory) / 'source.ts'
            source.write_bytes(self.data[self.positions[6]:self.positions[-1] + 188])
            out = Path(directory) / 'inspection'
            command = [sys.executable, str(Path(bench.__file__)), 'check-capture',
                       '--input', str(source), '--out', str(out)]
            checked = subprocess.run(command, capture_output=True, timeout=30)
            self.assertEqual(checked.returncode, 0, checked.stderr)
            report = json.loads((out / 'data/capture-check.json').read_text())
            self.assertEqual(report['status'], 'PASS')
            self.assertIn('offline', report['scope'])
            self.assertTrue(report['raw_decode_error'])
            self.assertEqual(source.read_bytes(), self.data[self.positions[6]:self.positions[-1] + 188])
            complete = out / 'media/complete.ts'
            preserved = complete.read_bytes()
            blocked = list(command)
            blocked[blocked.index('--input') + 1] = str(complete)
            checked = subprocess.run(blocked, capture_output=True, timeout=10)
            self.assertEqual(checked.returncode, 2, checked.stderr)
            self.assertEqual(complete.read_bytes(), preserved)
            damaged = bytearray(self.data)
            pos = self.positions[36] + 188
            del damaged[pos:pos + 188]
            source.write_bytes(damaged)
            checked = subprocess.run(command, capture_output=True, timeout=30)
            self.assertEqual(checked.returncode, 1, checked.stderr)
            report = json.loads((out / 'data/capture-check.json').read_text())
            self.assertEqual(report['decode_class'], 'core_error')
            self.assertEqual(report['status'], 'FAIL')
            source.unlink()
            checked = subprocess.run(command, capture_output=True, timeout=10)
            self.assertEqual(checked.returncode, 2, checked.stderr)

    def test_other_catalog_profiles_have_a_clean_complete_window(self):
        for profile in ('high', 'silent'):
            command = [arg for arg in bench.media_command(profile, 'normal', 'ts') if arg != '-re']
            command[-3:-3] = ['-t', '7']
            encoded = subprocess.run(command, capture_output=True, timeout=15)
            self.assertEqual(encoded.returncode, 0, encoded.stderr)
            hashes, info = bench.decode_capture(encoded.stdout[:-15 * 188])
            self.assertFalse(info['decode_error'], (profile, info))
            self.assertGreaterEqual(len(hashes), 5, profile)

    def test_interior_freeze_is_detected_after_the_picture_recovers(self):
        command = [arg for arg in bench.media_command('control', 'normal', 'ts') if arg != '-re']
        index = command.index('-vf') + 1
        command[index] += ',loop=loop=100:size=1:start=50,setpts=N/(25*TB)'
        command[command.index('-x264-params') + 1] = 'repeat-headers=1:scenecut=0'
        command[-3:-3] = ['-qp', '0', '-t', '10']
        encoded = subprocess.run(command, capture_output=True, timeout=30)
        self.assertEqual(encoded.returncode, 0, encoded.stderr)
        hashes, detail = bench.decode_capture(encoded.stdout)
        self.assertFalse(detail['decode_error'], detail)
        self.assertGreaterEqual(len(set(hashes[-5:])), 3)
        self.assertGreaterEqual(detail['max_media_freeze_s'], 3)
        self.assertFalse(bench.fresh({'decoded_frames': len(hashes),
                                     'tail_unique_frames': len(set(hashes[-5:])), **detail}))

    def test_timestamp_reset_is_not_hidden_by_decodable_moving_video(self):
        hashes, detail = bench.decode_capture(self.data + self.data)
        self.assertGreater(detail['video_pts_backsteps'], 0)
        self.assertTrue(detail['timing_error'])
        self.assertFalse(bench.fresh({'decoded_frames': len(hashes),
                                     'tail_unique_frames': len(set(hashes[-5:])), **detail}))

    def test_byte_limit_cannot_silently_shorten_a_successful_capture(self):
        with patch.dict(bench.THRESHOLDS, {'max_capture_mib': 0.25}):
            value = self.capture_bytes(self.data)
        self.assertEqual(value['end_reason'], 'byte_limit')
        self.assertFalse(value['capture_complete'])
        self.assertFalse(bench.fresh(value))

    def test_early_eof_with_a_decodable_recording_is_a_session_failure(self):
        response = io.BytesIO(self.data)
        response.status = 200
        with patch.object(bench, 'request', return_value=(io.BytesIO(), response)):
            value = bench.capture('test.sock', '/live/control', 60)
        self.assertGreaterEqual(value['decoded_frames'], 5)
        self.assertEqual(value['end_reason'], 'eof')
        self.assertFalse(bench.fresh(value))


class RecoveryTests(unittest.TestCase):
    def test_known_fault_retries_a_transient_but_requires_a_clean_sample(self):
        clock = HLSClock()
        rows = []
        good = {'decoded_frames': 8, 'tail_unique_frames': 5, 'decode_error': ''}
        bad = {**good, 'decode_error': 'epoch transition'}
        values = iter((bad, good))
        def capture(*args, **kwargs):
            clock.seconds += 4
            return next(values)
        with patch.object(bench, 'time', clock), patch.object(bench, 'capture', capture):
            value = bench.capture_recovery('test.sock', 'control', 4, lambda **r: rows.append(r), None)
        self.assertEqual(value['recovery_attempts'], 2)
        self.assertTrue(all(r['expected_recovery'] for r in rows))

    def test_persistent_core_error_does_not_get_accepted_as_recovery(self):
        clock = HLSClock()
        def capture(*args, **kwargs):
            clock.seconds += 5
            return {'decoded_frames': 8, 'tail_unique_frames': 5, 'decode_error': 'corrupt'}
        with patch.object(bench, 'time', clock), patch.object(bench, 'capture', capture):
            with self.assertRaisesRegex(RuntimeError, 'no clean fresh recovery'):
                bench.capture_recovery('test.sock', 'control', 4, lambda **r: None, None)


if __name__ == '__main__':
    unittest.main()
