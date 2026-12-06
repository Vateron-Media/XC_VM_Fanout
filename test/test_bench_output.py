"""Output checks: no lost artifacts, readable warnings, optional ANSI colors."""
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from bench_output import organize_report, paint, scenario_line, measurement
from bench_plots import render


class OutputTests(unittest.TestCase):
    def test_scenario_summaries_use_english(self):
        sample = {'sample_seconds': 60, 'bytes': 48000000, 'first_frame_ms': 450,
                  'max_fresh_gap_s': 0.1, 'max_media_freeze_s': 0,
                  'end_reason': 'duration', 'connection_released': False,
                  'decode_error': 'test diagnostic'}
        cases = [sample, {'first': sample, 'second': sample},
                 {'during': {}, 'after': sample},
                 {'sessions': [], 'clients': 2, 'source_connections': 1},
                 {'segments_checked': 30, 'sample_seconds': 60}]
        for value in cases:
            text = measurement(value)
            self.assertTrue(text)
            self.assertNotRegex(text, r'[А-Яа-яЁё]')
        self.assertIn('First frame: 450 ms', measurement(sample))

    def test_capture_boundary_is_kept_without_becoming_a_corruption_warning(self):
        row = {'id': 'moving', 'status': 'PASS', 'detail': {'decoded_frames': 8,
               'sample_seconds': 60, 'capture_budget_s': 60, 'bytes': 48000000,
               'end_reason': 'duration', 'decode_class': 'capture_boundary',
               'raw_decode_error': 'PPS diagnostic', 'decode_error': ''}}
        output = io.StringIO()
        with patch('sys.stdout', output), patch.dict(os.environ, {'NO_COLOR': '1'}):
            scenario_line(row, '/tmp/example')
        self.assertIn('60.0 / 60 s', output.getvalue())
        self.assertNotIn('WARN', output.getvalue())
        self.assertEqual(row['detail']['raw_decode_error'], 'PPS diagnostic')

    def test_colors_respect_tty_force_and_no_color(self):
        output = io.StringIO()
        with patch.dict(os.environ, {}, clear=True):
            self.assertEqual(paint('FAIL', 'FAIL', output), 'FAIL')
            with patch.object(output, 'isatty', return_value=True):
                self.assertIn('\033[31m', paint('FAIL', 'FAIL', output))
            with patch.dict(os.environ, {'FORCE_COLOR': '1'}):
                self.assertIn('\033[33m', paint('WARN', 'WARN', output))
                with patch.dict(os.environ, {'NO_COLOR': '1'}):
                    self.assertEqual(paint('WARN', 'WARN', output), 'WARN')

    def test_warning_does_not_change_pass_or_lose_diagnostics(self):
        with tempfile.TemporaryDirectory() as tmp:
            row = {'id': 'moving', 'status': 'PASS', 'detail': {'decoded_frames': 8, 'decode_error': 'line 1\nline 2'}}
            original = json.dumps(row)
            output = io.StringIO()
            with patch('sys.stdout', output), patch.dict(os.environ, {'FORCE_COLOR': '1'}, clear=True):
                scenario_line(row, tmp)
            self.assertIn('\033[32mPASS', output.getvalue())
            self.assertIn('\033[33mWARN', output.getvalue())
            self.assertIn('line 2', output.getvalue())
            self.assertEqual(json.dumps(row), original)

    def test_legacy_migration_preserves_data_and_runtime(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'results.json').write_text('{"results": []}')
            (root / 'metrics.jsonl').write_bytes(b'{"kind":"fixture"}\n')
            (root / 'fanout.log').write_text('kept log')
            (root / 'normal.ts').write_bytes(b'kept media')
            (root / 'daemon').mkdir()
            (root / 'daemon/config.json').write_text('{}')
            (root / 'origin').mkdir()
            (root / 'origin/source-events.jsonl').write_text('kept events')
            organize_report(root)
            self.assertEqual((root / 'data/metrics.jsonl').read_bytes(), b'{"kind":"fixture"}\n')
            self.assertEqual((root / 'logs/fanout.log').read_text(), 'kept log')
            self.assertEqual((root / 'logs/source-events.jsonl').read_text(), 'kept events')
            self.assertEqual((root / 'media/normal.ts').read_bytes(), b'kept media')
            self.assertTrue((root / 'runtime/daemon/config.json').exists())
            organize_report(root)

    def test_migration_conflict_does_not_overwrite_or_move_other_files(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            (root / 'data').mkdir()
            for name in ('results.json', 'data/results.json'):
                (root / name).write_text(name)
            (root / 'fanout.log').write_text('kept')
            with self.assertRaises(FileExistsError):
                organize_report(root)
            self.assertEqual((root / 'results.json').read_text(), 'results.json')
            self.assertEqual((root / 'data/results.json').read_text(), 'data/results.json')
            self.assertTrue((root / 'fanout.log').exists())

    def test_html_escapes_observation_and_embedded_json(self):
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            attack = '</script><img src=x onerror=alert(1)>'
            (root / 'results.json').write_text(json.dumps({'results': [{'id': attack, 'status': 'FAIL', 'reason': attack}]}))
            render(root)
            page = (root / 'charts.html').read_text()
            self.assertNotIn(attack, page)
            self.assertIn('\\u003c/script\\u003e', page)


if __name__ == '__main__':
    unittest.main()
