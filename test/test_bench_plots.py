"""Plot checks use marked fixtures; they are not performance measurements."""

import json
from pathlib import Path
import tempfile
import unittest
import xml.etree.ElementTree as ET

from bench_plots import render


class PlotTests(unittest.TestCase):
    def test_live_session_measurements_are_labelled_and_rendered(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'environment.json').write_text(json.dumps({'profile': 'smoke', 'capture_policy': 'continuous-session/live-decoder-v3'}))
            rows = [{'time': 100, 'kind': 'frame', 'stream': 'high', 'session_id': 'a', 'fresh_gap_s': 0.04},
                    {'time': 101, 'kind': 'client', 'stream': 'high', 'bytes': 48000000,
                     'sample_seconds': 60, 'first_frame_ms': 450}]
            (path / 'metrics.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
            (path / 'results.json').write_text(json.dumps({'results': []}))
            render(path)
            report = json.loads((path / 'data/charts.json').read_text())
            charts = {c['id']: c for c in report['charts']}
            self.assertEqual(charts['first-frame']['status'], 'AVAILABLE')
            self.assertEqual(charts['frame-pauses']['status'], 'AVAILABLE')
            html = (path / 'charts.html').read_text()
            self.assertIn('<html lang="en">', html)
            self.assertIn('Metric definitions', html)
            self.assertIn('Run report', html)
            self.assertNotIn('older capture method', html)
            self.assertNotRegex(html, r'[А-Яа-яЁё]')
            self.assertNotRegex((path / 'assets/report.js').read_text(), r'[А-Яа-яЁё]')
            self.assertNotRegex(json.dumps(report, ensure_ascii=False), r'[А-Яа-яЁё]')
            for entry in charts.values():
                self.assertNotRegex((path / entry['file']).read_text(), r'[А-Яа-яЁё]')

    def test_recovered_report_without_raw_metrics_is_not_overwritten(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'data').mkdir()
            file = path / 'data/charts.json'
            content = json.dumps({'recovery_note': 'raw input is absent', 'charts': []})
            file.write_text(content)
            with self.assertRaisesRegex(FileNotFoundError, 'not overwritten'):
                render(path)
            self.assertEqual(file.read_text(), content)
            self.assertFalse((path / 'svg').exists())

    def test_source_self_checks_and_svg_labels_use_english(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'catalog-selftest.json').write_text(json.dumps({'observations': [
                {'early_pts': [1, 2], 'late_pts': [4, 5], 'early_frames': 12,
                 'late_frames': 12, 'same_pid': True, 'epoch': 1}]}))
            (path / 'selftest.json').write_text(json.dumps({'results': [
                {'id': 'moving', 'status': 'PASS', 'observation': {'tail_unique_frames': 5}},
                {'id': 'frozen', 'status': 'PASS', 'observation': {'tail_unique_frames': 1}}]}))
            charts = render(path)
            self.assertEqual({chart['id'] for chart in charts}, {'source-clock', 'freshness'})
            for entry in charts:
                self.assertNotRegex((path / entry['file']).read_text(), r'[А-Яа-яЁё]')
            self.assertNotRegex((path / 'charts.html').read_text(), r'[А-Яа-яЁё]')

    def test_strict_core_error_counts_but_boundary_and_legacy_diagnostics_do_not(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'environment.json').write_text(json.dumps({'profile': 'load'}))
            rows = [{'time': 100, 'kind': 'phase', 'phase': 'load_step', 'clients': 2}]
            for index, detail in enumerate(({'decode_class': 'core_error', 'decode_error': 'corrupt'},
                                             {'decode_class': 'capture_boundary', 'raw_decode_error': 'PPS'},
                                             {'decode_error': 'legacy raw diagnostic'})):
                rows.append({'time': 101 + index, 'kind': 'client', 'stream': 's', 'bytes': 1000,
                             'sample_seconds': 1, 'ttfb_ms': 1, 'decoded_frames': 8,
                             'tail_unique_frames': 5, **detail})
            rows.append({'time': 110, 'kind': 'phase', 'phase': 'cooldown'})
            (path / 'metrics.jsonl').write_text(''.join(json.dumps(r) + '\n' for r in rows))
            render(path)
            summary = json.loads((path / 'data/scaling.json').read_text())
            self.assertAlmostEqual(summary[0]['error_percent'], 100 / 3)
            report = json.loads((path / 'data/charts.json').read_text())
            self.assertEqual(len(report['warnings']), 3)
            self.assertIn('raw_decode_error', report['warnings'][1])

    def test_negative_detector_failure_appears_in_html_without_extra_point(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / 'selftest.json').write_text(json.dumps({
                'results': [{'id': 'normal', 'status': 'PASS', 'observation': {'tail_unique_frames': 5}},
                            {'id': 'freeze', 'status': 'PASS', 'observation': {'tail_unique_frames': 1}}],
                'negative_control': {'id': 'negative_stale_frame', 'status': 'FAIL', 'reason': 'intentional negative control'}}))
            render(path)
            report = json.loads((path / 'data/charts.json').read_text())
            self.assertEqual(report['results'][-1]['status'], 'FAIL')
            self.assertEqual(len(report['charts'][0]['data']['series']), 2)
            self.assertIn('negative_stale_frame', (path / 'charts.html').read_text())

    def test_blocked_run_never_creates_fake_points(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "environment.json").write_text(
                json.dumps({"profile": "load", "topology": "single"})
            )
            (path / "results.json").write_text(
                json.dumps(
                    {"results": [{"status": "BLOCKED", "reason": "socket EPERM"}]}
                )
            )
            charts = render(path)
            self.assertTrue(charts)
            self.assertTrue(all(c["status"] in ("BLOCKED", "N/A") for c in charts))
            for entry in charts:
                tree = ET.parse(path / entry["file"])
                self.assertEqual(
                    len(tree.findall(".//{http://www.w3.org/2000/svg}circle")), 0
                )
            self.assertIn("socket EPERM", (path / "svg/ttfb_ms.svg").read_text())
            report = json.loads((path / "data/charts.json").read_text())
            self.assertTrue(all(c['data']['kind'] == 'unavailable' for c in report['charts']))

    def test_step_rates_use_whole_window_and_count_transport_errors(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp)
            (path / "environment.json").write_text(
                json.dumps({"profile": "load", "topology": "single"})
            )
            rows = [
                {"time": 100, "kind": "phase", "phase": "load_step", "clients": 1},
                {
                    "time": 101,
                    "kind": "client",
                    "stream": "s",
                    "bytes": 1000,
                    "sample_seconds": 1,
                    "ttfb_ms": 20,
                    "decoded_frames": 8,
                    "tail_unique_frames": 5,
                },
                {
                    "time": 105,
                    "kind": "client_error",
                    "stream": "s",
                    "reason": "closed",
                },
                {"time": 110, "kind": "phase", "phase": "load_step", "clients": 2},
                {
                    "time": 111,
                    "kind": "client",
                    "stream": "s",
                    "bytes": 3000,
                    "sample_seconds": 2,
                    "ttfb_ms": 30,
                    "decoded_frames": 8,
                    "tail_unique_frames": 5,
                },
                {"time": 120, "kind": "phase", "phase": "cooldown"},
            ]
            (path / "metrics.jsonl").write_text(
                "".join(json.dumps(r) + "\n" for r in rows)
            )
            charts = {c["id"]: c for c in render(path)}
            data = json.loads((path / "data/scaling.json").read_text())
            self.assertEqual(data[0]["n"], 2)
            self.assertEqual(data[0]["error_percent"], 50)
            self.assertAlmostEqual(data[0]["output_mbps"], 0.0008)
            self.assertEqual(data[0]["ttfb_p95_ms"], 20)
            self.assertEqual(charts["scaling"]["status"], "AVAILABLE")
            self.assertEqual(charts["first-frame"]["status"], "BLOCKED")
            self.assertEqual(charts["rss_kb"]["status"], "BLOCKED")
            self.assertEqual(charts["cluster-recovery"]["status"], "N/A")
            points = charts['ttfb_ms']['data']['series']['s']
            self.assertEqual(points, [(1, 20), (11, 30)])
            svg = ET.parse(path / charts['ttfb_ms']['file'])
            self.assertEqual(len(svg.findall('.//{http://www.w3.org/2000/svg}circle')), len(points))
            self.assertIn('assets/chart.umd.min.js', (path / 'charts.html').read_text())
            self.assertNotIn('https://cdn.', (path / 'charts.html').read_text())
            render(path)  # Already organized reports must render again unchanged.


if __name__ == "__main__":
    unittest.main()
