# Local execution artifacts

Dated run directories are ignored by Git. They may contain TS captures, generated
HLS segments, JSON/JSONL metrics, process state, logs and SVG plots. Keep each run
in a fresh `OUT` directory; Make defaults to a unique directory under `/tmp`.
Open `OUT/charts.html` for the offline, interactive Chart.js report.

```bash
make smoke OUT=/tmp/fanout-smoke-1
make selftest OUT=/tmp/fanout-selftest-1
make plot OUT=/tmp/fanout-selftest-1
```

Keep raw runs and dated reviews outside the repository. Permanent instructions
and architecture figures belong in `docs/`.

New runs group JSON/JSONL in `data/`, logs in `logs/`, SVG exports in `svg/`,
captures in `media/`, daemon/source files in `runtime/`, and local browser assets
in `assets/`. `make plot` also organizes completed reports from the old flat
layout, without overwriting conflicting destinations. See the [bench guide](../../docs/en/13-testing.md)
for the file map, console color controls and measurement limits.

The retained 2026-12-06 raw runs were moved outside the checkout to the sibling
`../XC_VM_Fanout-artifacts/2026-12-06/` directory (relative to the repository root).
Earlier raw runs are under `checks/`. The last successful load
(`fanout-load-hls-fixed-1/charts.html`) was recovered from its browser snapshot
after the original `111/` directory was already absent. Its charts, results and
environment survive; its original raw metrics and logs do not. This snapshot
is not a complete baseline. Those local files are not part of Git. Archived
reviews contain links to the preserved copies.
