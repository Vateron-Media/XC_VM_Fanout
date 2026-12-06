# Offline report assets

`report.js` and `report.css` render the benchmark's `data/charts.json` datasets.
Report text, chart labels and controls use English with `en-US` number formatting.
The HTML embeds the same JSON so it opens through `file://` without a server or
network access. SVG exports remain available when JavaScript is disabled.

Vendored Chart.js **4.6.2**, MIT license, unmodified npm distribution:

- [Official release](https://github.com/chartjs/Chart.js/releases/tag/v4.6.2)
- [UMD distribution](https://cdn.jsdelivr.net/npm/chart.js@4.6.2/dist/chart.umd.min.js)
- [License](https://github.com/chartjs/Chart.js/blob/v4.6.2/LICENSE.md)
- `vendor/chart.umd.min.js` SHA-256: `3f288f4f26882c26b58931fb586a9b4f30370b5de38d69dc005b0bd05b08e113`
- `vendor/chartjs-LICENSE.md` SHA-256: `41a84aa2caba645f966a18d9c2056b73e6d3a81d80bc0046bc0011a2634d4cce`

The renderer copies these local assets into each report. Running a benchmark
does not download packages. Update the version, license, checksums and footer
together when replacing the distribution; validate interactive charts and SVG
fallbacks after an update.

To check chart navigation, open a generated report with measured RSS data and run
[`test/check_report_ui.js`](../check_report_ui.js) in the browser's DevTools console.
It asserts plot height, zoom/pan/reset, axis selection, wheel behavior, legend
toggles, tooltip explanations and unchanged datasets. Pointer-handler checks use
synthetic events and stub native pointer capture; check physical dragging separately
when browser automation permits it. The script is a development check, not a
benchmark and is not copied into generated reports.
