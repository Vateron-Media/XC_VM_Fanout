# Architecture figures / Архитектурные схемы

Editable sources: `en/*.dot`, `ru/*.dot`. Rendered PNG and SVG files live in
`../assets/architecture/<language>/`. PNGs are embedded in Markdown so a viewer
does not need Mermaid support. SVGs remain available for zooming and export.

```bash
make diagrams
```

Requires Python 3 and Graphviz (`dot`), with DejaVu Sans for the tested font layout.
No daemon, socket, media encoder or web service is needed. Rendered assets are
intentional documentation files and are included in Git. Raw test-run graphs are
separate artifacts under the ignored `test/reports/` directories.
Re-running `make diagrams` overwrites the same PNG/SVG paths; it does not create
timestamped copies or remove the SVG exports after rendering PNGs.

The figures describe code at fanout commit `7d923493` and XC_VM commit
`fa07065e`. They are not measurements. Update both languages and the referring
documentation when changing an interface or ownership boundary. See chapter 11
([RU](../ru/11-diagrams.md), [EN](../en/11-diagrams.md)) for code references.

Источники можно править в любом текстовом редакторе и пересобрать командой выше.
Подпись стрелки определяет смысл связи: запрос, зависимость или медиаданные.
В схемах медиатракта зелёные стрелки — байты, пунктирные — управление; в схеме
пакетов стрелки показывают зависимости. Толщина линии не означает пропускную способность.
