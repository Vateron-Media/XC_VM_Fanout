# xc_fanout documentation

`xc_fanout` is XC_VM's native live-stream **fan-out** daemon: one process pulls
each source exactly once and fans it out to many viewers through nginx, keeping
PHP out of the byte path, and produces HLS (including AES-128 encrypted) entirely
in memory.

This describes the classic nginx integration. The optional Go front and the
agent/cluster roles are covered in the language guides.
The architecture figures ([Русский](ru/11-diagrams.md), [English](en/11-diagrams.md)) show how the daemon and XC_VM exchange control, state and media. They are embedded as PNG; SVG and editable DOT sources are included.

Choose a language / выберите язык:

- 🇬🇧 **[English](en/README.md)**
- 🇷🇺 **[Русский](ru/README.md)**
