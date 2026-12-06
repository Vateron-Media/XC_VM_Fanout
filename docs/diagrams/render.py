#!/usr/bin/env python3
"""Render editable DOT architecture diagrams without network services."""
from pathlib import Path
import shutil
import subprocess


def main():
    dot = shutil.which("dot")
    if not dot:
        raise SystemExit("Graphviz is required: install graphviz, then run make diagrams")
    root = Path(__file__).resolve().parent
    sources = sorted(root.glob("*/*.dot"))
    if not sources:
        raise SystemExit("No architecture DOT sources found")
    style = ["-Gbgcolor=white", "-Gpad=0.3", "-Gnodesep=0.35", "-Granksep=0.55",
             "-Gfontname=DejaVu Sans", "-Gfontsize=20", "-Gsplines=polyline",
             "-Nfontname=DejaVu Sans", "-Nfontsize=14", "-Nshape=box",
             "-Nstyle=rounded,filled", "-Nmargin=0.18,0.12", "-Npenwidth=1.3",
             "-Efontname=DejaVu Sans", "-Efontsize=11", "-Earrowsize=0.8"]
    for source in sources:
        directory = root.parent / "assets" / "architecture" / source.parent.name
        directory.mkdir(parents=True, exist_ok=True)
        for fmt, dpi in (("svg", 96), ("png", 144)):
            target = directory / (source.stem + "." + fmt)
            subprocess.run([dot, *style, f"-Gdpi={dpi}", f"-T{fmt}", str(source), "-o", str(target)], check=True)
        print(f"Rendered {source.parent.name}/{source.stem}: SVG + PNG")


if __name__ == "__main__":
    main()
