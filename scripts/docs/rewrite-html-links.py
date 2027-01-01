#!/usr/bin/env python3
"""Rewrite mdBook README.html links to the published index.html files."""
from __future__ import annotations

import re
import sys
from pathlib import Path

HREF_RE = re.compile(r"""(?P<attr>href|src)=(?P<q>['"])(?P<url>[^'"]+)(?P=q)""")


def rewrite_url(url: str) -> str:
    if url.startswith(("http://", "https://", "mailto:", "javascript:", "data:", "#")):
        return url
    path, frag = url, ""
    if "#" in url:
        path, frag = url.split("#", 1)
        frag = "#" + frag
    if path.endswith("README.html"):
        path = path[: -len("README.html")] + "index.html"
    return path + frag


def rewrite_html(text: str) -> str:
    def repl(match: re.Match[str]) -> str:
        return f"{match.group('attr')}={match.group('q')}{rewrite_url(match.group('url'))}{match.group('q')}"

    return HREF_RE.sub(repl, text)


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: rewrite-html-links.py <book-dir>", file=sys.stderr)
        return 2
    root = Path(sys.argv[1])
    changed = 0
    for html in root.rglob("*.html"):
        if "rustdoc" in html.parts:
            continue
        original = html.read_text(encoding="utf-8")
        updated = rewrite_html(original)
        if updated != original:
            html.write_text(updated, encoding="utf-8")
            changed += 1
    print(f"rewrote README.html links in {changed} files")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
