#!/usr/bin/env python3
"""Fail if built mdBook HTML has missing or prefix-escaping relative links."""
from __future__ import annotations

import sys
from html.parser import HTMLParser
from pathlib import Path
from urllib.parse import unquote, urlparse


SITE_PREFIX = "/PARQONAUT/"


class LinkParser(HTMLParser):
    def __init__(self) -> None:
        super().__init__()
        self.urls: list[str] = []
        self.base_href: str | None = None

    def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
        data = dict(attrs)
        if tag == "base" and data.get("href"):
            self.base_href = data["href"]
        for key in ("href", "src"):
            value = data.get(key)
            if value:
                self.urls.append(value)


def iter_html(root: Path) -> list[Path]:
    pages = []
    for path in sorted(root.rglob("*.html")):
        if "rustdoc" in path.parts:
            continue
        pages.append(path)
    return pages


def resolve_target(root: Path, page: Path, raw: str, base_href: str | None) -> Path | None:
    parsed = urlparse(raw)
    path_part = unquote(parsed.path)
    if path_part.startswith(SITE_PREFIX) or path_part == SITE_PREFIX.rstrip("/"):
        rel = path_part[len(SITE_PREFIX.rstrip("/")) :].lstrip("/")
        target = (root / rel).resolve() if rel else root.resolve()
        return target
    if path_part.startswith("/"):
        return None
    if not path_part:
        return page
    if base_href and (base_href.startswith(SITE_PREFIX) or base_href == SITE_PREFIX.rstrip("/")):
        return (root / path_part).resolve()
    return (page.parent / path_part).resolve()


def check_page(root: Path, page: Path, errors: list[str]) -> None:
    parser = LinkParser()
    parser.feed(page.read_text(encoding="utf-8"))
    root_resolved = root.resolve()
    for raw in parser.urls:
        if raw.startswith(("#", "mailto:", "javascript:", "data:")):
            continue
        parsed = urlparse(raw)
        if parsed.scheme in {"http", "https"}:
            continue
        path_part = unquote(parsed.path)
        if not path_part and not parsed.fragment:
            continue
        target = resolve_target(root, page, raw, parser.base_href)
        if target is None:
            errors.append(f"{page.relative_to(root)}: escapes book root: {raw}")
            continue
        try:
            target.relative_to(root_resolved)
        except ValueError:
            if target != root_resolved:
                errors.append(f"{page.relative_to(root)}: escapes book root: {raw}")
                continue
        if target == root_resolved or target.is_dir():
            index = (root_resolved / "index.html") if target == root_resolved else (target / "index.html")
            if index.exists():
                continue
        if not target.exists():
            errors.append(f"{page.relative_to(root)}: missing {raw}")


def main() -> int:
    if len(sys.argv) != 2:
        print("usage: check-html-links.py <book-dir>", file=sys.stderr)
        return 2
    root = Path(sys.argv[1])
    if not (root / "print.html").is_file():
        print(f"missing {root / 'print.html'}", file=sys.stderr)
        return 1
    errors: list[str] = []
    pages = iter_html(root)
    for page in pages:
        check_page(root, page, errors)
    if errors:
        print("html link check failed:", file=sys.stderr)
        for error in errors:
            print(f"  {error}", file=sys.stderr)
        return 1
    print(f"html link check: OK ({len(pages)} pages)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
