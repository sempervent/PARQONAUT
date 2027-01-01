#!/usr/bin/env python3
"""Check internal Markdown links under docs/ (stdlib only)."""
from __future__ import annotations

import re
import sys
from pathlib import Path

REPO = Path(__file__).resolve().parents[2]
DOCS = REPO / "docs"
LINK_RE = re.compile(r"\]\(([^)]+)\)")
SKIP_PREFIXES = ("http://", "https://", "mailto:", "#")


def targets_from_summary() -> list[Path]:
    summary = DOCS / "SUMMARY.md"
    text = summary.read_text(encoding="utf-8")
    out: list[Path] = []
    for m in LINK_RE.finditer(text):
        href = m.group(1).strip()
        if href.startswith(SKIP_PREFIXES):
            continue
        if href.startswith("rustdoc/"):
            continue
        path = href.split("#", 1)[0]
        if not path:
            continue
        out.append((DOCS / path).resolve())
    return out


def published_markdown() -> set[Path]:
    published = {path for path in targets_from_summary() if path.suffix == ".md"}
    published.add((DOCS / "404.md").resolve())
    published.add((DOCS / "SUMMARY.md").resolve())
    edition = DOCS / "doc-edition.md"
    if edition.exists():
        published.add(edition.resolve())
    return published


def scan_file(md: Path, published: set[Path], errors: list[str], require_published: bool) -> None:
    base = md.parent
    for m in LINK_RE.finditer(md.read_text(encoding="utf-8")):
        href = m.group(1).strip()
        if href.startswith(SKIP_PREFIXES):
            continue
        if href.startswith("rustdoc/"):
            continue
        path_part, _, _anchor = href.partition("#")
        if not path_part:
            continue
        target = (base / path_part).resolve()
        if not str(target).startswith(str(DOCS.resolve())):
            errors.append(f"{md.relative_to(REPO)}: link leaves docs/: {href}")
            continue
        if not target.exists():
            errors.append(f"{md.relative_to(REPO)}: missing target {href}")
            continue
        if target.is_dir():
            errors.append(f"{md.relative_to(REPO)}: directory link {href}")
            continue
        if require_published and target.suffix == ".md" and target not in published:
            errors.append(f"{md.relative_to(REPO)}: unpublished docs target {href}")


def scan_changelog(errors: list[str]) -> None:
    changelog = REPO / "CHANGELOG.md"
    if not changelog.exists():
        errors.append("CHANGELOG.md: missing")
        return
    for m in LINK_RE.finditer(changelog.read_text(encoding="utf-8")):
        href = m.group(1).strip()
        if href.startswith(SKIP_PREFIXES):
            continue
        errors.append(
            "CHANGELOG.md: relative link is rewritten incorrectly when included in the mdBook: "
            f"{href}"
        )


def main() -> int:
    errors: list[str] = []
    published = published_markdown()
    for p in targets_from_summary():
        if not p.exists():
            errors.append(f"SUMMARY.md: missing {p.relative_to(REPO)}")
    scan_file(DOCS / "SUMMARY.md", published, errors, require_published=True)
    if (DOCS / "404.md").exists():
        scan_file(DOCS / "404.md", published, errors, require_published=True)
    for md in DOCS.rglob("*.md"):
        if "history" in md.parts or "development" in md.parts:
            continue
        if md.name == "SUMMARY.md":
            continue
        scan_file(md, published, errors, require_published=True)
    scan_changelog(errors)
    if errors:
        print("link check failed:", file=sys.stderr)
        for e in errors:
            print(f"  {e}", file=sys.stderr)
        return 1
    print("link check: OK")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
