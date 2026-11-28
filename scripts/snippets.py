#!/usr/bin/env python3
"""Render or verify source snippets in Markdown."""
import argparse
import os
from pathlib import Path
import re
import sys
from textwrap import dedent
from urllib.parse import quote, unquote, urlsplit

ROOT = Path(__file__).resolve().parents[1]
REGION_START = re.compile(r"\s*(?://|#|--)\s*region ([a-z][a-z0-9-]*)\s*")
REGION_END = re.compile(r"\s*(?://|#|--)\s*endregion\s*")
SNIPPET = re.compile(
    r"^<!-- snippet: ([a-zA-Z0-9_.\-/]+)#([a-z][a-z0-9-]*) -->\n"
    r".*?^<!-- /snippet -->$", re.MULTILINE | re.DOTALL
)
LINK = re.compile(r"\]\(([^ )\n]+)")
LANG = {".java": "java", ".yaml": "yaml", ".sh": "bash", ".properties": "properties", ".py": "python", ".sql": "sql"}
SKIP = {".git", "target", ".idea", ".venv"}


def regions(source):
    found = {}
    active = None
    lines = source.read_text(encoding="utf-8").splitlines()
    for line_number, line in enumerate(lines, 1):
        match = REGION_START.fullmatch(line)
        if match:
            name = match[1]
            if active or name in found:
                raise ValueError(f"{source}:{line_number}: nested or duplicate region {name}")
            active = (name, line_number + 1)
        elif REGION_END.fullmatch(line):
            if not active or active[1] >= line_number:
                raise ValueError(f"{source}:{line_number}: unmatched or empty region")
            name, start = active
            found[name] = (start, line_number - 1, dedent("\n".join(lines[start - 1:line_number - 1])))
            active = None
    if active:
        raise ValueError(f"{source}: unclosed region {active[0]}")
    return found


def render(doc, markdown, root, cache):
    def replacement(match):
        source = (root / match[1]).resolve()
        if not source.is_relative_to(root) or not source.is_file():
            raise ValueError(f"{doc}: missing or invalid snippet file {match[1]}")
        if source not in cache:
            cache[source] = regions(source)
        if match[2] not in cache[source]:
            raise ValueError(f"{doc}: no region {match[2]} in {match[1]}")
        start, end, snippet = cache[source][match[2]]
        relative = quote(Path(os.path.relpath(source, doc.parent)).as_posix(), safe="/")
        anchor = f"L{start}" if start == end else f"L{start}-L{end}"
        language = LANG.get(source.suffix, "")
        longest = max((len(run) for run in re.findall(r"`+", snippet)), default=0)
        fence = "`" * max(3, longest + 1)
        return (
            f"<!-- snippet: {match[1]}#{match[2]} -->\n\n"
            f"[Open {source.name} on GitHub (lines {start}–{end})]({relative}#{anchor})\n\n"
            f"{fence}{language}\n{snippet}\n{fence}\n\n<!-- /snippet -->"
        )

    matches = list(SNIPPET.finditer(markdown))
    if markdown.count("<!-- snippet:") != len(matches) or markdown.count("<!-- /snippet") != len(matches):
        raise ValueError(f"{doc}: malformed or nested snippet block")
    return SNIPPET.sub(replacement, markdown)


def validate_links(doc, markdown, root):
    """Check local file targets, plus line fragments when present."""
    fenced = None
    for line in markdown.splitlines():
        fence = re.match(r"^\s*(`{3,}|~{3,})", line)
        if fence and (fenced is None or (fence[1][0] == fenced[0] and len(fence[1]) >= len(fenced))):
            fenced = fence[1] if fenced is None else None
            continue
        if fenced:
            continue
        for match in LINK.finditer(line):
            link = urlsplit(match[1])
            if link.scheme or link.netloc or not link.path:
                continue
            target = (doc.parent / unquote(link.path)).resolve()
            if not target.is_relative_to(root) or not target.exists():
                raise ValueError(f"{doc}: broken relative link {match[1]}")
            line_range = re.fullmatch(r"L([1-9][0-9]*)(?:-L([1-9][0-9]*))?", link.fragment)
            if line_range:
                start = int(line_range[1])
                end = int(line_range[2] or start)
                if not target.is_file() or not start <= end <= len(target.read_text(encoding="utf-8").splitlines()):
                    raise ValueError(f"{doc}: invalid source lines {match[1]}")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--check", action="store_true", help="fail without changing Markdown")
    args = parser.parse_args()
    errors = []
    cache = {}
    changes = {}
    for directory, dirs, files in os.walk(ROOT):
        dirs[:] = sorted(set(dirs) - SKIP)
        for file in sorted(files):
            if not file.endswith(".md"):
                continue
            doc = Path(directory) / file
            try:
                actual = doc.read_text(encoding="utf-8")
                expected = render(doc, actual, ROOT, cache)
                validate_links(doc, expected, ROOT)
                if actual != expected:
                    if args.check:
                        errors.append(f"{doc.relative_to(ROOT)}: stale snippets")
                    else:
                        changes[doc] = expected
            except ValueError as error:
                errors.append(str(error))
    if errors:
        print("\n".join(errors), file=sys.stderr)
        print("After fixing source markers/links, run python3 scripts/snippets.py.", file=sys.stderr)
        return 1
    for doc, markdown in changes.items():
        doc.write_text(markdown, encoding="utf-8", newline="\n")
    print(f"Snippet and relative-link checks passed ({len(changes)} documents updated).")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
