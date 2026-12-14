"""Check that every number in the README results tables appears in its linked file.

    python3 deploy/docs_check.py [README.md]        # make docs-check

A results table is any Markdown table under a "## Results" heading (up to the
next "## " heading) whose header has a "Source" column. For each row, every
number in the other non-first columns (the measured values) must occur in at
least one file the Source cell links to. A linked directory stands for every
file under it, and a glob link (`check_*.txt`) for every file it matches.
A README number matches a number in the file that rounds to it at the
precision shown: "54.1" matches 54.06, "0.173" matches 0.17325. Signs and
thousands separators are ignored. A "k" or "M" suffix scales by 10^3 / 10^6
("779k" matches 779,123), and "%" also tries the fraction ("−43.8%" matches
0.4381). Scientific notation is one number. A number computed from the file
(a sum, a ratio, a rate from a latency) does not match: put it in the file.
Exits 1 and lists each missing number.
"""

from __future__ import annotations

import re
import sys
from pathlib import Path

LINK = re.compile(r"\[([^\]]*)\]\(([^)\s]+)\)")
NUMBER = re.compile(r"\d[\d,]*(?:\.\d+)?(?:e[-+−]?\d+)?(?:\s?(?:k|M|%)(?![A-Za-z]))?")
FILE_NUMBER = re.compile(r"\d+(?:\.\d+)?(?:[eE][-+]?\d+)?")


def table_rows(text: str) -> list[list[str]]:
    """Rows (as cell lists) of the results tables, header row first per table."""
    out: list[list[str]] = []
    in_results = False
    header: list[str] | None = None
    for line in text.splitlines():
        if line.startswith("## "):
            in_results = line.strip().lower().startswith("## results")
            header = None
            continue
        if not in_results or not line.startswith("|"):
            header = None if not line.startswith("|") else header
            continue
        cells = [c.strip() for c in line.strip().strip("|").split("|")]
        if all(set(c) <= set("-: ") for c in cells):
            continue
        if header is None:
            header = cells
            if "source" in (c.lower() for c in cells):
                out.append(["__header__", *cells])
            else:
                header = []
            continue
        if header:
            out.append(cells)
    return out


def numbers(cell: str) -> list[str]:
    cell = LINK.sub(lambda m: m.group(1), cell)
    cell = re.sub(r"`[^`]*`", "", cell)
    return [m.group(0).replace(" ", "").rstrip(",") for m in NUMBER.finditer(cell)]


def files_for(source: str, base: Path) -> list[Path]:
    paths: list[Path] = []
    for _, target in LINK.findall(source):
        if "://" in target:
            continue
        rel = target.split("#", 1)[0]
        if not rel:
            continue
        if any(ch in rel for ch in "*?["):
            paths += sorted(p for p in base.glob(rel) if p.is_file())
            continue
        p = base / rel
        if p.is_dir():
            paths += sorted(q for q in p.rglob("*") if q.is_file())
        elif p.is_file():
            paths.append(p)
        else:
            raise SystemExit(f"docs-check: broken link {target}")
    return paths


def file_numbers(text: str) -> list[float]:
    text = re.sub(r"(?<=\d),(?=\d{3})", "", text)
    return [float(n) for n in FILE_NUMBER.findall(text)]


def found(num: str, values: list[float]) -> bool:
    suffix = num[-1] if num[-1] in "kM%" else ""
    digits = num.rstrip("kM%").replace(",", "").replace("−", "-")
    value = float(digits)
    mantissa = digits.lower().split("e")[0]
    places = len(mantissa.split(".")[1]) if "." in mantissa else 0
    exp = int(digits.lower().split("e")[1]) if "e" in digits.lower() else 0
    tol = 0.5 * 10 ** (exp - places) * (1 + 1e-9)
    scales = {"": [1.0], "k": [1e3], "M": [1e6], "%": [1.0, 0.01]}[suffix]
    return any(abs(v / s - abs(value)) <= tol for s in scales for v in values)


def main() -> int:
    readme = Path(sys.argv[1] if len(sys.argv) > 1 else "README.md")
    base = readme.parent
    rows = table_rows(readme.read_text())
    checked, missing = 0, []
    src_col = 0
    for row in rows:
        if row[0] == "__header__":
            src_col = [c.lower() for c in row[1:]].index("source")
            continue
        source = row[src_col] if src_col < len(row) else ""
        files = files_for(source, base)
        if not files:
            missing.append((row[0], "-", "row links no file"))
            continue
        corpus = "\n".join(f.read_text(errors="replace") for f in files)
        values = file_numbers(corpus)
        for i, cell in enumerate(row):
            if i in (0, src_col):
                continue
            for num in numbers(cell):
                checked += 1
                if not found(num, values):
                    missing.append((row[0], num, ", ".join(str(f) for f in files)))
    n_rows = sum(r[0] != "__header__" for r in rows)
    print(f"docs-check: {readme}: {checked} numbers in {n_rows} rows")
    for what, num, where in missing:
        print(f"  MISSING {num!r} (row {what!r}) in {where}")
    print("docs-check: ok" if not missing else f"docs-check: {len(missing)} missing")
    return 1 if missing else 0


if __name__ == "__main__":
    sys.exit(main())
