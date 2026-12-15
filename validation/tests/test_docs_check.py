"""deploy/docs_check.py: README numbers must appear in their linked files."""

from __future__ import annotations

import importlib.util
from pathlib import Path

import pytest

_SPEC = importlib.util.spec_from_file_location(
    "docs_check", Path(__file__).resolve().parents[2] / "deploy" / "docs_check.py"
)
dc = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(dc)


@pytest.mark.parametrize(
    ("num", "text", "ok"),
    [
        ("54.1", "54.06 ns/op", True),  # rounds to the precision shown
        ("54.1", "54.16 ns/op", False),
        ("0.173", "0.17325", True),
        ("779k", "779123 events/s", True),
        ("20.3M", "20308127 evals/s", True),
        ("43.8%", "0.4381", True),  # % also tries the fraction
        ("43.8%", "43.8", True),
        ("149,848", "149848", True),
        ("1.68e-13", "rel.diff 1.68e-13", True),
        ("1.68e-13", "rel.diff 1.71e-13", False),
        ("187", "88 33 33 33", False),  # a sum is not in the file
    ],
)
def test_found(num: str, text: str, ok: bool) -> None:
    assert dc.found(num, dc.file_numbers(text)) is ok


def test_units_are_not_suffixes() -> None:
    assert dc.numbers("**2.1 GB → 997 MB**; 83 → 0") == ["2.1", "997", "83", "0"]
    assert dc.numbers("779k–789k events/s; −43.8%") == ["779k", "789k", "43.8%"]


def _readme(tmp_path: Path, measured: str) -> Path:
    (tmp_path / "r").mkdir(parents=True)
    (tmp_path / "r" / "out.txt").write_text("wall 6.7 s, peak RSS 7.69 GiB\n")
    readme = tmp_path / "README.md"
    readme.write_text(
        "# x\n\n## Results\n\n| What | Measured | Source |\n|---|---|---|\n"
        f"| run (14 days) | {measured} | [out](r/out.txt) |\n\n## Other\n\n"
        "| What | Measured | Source |\n|---|---|---|\n| y | 999 | [out](r/out.txt) |\n"
    )
    return readme


def test_main_passes_and_fails(tmp_path: Path, monkeypatch, capsys) -> None:
    readme = _readme(tmp_path, "**6.7 s**, 7.69 GiB")
    monkeypatch.setattr("sys.argv", ["docs_check", str(readme)])
    assert dc.main() == 0  # the first column and tables outside "Results" are not checked

    readme = _readme(tmp_path / "b", "6.8 s")
    monkeypatch.setattr("sys.argv", ["docs_check", str(readme)])
    assert dc.main() == 1
    assert "MISSING '6.8'" in capsys.readouterr().out


def test_broken_link_fails(tmp_path: Path, monkeypatch) -> None:
    readme = tmp_path / "README.md"
    table = "| What | Measured | Source |\n|---|---|---|\n| a | 1 | [x](nope.txt) |\n"
    readme.write_text("## Results\n\n" + table)
    monkeypatch.setattr("sys.argv", ["docs_check", str(readme)])
    with pytest.raises(SystemExit, match="broken link"):
        dc.main()
