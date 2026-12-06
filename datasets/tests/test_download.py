"""make datasets: checksum manifest and the manual fallback (no network)."""

from pathlib import Path

from datasets import download
from datasets.catalog import DATASETS

D = DATASETS["cookie_cats"]
CSV = "userid,version,sum_gamerounds,retention_1,retention_7\n1,gate_30,3,False,False\n"


def fake_downloader(content=CSV):
    def dl(d, raw: Path):
        d.raw_dir(raw).mkdir(parents=True, exist_ok=True)
        d.raw_path(raw).write_text(content)

    return dl


def boom(d, raw):
    raise ConnectionError("network down")


def test_missing_credentials_is_reported_not_fatal(tmp_path, capsys, monkeypatch):
    monkeypatch.setattr(download, "have_credentials", lambda *a, **k: False)
    monkeypatch.setattr(download, "MANIFEST", tmp_path / "manifest.yaml")
    rc = download.main(["cookie_cats"], raw=tmp_path)
    out = capsys.readouterr().out
    assert rc == 0
    assert "missing" in out and D.url in out and str(D.raw_dir(tmp_path)) in out


def test_failed_download_falls_back_to_instructions(tmp_path):
    s = download.ensure(D, tmp_path, {}, downloader=boom, creds=True)
    assert s.state == "failed" and "network down" in s.detail
    assert D.url in download.manual_instructions(D, tmp_path)


def test_checksum_recorded_then_verified_then_mismatch(tmp_path):
    m: dict = {}
    s = download.ensure(D, tmp_path, m, downloader=fake_downloader(), creds=True)
    assert s.state == "downloaded" and m["cookie_cats"]["rows"] == 1
    # A file placed by hand (the manual path) is verified the same way.
    assert download.ensure(D, tmp_path, m, downloader=boom, creds=False).state == "ok"
    D.raw_path(tmp_path).write_text(CSV + "2,gate_40,5,True,False\n")
    s = download.ensure(D, tmp_path, m, downloader=boom, creds=False)
    assert s.state == "mismatch" and "sha256" in s.detail


def test_unexpected_columns_are_rejected(tmp_path):
    s = download.ensure(D, tmp_path, {}, downloader=fake_downloader("a,b\n1,2\n"), creds=True)
    assert s.state == "mismatch" and "columns" in s.detail


def test_credentials_sources(tmp_path):
    assert download.have_credentials({"KAGGLE_API_TOKEN": "x"}, tmp_path)
    assert download.have_credentials({"KAGGLE_USERNAME": "u", "KAGGLE_KEY": "k"}, tmp_path)
    assert not download.have_credentials({"KAGGLE_USERNAME": "u"}, tmp_path)
    (tmp_path / ".kaggle").mkdir()
    (tmp_path / ".kaggle" / "kaggle.json").write_text("{}")
    assert download.have_credentials({}, tmp_path)
