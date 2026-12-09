from pathlib import Path

import pytest

from ingestion import storage


def test_parse_abfss_url() -> None:
    url = "abfss://landing@stpulse.dfs.core.windows.net/dev/smard/date=2026-12-07/part-0.parquet"
    assert storage.parse_abfss(url) == ("stpulse", "landing", "dev/smard/date=2026-12-07/part-0.parquet")


def test_parse_rejects_other_urls() -> None:
    with pytest.raises(ValueError, match="ADLS"):
        storage.parse_abfss("https://example.com/file")


def test_abfss_paths_go_to_adls(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, bytes]] = []
    monkeypatch.setattr(storage, "_upload_adls", lambda url, data: calls.append((url, data)))
    url = "abfss://landing@stpulse.dfs.core.windows.net/dev/x.parquet"
    assert storage.write_bytes(url, b"abc") == url
    assert calls == [(url, b"abc")]


def test_local_write_replaces_the_file(tmp_path: Path) -> None:
    target = tmp_path / "a" / "b.bin"
    storage.write_bytes(str(target), b"first")
    storage.write_bytes(str(target), b"second")
    assert target.read_bytes() == b"second"
    assert list(target.parent.iterdir()) == [target]
