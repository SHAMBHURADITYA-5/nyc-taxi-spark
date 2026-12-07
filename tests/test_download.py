import io

import pytest

from taxi import download
from taxi.download import fetch, months


class Reply(io.BytesIO):
    def __init__(self, data: bytes, length: int):
        super().__init__(data)
        self.headers = {"Content-Length": str(length)}


def test_months_cross_the_year_end():
    assert months("2024-11", "2025-02") == ["2024-11", "2024-12", "2025-01", "2025-02"]
    assert len(months("2023-01", "2025-06")) == 30


@pytest.mark.parametrize("bad", [("2025-02", "2025-01"), ("2025-13", "2026-01")])
def test_bad_ranges_are_refused(bad):
    with pytest.raises(ValueError):
        months(*bad)


def test_short_download_leaves_nothing_behind(tmp_path, monkeypatch):
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda *a, **k: Reply(b"half", 8))
    with pytest.raises(OSError, match="stopped early"):
        fetch("http://x", tmp_path / "f")
    assert list(tmp_path.iterdir()) == []


def test_finished_file_is_not_downloaded_again(tmp_path, monkeypatch):
    monkeypatch.setattr(download.urllib.request, "urlopen", lambda *a, **k: Reply(b"full", 4))
    assert fetch("http://x", tmp_path / "f") is True
    assert (tmp_path / "f").read_bytes() == b"full"
    assert fetch("http://x", tmp_path / "f") is False
