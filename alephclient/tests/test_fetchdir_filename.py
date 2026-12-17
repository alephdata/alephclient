from alephclient.fetchdir import MAX_FILENAME_LENGTH, _fit_filename, fetch_object


def test_short_filename_is_unchanged():
    assert _fit_filename("report.pdf") == "report.pdf"


def test_long_filename_is_capped_and_keeps_its_extension():
    original = ("a" * 240) + ".pdf"
    fitted = _fit_filename(original)
    assert len(fitted) <= MAX_FILENAME_LENGTH
    assert fitted.endswith(".pdf")
    assert fitted != original


def test_different_long_names_do_not_collapse_to_one_file():
    first = _fit_filename(("a" * 240) + ".pdf")
    second = _fit_filename(("b" * 240) + ".pdf")
    assert first != second


def test_fetch_object_writes_the_shortened_name(tmp_path, monkeypatch):
    captured = {}

    def fake_fetch(url, path):
        captured["url"] = url
        captured["path"] = path

    monkeypatch.setattr("alephclient.fetchdir.fetch_archive", fake_fetch)
    entity = {
        "id": "doc-1",
        "properties": {"fileName": [("x" * 250) + ".pdf"]},
        "links": {"file": "https://example.test/file"},
    }
    fetch_object(api=None, path=tmp_path, entity=entity)
    assert captured["path"].parent == tmp_path
    assert len(captured["path"].name) <= MAX_FILENAME_LENGTH
    assert captured["path"].name.endswith(".pdf")
