from datetime import UTC, datetime

import httpx
import pytest

from pe_platform import ingest, sources


def _catalogue(uploaded="2026-05-04 16:32:10"):
    item = {"fileName": "ADV_Filing_Data_20251101_20251130.zip", "size": 10, "uploadedOn": uploaded}
    return {"advFilingData": {"sectionDisplayName": "x", "2024": {"files": []}, "2025": {"files": [item]}}}


def test_adv_catalogue():
    (file,) = sources.parse_adv_catalogue(_catalogue(), 2025)
    assert file.period == "2025-11"
    assert file.version == "20260504163210-10"
    assert (file.marker_type, file.marker) == ("uploaded_on", "2026-05-04 16:32:10")
    assert file.modified_at is None
    assert file.url.endswith("/advFilingData/2025/ADV_Filing_Data_20251101_20251130.zip")


def test_adv_with_explicit_offset():
    (file,) = sources.parse_adv_catalogue(_catalogue("2026-05-04T16:32:10-04:00"), 2025)
    assert file.modified_at == datetime(2026, 5, 4, 20, 32, 10, tzinfo=UTC)


def test_republished_file_is_a_new_version():
    (a,) = sources.parse_adv_catalogue(_catalogue(), 2025)
    (b,) = sources.parse_adv_catalogue(_catalogue("2026-06-01 00:00:00"), 2025)
    assert a.name == b.name and a.version != b.version


def test_empty_catalogue_fails_loudly():
    with pytest.raises(ValueError):
        sources.parse_adv_catalogue(_catalogue(), 2026)


def test_form_d_links():
    html = '<a href="/files/x/2025q4_d.zip"></a><a href="/files/x/2008q1_d.zip"></a>'
    assert sources.parse_form_d_links(html, 2025) == [
        ("2025q4_d.zip", "2025-Q4", "https://www.sec.gov/files/x/2025q4_d.zip")
    ]


def test_two_files_for_one_period_stop_the_run():
    catalogue = _catalogue()
    catalogue["advFilingData"]["2025"]["files"].append(
        {"fileName": "ADV_Filing_Data_20251116_20251130.zip", "size": 5, "uploadedOn": "2025-12-01"})
    with pytest.raises(ValueError, match="Two files for 2025-11"):
        sources.parse_adv_catalogue(catalogue, 2025)
    html = '<a href="/x/2025q4_d.zip"></a><a href="/x/2025q4_d_1.zip"></a>'
    with pytest.raises(ValueError, match="Two files for 2025-Q4"):
        sources.parse_form_d_links(html, 2025)


@pytest.mark.parametrize("discover", [sources.discover_adv, sources.discover_form_d])
def test_file_lookup_retries_a_network_error_but_not_a_refusal(monkeypatch, discover):
    page = '<a href="/files/2025q4_d.zip"></a>'
    replies = [httpx.ConnectError("No address associated with hostname"), 503, 200, 200]

    def send(transport, request):
        reply = replies.pop(0)
        if isinstance(reply, Exception):
            raise reply
        body = {"json": _catalogue()} if "adviserinfo" in request.url.host else {"text": page}
        return httpx.Response(reply, headers={"etag": "abc"}, **body)

    monkeypatch.setenv("SEC_USER_AGENT", "test test@example.com")
    monkeypatch.setattr(httpx.HTTPTransport, "handle_request", send)
    retry = sources._form_d_page.retry if discover is sources.discover_form_d else discover.retry
    monkeypatch.setattr(retry, "sleep", lambda seconds: None)
    result = discover(2025)
    (file,) = result.files if isinstance(result, sources.DiscoveryResult) else result
    assert file.url.endswith(".zip")
    replies[:] = [403, 200]
    with pytest.raises(httpx.HTTPStatusError):
        discover(2025)
    assert replies == [200]


def _form_d(**headers):
    return sources.form_d_file(
        "2025q4_d.zip", "2025-Q4", "https://www.sec.gov/", httpx.Headers(headers)
    )


def test_form_d_preserves_etag_and_independent_modification_time():
    modified = "Wed, 01 Apr 2026 08:15:00 GMT"
    etag = 'W/"abc-123"'
    file = _form_d(etag=etag, **{"last-modified": modified})
    assert (file.marker_type, file.marker, file.version) == ("etag", etag, "W-abc-123")
    assert file.modified_at == datetime(2026, 4, 1, 8, 15, tzinfo=UTC)
    fallback = _form_d(**{"last-modified": modified})
    assert (fallback.marker_type, fallback.marker) == ("last_modified", modified)
    assert fallback.version == "Wed-01-Apr-2026-08-15-00-GMT"
    assert _form_d(etag=etag).modified_at is None
    assert _form_d(etag=etag, **{"last-modified": "invalid"}).modified_at is None
    with pytest.raises(ValueError, match="No revision marker"):
        _form_d()


def test_conflicting_markers_fail_before_download():
    a, b = _form_d(etag='"a:b"'), _form_d(etag='"a-b"')
    assert a.version == b.version
    key = (a.name, a.version)
    assert ingest.pending_downloads([a, a], {}) == [a]
    assert ingest.pending_downloads([a], {key: (None, None)}) == []  # legacy archive
    with pytest.raises(ValueError, match="collision"):
        ingest.pending_downloads([a, b], {})
    with pytest.raises(ValueError, match="collision"):
        ingest.pending_downloads([b], {key: (a.marker_type, a.marker)})


def test_sec_contact_required(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "no-contact")
    with pytest.raises(RuntimeError):
        sources.sec_headers()


def test_parse_keeps_text_and_separates_bad_rows():
    table, rejects = ingest.parse_table(b'id,name\r\n007,"A, B\r\nC"\r\n1,caf\xe9\r\n2\r\n', ",")
    assert table.to_pylist() == [{"id": "007", "name": "A, B\r\nC"}, {"id": "1", "name": "café"}]
    assert rejects == [["2"]]


@pytest.mark.parametrize("data,text", [
    (b"\xef\xbb\xbfcaf\xc3\xa9", "café"),
    (b"caf\xc3\xa9 \x96 caf\xe9", "café – café"),  # One bad byte must not garble the rest.
    (b"\x81", "\x81"),  # Not a cp1252 character either.
])
def test_decode_mixed_encodings(data, text):
    assert ingest.decode(data) == text


def test_empty_file_is_named_as_such():
    with pytest.raises(ValueError, match="Empty file"):
        ingest.parse_table(b"", ",")


def test_unclosed_quote_never_swallows_rows():
    rows = [f"{2000000 + i},name{i},x\r\n" for i in range(5)]
    free_text = '2000009,"First line\r\n2024, then 12 more\r\n",x\r\n'
    good = "FilingID,name,flag\r\n" + "".join(rows)
    table, rejects = ingest.parse_table((good + free_text).encode(), ",")
    assert (table.num_rows, rejects) == (6, [])
    for closing in ("", '2000008,mid",x\r\n'):  # Up to the end of the file, or to a later quote.
        data = good + '2000007,"broken,x\r\n' + "".join(rows) + closing
        with pytest.raises(ValueError, match="Unclosed quote .* lines 7-1[23]"):
            ingest.parse_table(data.encode(), ",")


def test_form_d_tsv_keeps_padding_blanks_and_quotes():
    """Shapes seen in the real 2025-2026 archives. Staging cleans them, bronze must not."""
    data = (
        b"FILE_NUM\tFILING_DATE\tTOTALOFFERINGAMOUNT\tTOTALAMOUNTSOLD\tENTITYNAME\n"
        b'021-000001               \t02-JAN-2025\tIndefinite\t0\t"A" Fund\n'
        b'021-00002-1A             \t03-JAN-2025\t500\t\t"Unclosed\n'
    )
    table, rejects = ingest.parse_table(data, "\t")
    assert rejects == []
    assert [list(row.values()) for row in table.to_pylist()] == [
        ["021-000001               ", "02-JAN-2025", "Indefinite", "0", '"A" Fund'],
        ["021-00002-1A             ", "03-JAN-2025", "500", "", '"Unclosed'],
    ]


def test_parse_header_only():
    table, _ = ingest.parse_table(b"a,b\r\n", ",")
    assert table.num_rows == 0 and table.column_names == ["a", "b"]


def test_table_names():
    assert ingest.adv_table_name("IA_Schedule_D_7B1A22_20251101_20251130.csv") == "ia_schedule_d_7b1a22"
    assert ingest.form_d_table_name("2025Q4_d/OFFERING.tsv") == "offering"


def test_reject_gate():
    assert not ingest.too_many_rejects(0, 0)
    assert not ingest.too_many_rejects(7, 672)  # few bad rows in a small table
    assert ingest.too_many_rejects(21, 1000)  # systematic
    assert ingest.too_many_rejects(5, 5)  # tiny table, badly broken
