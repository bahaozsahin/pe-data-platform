import pytest

from pe_platform import ingest, sources


def _catalogue(uploaded="2026-05-04 16:32:10"):
    item = {"fileName": "ADV_Filing_Data_20251101_20251130.zip", "size": 10, "uploadedOn": uploaded}
    return {"advFilingData": {"sectionDisplayName": "x", "2024": {"files": []}, "2025": {"files": [item]}}}


def test_adv_catalogue():
    (file,) = sources.parse_adv_catalogue(_catalogue(), 2025)
    assert file.period == "2025-11"
    assert file.url.endswith("/advFilingData/2025/ADV_Filing_Data_20251101_20251130.zip")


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


def test_sec_contact_required(monkeypatch):
    monkeypatch.setenv("SEC_USER_AGENT", "no-contact")
    with pytest.raises(RuntimeError):
        sources.sec_headers()


def test_parse_keeps_text_and_separates_bad_rows():
    table, rejects = ingest.parse_table(b'id,name\r\n007,"A, B\r\nC"\r\n1,caf\xe9\r\n2\r\n', ",")
    assert table.to_pylist() == [{"id": "007", "name": "A, B\r\nC"}, {"id": "1", "name": "café"}]
    assert rejects == [["2"]]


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
