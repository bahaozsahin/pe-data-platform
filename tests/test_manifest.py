import io

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from pe_platform import manifest

ARCHIVE = {"source": "form_adv", "period": "2026-01", "version": "v1", "file_name": "one.zip"}
ROWS = pa.table({"id": ["007", None, "007"], "name": ["İpek|\n", "", "İpek|\n"]})
REJECTS = [["a", "b", "c"], ["bad"], ["bad"]]


def test_v1_reference_values():
    assert manifest.CHECKSUM_VERSION == 1
    assert manifest.content_sha256(ROWS) == (
        "b02e4e77bdd12a14d25708e91edcbd6a70cf2971e665a684117a99d5ae3a7338"
    )
    assert manifest.content_sha256(ROWS.slice(0, 0)) == (
        "e99e4bd57b516890935f6d0736b03af1b7eaf0940d03bb819a41122bcccb0f57"
    )
    assert manifest.rejects_sha256(REJECTS) == (
        "467e8b2102d178fbf9427e72c9b819778496ae2bf7fb4b84f7f24157ad4fa7a1"
    )


def test_order_chunking_and_lineage_do_not_change_content():
    other = pa.concat_tables([ROWS.slice(1), ROWS.slice(0, 1)]).select(["name", "id"])
    for name in ("_source_version", "_source_file", "_period"):
        other = other.append_column(name, ["x"] * len(other))
    assert manifest.content_sha256(other) == manifest.content_sha256(ROWS)


@pytest.mark.parametrize("compression", ["NONE", "zstd"])
def test_parquet_round_trip(compression):
    stream = io.BytesIO()
    pq.write_table(ROWS, stream, compression=compression, row_group_size=1)
    assert manifest.content_sha256(pq.ParquetFile(stream).read()) == manifest.content_sha256(ROWS)


def test_schema_and_duplicate_multiplicity_matter():
    empty = ROWS.slice(0, 0)
    assert manifest.content_sha256(empty) != manifest.content_sha256(empty.drop(["name"]))
    assert manifest.content_sha256(ROWS) != manifest.content_sha256(
        ROWS.rename_columns(["ID", "name"])
    )
    # Same row count and same distinct records, different duplicate.
    assert manifest.content_sha256(ROWS) != manifest.content_sha256(ROWS.take([0, 1, 1]))
    assert manifest.content_sha256(ROWS) != manifest.content_sha256(ROWS.slice(0, 2))


@pytest.mark.parametrize(
    "left,right",
    [
        (["007", ""], ["7", ""]),
        (["", None], ["", ""]),
        ([" A", "B"], ["A", "B"]),
        (["a|b", "c"], ["a", "b|c"]),
        (["é", "1"], ["e\u0301", "1"]),
    ],
)
def test_fields_keep_their_boundaries_and_exact_text(left, right):
    def digest(pair):
        return manifest.content_sha256(
            pa.table(
                {name: pa.array([value], type=pa.string()) for name, value in zip(["a", "b"], pair)}
            )
        )

    assert digest(left) != digest(right)


def test_rejects_are_an_independent_multiset_of_positional_rows():
    digest = manifest.rejects_sha256(REJECTS)
    assert digest == manifest.rejects_sha256(REJECTS[::-1])
    assert digest != manifest.rejects_sha256(REJECTS[:-1])
    assert digest != manifest.rejects_sha256([row[::-1] for row in REJECTS])
    assert manifest.rejects_sha256([]) is None


def test_manifest_preserves_headers_and_separates_revisions_and_archives():
    def entry(record, rejects):
        return manifest.build_manifest(
            record,
            "fund",
            "folder/FUND.csv",
            ROWS.select(["name", "id"]),
            rejects,
            origin="reconstructed",
            run_id="run1",
        )

    first = entry(ARCHIVE, REJECTS)
    assert first["column_names"] == ["name", "id"]
    assert first["member_name"] == "folder/FUND.csv"
    assert first["row_count"] == first["rejected_rows"] == 3
    assert first["rejects_sha256"] == manifest.rejects_sha256(REJECTS)
    assert first["manifest_origin"] == "reconstructed" and first["run_id"] == "run1"
    part = "form_adv/fund/period=2026-01/version=v1/file=one.zip"
    assert first["parquet_key"] == f"bronze/{part}/data.parquet"
    assert first["rejects_key"] == f"rejects/{part}/rejects.json"
    for change in ({"version": "v2"}, {"file_name": "two.zip"}):
        other = entry(ARCHIVE | change, [])
        assert other["parquet_key"] != first["parquet_key"]
        assert other["content_sha256"] == first["content_sha256"]
        assert other["rejects_key"] is other["rejects_sha256"] is None


def test_invalid_source_schema_fails_before_hashing():
    with pytest.raises(ValueError, match="unique"):
        manifest.content_sha256(ROWS.rename_columns(["id", "id"]))
    with pytest.raises(ValueError, match="strings"):
        manifest.content_sha256(pa.table({"id": [7]}))
    with pytest.raises(ValueError, match="reserved"):
        manifest.build_manifest(
            ARCHIVE,
            "fund",
            "fund.csv",
            ROWS.rename_columns(["_source_file", "name"]),
            [],
            origin="live",
            run_id="run",
        )
