import pytest
from pyspark.sql.types import StringType

from freebie_etl.bronze import RAW_SOURCES, read_batch, read_reference, sanitize_column_name

SOURCES = {s.table: s for s in RAW_SOURCES}
LINEAGE_COLS = {"_source_file", "_file_modified_at", "_source_system", "_ingested_at"}


@pytest.mark.parametrize("raw,expected", [
    ("Est. Value", "est_value"),
    ("Signup Lead (days)", "signup_lead_days"),
    ("  Brand ", "brand"),
    ("store_id", "store_id"),
    ("???", "unnamed"),
])
def test_sanitize_column_name(raw, expected):
    assert sanitize_column_name(raw) == expected


@pytest.mark.parametrize("table,expected_key", [
    ("partner_promotions", "partner_rows"),
    ("crowd_promotions", "crowd_records"),
    ("store_locations", "location_rows"),
])
def test_bronze_keeps_every_raw_row(spark, settings, expectations, table, expected_key):
    """Bronze never drops anything -- duplicates and junk included."""
    df = read_batch(spark, SOURCES[table], settings)
    assert df.count() == expectations["raw_counts"][expected_key]


def test_csv_columns_stay_strings_and_untrimmed(spark, settings):
    df = read_batch(spark, SOURCES["partner_promotions"], settings)
    data_fields = [f for f in df.schema.fields if not f.name.startswith("_")]
    assert all(isinstance(f.dataType, StringType) for f in data_fields)
    # Leading/trailing whitespace is preserved -- trimming is silver's job.
    # (the fixed seed produces e.g. "  AMC Theatres  ")
    assert df.filter("brand != trim(brand)").count() >= 1
    assert "est_value" in df.columns and "Est. Value" not in df.columns


def test_json_landed_verbatim(spark, settings):
    df = read_batch(spark, SOURCES["crowd_promotions"], settings)
    data_cols = [c for c in df.columns if not c.startswith("_")]
    assert data_cols == ["raw_payload"]
    # schema-drift record is still there, untouched
    assert df.filter("raw_payload LIKE '%\"value_usd\"%'").count() == 2


def test_lineage_metadata_present_and_populated(spark, settings):
    for src in RAW_SOURCES:
        df = read_batch(spark, src, settings)
        assert LINEAGE_COLS <= set(df.columns), src.table
        nulls = df.filter(" OR ".join(f"{c} IS NULL" for c in LINEAGE_COLS)).count()
        assert nulls == 0, src.table
        assert df.filter(f"_source_system != '{src.source_system}'").count() == 0


def test_csv_sources_share_rescued_column(spark, settings):
    """Batch reads add a null _rescued_data so the schema matches Auto Loader's."""
    for src in RAW_SOURCES:
        if src.fmt == "csv":
            assert "_rescued_data" in read_batch(spark, src, settings).columns


def test_reference_data(spark, settings, expectations):
    ref = read_reference(spark, settings)
    assert ref["ref_brands"].count() == expectations["brands_in_master"]
    assert {"alias", "brand_id"} <= set(ref["ref_brand_aliases"].columns)
