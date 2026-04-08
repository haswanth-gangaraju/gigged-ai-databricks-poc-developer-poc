"""
test_poc_pipeline.py — Tests for Bronze/Silver/Gold medallion pipeline
~20 tests covering BronzeIngestion, SilverTransformer, GoldAggregator
"""

import pytest
from src.poc_pipeline import (
    BronzeIngestion,
    DataIngestionConfig,
    GoldAggregator,
    SilverTransformer,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def basic_config():
    return DataIngestionConfig(
        source_format="parquet",
        source_path="/mnt/bronze/orders/",
        target_schema={"order_id": "str", "amount": "int", "customer": "str"},
        batch_id="test_batch_001",
    )


@pytest.fixture
def ingestor(basic_config):
    return BronzeIngestion(basic_config)


@pytest.fixture
def sample_records():
    return [
        {"order_id": "ORD001", "amount": 100, "customer": "Alice"},
        {"order_id": "ORD002", "amount": 200, "customer": "Bob"},
        {"order_id": "ORD003", "amount": 150, "customer": "Carol"},
    ]


@pytest.fixture
def silver():
    return SilverTransformer(key_cols=["order_id"])


@pytest.fixture
def gold():
    return GoldAggregator()


# ── BronzeIngestion tests ─────────────────────────────────────────────────────

class TestBronzeIngestion:

    def test_ingests_valid_records(self, ingestor, sample_records):
        result = ingestor.ingest(sample_records)
        assert len(result) == 3

    def test_adds_metadata_columns(self, ingestor, sample_records):
        result = ingestor.ingest(sample_records)
        for rec in result:
            assert "_ingested_at" in rec
            assert "_source_file" in rec
            assert "_batch_id" in rec

    def test_batch_id_assigned(self, ingestor, sample_records):
        result = ingestor.ingest(sample_records)
        for rec in result:
            assert rec["_batch_id"] == "test_batch_001"

    def test_source_path_in_metadata(self, ingestor, sample_records):
        result = ingestor.ingest(sample_records)
        for rec in result:
            assert rec["_source_file"] == "/mnt/bronze/orders/"

    def test_schema_violation_drops_record(self, ingestor):
        records = [
            {"amount": 100},            # Missing order_id and customer
            {"order_id": "ORD001", "amount": 100, "customer": "Alice"},
        ]
        result = ingestor.ingest(records)
        # First record missing required columns should be dropped
        assert len(result) == 1
        stats = ingestor.get_stats()
        assert stats["schema_violations"] == 1

    def test_null_violation_flagged_but_not_dropped(self, ingestor):
        records = [
            {"order_id": "ORD001", "amount": None, "customer": "Alice"},
        ]
        result = ingestor.ingest(records)
        assert len(result) == 1
        assert result[0]["_has_nulls"] is True
        stats = ingestor.get_stats()
        assert stats["null_violations"] == 1

    def test_stats_tracking(self, ingestor, sample_records):
        ingestor.ingest(sample_records)
        stats = ingestor.get_stats()
        assert stats["ingested_count"] == 3
        assert stats["schema_violations"] == 0
        assert stats["null_violations"] == 0

    def test_invalid_source_format_raises(self):
        with pytest.raises(ValueError, match="source_format"):
            DataIngestionConfig(
                source_format="xml",
                source_path="/test/",
                target_schema={"id": "str"},
            )

    def test_empty_schema_raises(self):
        with pytest.raises(ValueError, match="target_schema"):
            DataIngestionConfig(
                source_format="parquet",
                source_path="/test/",
                target_schema={},
            )

    def test_batch_id_auto_generated(self):
        config = DataIngestionConfig(
            source_format="csv",
            source_path="/test/",
            target_schema={"id": "str"},
        )
        assert config.batch_id is not None
        assert len(config.batch_id) > 0


# ── SilverTransformer tests ───────────────────────────────────────────────────

class TestSilverTransformer:

    def test_transform_returns_records(self, silver, sample_records):
        result = silver.transform(sample_records)
        assert len(result) == 3

    def test_deduplication_by_key(self, silver):
        records = [
            {"order_id": "ORD001", "amount": 100},
            {"order_id": "ORD001", "amount": 100},  # Duplicate
            {"order_id": "ORD002", "amount": 200},
        ]
        result = silver.transform(records)
        assert len(result) == 2

    def test_record_hash_added(self, silver, sample_records):
        result = silver.transform(sample_records)
        for rec in result:
            assert "_record_hash" in rec
            assert len(rec["_record_hash"]) == 32  # MD5 hex

    def test_transformed_at_added(self, silver, sample_records):
        result = silver.transform(sample_records)
        for rec in result:
            assert "_transformed_at" in rec

    def test_revenue_gbp_business_rule(self, silver):
        records = [{"order_id": "ORD001", "charge_pence": 1250}]
        result = silver.transform(records)
        assert result[0]["revenue_gbp"] == 12.50

    def test_duration_mins_business_rule(self, silver):
        records = [{"order_id": "ORD001", "duration_secs": 120}]
        result = silver.transform(records)
        assert result[0]["duration_mins"] == 2.0

    def test_scd_type2_marks_old_as_not_current(self, silver):
        existing = [{"order_id": "ORD001", "value": "old", "is_current": True}]
        incoming = [{"order_id": "ORD001", "value": "new"}]
        result = silver.apply_scd_type2(existing, incoming)

        # Should have both old (is_current=False) and new (is_current=True)
        old_records = [r for r in result if r.get("value") == "old"]
        new_records = [r for r in result if r.get("value") == "new"]
        assert len(old_records) == 1
        assert len(new_records) == 1
        assert old_records[0]["is_current"] is False
        assert new_records[0]["is_current"] is True

    def test_scd_type2_new_record_inserted(self, silver):
        existing = [{"order_id": "ORD001", "value": "existing"}]
        incoming = [{"order_id": "ORD999", "value": "brand_new"}]
        result = silver.apply_scd_type2(existing, incoming)
        new_recs = [r for r in result if r.get("order_id") == "ORD999"]
        assert len(new_recs) == 1
        assert new_recs[0]["is_current"] is True

    def test_scd_type2_valid_to_set_on_superseded(self, silver):
        existing = [{"order_id": "ORD001", "value": "old"}]
        incoming = [{"order_id": "ORD001", "value": "new"}]
        result = silver.apply_scd_type2(existing, incoming)
        old = [r for r in result if r.get("value") == "old"][0]
        assert old.get("valid_to") is not None


# ── GoldAggregator tests ──────────────────────────────────────────────────────

class TestGoldAggregator:

    def _make_silver(self):
        return [
            {"entity_id": "E1", "revenue_gbp": 100.0, "duration_mins": 5.0},
            {"entity_id": "E1", "revenue_gbp": 200.0, "duration_mins": 10.0},
            {"entity_id": "E2", "revenue_gbp": 50.0, "duration_mins": 2.0},
        ]

    def test_aggregate_daily_returns_records(self, gold):
        silver = self._make_silver()
        result = gold.aggregate_daily(silver, "2026-04-08")
        assert len(result) >= 1

    def test_aggregate_daily_groups_by_dimension(self, gold):
        silver = self._make_silver()
        result = gold.aggregate_daily(silver, "2026-04-08")
        entity_ids = {r["entity_id"] for r in result}
        assert "E1" in entity_ids
        assert "E2" in entity_ids

    def test_aggregate_daily_sum_revenue(self, gold):
        silver = self._make_silver()
        result = gold.aggregate_daily(silver, "2026-04-08")
        e1 = next(r for r in result if r["entity_id"] == "E1")
        assert e1["total_revenue_gbp"] == 300.0

    def test_aggregate_daily_avg_duration(self, gold):
        silver = self._make_silver()
        result = gold.aggregate_daily(silver, "2026-04-08")
        e1 = next(r for r in result if r["entity_id"] == "E1")
        assert e1["avg_duration_mins"] == 7.5

    def test_aggregate_daily_partition_date(self, gold):
        silver = self._make_silver()
        result = gold.aggregate_daily(silver, "2026-04-08")
        for rec in result:
            assert rec["partition_date"] == "2026-04-08"

    def test_kpi_summary_keys(self, gold):
        silver = self._make_silver()
        gold_recs = gold.aggregate_daily(silver, "2026-04-08")
        kpi = gold.build_kpi_summary(gold_recs)
        assert "total_records" in kpi
        assert "total_revenue_gbp" in kpi
        assert "avg_duration_mins" in kpi
        assert "unique_dimensions" in kpi

    def test_kpi_summary_empty_input(self, gold):
        kpi = gold.build_kpi_summary([])
        assert kpi["total_records"] == 0
        assert kpi["total_revenue_gbp"] == 0.0
