"""
poc_pipeline.py — Databricks POC Delivery Framework
Bronze/Silver/Gold Medallion Pipeline (pure Python, no cloud SDKs required)

Demonstrates rapid POC pipeline construction patterns:
- BronzeIngestion: schema validation, null checks, batch tracking
- SilverTransformer: deduplication, type casting, SCD Type 2
- GoldAggregator: daily metrics, KPI summary
"""

import hashlib
import json
from dataclasses import dataclass, field
from datetime import datetime, date
from typing import Any, Dict, List, Optional, Tuple


@dataclass
class DataIngestionConfig:
    """Configuration for a data ingestion job."""
    source_format: str          # parquet, csv, json, delta
    source_path: str
    target_schema: Dict[str, str]   # column_name -> type (str, int, float, bool, datetime)
    partition_cols: List[str] = field(default_factory=list)
    watermark_col: Optional[str] = None
    batch_id: Optional[str] = None

    def __post_init__(self):
        valid_formats = {"parquet", "csv", "json", "delta"}
        if self.source_format not in valid_formats:
            raise ValueError(f"source_format must be one of {valid_formats}, got '{self.source_format}'")
        if not self.target_schema:
            raise ValueError("target_schema must not be empty")
        if self.batch_id is None:
            self.batch_id = datetime.utcnow().strftime("%Y%m%d_%H%M%S")


class BronzeIngestion:
    """
    Bronze layer ingestion: validates schema, adds metadata columns,
    captures ingestion stats.
    """

    def __init__(self, config: DataIngestionConfig):
        self.config = config
        self._stats = {
            "ingested_count": 0,
            "schema_violations": 0,
            "null_violations": 0,
        }

    def _validate_record(self, record: Dict[str, Any]) -> Tuple[bool, List[str]]:
        """Validate a single record against the target schema. Returns (valid, issues)."""
        issues = []
        for col, expected_type in self.config.target_schema.items():
            if col not in record:
                issues.append(f"Missing column: {col}")
                continue
            val = record[col]
            if val is None:
                issues.append(f"Null value in column: {col}")
                continue
            # Type check (relaxed — warn only, don't hard fail)
            type_map = {
                "str": str,
                "int": int,
                "float": (int, float),
                "bool": bool,
            }
            if expected_type in type_map:
                expected_python = type_map[expected_type]
                if not isinstance(val, expected_python):
                    issues.append(f"Type mismatch on {col}: expected {expected_type}, got {type(val).__name__}")
        return len(issues) == 0, issues

    def ingest(self, records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Ingest records into Bronze layer.
        Validates schema, adds metadata columns (_ingested_at, _source_file, _batch_id).
        Records with null violations are still ingested but flagged.
        Records missing required columns are counted as schema violations and dropped.
        """
        cleansed = []
        ingested_at = datetime.utcnow().isoformat()

        for record in records:
            valid, issues = self._validate_record(record)

            # Count null violations
            null_issues = [i for i in issues if "Null value" in i]
            type_issues = [i for i in issues if "Type mismatch" in i]
            missing_issues = [i for i in issues if "Missing column" in i]

            if missing_issues:
                self._stats["schema_violations"] += 1
                continue  # Drop records missing required columns

            if null_issues:
                self._stats["null_violations"] += 1

            enriched = dict(record)
            enriched["_ingested_at"] = ingested_at
            enriched["_source_file"] = self.config.source_path
            enriched["_batch_id"] = self.config.batch_id
            enriched["_has_nulls"] = len(null_issues) > 0
            cleansed.append(enriched)
            self._stats["ingested_count"] += 1

        return cleansed

    def get_stats(self) -> Dict[str, int]:
        """Return ingestion statistics."""
        return dict(self._stats)


class SilverTransformer:
    """
    Silver layer transformation: deduplication, type casting, business rules,
    and SCD Type 2 history management.
    """

    def __init__(self, key_cols: List[str]):
        """
        Args:
            key_cols: Columns used to identify unique records for deduplication.
        """
        self.key_cols = key_cols

    def _record_hash(self, record: Dict[str, Any]) -> str:
        """Generate MD5 hash over key fields for deduplication."""
        key_values = {k: record.get(k) for k in self.key_cols}
        key_str = json.dumps(key_values, sort_keys=True, default=str)
        return hashlib.md5(key_str.encode()).hexdigest()

    def transform(self, bronze_records: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
        """
        Transform Bronze records into Silver:
        - Deduplication by MD5 hash on key fields
        - Type casting: charge_pence -> revenue_gbp, duration_secs -> duration_mins
        - Adds _transformed_at, _record_hash metadata
        """
        transformed_at = datetime.utcnow().isoformat()
        seen_hashes = set()
        silver_records = []

        for record in bronze_records:
            rec_hash = self._record_hash(record)
            if rec_hash in seen_hashes:
                continue  # Deduplicate
            seen_hashes.add(rec_hash)

            enriched = dict(record)
            enriched["_record_hash"] = rec_hash
            enriched["_transformed_at"] = transformed_at

            # Business rules: type casting
            if "charge_pence" in enriched and enriched["charge_pence"] is not None:
                try:
                    enriched["revenue_gbp"] = float(enriched["charge_pence"]) / 100.0
                except (TypeError, ValueError):
                    enriched["revenue_gbp"] = None

            if "duration_secs" in enriched and enriched["duration_secs"] is not None:
                try:
                    enriched["duration_mins"] = float(enriched["duration_secs"]) / 60.0
                except (TypeError, ValueError):
                    enriched["duration_mins"] = None

            silver_records.append(enriched)

        return silver_records

    def apply_scd_type2(
        self,
        existing: List[Dict[str, Any]],
        incoming: List[Dict[str, Any]],
    ) -> List[Dict[str, Any]]:
        """
        Apply SCD Type 2 history management.
        - Incoming records with matching keys mark existing rows as is_current=False
          and set valid_to timestamp.
        - New versions are inserted with is_current=True and valid_from = now.
        - Brand new records are inserted with is_current=True.
        """
        now = datetime.utcnow().isoformat()
        result = []

        existing_by_key: Dict[str, Dict[str, Any]] = {}
        for rec in existing:
            key = self._record_hash(rec)
            existing_by_key[key] = rec

        incoming_keys = {self._record_hash(r) for r in incoming}

        # Mark existing records superseded by incoming
        for key, rec in existing_by_key.items():
            updated = dict(rec)
            if key in incoming_keys:
                updated["is_current"] = False
                updated["valid_to"] = now
            result.append(updated)

        # Insert incoming as new current versions
        for rec in incoming:
            new_rec = dict(rec)
            new_rec["is_current"] = True
            new_rec["valid_from"] = now
            new_rec["valid_to"] = None
            result.append(new_rec)

        return result


class GoldAggregator:
    """
    Gold layer aggregation: daily metrics and KPI summaries.
    """

    def aggregate_daily(
        self,
        silver_records: List[Dict[str, Any]],
        partition_date: str,
        dimension_col: str = "entity_id",
    ) -> List[Dict[str, Any]]:
        """
        Aggregate Silver records into daily Gold metrics by dimension.

        Args:
            silver_records: Transformed Silver records.
            partition_date: Date string (YYYY-MM-DD) for partitioning.
            dimension_col: Column to group by (e.g. entity_id, customer_id).

        Returns:
            List of daily aggregated Gold records per dimension value.
        """
        dimension_groups: Dict[str, List[Dict[str, Any]]] = {}

        for rec in silver_records:
            dim_val = str(rec.get(dimension_col, "UNKNOWN"))
            dimension_groups.setdefault(dim_val, []).append(rec)

        gold_records = []
        for dim_val, recs in dimension_groups.items():
            total_records = len(recs)
            revenues = [r.get("revenue_gbp") for r in recs if r.get("revenue_gbp") is not None]
            durations = [r.get("duration_mins") for r in recs if r.get("duration_mins") is not None]

            total_revenue_gbp = round(sum(revenues), 2) if revenues else 0.0
            avg_duration_mins = round(sum(durations) / len(durations), 2) if durations else 0.0
            unique_entities = len({str(r.get(dimension_col, "")) for r in recs})

            gold_records.append({
                "partition_date": partition_date,
                dimension_col: dim_val,
                "total_records": total_records,
                "total_revenue_gbp": total_revenue_gbp,
                "avg_duration_mins": avg_duration_mins,
                "unique_entities": unique_entities,
                "_aggregated_at": datetime.utcnow().isoformat(),
            })

        return gold_records

    def build_kpi_summary(self, gold_records: List[Dict[str, Any]]) -> Dict[str, Any]:
        """
        Build overall KPI summary from Gold records.

        Returns dict with overall KPIs.
        """
        if not gold_records:
            return {
                "total_records": 0,
                "total_revenue_gbp": 0.0,
                "avg_duration_mins": 0.0,
                "unique_dimensions": 0,
                "record_count": 0,
            }

        total_records = sum(r.get("total_records", 0) for r in gold_records)
        total_revenue = round(sum(r.get("total_revenue_gbp", 0) for r in gold_records), 2)
        durations = [r.get("avg_duration_mins", 0) for r in gold_records if r.get("avg_duration_mins") is not None]
        avg_duration = round(sum(durations) / len(durations), 2) if durations else 0.0
        unique_dims = len(gold_records)

        return {
            "total_records": total_records,
            "total_revenue_gbp": total_revenue,
            "avg_duration_mins": avg_duration,
            "unique_dimensions": unique_dims,
            "record_count": len(gold_records),
        }
