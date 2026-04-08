"""
test_data_governance.py — Tests for Unity Catalog simulation and DQ Engine
~15 tests covering UnityGoverningEngine and DQEngine
"""

import pytest
from src.data_governance import (
    CatalogSchema,
    DataQualityRule,
    DQEngine,
    UnityGoverningEngine,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def engine():
    return UnityGoverningEngine()


@pytest.fixture
def orders_schema():
    return CatalogSchema(
        catalog_name="main",
        schema_name="silver",
        table_name="orders",
        columns=[
            {"name": "order_id", "type": "string", "nullable": False, "pii_flag": False},
            {"name": "customer_email", "type": "string", "nullable": True, "pii_flag": True},
            {"name": "amount", "type": "decimal", "nullable": True, "pii_flag": False},
        ],
        owner="data_engineer",
        tags={"layer": "silver", "domain": "commerce"},
    )


@pytest.fixture
def dq_engine():
    return DQEngine()


@pytest.fixture
def sample_records():
    return [
        {"order_id": "O001", "customer_email": "alice@example.com", "amount": 100},
        {"order_id": "O002", "customer_email": "bob@example.com", "amount": 200},
        {"order_id": "O003", "customer_email": None, "amount": 150},
    ]


# ── UnityGoverningEngine tests ────────────────────────────────────────────────

class TestUnityGoverningEngine:

    def test_register_table(self, engine, orders_schema):
        engine.register_table(orders_schema)
        assert "main.silver.orders" in engine.list_tables()

    def test_schema_validation_pass(self, engine, orders_schema, sample_records):
        engine.register_table(orders_schema)
        result = engine.validate_schema("main.silver.orders", sample_records)
        # Should pass (nullable violations are warnings, not hard fails here)
        assert "valid" in result
        assert "issues" in result

    def test_schema_validation_missing_required_column(self, engine, orders_schema):
        engine.register_table(orders_schema)
        bad_records = [{"amount": 100}]  # Missing order_id and customer_email
        result = engine.validate_schema("main.silver.orders", bad_records)
        assert result["valid"] is False
        assert any("order_id" in issue for issue in result["issues"])

    def test_schema_validation_unregistered_table(self, engine):
        result = engine.validate_schema("main.silver.unknown_table", [])
        assert result["valid"] is False
        assert "not registered" in result["issues"][0]

    def test_pii_column_detection(self, engine, orders_schema):
        engine.register_table(orders_schema)
        result = engine.validate_schema("main.silver.orders", [{"order_id": "O1", "customer_email": "x@y.com", "amount": 10}])
        assert "customer_email" in result["pii_flagged"]

    def test_get_pii_tables(self, engine, orders_schema):
        engine.register_table(orders_schema)
        pii_tables = engine.get_pii_tables()
        assert "main.silver.orders" in pii_tables

    def test_lineage_registration_and_retrieval(self, engine, orders_schema):
        engine.register_table(orders_schema)
        engine.register_lineage(
            "main.silver.orders",
            ["main.bronze.raw_orders", "main.bronze.raw_customers"]
        )
        lineage = engine.get_lineage("main.silver.orders")
        assert "main.bronze.raw_orders" in lineage
        assert "main.bronze.raw_customers" in lineage

    def test_access_audit_log(self, engine, orders_schema):
        engine.register_table(orders_schema)
        engine.audit_access("data_engineer_user", "main.silver.orders", "SELECT")
        log = engine.get_audit_log()
        assert len(log) == 1
        assert log[0]["user"] == "data_engineer_user"
        assert log[0]["operation"] == "SELECT"


# ── DQEngine tests ────────────────────────────────────────────────────────────

class TestDQEngine:

    def test_not_null_rule_pass(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("nn_order_id", "order_id", "NOT_NULL"))
        records = [{"order_id": "O1"}, {"order_id": "O2"}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is True

    def test_not_null_rule_fail(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("nn_order_id", "order_id", "NOT_NULL"))
        records = [{"order_id": None}, {"order_id": "O2"}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is False

    def test_unique_rule_pass(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("uniq_order_id", "order_id", "UNIQUE"))
        records = [{"order_id": "O1"}, {"order_id": "O2"}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is True

    def test_unique_rule_fail(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("uniq_order_id", "order_id", "UNIQUE"))
        records = [{"order_id": "O1"}, {"order_id": "O1"}]  # Duplicate
        run = dq_engine.run_checks(records)
        assert run.dq_pass is False

    def test_range_rule_pass(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("range_amount", "amount", "RANGE", params={"min": 0, "max": 10000}))
        records = [{"amount": 100}, {"amount": 500}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is True

    def test_range_rule_fail(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("range_amount", "amount", "RANGE", params={"min": 0, "max": 100}))
        records = [{"amount": 50}, {"amount": 999}]  # 999 > max
        run = dq_engine.run_checks(records)
        assert run.dq_pass is False

    def test_multi_rule_run(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("nn_id", "order_id", "NOT_NULL"))
        dq_engine.add_rule(DataQualityRule("range_amt", "amount", "RANGE", params={"min": 0, "max": 1000}))
        records = [{"order_id": "O1", "amount": 50}]
        run = dq_engine.run_checks(records)
        assert len(run.results) == 2
        assert run.dq_pass is True

    def test_warning_severity_does_not_fail_dq(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("warn_null", "amount", "NOT_NULL", severity="WARNING"))
        records = [{"amount": None}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is True  # WARNING doesn't fail overall
        assert run.warning_count > 0

    def test_report_generation(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("nn_id", "order_id", "NOT_NULL"))
        records = [{"order_id": "O1"}]
        run = dq_engine.run_checks(records)
        report = dq_engine.get_report(run)
        assert "Data Quality Report" in report
        assert "nn_id" in report
        assert "PASS" in report

    def test_invalid_rule_type_raises(self):
        with pytest.raises(ValueError, match="rule_type"):
            DataQualityRule("bad_rule", "col", "INVALID_TYPE")

    def test_overall_dq_pass_flag(self, dq_engine):
        dq_engine.add_rule(DataQualityRule("nn_id", "order_id", "NOT_NULL"))
        records = [{"order_id": "O1"}, {"order_id": None}]
        run = dq_engine.run_checks(records)
        assert run.dq_pass is False
        assert len(run.error_failures) > 0
