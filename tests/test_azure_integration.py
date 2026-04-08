"""
test_azure_integration.py — Tests for Azure integration patterns
~10 tests covering ADLSPathBuilder and ADFPipelineSimulator
"""

import pytest
from src.azure_integration import (
    ADFPipelineSimulator,
    ADFTriggerEvent,
    ADLSPathBuilder,
)


# ── Fixtures ──────────────────────────────────────────────────────────────────

@pytest.fixture
def path_builder():
    return ADLSPathBuilder()


@pytest.fixture
def simulator():
    return ADFPipelineSimulator()


# ── ADLSPathBuilder tests ─────────────────────────────────────────────────────

class TestADLSPathBuilder:

    def test_bronze_path_format(self, path_builder):
        path = path_builder.build_bronze_path("data", "orders", "2026-04-08")
        assert path.startswith("abfss://data@")
        assert "/bronze/orders/year=2026/month=04/day=08/" in path

    def test_silver_path_format(self, path_builder):
        path = path_builder.build_silver_path("data", "orders", "2026-04-08")
        assert "/silver/orders/year=2026/month=04/day=08/" in path

    def test_gold_path_format(self, path_builder):
        path = path_builder.build_gold_path("data", "orders", "2026-04-08")
        assert "/gold/orders/year=2026/month=04/day=08/" in path

    def test_path_includes_custom_account(self, path_builder):
        path = path_builder.build_bronze_path("data", "orders", "2026-04-08", account="myaccount")
        assert "myaccount.dfs.core.windows.net" in path

    def test_parse_path_extracts_container(self, path_builder):
        path = "abfss://mycontainer@myaccount.dfs.core.windows.net/bronze/orders/year=2026/month=04/day=08/"
        parsed = path_builder.parse_path(path)
        assert parsed["container"] == "mycontainer"

    def test_parse_path_extracts_layer(self, path_builder):
        path = "abfss://mycontainer@myaccount.dfs.core.windows.net/silver/customers/year=2026/month=01/day=15/"
        parsed = path_builder.parse_path(path)
        assert parsed["layer"] == "silver"

    def test_parse_path_extracts_partition_date(self, path_builder):
        path = "abfss://mycontainer@myaccount.dfs.core.windows.net/gold/orders/year=2026/month=04/day=08/"
        parsed = path_builder.parse_path(path)
        assert parsed["partition_date"] == "2026-04-08"

    def test_invalid_date_format_raises(self, path_builder):
        with pytest.raises(ValueError, match="YYYY-MM-DD"):
            path_builder.build_bronze_path("data", "orders", "08-04-2026")


# ── ADFPipelineSimulator tests ────────────────────────────────────────────────

class TestADFPipelineSimulator:

    def test_trigger_returns_execution_id(self, simulator):
        event = ADFTriggerEvent(
            pipeline_name="pl_ingest_orders",
            trigger_type="MANUAL",
            parameters={"batch_date": "2026-04-08"},
        )
        exec_id = simulator.trigger(event)
        assert exec_id is not None
        assert len(exec_id) > 0

    def test_get_status_after_trigger(self, simulator):
        event = ADFTriggerEvent(
            pipeline_name="pl_ingest_orders",
            trigger_type="SCHEDULE",
        )
        exec_id = simulator.trigger(event)
        status = simulator.get_status(exec_id)
        assert status == "InProgress"

    def test_invalid_trigger_type_raises(self):
        with pytest.raises(ValueError, match="trigger_type"):
            ADFTriggerEvent(
                pipeline_name="pl_test",
                trigger_type="WEBHOOK",  # Invalid
            )

    def test_databricks_activity_structure(self, simulator):
        activity = simulator.build_databricks_activity(
            notebook_path="/notebooks/bronze_ingest",
            cluster_id="cluster-abc123",
            params={"batch_date": "2026-04-08", "entity": "orders"},
        )
        assert activity["type"] == "DatabricksNotebook"
        assert "notebookPath" in activity["typeProperties"]
        assert activity["typeProperties"]["notebookPath"] == "/notebooks/bronze_ingest"
        assert "linkedServiceName" in activity

    def test_cost_estimation_standard(self, simulator):
        result = simulator.estimate_cost(60, dbu_type="standard")
        assert "estimated_cost_gbp" in result
        assert result["estimated_cost_gbp"] > 0
        assert result["dbu_type"] == "standard"

    def test_cost_estimation_jobs_compute_cheaper(self, simulator):
        standard = simulator.estimate_cost(60, dbu_type="standard")
        jobs = simulator.estimate_cost(60, dbu_type="jobs_compute")
        assert jobs["estimated_cost_gbp"] < standard["estimated_cost_gbp"]

    def test_trigger_empty_param_value_raises(self, simulator):
        event = ADFTriggerEvent(
            pipeline_name="pl_test",
            trigger_type="MANUAL",
            parameters={"batch_date": ""},
        )
        with pytest.raises(ValueError, match="empty string"):
            simulator.trigger(event)

    def test_get_status_not_found(self, simulator):
        status = simulator.get_status("nonexistent-execution-id")
        assert status == "NotFound"

    def test_invalid_dbu_type_raises(self, simulator):
        with pytest.raises(ValueError, match="dbu_type"):
            simulator.estimate_cost(30, dbu_type="invalid_type")

    def test_databricks_activity_empty_notebook_raises(self, simulator):
        with pytest.raises(ValueError, match="notebook_path"):
            simulator.build_databricks_activity(
                notebook_path="",
                cluster_id="cluster-abc",
                params={},
            )
