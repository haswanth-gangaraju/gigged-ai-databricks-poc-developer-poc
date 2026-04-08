"""
azure_integration.py — Databricks POC Delivery Framework
Azure Integration Patterns: ADLS Path Builder + ADF Pipeline Simulator

Demonstrates:
- ADLSPathBuilder: Bronze/Silver/Gold path construction for ADLS Gen2
- ADFPipelineSimulator: trigger simulation, Databricks activity builder, cost estimation
"""

import uuid
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


class ADLSPathBuilder:
    """
    Builds ADLS Gen2 abfss:// paths for Bronze/Silver/Gold medallion layers.
    Follows pattern: abfss://{container}@{account}.dfs.core.windows.net/{layer}/{entity}/year={Y}/month={M}/day={D}/
    """

    DEFAULT_ACCOUNT = "mystorageaccount"

    def build_bronze_path(
        self, container: str, entity: str, date_str: str, account: str = None
    ) -> str:
        """
        Build ADLS Gen2 Bronze layer path.

        Args:
            container: Storage container name.
            entity: Entity/table name (e.g. 'orders', 'customers').
            date_str: Partition date as YYYY-MM-DD string.
            account: Storage account name (defaults to DEFAULT_ACCOUNT).

        Returns:
            abfss:// path string.
        """
        acct = account or self.DEFAULT_ACCOUNT
        year, month, day = self._parse_date(date_str)
        return (
            f"abfss://{container}@{acct}.dfs.core.windows.net"
            f"/bronze/{entity}/year={year}/month={month}/day={day}/"
        )

    def build_silver_path(
        self, container: str, entity: str, date_str: str, account: str = None
    ) -> str:
        """Build ADLS Gen2 Silver layer path."""
        acct = account or self.DEFAULT_ACCOUNT
        year, month, day = self._parse_date(date_str)
        return (
            f"abfss://{container}@{acct}.dfs.core.windows.net"
            f"/silver/{entity}/year={year}/month={month}/day={day}/"
        )

    def build_gold_path(
        self, container: str, entity: str, date_str: str, account: str = None
    ) -> str:
        """Build ADLS Gen2 Gold layer path."""
        acct = account or self.DEFAULT_ACCOUNT
        year, month, day = self._parse_date(date_str)
        return (
            f"abfss://{container}@{acct}.dfs.core.windows.net"
            f"/gold/{entity}/year={year}/month={month}/day={day}/"
        )

    def parse_path(self, path: str) -> Dict[str, str]:
        """
        Parse an abfss:// path and extract components.

        Returns:
            {container, account, layer, entity, partition_date}
        """
        result = {}

        # Extract container and account
        if path.startswith("abfss://"):
            remainder = path[len("abfss://"):]
            at_pos = remainder.find("@")
            if at_pos >= 0:
                result["container"] = remainder[:at_pos]
                after_at = remainder[at_pos + 1:]
                dot_pos = after_at.find(".dfs.core.windows.net")
                if dot_pos >= 0:
                    result["account"] = after_at[:dot_pos]
                    path_part = after_at[dot_pos + len(".dfs.core.windows.net"):]
                else:
                    result["account"] = after_at.split("/")[0]
                    path_part = "/" + "/".join(after_at.split("/")[1:])
            else:
                path_part = remainder
        else:
            path_part = path

        # Extract layer, entity, partition
        parts = [p for p in path_part.strip("/").split("/") if p]
        if len(parts) >= 1:
            result["layer"] = parts[0]
        if len(parts) >= 2:
            result["entity"] = parts[1]

        # Extract partition date
        partition_parts = {}
        for part in parts[2:]:
            if "=" in part:
                k, v = part.split("=", 1)
                partition_parts[k] = v

        if "year" in partition_parts and "month" in partition_parts and "day" in partition_parts:
            result["partition_date"] = (
                f"{partition_parts['year']}-{partition_parts['month']}-{partition_parts['day']}"
            )
        elif partition_parts:
            result["partition_parts"] = partition_parts

        return result

    def _parse_date(self, date_str: str):
        """Parse YYYY-MM-DD date string. Year must be 4 digits."""
        parts = date_str.split("-")
        if len(parts) != 3:
            raise ValueError(f"date_str must be YYYY-MM-DD format, got '{date_str}'")
        year, month, day = parts[0], parts[1], parts[2]
        if len(year) != 4:
            raise ValueError(f"date_str must be YYYY-MM-DD format (year must be 4 digits), got '{date_str}'")
        return year, month, day


@dataclass
class ADFTriggerEvent:
    """Represents an Azure Data Factory pipeline trigger event."""
    pipeline_name: str
    trigger_type: str       # SCHEDULE, EVENT, MANUAL
    parameters: Dict[str, Any] = field(default_factory=dict)
    run_id: Optional[str] = None
    triggered_at: Optional[str] = None

    def __post_init__(self):
        valid_types = {"SCHEDULE", "EVENT", "MANUAL"}
        if self.trigger_type not in valid_types:
            raise ValueError(f"trigger_type must be one of {valid_types}, got '{self.trigger_type}'")
        if not self.pipeline_name:
            raise ValueError("pipeline_name must not be empty")
        if self.run_id is None:
            self.run_id = str(uuid.uuid4())
        if self.triggered_at is None:
            self.triggered_at = datetime.utcnow().isoformat()


class ADFPipelineSimulator:
    """
    Simulates Azure Data Factory pipeline operations:
    - Pipeline triggering with parameter validation
    - Status tracking (InProgress, Succeeded, Failed)
    - Databricks notebook activity construction
    - Cost estimation for Databricks runs
    """

    # Estimated cost per DBU type per hour (GBP approximation)
    DBU_COST_PER_HOUR = {
        "standard": 0.15,
        "premium": 0.22,
        "jobs_compute": 0.10,
    }

    def __init__(self):
        self._executions: Dict[str, Dict[str, Any]] = {}

    def trigger(self, event: ADFTriggerEvent) -> str:
        """
        Trigger an ADF pipeline.

        Validates required parameters and returns execution_id.

        Args:
            event: ADFTriggerEvent with pipeline details.

        Returns:
            execution_id string.

        Raises:
            ValueError if required parameters are missing.
        """
        # Validate parameters are not empty strings
        for k, v in event.parameters.items():
            if v is None:
                raise ValueError(f"Parameter '{k}' must not be None")
            if isinstance(v, str) and v.strip() == "":
                raise ValueError(f"Parameter '{k}' must not be empty string")

        execution_id = str(uuid.uuid4())
        self._executions[execution_id] = {
            "execution_id": execution_id,
            "pipeline_name": event.pipeline_name,
            "trigger_type": event.trigger_type,
            "parameters": dict(event.parameters),
            "status": "InProgress",
            "run_id": event.run_id,
            "triggered_at": event.triggered_at,
        }
        return execution_id

    def get_status(self, execution_id: str) -> str:
        """
        Get pipeline execution status.

        Returns:
            "InProgress", "Succeeded", "Failed", or "NotFound"
        """
        if execution_id not in self._executions:
            return "NotFound"
        return self._executions[execution_id]["status"]

    def set_status(self, execution_id: str, status: str) -> None:
        """Update pipeline execution status (for testing/simulation)."""
        valid_statuses = {"InProgress", "Succeeded", "Failed"}
        if status not in valid_statuses:
            raise ValueError(f"status must be one of {valid_statuses}")
        if execution_id in self._executions:
            self._executions[execution_id]["status"] = status

    def build_databricks_activity(
        self,
        notebook_path: str,
        cluster_id: str,
        params: Dict[str, Any],
    ) -> Dict[str, Any]:
        """
        Build an ADF Databricks notebook activity definition dict.

        Args:
            notebook_path: Databricks workspace notebook path.
            cluster_id: Databricks cluster ID to run on.
            params: Notebook parameters.

        Returns:
            ADF activity definition as dict.
        """
        if not notebook_path:
            raise ValueError("notebook_path must not be empty")
        if not cluster_id:
            raise ValueError("cluster_id must not be empty")

        return {
            "name": f"Databricks_Notebook_{notebook_path.replace('/', '_').strip('_')}",
            "type": "DatabricksNotebook",
            "typeProperties": {
                "notebookPath": notebook_path,
                "baseParameters": params,
            },
            "linkedServiceName": {
                "referenceName": "AzureDatabricks",
                "type": "LinkedServiceReference",
            },
            "policy": {
                "retry": 1,
                "retryIntervalInSeconds": 30,
                "timeout": "00:30:00",
            },
            "compute": {
                "clusterType": "existing",
                "clusterId": cluster_id,
            },
        }

    def estimate_cost(self, duration_mins: float, dbu_type: str = "standard") -> Dict[str, Any]:
        """
        Estimate Databricks run cost.

        Args:
            duration_mins: Estimated run duration in minutes.
            dbu_type: DBU type (standard, premium, jobs_compute).

        Returns:
            {estimated_cost_gbp, duration_mins, dbu_type, cost_per_hour_gbp}
        """
        valid_types = set(self.DBU_COST_PER_HOUR.keys())
        if dbu_type not in valid_types:
            raise ValueError(f"dbu_type must be one of {valid_types}")

        cost_per_hour = self.DBU_COST_PER_HOUR[dbu_type]
        duration_hours = duration_mins / 60.0
        estimated_cost = round(cost_per_hour * duration_hours, 4)

        return {
            "estimated_cost_gbp": estimated_cost,
            "duration_mins": duration_mins,
            "dbu_type": dbu_type,
            "cost_per_hour_gbp": cost_per_hour,
        }
