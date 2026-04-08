"""
data_governance.py — Databricks POC Delivery Framework
Unity Catalog Simulation + Data Quality Engine (pure Python)

Demonstrates:
- UnityGoverningEngine: table registration, schema validation, PII detection, access audit
- DQEngine: rule-based data quality checks (NOT_NULL, UNIQUE, RANGE, REGEX, REFERENTIAL)
"""

import re
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Dict, List, Optional


@dataclass
class CatalogSchema:
    """Schema registration entry for Unity Catalog simulation."""
    catalog_name: str
    schema_name: str
    table_name: str
    columns: List[Dict[str, Any]]   # [{name, type, nullable, pii_flag}]
    owner: str
    tags: Dict[str, str] = field(default_factory=dict)

    def __post_init__(self):
        if not self.catalog_name:
            raise ValueError("catalog_name must not be empty")
        if not self.table_name:
            raise ValueError("table_name must not be empty")
        if not self.columns:
            raise ValueError("columns must not be empty")

    @property
    def full_name(self) -> str:
        return f"{self.catalog_name}.{self.schema_name}.{self.table_name}"


class UnityGoverningEngine:
    """
    Simulates Databricks Unity Catalog governance operations:
    - Table registration and schema management
    - Schema validation against registered tables
    - Data lineage tracking
    - Access audit logging
    - PII column detection
    """

    def __init__(self):
        self._registry: Dict[str, CatalogSchema] = {}
        self._lineage: Dict[str, List[str]] = {}
        self._audit_log: List[Dict[str, Any]] = []

    def register_table(self, schema: CatalogSchema) -> None:
        """Register a table schema in the catalog."""
        self._registry[schema.full_name] = schema
        if schema.full_name not in self._lineage:
            self._lineage[schema.full_name] = []

    def validate_schema(
        self, table_name: str, records: List[Dict[str, Any]]
    ) -> Dict[str, Any]:
        """
        Validate records against the registered table schema.

        Returns:
            {valid: bool, issues: List[str], pii_flagged: List[str]}
        """
        if table_name not in self._registry:
            return {"valid": False, "issues": [f"Table '{table_name}' not registered"], "pii_flagged": []}

        schema = self._registry[table_name]
        issues = []
        pii_flagged = []

        col_defs = {c["name"]: c for c in schema.columns}

        for col_def in schema.columns:
            col_name = col_def["name"]
            nullable = col_def.get("nullable", True)
            pii = col_def.get("pii_flag", False)

            if pii:
                pii_flagged.append(col_name)

            for rec in records:
                if col_name not in rec:
                    issues.append(f"Missing required column: {col_name}")
                    break
                if not nullable and rec[col_name] is None:
                    issues.append(f"Non-nullable column '{col_name}' has NULL value")
                    break

        # Check for unknown columns (warn only)
        if records:
            for col in records[0].keys():
                if col not in col_defs and not col.startswith("_"):
                    issues.append(f"Unknown column '{col}' not in schema (warning)")

        return {
            "valid": len([i for i in issues if "warning" not in i]) == 0,
            "issues": issues,
            "pii_flagged": pii_flagged,
        }

    def register_lineage(self, target_table: str, upstream_tables: List[str]) -> None:
        """Register upstream dependencies for a table."""
        self._lineage[target_table] = upstream_tables

    def get_lineage(self, table_name: str) -> List[str]:
        """Return upstream dependencies for a table."""
        return self._lineage.get(table_name, [])

    def audit_access(self, user: str, table_name: str, operation: str) -> None:
        """Log an access event."""
        self._audit_log.append({
            "timestamp": datetime.utcnow().isoformat(),
            "user": user,
            "table": table_name,
            "operation": operation,
        })

    def get_audit_log(self) -> List[Dict[str, Any]]:
        """Return the full audit log."""
        return list(self._audit_log)

    def get_pii_tables(self) -> List[str]:
        """Return names of registered tables that contain PII columns."""
        pii_tables = []
        for full_name, schema in self._registry.items():
            for col in schema.columns:
                if col.get("pii_flag", False):
                    pii_tables.append(full_name)
                    break
        return pii_tables

    def list_tables(self) -> List[str]:
        """Return all registered table full names."""
        return list(self._registry.keys())


@dataclass
class DataQualityRule:
    """Definition of a single data quality rule."""
    rule_name: str
    column: str
    rule_type: str          # NOT_NULL, UNIQUE, RANGE, REGEX, REFERENTIAL
    params: Dict[str, Any] = field(default_factory=dict)
    severity: str = "ERROR"  # ERROR or WARNING

    def __post_init__(self):
        valid_types = {"NOT_NULL", "UNIQUE", "RANGE", "REGEX", "REFERENTIAL"}
        if self.rule_type not in valid_types:
            raise ValueError(f"rule_type must be one of {valid_types}, got '{self.rule_type}'")
        valid_severities = {"ERROR", "WARNING"}
        if self.severity not in valid_severities:
            raise ValueError(f"severity must be one of {valid_severities}")


@dataclass
class DQResult:
    """Result of a DQ rule check."""
    rule_name: str
    column: str
    rule_type: str
    severity: str
    passed: int
    failed: int
    warnings: int
    dq_pass: bool
    failure_examples: List[Any] = field(default_factory=list)


class DQEngine:
    """
    Data Quality Engine: applies configurable DQ rules to records and
    reports pass/fail/warning counts.
    """

    def __init__(self):
        self._rules: List[DataQualityRule] = []

    def add_rule(self, rule: DataQualityRule) -> None:
        """Add a DQ rule to the engine."""
        self._rules.append(rule)

    def run_checks(self, records: List[Dict[str, Any]]) -> "DQRunResult":
        """
        Run all registered DQ rules against the provided records.

        Returns:
            DQRunResult with per-rule results and overall dq_pass flag.
        """
        results = []

        for rule in self._rules:
            result = self._apply_rule(rule, records)
            results.append(result)

        # dq_pass is False if any ERROR rule has failures
        overall_pass = all(
            r.dq_pass for r in results if r.severity == "ERROR"
        )

        return DQRunResult(results=results, dq_pass=overall_pass)

    def _apply_rule(self, rule: DataQualityRule, records: List[Dict[str, Any]]) -> DQResult:
        """Apply a single DQ rule to records."""
        passed = 0
        failed = 0
        warnings = 0
        failure_examples = []

        if rule.rule_type == "NOT_NULL":
            for rec in records:
                val = rec.get(rule.column)
                if val is None:
                    failed += 1
                    failure_examples.append(val)
                else:
                    passed += 1

        elif rule.rule_type == "UNIQUE":
            seen = set()
            duplicates = set()
            for rec in records:
                val = rec.get(rule.column)
                if val in seen:
                    duplicates.add(val)
                seen.add(val)
            for rec in records:
                val = rec.get(rule.column)
                if val in duplicates:
                    failed += 1
                    if val not in failure_examples:
                        failure_examples.append(val)
                else:
                    passed += 1

        elif rule.rule_type == "RANGE":
            min_val = rule.params.get("min")
            max_val = rule.params.get("max")
            for rec in records:
                val = rec.get(rule.column)
                if val is None:
                    passed += 1  # NULL handled by NOT_NULL rule
                    continue
                try:
                    num_val = float(val)
                    in_range = True
                    if min_val is not None and num_val < min_val:
                        in_range = False
                    if max_val is not None and num_val > max_val:
                        in_range = False
                    if in_range:
                        passed += 1
                    else:
                        failed += 1
                        failure_examples.append(val)
                except (TypeError, ValueError):
                    failed += 1
                    failure_examples.append(val)

        elif rule.rule_type == "REGEX":
            pattern = rule.params.get("pattern", "")
            compiled = re.compile(pattern)
            for rec in records:
                val = rec.get(rule.column)
                if val is None:
                    passed += 1
                    continue
                if compiled.match(str(val)):
                    passed += 1
                else:
                    failed += 1
                    failure_examples.append(val)

        elif rule.rule_type == "REFERENTIAL":
            allowed_values = set(rule.params.get("allowed_values", []))
            for rec in records:
                val = rec.get(rule.column)
                if val is None:
                    passed += 1
                    continue
                if val in allowed_values:
                    passed += 1
                else:
                    failed += 1
                    failure_examples.append(val)

        # Map to warnings if WARNING severity
        if rule.severity == "WARNING":
            warnings = failed
            failed = 0

        dq_pass = (failed == 0) if rule.severity == "ERROR" else True

        return DQResult(
            rule_name=rule.rule_name,
            column=rule.column,
            rule_type=rule.rule_type,
            severity=rule.severity,
            passed=passed,
            failed=failed,
            warnings=warnings,
            dq_pass=dq_pass,
            failure_examples=failure_examples[:5],  # Limit examples
        )

    def get_report(self, run_result: "DQRunResult") -> str:
        """Generate a markdown summary of DQ results."""
        lines = ["# Data Quality Report\n"]
        lines.append(f"**Overall DQ Pass:** {'PASS' if run_result.dq_pass else 'FAIL'}\n")
        lines.append(f"**Rules evaluated:** {len(run_result.results)}\n")
        lines.append("\n| Rule | Column | Type | Severity | Passed | Failed | Warnings | Status |")
        lines.append("|------|--------|------|----------|--------|--------|----------|--------|")

        for r in run_result.results:
            status = "PASS" if r.dq_pass else "FAIL"
            lines.append(
                f"| {r.rule_name} | {r.column} | {r.rule_type} | {r.severity} "
                f"| {r.passed} | {r.failed} | {r.warnings} | {status} |"
            )

        return "\n".join(lines)


@dataclass
class DQRunResult:
    """Result of a full DQ run across all rules."""
    results: List[DQResult]
    dq_pass: bool

    @property
    def error_failures(self) -> List[DQResult]:
        return [r for r in self.results if r.severity == "ERROR" and not r.dq_pass]

    @property
    def warning_count(self) -> int:
        return sum(r.warnings for r in self.results)
