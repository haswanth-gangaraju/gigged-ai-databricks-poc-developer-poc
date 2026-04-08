"""
power_bi_dataset.py — Databricks POC Delivery Framework
Power BI Dataset Builder: Star Schema, DAX Measures, Refresh Ordering

Demonstrates:
- PowerBIDatasetBuilder: star schema construction, DAX measure generation,
  relationship validation, topological refresh ordering
"""

from dataclasses import dataclass, field
from typing import Any, Dict, List, Optional, Set


@dataclass
class PowerBITable:
    """Definition of a Power BI table (fact or dimension)."""
    table_name: str
    columns: List[Dict[str, Any]]       # [{name, data_type, is_measure}]
    refresh_mode: str = "IMPORT"        # IMPORT, DIRECTQUERY, DUAL
    is_fact: bool = False
    relationships: List[Dict[str, str]] = field(default_factory=list)  # [{from_col, to_table, to_col}]

    def __post_init__(self):
        valid_modes = {"IMPORT", "DIRECTQUERY", "DUAL"}
        if self.refresh_mode not in valid_modes:
            raise ValueError(f"refresh_mode must be one of {valid_modes}")
        if not self.table_name:
            raise ValueError("table_name must not be empty")
        if not self.columns:
            raise ValueError("columns must not be empty")

    @property
    def measure_columns(self) -> List[Dict[str, Any]]:
        return [c for c in self.columns if c.get("is_measure", False)]

    @property
    def dimension_columns(self) -> List[Dict[str, Any]]:
        return [c for c in self.columns if not c.get("is_measure", False)]


class PowerBIDatasetBuilder:
    """
    Builds Power BI dataset structures from Gold layer Delta tables.

    Supports:
    - Star schema construction (fact + dimension separation)
    - DAX measure generation
    - Relationship validation
    - Topological refresh ordering
    """

    def __init__(self):
        self._tables: Dict[str, PowerBITable] = {}

    def add_table(self, table: PowerBITable) -> None:
        """Register a Power BI table definition."""
        self._tables[table.table_name] = table

    def build_star_schema(self) -> Dict[str, Any]:
        """
        Build star schema structure from registered tables.

        Returns:
            {fact_tables: [...], dimension_tables: [...], relationships: [...]}
        """
        fact_tables = []
        dimension_tables = []
        all_relationships = []

        for table_name, table in self._tables.items():
            table_info = {
                "table_name": table_name,
                "columns": [c["name"] for c in table.dimension_columns],
                "measures": [c["name"] for c in table.measure_columns],
                "refresh_mode": table.refresh_mode,
            }
            if table.is_fact:
                fact_tables.append(table_info)
            else:
                dimension_tables.append(table_info)

            for rel in table.relationships:
                all_relationships.append({
                    "from_table": table_name,
                    "from_col": rel["from_col"],
                    "to_table": rel["to_table"],
                    "to_col": rel["to_col"],
                    "cardinality": rel.get("cardinality", "ManyToOne"),
                })

        return {
            "fact_tables": fact_tables,
            "dimension_tables": dimension_tables,
            "relationships": all_relationships,
        }

    def generate_dax_measures(self, fact_table_name: str) -> List[str]:
        """
        Generate standard DAX measure strings for a fact table.

        Returns list of DAX measure definitions.
        """
        if fact_table_name not in self._tables:
            raise ValueError(f"Table '{fact_table_name}' not registered")

        table = self._tables[fact_table_name]
        measures = []

        # Find numeric measure columns
        numeric_cols = [
            c["name"] for c in table.columns
            if c.get("data_type") in ("decimal", "integer", "float", "currency")
            and not c.get("is_measure", False)
        ]

        revenue_col = next((c for c in numeric_cols if "revenue" in c.lower()), None)
        duration_col = next((c for c in numeric_cols if "duration" in c.lower()), None)
        count_col = next((c for c in numeric_cols if "count" in c.lower() or "record" in c.lower()), None)
        date_col = next(
            (c["name"] for c in table.columns if c.get("data_type") == "date"),
            None
        )

        # Total Revenue
        if revenue_col:
            measures.append(
                f"Total Revenue = SUM('{fact_table_name}'[{revenue_col}])"
            )
            # YTD Revenue
            if date_col:
                measures.append(
                    f"YTD Revenue = TOTALYTD(SUM('{fact_table_name}'[{revenue_col}]), "
                    f"'{fact_table_name}'[{date_col}])"
                )
            # MoM Change
            measures.append(
                f"MoM Revenue Change = "
                f"VAR CurrentMonth = SUM('{fact_table_name}'[{revenue_col}]) "
                f"VAR PreviousMonth = CALCULATE(SUM('{fact_table_name}'[{revenue_col}]), "
                f"DATEADD(DateTable[Date], -1, MONTH)) "
                f"RETURN IF(ISBLANK(PreviousMonth), BLANK(), "
                f"DIVIDE(CurrentMonth - PreviousMonth, PreviousMonth))"
            )

        # Average Duration
        if duration_col:
            measures.append(
                f"Avg Duration = AVERAGE('{fact_table_name}'[{duration_col}])"
            )

        # Unique Count (use first key/ID column)
        id_col = next(
            (c["name"] for c in table.columns if "id" in c["name"].lower() and not c.get("is_measure")),
            None
        )
        if id_col:
            measures.append(
                f"Unique Count = DISTINCTCOUNT('{fact_table_name}'[{id_col}])"
            )

        # Record count fallback
        measures.append(
            f"Record Count = COUNTROWS('{fact_table_name}')"
        )

        return measures

    def validate_relationships(self, tables: List[PowerBITable]) -> Dict[str, Any]:
        """
        Validate that relationship foreign key references exist in target tables.

        Returns:
            {valid: bool, issues: List[str]}
        """
        table_map = {t.table_name: t for t in tables}
        issues = []

        for table in tables:
            for rel in table.relationships:
                to_table_name = rel.get("to_table")
                to_col = rel.get("to_col")
                from_col = rel.get("from_col")

                if to_table_name not in table_map:
                    issues.append(
                        f"Table '{table.table_name}': relationship references unknown table '{to_table_name}'"
                    )
                    continue

                to_table = table_map[to_table_name]
                to_col_names = [c["name"] for c in to_table.columns]
                if to_col not in to_col_names:
                    issues.append(
                        f"Table '{table.table_name}': relationship column '{to_col}' "
                        f"not found in target table '{to_table_name}'"
                    )

                from_col_names = [c["name"] for c in table.columns]
                if from_col not in from_col_names:
                    issues.append(
                        f"Table '{table.table_name}': source relationship column "
                        f"'{from_col}' not found in table"
                    )

        return {"valid": len(issues) == 0, "issues": issues}

    def get_refresh_order(self) -> List[str]:
        """
        Return tables in topologically sorted refresh order.
        Dimension tables (no outgoing relationships) refresh first,
        then fact tables that depend on dimensions.

        Returns:
            List of table names in refresh order.
        """
        # Build dependency graph: table -> set of tables it depends on
        dependencies: Dict[str, Set[str]] = {t: set() for t in self._tables}

        for table_name, table in self._tables.items():
            for rel in table.relationships:
                to_table = rel.get("to_table")
                if to_table and to_table in self._tables:
                    # This table depends on to_table (foreign key reference)
                    dependencies[table_name].add(to_table)

        # Kahn's algorithm for topological sort
        in_degree = {t: len(deps) for t, deps in dependencies.items()}
        queue = [t for t, deg in in_degree.items() if deg == 0]
        sorted_order = []

        while queue:
            queue.sort()  # Deterministic ordering
            node = queue.pop(0)
            sorted_order.append(node)

            # Reduce in-degree for tables that depend on this one
            for table_name, deps in dependencies.items():
                if node in deps:
                    in_degree[table_name] -= 1
                    if in_degree[table_name] == 0:
                        queue.append(table_name)

        # Handle cycles (shouldn't happen in valid star schema)
        remaining = [t for t in self._tables if t not in sorted_order]
        sorted_order.extend(remaining)

        return sorted_order
