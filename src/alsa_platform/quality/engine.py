"""Declarative data-quality engine.

Row-level rules become boolean "failure" expressions evaluated in a single pass. Each row gets
``_dq_errors`` / ``_dq_warnings`` arrays naming the rules it broke. Rows with errors are split into a
quarantine frame (written to ``lh_silver.quarantine_<table>`` with the reasons) so bad data never
reaches gold, but is never silently dropped either.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

ROW_RULES = {"not_null", "unique", "accepted_values", "range", "regex", "not_like", "referential", "expression"}
DATASET_RULES = {"freshness", "row_count_min"}


class DataQualityBlockingError(RuntimeError):
    """Raised when a blocking dataset-level rule fails or the quarantine rate exceeds the threshold."""


@dataclass
class DQResult:
    table: str
    valid: DataFrame
    quarantine: DataFrame
    summary: list[dict[str, Any]] = field(default_factory=list)
    total_rows: int = 0
    quarantined_rows: int = 0

    @property
    def quarantine_pct(self) -> float:
        return round(100.0 * self.quarantined_rows / self.total_rows, 2) if self.total_rows else 0.0

    def summary_df(self, spark: SparkSession, run_id: str) -> DataFrame:
        now = datetime.now(timezone.utc).isoformat()
        rows = [(self.table, s["rule"], s["type"], s["severity"], s["failed"], s["total"],
                 float(s["pass_rate"]), s["status"], s.get("detail"), run_id, now) for s in self.summary]
        schema = ("table_name string, rule string, rule_type string, severity string, failed long, "
                  "total long, pass_rate double, status string, detail string, run_id string, "
                  "evaluated_at string")
        return spark.createDataFrame(rows, schema)


def _failure_expr(rule: dict[str, Any], refs: dict[str, DataFrame]) -> tuple[Column, dict[str, DataFrame]]:
    """Return (expression that is TRUE when the row FAILS, extra columns to join)."""
    t, col = rule["type"], rule.get("column")
    c = F.col(col) if col else None
    if t == "not_null":
        return c.isNull(), {}
    if t == "unique":
        # Nulls are handled by not_null; a duplicated non-null key fails on every copy.
        return c.isNotNull() & (F.col(f"__cnt_{col}") > 1), {}
    if t == "accepted_values":
        return c.isNotNull() & ~c.isin(*rule["values"]), {}
    if t == "range":
        fail = F.lit(False)
        if "min" in rule:
            fail = fail | (c < F.lit(rule["min"]))
        if "max" in rule:
            fail = fail | (c > F.lit(rule["max"]))
        return c.isNotNull() & fail, {}
    if t == "regex":
        return c.isNotNull() & ~c.rlike(rule["pattern"]), {}
    if t == "not_like":
        return c.isNotNull() & c.like(rule["pattern"]), {}
    if t == "expression":
        return ~F.coalesce(F.expr(rule["expr"]), F.lit(False)), {}
    if t == "referential":
        flag = f"__ref_{rule['name']}"
        return c.isNotNull() & F.col(flag).isNull(), {}
    raise ValueError(f"Unsupported row rule type: {t}")


def run_checks(df: DataFrame, table: str, rules: list[dict[str, Any]],
               refs: dict[str, DataFrame] | None = None,
               quarantine_threshold_pct: float | None = None) -> DQResult:
    refs = refs or {}
    work = df

    # --- prepare helper columns (window counts for uniqueness, joins for referential checks)
    for rule in rules:
        if rule["type"] == "unique":
            col = rule["column"]
            work = work.withColumn(f"__cnt_{col}", F.count(F.lit(1)).over(Window.partitionBy(col)))
        if rule["type"] == "referential":
            ref = refs.get(rule["ref_table"])
            if ref is None:
                raise ValueError(f"Referential rule {rule['name']} needs ref table '{rule['ref_table']}'")
            keys = ref.select(F.col(rule["ref_column"]).alias(rule["column"])).distinct() \
                      .withColumn(f"__ref_{rule['name']}", F.lit(True))
            work = work.join(keys, on=rule["column"], how="left")

    errors, warnings, row_rules = [], [], []
    for rule in rules:
        if rule["type"] not in ROW_RULES:
            continue
        fail, _ = _failure_expr(rule, refs)
        tag = F.when(fail, F.lit(rule["name"]))
        (errors if rule.get("severity", "error") == "error" else warnings).append(tag)
        row_rules.append((rule, fail))

    def _arr(tags):
        return F.filter(F.array(*tags), lambda x: x.isNotNull()) if tags else F.array().cast("array<string>")

    work = work.withColumn("_dq_errors", _arr(errors)).withColumn("_dq_warnings", _arr(warnings))

    # --- one aggregation pass for all row-rule failure counts
    agg_exprs = [F.count(F.lit(1)).alias("__total")]
    agg_exprs += [F.sum(F.when(fail, 1).otherwise(0)).alias(f"f{i}") for i, (_, fail) in enumerate(row_rules)]
    stats = work.agg(*agg_exprs).collect()[0]
    total = int(stats["__total"])

    summary: list[dict[str, Any]] = []
    for i, (rule, _) in enumerate(row_rules):
        failed = int(stats[f"f{i}"] or 0)
        summary.append(_summary(rule, failed, total))

    # --- dataset-level rules
    blocking: list[str] = []
    for rule in rules:
        if rule["type"] == "row_count_min":
            failed = 0 if total >= rule["min"] else 1
            summary.append(_summary(rule, failed, 1))
        elif rule["type"] == "freshness":
            latest = df.agg(F.max(rule["column"]).alias("m")).collect()[0]["m"]
            age_h = None if latest is None else (
                datetime.now(timezone.utc) - latest.replace(tzinfo=latest.tzinfo or timezone.utc)
            ).total_seconds() / 3600
            failed = 1 if age_h is None or age_h > rule["max_age_hours"] else 0
            s = _summary(rule, failed, 1)
            s["detail"] = f"latest={latest} age_h={None if age_h is None else round(age_h, 1)}"
            summary.append(s)
        else:
            continue
        if summary[-1]["status"] == "FAIL" and rule.get("block", False):
            blocking.append(rule["name"])

    helper_cols = [c for c in work.columns if c.startswith("__")]
    work = work.drop(*helper_cols)
    valid = work.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
    quarantine = work.filter(F.size("_dq_errors") > 0) \
                     .withColumn("_quarantined_at", F.current_timestamp())
    q_rows = quarantine.count()
    result = DQResult(table, valid, quarantine, summary, total, q_rows)

    if blocking:
        raise DataQualityBlockingError(f"{table}: blocking DQ rule(s) failed: {blocking}")
    if quarantine_threshold_pct is not None and result.quarantine_pct > quarantine_threshold_pct:
        raise DataQualityBlockingError(
            f"{table}: {result.quarantine_pct}% of rows quarantined exceeds threshold {quarantine_threshold_pct}%")
    return result


def _summary(rule: dict[str, Any], failed: int, total: int) -> dict[str, Any]:
    pass_rate = round(100.0 * (total - failed) / total, 2) if total else 100.0
    return {"rule": rule["name"], "type": rule["type"], "severity": rule.get("severity", "error"),
            "failed": failed, "total": total, "pass_rate": pass_rate,
            "status": "PASS" if failed == 0 else "FAIL"}
