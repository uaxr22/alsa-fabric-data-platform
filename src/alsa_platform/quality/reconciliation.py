"""Source-to-target reconciliation.

Three levels, all written to ``lh_ops.reconciliation_log`` and surfaced in the DataOps report:
  1. Volume     - row counts (source system count vs. layer count, after excluding deletes)
  2. Measures   - control totals (e.g. SUM(cost_gbp)) within an absolute tolerance
  3. Keys       - business keys missing from / unexpected in the target (first N listed)
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, field
from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


@dataclass
class ReconResult:
    check: str
    source_count: int
    target_count: int
    count_diff: int
    measures: dict[str, dict[str, float]] = field(default_factory=dict)
    missing_in_target: list[str] = field(default_factory=list)
    unexpected_in_target: list[str] = field(default_factory=list)
    status: str = "PASS"

    def as_row(self) -> dict:
        d = asdict(self)
        d["measures"] = str(d["measures"])
        d["missing_in_target"] = ",".join(self.missing_in_target)
        d["unexpected_in_target"] = ",".join(self.unexpected_in_target)
        return d


def _f(v) -> float:
    return float(v) if isinstance(v, (int, float, Decimal)) else 0.0


def reconcile(check: str, source: DataFrame, target: DataFrame, keys: list[str],
              measures: list[str] | None = None, count_tolerance_pct: float = 0.0,
              measure_tolerance_abs: float = 0.01, sample_keys: int = 20) -> ReconResult:
    measures = measures or []
    s_count, t_count = source.count(), target.count()

    m_out: dict[str, dict[str, float]] = {}
    measures_ok = True
    if measures:
        s_tot = source.agg(*[F.sum(m).alias(m) for m in measures]).collect()[0]
        t_tot = target.agg(*[F.sum(m).alias(m) for m in measures]).collect()[0]
        for m in measures:
            diff = round(_f(s_tot[m]) - _f(t_tot[m]), 4)
            m_out[m] = {"source": _f(s_tot[m]), "target": _f(t_tot[m]), "diff": diff}
            measures_ok &= abs(diff) <= measure_tolerance_abs

    key_expr = F.concat_ws("|", *[F.col(k).cast("string") for k in keys]).alias("_k")
    s_keys, t_keys = source.select(key_expr), target.select(key_expr)
    missing = [r["_k"] for r in s_keys.subtract(t_keys).limit(sample_keys).collect()]
    unexpected = [r["_k"] for r in t_keys.subtract(s_keys).limit(sample_keys).collect()]

    allowed = s_count * count_tolerance_pct / 100.0
    count_ok = abs(s_count - t_count) <= allowed
    status = "PASS" if count_ok and measures_ok and not missing and not unexpected else "FAIL"
    return ReconResult(check, s_count, t_count, s_count - t_count, m_out, sorted(missing),
                       sorted(unexpected), status)


def reconcile_count_only(check: str, source_count: int, target: DataFrame,
                         tolerance_pct: float = 0.0) -> ReconResult:
    """For sources we can only count (e.g. Dataverse RetrieveTotalRecordCount, finance GL extract)."""
    t = target.count()
    ok = abs(source_count - t) <= source_count * tolerance_pct / 100.0
    return ReconResult(check, source_count, t, source_count - t, status="PASS" if ok else "FAIL")
