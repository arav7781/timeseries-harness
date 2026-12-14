"""Measure a table's physical health before a Spark / Databricks pipeline touches it: key skew (hot keys and null keys
that pin one task during a join or aggregation), partition skew and over-partitioning, small files, and how many
shuffle partitions the data needs. Every finding carries its evidence (numbers measured here) and a concrete fix.

Works on any frame the harness can load (files, Delta, lake tables, connectors) and, when the table is Delta, on the
file layout from the Delta log (file sizes, rows and partition values per file) without reading the data."""

from __future__ import annotations

import math
from typing import Any

import numpy as np
import pandas as pd

MB = 1024 * 1024
TARGET_PARTITION = 128 * MB  # what AQE and most Databricks guidance aim for per shuffle partition
SMALL_FILE = 32 * MB
BROADCAST_LIMIT = 100 * MB


def _gini(counts: np.ndarray) -> float:
    if len(counts) < 2 or counts.sum() == 0:
        return 0.0
    c = np.sort(counts.astype(float))
    n = len(c)
    return float((2 * np.arange(1, n + 1) - n - 1).dot(c) / (n * c.sum()))


def key_stats(df: pd.DataFrame, key: list[str], top: int = 10) -> dict[str, Any]:
    """Rows per key value: how uneven the work is when Spark groups or joins on ``key``."""
    k = df[key]
    nulls = int(k.isna().any(axis=1).sum())
    # null keys are measured on their own (null_share): the hot-key numbers are about real key values
    counts = df.dropna(subset=key).groupby(key, observed=True).size().sort_values(ascending=False)
    n = len(df)
    med = float(counts.median()) if len(counts) else 0.0
    top_rows = counts.head(top)
    return {
        "key": key, "rows": n, "distinct": int(len(counts)), "null_rows": nulls, "null_share": round(nulls / n, 4) if n else 0.0,
        "max_rows": int(counts.iloc[0]) if len(counts) else 0, "median_rows": med, "p99_rows": float(counts.quantile(0.99)) if len(counts) else 0.0,
        "max_over_median": round(float(counts.iloc[0]) / med, 1) if med else None,
        "top1_share": round(float(counts.iloc[0]) / n, 4) if n else 0.0, "gini": round(_gini(counts.to_numpy()), 3),
        "top": [{"value": " / ".join(map(str, v)) if isinstance(v, tuple) else str(v), "rows": int(c), "share": round(int(c) / n, 4)}
                for v, c in top_rows.items()],
    }


def file_layout(add_actions: Any, partition_cols: list[str] | None = None) -> dict[str, Any]:
    """From Delta add actions (path, size_bytes, num_records, partition.*): file sizes and rows per partition."""
    import pyarrow as pa

    t = pa.table(add_actions).to_pandas()
    if t.empty:
        return {"files": 0}
    sizes = t["size_bytes"].astype(float)
    out: dict[str, Any] = {"files": int(len(t)), "bytes": int(sizes.sum()), "avg_file_mb": round(sizes.mean() / MB, 2),
                           "median_file_mb": round(sizes.median() / MB, 2), "small_files": int((sizes < SMALL_FILE).sum()),
                           "small_file_share": round(float((sizes < SMALL_FILE).mean()), 3)}
    pcols = [c for c in t.columns if c.startswith("partition.")]
    if pcols:
        g = t.groupby(pcols, dropna=False).agg(files=("path", "size"), bytes=("size_bytes", "sum"), rows=("num_records", "sum"))
        out["partitions"] = int(len(g))
        out["partition_columns"] = [c.removeprefix("partition.") for c in pcols]
        out["files_per_partition_max"] = int(g["files"].max())
        out["partition_mb_median"] = round(float(g["bytes"].median()) / MB, 2)
        out["partition_mb_max"] = round(float(g["bytes"].max()) / MB, 2)
        out["partition_skew"] = round(float(g["bytes"].max() / g["bytes"].median()), 1) if g["bytes"].median() else None
    return out


def shuffle_plan(total_bytes: float, cores: int | None = None) -> dict[str, Any]:
    """How many shuffle partitions this much data needs (≈128 MB each), and the AQE settings that adapt it at run time."""
    n = max(1, math.ceil(total_bytes / TARGET_PARTITION))
    if cores:
        n = max(n, 2 * cores)
    n = int(min(max(n, 8), 20000))
    return {"shuffle_partitions": n, "target_partition_mb": TARGET_PARTITION // MB, "conf": {
        "spark.sql.adaptive.enabled": "true", "spark.sql.adaptive.coalescePartitions.enabled": "true",
        "spark.sql.adaptive.skewJoin.enabled": "true", "spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m",
        "spark.sql.shuffle.partitions": str(n)}}


def salt_buckets(stats: dict[str, Any], shuffle_partitions: int) -> int:
    """Split the hottest key over enough salted sub-keys that no task gets more than a fair share."""
    fair = max(1.0, stats["rows"] / max(shuffle_partitions, 1))
    return int(min(64, max(2, math.ceil(stats["max_rows"] / fair))))


def diagnose(df: pd.DataFrame, keys: list[list[str]], *, partition_col: str | None = None, layout: dict[str, Any] | None = None,
             total_rows: int | None = None, total_bytes: float | None = None, dim_bytes: float | None = None, cores: int | None = None) -> dict[str, Any]:
    """The findings (each with evidence + fix) and the Spark settings for this table."""
    n = len(df)
    sample_bytes = float(df.memory_usage(deep=True).sum()) if n else 0.0
    scale = (total_rows / n) if total_rows and n and total_rows > n else 1.0
    est_bytes = float(total_bytes or (layout or {}).get("bytes") or sample_bytes * scale)
    shuffle = shuffle_plan(est_bytes, cores)
    findings: list[dict[str, Any]] = []
    key_out = []
    for key in keys:
        st = key_stats(df, key)
        key_out.append(st)
        name = ", ".join(key)
        if st["null_share"] >= 0.05:
            findings.append({"issue": "null_key_skew", "severity": "serious" if st["null_share"] >= 0.2 else "warning", "key": key,
                             "evidence": f"{st['null_share']:.0%} of rows have a null {name}; in a join all of them land in one task",
                             "fix": "filter nulls before the join (they never match) or replace them with a random salt so they spread",
                             "code": f"df = df.filter(F.col('{key[0]}').isNotNull())"})
        hot = (st["max_over_median"] or 0) >= 10 and st["top1_share"] >= 0.02
        if hot:
            salt = salt_buckets(st, shuffle["shuffle_partitions"])
            findings.append({"issue": "hot_key", "severity": "serious" if st["top1_share"] >= 0.1 else "warning", "key": key, "salt": salt,
                             "evidence": f"the busiest {name} ({st['top'][0]['value']}) has {st['max_rows']:,} rows, {st['max_over_median']}× the median "
                                         f"({st['top1_share']:.1%} of all rows); one task does that work alone",
                             "fix": f"turn on AQE skew-join handling; for aggregations, salt the key into {salt} buckets and aggregate twice; "
                                    "for joins with a small side, broadcast it",
                             "code": f"df = df.withColumn('_salt', (F.rand(seed=7) * {salt}).cast('int'))"})
    if partition_col and partition_col in df.columns:
        pst = key_stats(df, [partition_col], top=5)
        rows_per_part = n / max(pst["distinct"], 1) * scale
        if pst["distinct"] > 10000 or (rows_per_part < 100_000 and est_bytes / max(pst["distinct"], 1) < SMALL_FILE):
            findings.append({"issue": "over_partitioned", "severity": "serious" if pst["distinct"] > 10000 else "warning", "key": [partition_col],
                             "evidence": f"{pst['distinct']:,} partitions of ~{rows_per_part:,.0f} rows (~{est_bytes / max(pst['distinct'], 1) / MB:.1f} MB) each",
                             "fix": f"partition by a coarser column (e.g. a month or region), or not at all and cluster by {partition_col} instead",
                             "code": f"-- Databricks: ALTER TABLE <table> CLUSTER BY ({partition_col})"})
        if (pst["max_over_median"] or 0) >= 5:
            findings.append({"issue": "partition_skew", "severity": "warning", "key": [partition_col],
                             "evidence": f"partition {pst['top'][0]['value']} holds {pst['top1_share']:.0%} of rows, {pst['max_over_median']}× the median partition",
                             "fix": "repartition by the partition column plus a salt before writing so the big partition is written by several tasks",
                             "code": f"df.repartition({shuffle['shuffle_partitions']}, '{partition_col}', '_salt')"})
    if layout and layout.get("files"):
        if layout.get("small_file_share", 0) >= 0.5 and layout["files"] >= 16:
            findings.append({"issue": "small_files", "severity": "warning",
                             "evidence": f"{layout['small_files']:,} of {layout['files']:,} files are under {SMALL_FILE // MB} MB (median {layout['median_file_mb']} MB)",
                             "fix": "compact: OPTIMIZE (with ZORDER / clustering on the filter keys); turn on optimized writes and auto compaction",
                             "code": "OPTIMIZE <table> ZORDER BY (<filter keys>)"})
        if (layout.get("partition_skew") or 0) >= 10:
            findings.append({"issue": "partition_size_skew", "severity": "warning",
                             "evidence": f"the largest partition is {layout['partition_mb_max']} MB vs a median of {layout['partition_mb_median']} MB",
                             "fix": "re-partition on a more even column, or use liquid clustering instead of partitions"})
    if dim_bytes is not None:
        if dim_bytes <= BROADCAST_LIMIT:
            findings.append({"issue": "broadcast_join", "severity": "info", "evidence": f"the other side of the join is ~{dim_bytes / MB:.1f} MB",
                             "fix": "broadcast it: the big table is not shuffled at all", "code": "fact.join(F.broadcast(dim), on=key)"})
        else:
            findings.append({"issue": "shuffle_join", "severity": "info", "evidence": f"the other side is ~{dim_bytes / MB:.0f} MB: too big to broadcast safely",
                             "fix": "keep a sort-merge join; rely on AQE skew-join splitting and salting the hot keys"})
    if est_bytes > 0:
        findings.append({"issue": "shuffle_sizing", "severity": "info",
                         "evidence": f"~{est_bytes / MB:,.0f} MB to shuffle → {shuffle['shuffle_partitions']} partitions of ~128 MB (the default 200 is "
                                     f"{'too many' if shuffle['shuffle_partitions'] < 100 else 'too few' if shuffle['shuffle_partitions'] > 400 else 'about right'})",
                         "fix": "set spark.sql.shuffle.partitions and keep AQE on so Spark coalesces / splits partitions at run time",
                         "conf": shuffle["conf"]})
    sev = {"serious": 0, "warning": 1, "info": 2}
    findings.sort(key=lambda f: sev.get(f["severity"], 3))
    return {"rows_measured": n, "rows_estimated": int(total_rows or n), "sampled": scale > 1.0, "est_mb": round(est_bytes / MB, 1),
            "keys": key_out, "layout": layout, "shuffle": shuffle, "findings": findings,
            "status": "serious" if any(f["severity"] == "serious" for f in findings) else "warning" if any(f["severity"] == "warning" for f in findings) else "ok"}
