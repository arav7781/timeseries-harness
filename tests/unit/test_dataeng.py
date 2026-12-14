"""Data engineering: skew / partition / small-file diagnosis (on a frame and on a Delta table's log), generated Spark
jobs with the fixes applied, and the job-code checker (safety errors, Spark anti-patterns)."""

from __future__ import annotations

import asyncio

import numpy as np
import pandas as pd
import pytest

from tsharness.dataeng.layout import diagnose, key_stats, shuffle_plan
from tsharness.dataeng.sparkgen import SparkJobSpec, check_code, generate


def _skewed(n: int = 120_000, seed: int = 0) -> pd.DataFrame:
    rng = np.random.default_rng(seed)
    store = np.where(rng.random(n) < 0.3, "S_HOT", rng.choice([f"S{i:03d}" for i in range(300)], n))
    item = rng.choice([f"I{i:04d}" for i in range(1500)], n).astype(object)
    item[rng.random(n) < 0.08] = None
    days = pd.date_range("2024-01-01", periods=730).strftime("%Y-%m-%d")
    return pd.DataFrame({"store_id": store, "item_id": item, "day": rng.choice(days, n), "qty": rng.poisson(3, n).astype(float)})


def test_key_stats_and_findings():
    df = _skewed()
    st = key_stats(df, ["store_id"])
    assert st["top"][0]["value"] == "S_HOT" and 0.27 < st["top1_share"] < 0.33 and st["max_over_median"] > 50
    nul = key_stats(df, ["item_id"])
    assert 0.07 < nul["null_share"] < 0.09 and nul["top"][0]["value"] != "nan"  # nulls are reported apart, never as a hot key

    d = diagnose(df, [["store_id"], ["item_id"]], partition_col="day", dim_bytes=20 * 1024 * 1024)
    issues = {(f["issue"], tuple(f.get("key") or [])) for f in d["findings"]}
    assert ("hot_key", ("store_id",)) in issues and ("null_key_skew", ("item_id",)) in issues
    assert ("hot_key", ("item_id",)) not in issues
    assert ("over_partitioned", ("day",)) in issues and ("broadcast_join", ()) in issues
    assert d["status"] == "serious" and d["findings"][0]["severity"] == "serious"
    hot = next(f for f in d["findings"] if f["issue"] == "hot_key")
    assert 2 <= hot["salt"] <= 64 and "S_HOT" in hot["evidence"]

    even = pd.DataFrame({"k": np.repeat(np.arange(500), 40)})
    assert not [f for f in diagnose(even, [["k"]])["findings"] if f["severity"] != "info"]


def test_shuffle_plan_sizes_partitions():
    assert shuffle_plan(10 * 1024**3)["shuffle_partitions"] == 80  # 10 GB / 128 MB
    assert shuffle_plan(1024**2)["shuffle_partitions"] == 8  # floor
    assert shuffle_plan(1024**3, cores=64)["shuffle_partitions"] == 128  # at least 2 tasks per core
    assert shuffle_plan(1024**3)["conf"]["spark.sql.adaptive.skewJoin.enabled"] == "true"


def test_generated_jobs_compile_and_pass_checks():
    specs = [
        SparkJobSpec(kind="aggregate", source="main.sales.daily", target="main.sales.weekly", keys=["store_id", "item_id"],
                     measures={"qty": "sum", "price": "mean", "qty_max": "max"}, salt=8, shuffle_partitions=64, cluster_by=["store_id"]),
        SparkJobSpec(kind="aggregate", source="main.sales.daily", target="main.sales.by_store", keys=["store_id"], measures={"qty": "sum"}),
        SparkJobSpec(kind="join", source="/Volumes/main/raw/fact", target="main.sales.joined", keys=["item_id"], dim="main.ref.items", salt=6),
        SparkJobSpec(kind="join", source="main.sales.daily", target="abfss://lake@acct.dfs.core.windows.net/gold/joined", keys=["item_id"],
                     dim="main.ref.items", broadcast=True, partition_by=["region"], filter="day >= '2024-01-01'"),
        SparkJobSpec(kind="repartition", source="main.sales.daily", target="main.sales.daily_v2", partition_by=["month"], cluster_by=["store_id"],
                     shuffle_partitions=40),
        SparkJobSpec(kind="aggregate", source="main.sales.daily", target="main.sales.weekly", keys=["store_id"], measures={"qty": "sum"}, mode="merge"),
        SparkJobSpec(kind="compact", source="/Volumes/main/raw/fact", cluster_by=["store_id", "day"]),
    ]
    for s in specs:
        g = generate(s)
        compile(g["code"], s.kind, "exec")
        chk = check_code(g["code"])
        assert chk["ok"] and chk["warnings"] == 0, (s.kind, chk["findings"])
        assert g["explain"]
    salted = generate(specs[0])["code"]
    assert "'_salt'" in salted and "F.sum('_p_qty_sum')" in salted and "price_avg" in salted and "ZORDER BY (store_id)" in salted
    assert "F.broadcast(dim)" in generate(specs[3])["code"] and ".partitionBy('region')" in generate(specs[3])["code"]
    assert "crossJoin(spark.range(SALT)" in generate(specs[2])["code"]
    assert "whenMatchedUpdateAll" in generate(specs[5])["code"]
    assert "OPTIMIZE delta.`/Volumes/main/raw/fact` ZORDER BY (store_id, day)" in generate(specs[6])["code"]


def test_spec_validation_blocks_injection():
    with pytest.raises(ValueError):
        SparkJobSpec(kind="aggregate", source="x; DROP TABLE y", target="t", keys=["a"], measures={"q": "sum"})
    with pytest.raises(ValueError):
        SparkJobSpec(kind="aggregate", source="a.b", target="t", keys=["a'); import os; ('"], measures={"q": "sum"})
    with pytest.raises(ValueError):
        SparkJobSpec(kind="aggregate", source="a.b", target="t", keys=["a"], measures={"q": "median"})
    with pytest.raises(ValueError):
        SparkJobSpec(kind="join", source="a.b", target="t", keys=["a"], dim="c.d", filter="1=1; DELETE FROM t")
    with pytest.raises(ValueError):
        generate(SparkJobSpec(kind="join", source="a.b", target="t", keys=["a"]))  # no dimension


def test_check_code_findings():
    bad = ("import os\n"
           "token = \"dapi" + "0123456789abcdef" * 2 + "\"\n"  # placeholder, built at runtime
           "df = spark.read.table('x')\n"
           "rows = df.collect()\n"
           "pdf = df.toPandas()\n"
           "df.coalesce(1).write.parquet('/tmp/x')\n"
           "for i in range(3):\n"
           "    print(df.count())\n"
           "os.system('rm -rf /')\n"
           "big = df.crossJoin(df)\n"
           "spark.conf.set('spark.sql.adaptive.enabled', 'false')\n")
    r = check_code(bad)
    rules = {(f["rule"], f["line"]) for f in r["findings"]}
    assert not r["ok"] and r["errors"] == 2
    assert {("hardcoded_secret", 2), ("unsafe_call", 9), ("collect", 4), ("to_pandas", 5), ("single_partition", 6), ("count_in_loop", 8),
            ("cross_join", 10), ("aqe_off", 11)} <= rules
    assert check_code("def f(:\n")["findings"][0]["rule"] == "syntax"
    sql = check_code("DROP TABLE main.x; DELETE FROM main.y; SELECT * FROM z", "sql")
    assert sql["errors"] == 2 and {f["rule"] for f in sql["findings"]} == {"destructive_sql", "delete_without_where", "select_star"}
    assert check_code("DROP TABLE main.x", "sql", allow_destructive=True)["ok"]
    assert check_code("DELETE FROM main.y WHERE day < '2020-01-01'; OPTIMIZE main.y", "sql")["ok"]


def test_dataeng_tools_on_a_delta_lake(make_harness, tmp_path):
    from tsharness.connectors.adls import ADLSConnector

    df = _skewed(40_000)
    lake = ADLSConnector("lake", account_name="acct", container="raw", path="sales", local_root=str(tmp_path / "account"))
    for i in range(20):  # 20 small appends -> a small-files problem in the Delta log
        lake.write(df.iloc[i * 2000:(i + 1) * 2000], "tables/daily", mode="append")
    h = make_harness(profile="default", mode="auto_approve")
    h.ctx.track(h.ctx.connectors.add(lake))

    async def go():
        t = h.ctx.tools
        d = await t.invoke("diagnose_data_layout", {"source": "connector:lake", "object": "tables/daily", "keys": ["store_id", ["item_id"]],
                                                    "partition_col": "day", "dim_mb": 5})
        assert not d.is_error, d.summary
        s = d.summary
        assert s["view"] == "dataeng_diagnosis" and s["handle"].startswith("lay_")
        assert s["layout"]["files"] == 20 and s["layout"]["small_files"] == 20 and s["rows_estimated"] == 40_000
        issues = {f["issue"] for f in s["findings"]}
        assert {"hot_key", "null_key_skew", "small_files", "broadcast_join", "shuffle_sizing"} <= issues
        assert s["suggested_spec"]["salt"] >= 2 and s["suggested_spec"]["broadcast"] is True

        g = await t.invoke("generate_spark_job", {"kind": "join", "source": "main.sales.daily", "target": "main.sales.enriched",
                                                  "keys": ["item_id"], "dim": "main.ref.items", "diagnosis_handle": s["handle"]})
        assert not g.is_error, g.summary
        assert "broadcast the small side" in g.summary["applied_from_diagnosis"] and "F.broadcast(dim)" in g.summary["code"]
        assert '"spark.sql.adaptive.advisoryPartitionSizeInBytes": "128m"' in g.summary["code"]
        assert g.summary["check"]["ok"] and g.summary["handle"].startswith("code_")
        a = await t.invoke("generate_spark_job", {"kind": "aggregate", "source": "main.sales.daily", "target": "main.sales.weekly",
                                                  "keys": ["store_id"], "measures": {"qty": "sum"}, "diagnosis_handle": s["handle"]})
        assert any(x.startswith("salt") for x in a.summary["applied_from_diagnosis"]) and "SALT = " in a.summary["code"]

        c = await t.invoke("check_job_code", {"code": "import subprocess\nsubprocess.run(['ls'])", "language": "python"})
        assert c.summary["ok"] is False and "handle" not in c.summary
        ok = await t.invoke("check_job_code", {"code": "print('fine')", "language": "python"})
        assert ok.summary["ok"] and ok.summary["handle"].startswith("code_")
        again = await t.invoke("check_job_code", {"code_handle": g.summary["handle"]})
        assert again.summary["ok"] and again.summary["language"] == "pyspark"

    asyncio.run(go())
