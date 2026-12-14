from __future__ import annotations

import pandas as pd
import pytest

from tsharness.connectors.base import ConnectorService, ensure_read_only
from tsharness.connectors.cloud import DatabricksConnector
from tsharness.connectors.files import DeltaConnector, FileConnector
from tsharness.connectors.sql import DuckDBConnector, SQLAlchemyConnector
from tsharness.kernel.errors import ConnectorError


def frame(n: int = 6, y: float = 1.0) -> pd.DataFrame:
    return pd.DataFrame({
        "unique_id": [f"s{i % 2}" for i in range(n)],
        "ds": pd.date_range("2024-01-07", periods=n, freq="W-SUN"),
        "y": [y * (i + 1) for i in range(n)],
        "state": ["CA" if i % 2 else "TX" for i in range(n)],
    })


@pytest.mark.parametrize("sql", [
    "DELETE FROM sales", "DROP TABLE sales", "INSERT INTO t VALUES (1)", "UPDATE t SET y = 1",
    "SELECT 1; DROP TABLE x", "MERGE INTO t USING s ON t.a = s.a WHEN MATCHED THEN DELETE",
    "CREATE TABLE x AS SELECT 1",
])
def test_read_only_guard_blocks_writes(sql):
    with pytest.raises(ConnectorError):
        ensure_read_only(sql, "duckdb")


def test_read_only_guard_allows_reads_and_adds_limit():
    out = ensure_read_only("WITH a AS (SELECT 1 AS x) SELECT x FROM a", "duckdb", limit=50)
    assert "LIMIT 50" in out.upper()
    assert ensure_read_only("SHOW TABLES") == "SHOW TABLES"


def test_files_partitioned_parquet_roundtrip(tmp_path):
    c = FileConnector("f", root=str(tmp_path))
    c.write(frame(), "sales", mode="append", partition_by=["state"])
    c.write(frame(4, 10.0), "sales", mode="append", partition_by=["state"])
    d = c.describe("sales")
    assert d["format"] == "parquet_dataset" and d["rows"] == 10 and "state" in d["partition_columns"]
    ca = c.read("sales", filters=[("state", "=", "CA")])
    assert set(ca["state"]) == {"CA"} and len(ca) == 5
    q = c.sql("SELECT state, count(*) AS n FROM read_parquet('sales/**/*.parquet', hive_partitioning=1) GROUP BY 1 ORDER BY 1")
    assert q["n"].sum() == 10
    assert any(o.get("format") == "parquet_dataset" for o in c.list_objects())


def test_delta_merge_time_travel_history_sql(tmp_path):
    c = DeltaConnector("d", root=str(tmp_path))
    c.write(frame(), "silver/sales", mode="append", partition_by=["state"])
    upd = frame(2, 100.0)                     # restates the first two rows
    upd = pd.concat([upd, frame(8).tail(2)])  # plus two new rows
    r = c.write(upd, "silver/sales", mode="merge", keys=["unique_id", "ds"])
    assert r["rows_updated"] == 2 and r["rows_inserted"] == 2 and r["version"] == 1
    assert len(c.read("silver/sales")) == 8 and len(c.read("silver/sales", version=0)) == 6
    hist = c.history("silver/sales")
    assert [h["operation"] for h in hist][:2] == ["MERGE", "WRITE"]
    c.write(frame(2, 7.0).assign(run_id="r1"), "gold/f", mode="append")
    c.write(frame(2, 9.0).assign(run_id="r1"), "gold/f", mode="replace_where", predicate="run_id = 'r1'")
    assert c.read("gold/f")["y"].tolist() == [9.0, 18.0]
    tabs = {t["table"] for t in c.list_objects()}
    assert {"silver/sales", "gold/f"} <= tabs
    s = c.sql("SELECT count(*) AS n FROM silver_sales")
    assert int(s["n"].iloc[0]) == 8
    with pytest.raises(ConnectorError):
        c.sql("DELETE FROM silver_sales")


def test_duckdb_and_sqlalchemy_merge(tmp_path):
    for c in (DuckDBConnector("duck", path=str(tmp_path / "x.duckdb")), SQLAlchemyConnector("lite", url=f"sqlite:///{tmp_path}/x.db")):
        c.write(frame(), "sales")
        c.write(frame(2, 50.0), "sales", mode="merge", keys=["unique_id", "ds"])
        df = c.read("sales")
        assert len(df) == 6 and sorted(df["y"].tolist())[-2:] == [50.0, 100.0]
        assert len(c.read("SELECT * FROM sales WHERE y > 4")) >= 1
        assert len(c.read("sales", filters=[("state", "=", "CA")])) == 3
        assert c.list_objects()
        c.close()


class FakeCursor:
    def __init__(self, log, results):
        self.log, self.results, self.description = log, results, None
        self._rows: list = []

    def execute(self, sql, params=None):
        self.log.append((sql, params))
        for key, (cols, rows) in self.results.items():
            if sql.startswith(key):
                self.description = [(c,) for c in cols]
                self._rows = rows
                return
        self.description, self._rows = [], []

    def fetchall(self):
        return self._rows

    def close(self):
        pass


class FakeConn:
    def __init__(self, results=None):
        self.log: list = []
        self.results = results or {}

    def cursor(self):
        return FakeCursor(self.log, self.results)

    def close(self):
        pass


def test_databricks_sql_generation():
    fake = FakeConn({"SHOW CATALOGS": (["catalog"], [("main",), ("dev",)]),
                     "SELECT `unique_id`": (["unique_id", "y"], [("a", 1.0)])})
    c = DatabricksConnector("dbx", server_hostname="adb-1.azuredatabricks.net", http_path="/sql/1.0/warehouses/x",
                            catalog="main", schema="planning", connect_fn=lambda **kw: fake, insert_batch_rows=3)
    assert [o["catalog"] for o in c.list_objects()] == ["main", "dev"]
    df = c.read("sales", columns=["unique_id", "y"], version=3, filters=[("state", "=", "CA")], limit=10)
    sql, params = fake.log[-1]
    assert "FROM `main`.`planning`.`sales` VERSION AS OF 3" in sql and "`state` = :p0_0" in sql and params == {"p0_0": "CA"}
    assert len(df) == 1
    res = c.write(frame(5), "forecast", mode="merge", keys=["unique_id", "ds"], partition_by=["state"])
    stmts = [s for s, _ in fake.log]
    assert any(s.startswith("CREATE TABLE IF NOT EXISTS `main`.`planning`.`forecast`") and "USING DELTA PARTITIONED BY (`state`)" in s for s in stmts)
    inserts = [s for s in stmts if s.startswith("INSERT INTO `main`.`planning`.`_tsh_stage_")]
    assert len(inserts) == 2                                  # 5 rows in batches of 3
    assert any(s.startswith("MERGE WITH SCHEMA EVOLUTION INTO `main`.`planning`.`forecast` t") and
               "ON t.`unique_id` = s.`unique_id` AND t.`ds` = s.`ds`" in s for s in stmts)
    assert stmts[-1].startswith("DROP TABLE IF EXISTS `main`.`planning`.`_tsh_stage_")
    assert res["mode"] == "merge"
    with pytest.raises(ConnectorError):
        c.read("SELECT 1; DROP TABLE x")


def test_connector_service_lazy_and_kinds(tmp_path):
    svc = ConnectorService()
    svc.register_kind("delta", DeltaConnector)
    svc.configure("lake", "delta", root=str(tmp_path))
    svc.configure("broken", "nope")
    assert {c["name"]: c["available"] for c in svc.list()} == {"broken": False, "lake": True}
    assert svc.get("lake").test()["ok"]
    with pytest.raises(Exception):
        svc.get("broken")
