"""SQL connectors: DuckDB (local analytics files) and any SQLAlchemy database (Postgres, MySQL, SQL Server / Azure
Synapse, Redshift, SQLite, Oracle ...). Reads are read-only-validated and row-limited; writes support append /
overwrite / merge (upsert on keys via a staging table, portable DELETE-EXISTS + INSERT)."""

from __future__ import annotations

import uuid
from typing import Any

import pandas as pd

from tsharness.connectors.base import Connector, ensure_read_only, looks_like_sql, quote_ident
from tsharness.kernel.errors import ConnectorError, MissingExtra

Filters = list[tuple[str, str, Any]] | None
_OPS = {"=", "!=", "<>", "<", "<=", ">", ">=", "in", "not in"}


def where_clause(filters: Filters, q: str = '"', style: str = "named") -> tuple[str, dict[str, Any] | list[Any]]:
    """Build a parameterized WHERE from [(col, op, value)] filters. style: named (:p0) | qmark (?) | pyformat (%(p0)s)."""
    if not filters:
        return "", ({} if style != "qmark" else [])
    parts, named, pos = [], {}, []
    for i, (col, op, val) in enumerate(filters):
        op = op.lower()
        if op not in _OPS:
            raise ConnectorError(f"unsupported filter operator {op}", code="BAD_FILTER")
        vals = list(val) if op in ("in", "not in") else [val]
        marks = []
        for j, v in enumerate(vals):
            key = f"p{i}_{j}"
            if style == "named":
                marks.append(f":{key}")
                named[key] = v
            elif style == "pyformat":
                marks.append(f"%({key})s")
                named[key] = v
            else:
                marks.append("?")
                pos.append(v)
        rhs = f"({', '.join(marks)})" if op in ("in", "not in") else marks[0]
        parts.append(f"{quote_ident(col, q)} {op.upper()} {rhs}")
    return " WHERE " + " AND ".join(parts), (pos if style == "qmark" else named)


class DuckDBConnector(Connector):
    """DuckDB database file (or in-memory) — fast local analytics; can also query Parquet/CSV files directly."""

    kind = "duckdb"
    capabilities = frozenset({"read", "write", "merge", "list", "sql"})
    description = "DuckDB database file (local analytics, Parquet/CSV via SQL)"

    def __init__(self, name: str, path: str = ":memory:", read_only: bool = False, **config: Any):
        super().__init__(name, path=path, read_only=read_only, **config)
        self.path, self.read_only = path, read_only
        self._con: Any = None

    def _c(self) -> Any:
        import duckdb

        if self._con is None:
            self._con = duckdb.connect(self.path, read_only=self.read_only)
        return self._con

    def close(self) -> None:
        if self._con is not None:
            self._con.close()
            self._con = None

    def test(self) -> dict[str, Any]:
        return {"ok": self._c().execute("SELECT 1").fetchone()[0] == 1, "path": self.path}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        q = "SELECT table_schema, table_name, table_type FROM information_schema.tables"
        args: list[Any] = []
        if prefix:
            q += " WHERE table_schema = ?"
            args.append(prefix)
        rows = self._c().execute(q + f" ORDER BY 1, 2 LIMIT {int(limit)}", args).fetchall()
        return [{"table": f"{s}.{t}", "type": ty} for s, t, ty in rows]

    def describe(self, obj: str) -> dict[str, Any]:
        rel = self._c().execute(f"SELECT * FROM {quote_ident(obj)} LIMIT 0")
        cols = {d[0]: str(d[1]) for d in rel.description}
        n = self._c().execute(f"SELECT count(*) FROM {quote_ident(obj)}").fetchone()[0]
        return {"table": obj, "rows": int(n), "columns": cols}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self._c().execute(ensure_read_only(obj_or_query, "duckdb", limit)).df()
        if not obj_or_query:
            raise ConnectorError("give a table name or a SELECT", code="NO_OBJECT")
        cols = ", ".join(quote_ident(c) for c in columns) if columns else "*"
        w, args = where_clause(filters, style="qmark")
        lim = f" LIMIT {int(limit)}" if limit else ""
        return self._c().execute(f"SELECT {cols} FROM {quote_ident(obj_or_query)}{w}{lim}", args).df()

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        con, t = self._c(), quote_ident(target)
        view = f"_tsh_src_{uuid.uuid4().hex[:8]}"
        con.register(view, df)
        try:
            exists = bool(con.execute("SELECT count(*) FROM information_schema.tables WHERE table_name = ?",
                                      [target.split(".")[-1]]).fetchone()[0])
            if not exists or mode == "overwrite":
                con.execute(f"CREATE OR REPLACE TABLE {t} AS SELECT * FROM {view}")
                return {"target": target, "mode": "create" if not exists else "overwrite", "rows": len(df)}
            if mode == "merge":
                if not keys:
                    raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
                cond = " AND ".join(f"{t}.{quote_ident(k)} = s.{quote_ident(k)}" for k in keys)
                con.execute("BEGIN")
                deleted = con.execute(f"DELETE FROM {t} WHERE EXISTS (SELECT 1 FROM {view} s WHERE {cond})").fetchone()
                con.execute(f"INSERT INTO {t} BY NAME SELECT * FROM {view}")
                con.execute("COMMIT")
                return {"target": target, "mode": "merge", "rows": len(df), "rows_replaced": int(deleted[0]) if deleted else None}
            con.execute(f"INSERT INTO {t} BY NAME SELECT * FROM {view}")
            return {"target": target, "mode": "append", "rows": len(df)}
        finally:
            con.unregister(view)


class SQLAlchemyConnector(Connector):
    """Any SQLAlchemy database: postgresql://, mysql+pymysql://, mssql+pyodbc:// (SQL Server / Azure Synapse),
    redshift+redshift_connector://, sqlite:///, oracle+oracledb:// ..."""

    kind = "sql"
    capabilities = frozenset({"read", "write", "merge", "list", "sql"})
    description = "Postgres / MySQL / SQL Server / Synapse / Redshift / SQLite / Oracle via SQLAlchemy"

    def __init__(self, name: str, url: str | None = None, schema: str | None = None, connect_args: dict[str, Any] | None = None,
                 dialect: str | None = None, *, drivername: str | None = None, host: str | None = None,
                 port: int | str | None = None, database: str | None = None, username: str | None = None,
                 password: str | None = None, query: dict[str, str] | None = None, **config: Any):
        """Give a full ``url`` or its parts (drivername, host, port, database, username, password, query); parts are
        assembled with ``URL.create`` so passwords with special characters need no escaping."""
        super().__init__(name, schema=schema, **config)
        try:
            import sqlalchemy as sa
        except ImportError as e:
            raise MissingExtra("sqlalchemy", "sql") from e
        if not url:
            if not drivername:
                raise ConnectorError("give a SQLAlchemy url or drivername + host + database", code="BAD_CONFIG")
            url = sa.engine.URL.create(drivername, username=username or None, password=password or None, host=host or None,
                                       port=int(port) if port else None, database=database or None, query=query or {})
        try:
            self.engine = sa.create_engine(url, connect_args=connect_args or {}, pool_pre_ping=True)
        except ModuleNotFoundError as e:  # dialect driver (psycopg, pymysql, pyodbc ...) not installed
            raise MissingExtra(e.name or "driver", "sql") from e
        self.schema = schema
        self.dialect = dialect or {"postgresql": "postgres", "mssql": "tsql", "redshift": "redshift"}.get(
            self.engine.dialect.name, self.engine.dialect.name)
        self.config["url"] = self.engine.url.render_as_string(hide_password=True)

    def close(self) -> None:
        self.engine.dispose()

    def _q(self) -> str:
        return "[" if self.engine.dialect.name == "mssql" else ("`" if self.engine.dialect.name == "mysql" else '"')

    def test(self) -> dict[str, Any]:
        import sqlalchemy as sa

        with self.engine.connect() as c:
            c.execute(sa.text("SELECT 1"))
        return {"ok": True, "dialect": self.engine.dialect.name, "url": self.config["url"]}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        import sqlalchemy as sa

        insp = sa.inspect(self.engine)
        schema = prefix or self.schema
        out = [{"table": f"{schema + '.' if schema else ''}{t}", "type": "table"} for t in insp.get_table_names(schema=schema)]
        out += [{"table": f"{schema + '.' if schema else ''}{v}", "type": "view"} for v in insp.get_view_names(schema=schema)]
        return out[:limit]

    def describe(self, obj: str) -> dict[str, Any]:
        import sqlalchemy as sa

        schema, _, table = obj.rpartition(".")
        cols = sa.inspect(self.engine).get_columns(table, schema=schema or self.schema)
        return {"table": obj, "columns": {c["name"]: str(c["type"]) for c in cols}}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, **opts: Any) -> pd.DataFrame:
        import sqlalchemy as sa

        if obj_or_query and looks_like_sql(obj_or_query):
            q = ensure_read_only(obj_or_query, self.dialect, limit)
            with self.engine.connect() as c:
                return pd.read_sql(sa.text(q), c)
        if not obj_or_query:
            raise ConnectorError("give a table name or a SELECT", code="NO_OBJECT")
        qc = self._q()
        cols = ", ".join(quote_ident(c, qc) for c in columns) if columns else "*"
        w, params = where_clause(filters, qc, "named")
        sql = f"SELECT {cols} FROM {quote_ident(obj_or_query, qc)}{w}"
        if limit:
            sql = ensure_read_only(sql, self.dialect, limit)
        with self.engine.connect() as c:
            return pd.read_sql(sa.text(sql), c, params=params)

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        import sqlalchemy as sa

        schema, _, table = target.rpartition(".")
        schema = schema or self.schema
        if mode in ("append", "overwrite"):
            df.to_sql(table, self.engine, schema=schema, if_exists="replace" if mode == "overwrite" else "append",
                      index=False, chunksize=10_000, method="multi")
            return {"target": target, "mode": mode, "rows": len(df)}
        if mode != "merge":
            raise ConnectorError(f"unknown write mode {mode}", code="BAD_MODE")
        if not keys:
            raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
        if not sa.inspect(self.engine).has_table(table, schema=schema):
            df.to_sql(table, self.engine, schema=schema, if_exists="fail", index=False, chunksize=10_000, method="multi")
            return {"target": target, "mode": "merge(create)", "rows": len(df)}
        stage = f"_tsh_stage_{uuid.uuid4().hex[:8]}"
        qc = self._q()
        tq = quote_ident(f"{schema}.{table}" if schema else table, qc)
        sq = quote_ident(f"{schema}.{stage}" if schema else stage, qc)
        df.to_sql(stage, self.engine, schema=schema, if_exists="fail", index=False, chunksize=10_000, method="multi")
        cond = " AND ".join(f"{tq}.{quote_ident(k, qc)} = s.{quote_ident(k, qc)}" for k in keys)
        cols = ", ".join(quote_ident(c, qc) for c in df.columns)
        try:
            with self.engine.begin() as c:
                res = c.execute(sa.text(f"DELETE FROM {tq} WHERE EXISTS (SELECT 1 FROM {sq} s WHERE {cond})"))
                c.execute(sa.text(f"INSERT INTO {tq} ({cols}) SELECT {cols} FROM {sq}"))
        finally:
            with self.engine.begin() as c:
                c.execute(sa.text(f"DROP TABLE {sq}"))
        return {"target": target, "mode": "merge", "rows": len(df), "rows_replaced": res.rowcount}
