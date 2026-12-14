"""Files, Parquet datasets and Delta Lake tables — on local disk or any fsspec object store
(s3://, gs://, abfs[s]://, az://, memory://).

``files``  : csv / parquet / excel / json files and hive-partitioned Parquet *datasets* (directories), with
             column projection, partition filters and DuckDB SQL over the files.
``delta``  : Delta Lake tables via delta-rs (no Spark/JVM): read with time travel (version / timestamp),
             append / overwrite / replace-where / MERGE upserts, schema evolution, history, SQL via DuckDB.
"""

from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pandas as pd

from tsharness.connectors.base import Connector, ensure_read_only, looks_like_sql
from tsharness.data.io import READERS, _check_protocol, read_any, write_any
from tsharness.kernel.errors import ConnectorError

Filters = list[tuple[str, str, Any]] | None


def _join(root: str, rel: str | None) -> str:
    if not rel:
        return root
    if "://" in rel or rel.startswith("/"):
        return rel
    return root.rstrip("/") + "/" + rel.lstrip("/")


def _fs(uri: str, storage_options: dict[str, Any] | None) -> tuple[Any, str]:
    import fsspec

    _check_protocol(uri)
    return fsspec.core.url_to_fs(uri, **(storage_options or {}))


def _arrow_filter(filters: Filters) -> Any:
    if not filters:
        return None
    import pyarrow.parquet as pq

    return pq.filters_to_expression([tuple(f) for f in filters])


def _arrow_to_pandas(tbl: Any) -> pd.DataFrame:
    df = tbl.to_pandas()
    for c in df.columns:  # hive partition columns come back as dictionary/categorical
        if isinstance(df[c].dtype, pd.CategoricalDtype):
            df[c] = df[c].astype(str)
    return df


class FileConnector(Connector):
    """Files and hive-partitioned Parquet datasets on local disk or object storage (fsspec)."""

    kind = "files"
    capabilities = frozenset({"read", "write", "list", "sql", "partitioned_parquet"})
    description = "CSV/Parquet/Excel/JSON files and partitioned Parquet datasets (local, S3, GCS, ADLS)"

    def __init__(self, name: str, root: str = ".", storage_options: dict[str, Any] | None = None, **config: Any):
        super().__init__(name, root=root, **config)
        self.root = str(root)
        self.storage_options = storage_options or {}

    def _path(self, obj: str | None) -> str:
        return _join(self.root, obj)

    def test(self) -> dict[str, Any]:
        fs, p = _fs(self.root, self.storage_options)
        return {"ok": bool(fs.exists(p)), "root": self.root, "protocol": str(fs.protocol)}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        fs, p = _fs(self._path(prefix), self.storage_options)
        out = []
        for e in fs.ls(p, detail=True)[:limit]:
            name = e["name"]
            is_dir = e.get("type") == "directory"
            entry: dict[str, Any] = {"path": name, "type": "directory" if is_dir else "file", "size": e.get("size")}
            if is_dir:
                if fs.exists(name.rstrip("/") + "/_delta_log"):
                    entry["format"] = "delta"
                elif any(str(x).endswith(".parquet") for x in fs.find(name, maxdepth=4)[:50]):
                    entry["format"] = "parquet_dataset"
            else:
                entry["format"] = READERS.get(Path(name).suffix.lower(), "unknown")
            out.append(entry)
        return out

    def _dataset(self, obj: str) -> Any:
        import pyarrow.dataset as pads

        fs, p = _fs(self._path(obj), self.storage_options)
        return pads.dataset(p, format="parquet", partitioning="hive", filesystem=fs)

    def _is_dir(self, obj: str) -> bool:
        fs, p = _fs(self._path(obj), self.storage_options)
        return bool(fs.isdir(p))

    def describe(self, obj: str) -> dict[str, Any]:
        path = self._path(obj)
        if self._is_dir(obj):
            fs, p = _fs(path, self.storage_options)
            if fs.exists(p.rstrip("/") + "/_delta_log"):
                return {"object": obj, "format": "delta", "hint": "use a 'delta' connection for time travel/merge",
                        **DeltaConnector(self.name, root=self.root, storage_options=self.storage_options).describe(obj)}
            ds = self._dataset(obj)
            part = ds.partitioning.schema.names if getattr(ds, "partitioning", None) is not None and ds.partitioning.schema else []
            return {"object": obj, "format": "parquet_dataset", "rows": ds.count_rows(), "files": len(ds.files),
                    "partition_columns": part, "columns": {f.name: str(f.type) for f in ds.schema}}
        if path.endswith((".parquet", ".pq")):
            import pyarrow.parquet as pq

            fs, p = _fs(path, self.storage_options)
            with fs.open(p, "rb") as fh:
                md = pq.ParquetFile(fh).metadata
                schema = pq.ParquetFile(fh).schema_arrow
            return {"object": obj, "format": "parquet", "rows": md.num_rows, "row_groups": md.num_row_groups,
                    "columns": {f.name: str(f.type) for f in schema}}
        head = read_any(path, storage_options=self.storage_options or None, limit=1000)
        return {"object": obj, "format": READERS.get(Path(path).suffix.lower(), "unknown"),
                "columns": {c: str(t) for c, t in head.dtypes.items()}, "sample_rows": len(head)}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self.sql(obj_or_query, limit)
        if not obj_or_query:
            raise ConnectorError("give a file / directory path or a SELECT over read_parquet(...)", code="NO_OBJECT")
        if self._is_dir(obj_or_query) or filters or columns:
            tbl = self._dataset(obj_or_query).to_table(columns=columns, filter=_arrow_filter(filters))
            df = _arrow_to_pandas(tbl.slice(0, limit) if limit else tbl)
            return df
        return read_any(self._path(obj_or_query), storage_options=self.storage_options or None, limit=limit)

    def sql(self, query: str, limit: int | None = None) -> pd.DataFrame:
        """Read-only DuckDB SQL; relative paths inside read_parquet/read_csv are resolved against the root."""
        import duckdb

        q = ensure_read_only(query, "duckdb", limit)
        con = duckdb.connect()
        try:
            if "://" in self.root:
                con.execute("INSTALL httpfs; LOAD httpfs;")
            elif Path(self.root).exists():
                con.execute(f"SET file_search_path = '{Path(self.root).resolve()}'")
            return con.execute(q).df()
        finally:
            con.close()

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        path = self._path(target)
        if Path(target).suffix:
            if mode == "append" and keys is None:
                fs, p = _fs(path, self.storage_options)
                if fs.exists(p):
                    df = pd.concat([read_any(path, storage_options=self.storage_options or None), df], ignore_index=True)
            write_any(df, path, storage_options=self.storage_options or None)
            return {"target": path, "rows": len(df), "mode": "overwrite_file" if mode != "append" else "append_file"}
        import pyarrow as pa
        import pyarrow.dataset as pads

        fs, p = _fs(path, self.storage_options)
        behavior = "delete_matching" if mode == "overwrite" else "overwrite_or_ignore"
        tag = f"part-{int(time.time() * 1000)}-{{i}}.parquet"
        pads.write_dataset(pa.Table.from_pandas(df, preserve_index=False), p, filesystem=fs, format="parquet",
                           partitioning=partition_by or None, partitioning_flavor="hive" if partition_by else None,
                           existing_data_behavior=behavior, basename_template=tag)
        return {"target": path, "rows": len(df), "mode": mode, "partition_by": partition_by or []}


class DeltaConnector(Connector):
    """Delta Lake tables (delta-rs): time travel, MERGE upserts, schema evolution, history — local or cloud."""

    kind = "delta"
    capabilities = frozenset({"read", "write", "merge", "list", "sql", "time_travel", "history"})
    description = "Delta Lake tables on local disk, S3, ADLS or GCS (delta-rs; no Spark needed)"

    def __init__(self, name: str, root: str = "lakehouse", storage_options: dict[str, Any] | None = None, **config: Any):
        super().__init__(name, root=root, **config)
        self.root = str(root)
        self.storage_options = {k: str(v) for k, v in (storage_options or {}).items()}

    def uri(self, table: str) -> str:
        u = _join(self.root, table)
        if "://" not in u:
            u = str(Path(u).resolve())
        return u

    def _dt(self, table: str, version: int | None = None, timestamp: str | None = None) -> Any:
        from deltalake import DeltaTable

        try:
            dt = DeltaTable(self.uri(table), version=version, storage_options=self.storage_options or None)
        except Exception as e:  # noqa: BLE001
            raise ConnectorError(f"Delta table '{table}' not found or unreadable: {e}", code="DELTA_NOT_FOUND") from e
        if timestamp:
            dt.load_as_version(pd.Timestamp(timestamp).to_pydatetime())
        return dt

    def exists(self, table: str) -> bool:
        from deltalake import DeltaTable

        return bool(DeltaTable.is_deltatable(self.uri(table), storage_options=self.storage_options or None))

    def test(self) -> dict[str, Any]:
        fs, p = _fs(self.root if "://" in self.root else str(Path(self.root).resolve()), self.storage_options)
        if "://" not in self.root:
            Path(p).mkdir(parents=True, exist_ok=True)
        return {"ok": bool(fs.exists(p)), "root": self.root, "tables": len(self.list_objects())}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        base = self.uri(prefix or "")
        fs, p = _fs(base, self.storage_options)
        if not fs.exists(p):
            return []
        out = []
        for d in sorted(fs.find(p, maxdepth=5, withdirs=True)):
            if d.rstrip("/").endswith("/_delta_log"):
                tdir = d.rstrip("/")[: -len("/_delta_log")]
                rel = tdir[len(p.rstrip("/")) + 1:] if tdir.startswith(p.rstrip("/")) else tdir
                rel = (prefix.rstrip("/") + "/" + rel) if prefix and rel else (rel or prefix or "")
                try:
                    dt = self._dt(rel)
                    out.append({"table": rel, "version": dt.version(), "partition_columns": dt.metadata().partition_columns})
                except Exception as e:  # noqa: BLE001
                    out.append({"table": rel, "error": str(e)[:200]})
            if len(out) >= limit:
                break
        return out

    def describe(self, obj: str) -> dict[str, Any]:
        dt = self._dt(obj)
        md = dt.metadata()
        ds = dt.to_pyarrow_dataset()
        hist = list(dt.history(1))
        return {"table": obj, "uri": self.uri(obj), "format": "delta", "version": dt.version(), "rows": ds.count_rows(),
                "files": len(dt.file_uris()), "partition_columns": md.partition_columns, "name": md.name,
                "description": md.description, "columns": {f.name: str(f.type) for f in ds.schema},
                "last_operation": {k: hist[0].get(k) for k in ("version", "timestamp", "operation")} if hist else None}

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, version: int | None = None, timestamp: str | None = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self.sql(obj_or_query, limit, tables=opts.get("tables"))
        if not obj_or_query:
            raise ConnectorError("give a table path (e.g. silver/sales) or a SELECT", code="NO_OBJECT")
        ds = self._dt(obj_or_query, version, timestamp).to_pyarrow_dataset()
        tbl = ds.to_table(columns=columns, filter=_arrow_filter(filters))
        return _arrow_to_pandas(tbl.slice(0, limit) if limit else tbl)

    def sql(self, query: str, limit: int | None = None, tables: list[str] | None = None) -> pd.DataFrame:
        """Read-only SQL over Delta tables with DuckDB. Each table is exposed as a view named after its path with
        '/' → '_' (e.g. silver/sales → silver_sales), so `SELECT ... FROM silver_sales` works."""
        import duckdb

        q = ensure_read_only(query, "duckdb", limit)
        con = duckdb.connect()
        try:
            names = tables or [t["table"] for t in self.list_objects() if "table" in t and "error" not in t]
            for t in names:
                con.register(t.replace("/", "_").replace("-", "_"), self._dt(t).to_pyarrow_dataset())
            return con.execute(q).df()
        finally:
            con.close()

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, predicate: str | None = None, description: str | None = None,
              schema_mode: str | None = "merge", metadata: dict[str, str] | None = None, **opts: Any) -> dict[str, Any]:
        """mode: append | overwrite | replace_where (needs predicate) | merge (upsert on keys)."""
        import pyarrow as pa
        from deltalake import CommitProperties, write_deltalake

        data = pa.Table.from_pandas(df, preserve_index=False)
        uri = self.uri(target)
        commit = CommitProperties(custom_metadata={k: str(v) for k, v in (metadata or {}).items()}) if metadata else None
        if mode == "merge":
            if not keys:
                raise ConnectorError("merge needs keys", code="MERGE_NO_KEYS")
            if not self.exists(target):
                write_deltalake(uri, data, mode="append", partition_by=partition_by, description=description,
                                storage_options=self.storage_options or None, commit_properties=commit)
                return {"target": target, "mode": "merge(create)", "rows_inserted": len(df), "rows_updated": 0,
                        "version": self._dt(target).version()}
            dt = self._dt(target)
            pred = " AND ".join(f"t.`{k}` = s.`{k}`" for k in keys)
            m = (dt.merge(data, predicate=pred, source_alias="s", target_alias="t", merge_schema=True, commit_properties=commit)
                 .when_matched_update_all().when_not_matched_insert_all().execute())
            return {"target": target, "mode": "merge", "rows_inserted": m.get("num_target_rows_inserted", 0),
                    "rows_updated": m.get("num_target_rows_updated", 0), "version": self._dt(target).version()}
        dmode = {"append": "append", "overwrite": "overwrite", "replace_where": "overwrite"}.get(mode)
        if dmode is None:
            raise ConnectorError(f"unknown write mode {mode}", code="BAD_MODE")
        if mode == "replace_where" and not predicate:
            raise ConnectorError("replace_where needs a predicate, e.g. \"run_id = 'r1'\"", code="NO_PREDICATE")
        write_deltalake(uri, data, mode=dmode, partition_by=partition_by if not self.exists(target) else None,
                        predicate=predicate if mode == "replace_where" else None, description=description,
                        schema_mode=schema_mode if mode == "append" else ("overwrite" if mode == "overwrite" else None),
                        storage_options=self.storage_options or None, commit_properties=commit)
        return {"target": target, "mode": mode, "rows": len(df), "version": self._dt(target).version()}

    def history(self, obj: str, limit: int = 20) -> list[dict[str, Any]]:
        out = []
        for h in list(self._dt(obj).history(limit)):
            out.append({k: h.get(k) for k in ("version", "timestamp", "operation", "operationParameters",
                                              "operationMetrics", "userMetadata") if k in h})
            for k in list(h):
                if k not in out[-1] and not isinstance(h[k], (dict, list)) and k not in ("clientVersion", "engineInfo"):
                    out[-1][k] = h[k]
        return out
