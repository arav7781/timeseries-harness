"""Azure Data Lake Storage Gen2 connector (kind ``adls``).

Reads and writes files, hive-partitioned Parquet datasets and Delta tables in an ADLS Gen2 (or Blob) account with
no extra packages: listing and file I/O use ``pyarrow.fs.AzureFileSystem`` and Delta tables use delta-rs, both
already part of the core install.

Authentication (``auth``):

* ``account_key``        storage account key
* ``sas_token``          shared access signature (container or account level)
* ``service_principal``  Entra ID app: ``tenant_id`` + ``client_id`` + ``client_secret``
* ``azure_cli``          the identity of ``az login`` on this machine
* ``managed_identity``   the VM / AKS / Databricks managed identity (``client_id`` for a user-assigned one)

Paths are relative to ``container/path``. ``local_root`` points the connector at a local folder laid out like the
account (``<local_root>/<container>/...``): it is meant for tests and offline demos, not production.
"""

from __future__ import annotations

import io
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pandas as pd

from tsharness.connectors.base import Connector, ensure_read_only, looks_like_sql
from tsharness.connectors.files import DeltaConnector, Filters, _arrow_filter, _arrow_to_pandas
from tsharness.data.io import READERS
from tsharness.kernel.errors import ConnectorError

AUTH_METHODS = ("account_key", "sas_token", "service_principal", "azure_cli", "managed_identity")


def parse_abfss(uri: str) -> dict[str, str]:
    """abfss://<container>@<account>.dfs.core.windows.net/<path> -> {account_name, container, path}."""
    rest = uri.split("://", 1)[1]
    head, _, path = rest.partition("/")
    container, _, host = head.partition("@")
    return {"account_name": host.split(".", 1)[0], "container": container, "path": path.strip("/")}


class ADLSConnector(Connector):
    """Azure Data Lake Storage Gen2: files, partitioned Parquet and Delta tables."""

    kind = "adls"
    capabilities = frozenset({"read", "write", "merge", "list", "sql", "time_travel", "history", "partitioned_parquet"})
    description = ("Azure Data Lake Storage Gen2: CSV/Parquet/Excel/JSON files, partitioned Parquet and Delta tables "
                   "(account key, SAS, service principal, az login or managed identity)")

    def __init__(self, name: str, account_name: str = "", container: str = "", path: str = "", auth: str | None = None,
                 account_key: str | None = None, sas_token: str | None = None, tenant_id: str | None = None,
                 client_id: str | None = None, client_secret: str | None = None, root: str | None = None,
                 storage_options: dict[str, Any] | None = None, local_root: str | None = None,
                 filesystem: Any = None, **config: Any):
        so = dict(storage_options or {})
        if root and "://" in root:  # legacy form: kind adls + root abfss://... + storage_options
            parsed = parse_abfss(root)
            account_name = account_name or parsed["account_name"]
            container = container or parsed["container"]
            path = path or parsed["path"]
        account_name = account_name or so.get("account_name") or so.get("azure_storage_account_name") or ""
        account_key = account_key or so.get("account_key") or so.get("azure_storage_account_key")
        sas_token = sas_token or so.get("sas_token") or so.get("azure_storage_sas_token")
        tenant_id = tenant_id or so.get("tenant_id")
        client_id = client_id or so.get("client_id")
        client_secret = client_secret or so.get("client_secret")
        if auth is None:
            auth = ("account_key" if account_key else "sas_token" if sas_token else
                    "service_principal" if client_secret else "managed_identity")
        if auth not in AUTH_METHODS:
            raise ConnectorError(f"unknown ADLS auth '{auth}' (use one of {', '.join(AUTH_METHODS)})", code="BAD_CONFIG")
        super().__init__(name, account_name=account_name, container=container, path=path, auth=auth,
                         tenant_id=tenant_id, client_id=client_id, **({"local_root": local_root} if local_root else {}))
        self.account_name, self.container, self.path, self.auth = account_name, container.strip("/"), path.strip("/"), auth
        self._secrets = {"account_key": account_key, "sas_token": (sas_token or "").lstrip("?") or None,
                         "tenant_id": tenant_id, "client_id": client_id, "client_secret": client_secret}
        self.local_root = str(Path(local_root).resolve()) if local_root else None
        if not self.local_root and not self.account_name:
            raise ConnectorError("ADLS needs a storage account name", code="BAD_CONFIG")
        missing = {"account_key": ["account_key"], "sas_token": ["sas_token"],
                   "service_principal": ["tenant_id", "client_id", "client_secret"]}.get(auth, [])
        if not self.local_root and [m for m in missing if not self._secrets[m]]:
            raise ConnectorError(f"auth '{auth}' needs: {', '.join(m for m in missing if not self._secrets[m])}",
                                 code="BAD_CONFIG")
        self._fs = filesystem
        self._delta: DeltaConnector | None = None

    # --- plumbing ---------------------------------------------------------------------------------------------------
    @property
    def fs(self) -> Any:
        if self._fs is None:
            from pyarrow import fs as pafs

            if self.local_root:
                Path(self.local_root).mkdir(parents=True, exist_ok=True)
                self._fs = pafs.SubTreeFileSystem(self.local_root, pafs.LocalFileSystem())
            else:
                s = self._secrets
                kw: dict[str, Any] = {}
                if self.auth == "account_key":
                    kw["account_key"] = s["account_key"]
                elif self.auth == "sas_token":
                    kw["sas_token"] = s["sas_token"]
                elif self.auth == "service_principal":
                    kw.update(tenant_id=s["tenant_id"], client_id=s["client_id"], client_secret=s["client_secret"])
                elif self.auth == "managed_identity" and s["client_id"]:
                    kw["client_id"] = s["client_id"]
                # azure_cli / managed_identity: DefaultAzureCredential (env -> workload identity -> az CLI -> IMDS)
                self._fs = pafs.AzureFileSystem(self.account_name, **kw)
        return self._fs

    def _root(self) -> str:
        return "/".join(p for p in (self.container, self.path) if p)

    def _p(self, obj: str | None) -> str:
        return "/".join(p for p in (self._root(), (obj or "").strip("/")) if p)

    def _rel(self, full: str) -> str:
        root = self._root()
        return full[len(root) + 1:] if root and full.startswith(root + "/") else full

    def delta_storage_options(self) -> dict[str, str]:
        if self.local_root:
            return {}
        s = self._secrets
        so = {"account_name": self.account_name}
        if self.auth == "account_key":
            so["account_key"] = s["account_key"] or ""
        elif self.auth == "sas_token":
            so["sas_token"] = s["sas_token"] or ""
        elif self.auth == "service_principal":
            so.update(tenant_id=s["tenant_id"] or "", client_id=s["client_id"] or "", client_secret=s["client_secret"] or "")
        elif self.auth == "azure_cli":
            so["use_azure_cli"] = "true"
        elif s["client_id"]:
            so["client_id"] = s["client_id"]
        return so

    def delta_root(self) -> str:
        if self.local_root:
            return str(Path(self.local_root, self._root()))
        if not self.container:
            raise ConnectorError("set a container to use Delta tables", code="BAD_CONFIG")
        base = f"abfss://{self.container}@{self.account_name}.dfs.core.windows.net"
        return base + (f"/{self.path}" if self.path else "")

    @property
    def delta(self) -> DeltaConnector:
        if self._delta is None:
            self._delta = DeltaConnector(self.name, root=self.delta_root(), storage_options=self.delta_storage_options())
        return self._delta

    def _info(self, p: str) -> Any:
        return self.fs.get_file_info(p)

    def _children(self, p: str) -> list[Any]:
        from pyarrow import fs as pafs

        return list(self.fs.get_file_info(pafs.FileSelector(p, recursive=False, allow_not_found=True)))

    def _dir_format(self, p: str) -> str:
        from pyarrow import fs as pafs

        kids = [k for k in self._children(p) if not k.base_name.startswith((".", "_")) or k.base_name == "_delta_log"]
        if any(k.base_name == "_delta_log" for k in kids):
            return "delta"
        files = [k for k in kids if k.type == pafs.FileType.File]
        dirs = [k for k in kids if k.type == pafs.FileType.Directory]
        if (dirs and all("=" in d.base_name for d in dirs) and all(f.base_name.endswith((".parquet", ".pq")) for f in files)) \
                or (files and not dirs and all(f.base_name.endswith((".parquet", ".pq")) for f in files) and len(files) > 1):
            return "parquet_dataset"  # hive partitions, or a folder of part files
        return "folder"

    def _kind_of(self, obj: str) -> str:
        from pyarrow import fs as pafs

        info = self._info(self._p(obj))
        if info.type == pafs.FileType.NotFound:
            raise ConnectorError(f"'{obj}' not found in {self.display_root()}", code="NOT_FOUND")
        if info.type == pafs.FileType.Directory:
            return self._dir_format(info.path)
        return READERS.get(Path(obj).suffix.lower(), "unknown")

    def display_root(self) -> str:
        if self.local_root:
            return f"local:{self.local_root}/{self._root()}"
        return f"abfss://{self.container or '*'}@{self.account_name}.dfs.core.windows.net/{self.path}"

    # --- contract ---------------------------------------------------------------------------------------------------
    def test(self) -> dict[str, Any]:
        from pyarrow import fs as pafs

        root = self._root()
        if root:
            info = self._info(root)
            if info.type == pafs.FileType.NotFound:
                what = "folder" if self.path else "container"
                return {"ok": False, "error": f"{what} '{root}' not found in account '{self.account_name or 'local'}'",
                        "auth": self.auth, "root": self.display_root()}
        items = self.list_objects(limit=50)
        return {"ok": True, "auth": self.auth, "root": self.display_root(), "objects": len(items),
                "formats": sorted({i.get("format", "?") for i in items})}

    def list_objects(self, prefix: str | None = None, limit: int = 200) -> list[dict[str, Any]]:
        from pyarrow import fs as pafs

        out: list[dict[str, Any]] = []
        kids = sorted(self._children(self._p(prefix)), key=lambda i: (i.type != pafs.FileType.Directory, i.base_name))
        for i, k in enumerate(kids[:limit]):
            is_dir = k.type == pafs.FileType.Directory
            if k.base_name.startswith((".", "_")) and k.base_name != "_delta_log":
                continue
            entry: dict[str, Any] = {"path": self._rel(k.path), "name": k.base_name, "type": "directory" if is_dir else "file"}
            if is_dir:
                entry["format"] = self._dir_format(k.path) if i < 60 else "folder"
            else:
                entry["format"] = READERS.get(Path(k.base_name).suffix.lower(), "unknown")
                entry["size"] = k.size
            if k.mtime is not None:
                entry["modified"] = k.mtime.astimezone(UTC).isoformat(timespec="seconds") if isinstance(k.mtime, datetime) else str(k.mtime)
            out.append(entry)
        return out

    def describe(self, obj: str) -> dict[str, Any]:
        kind = self._kind_of(obj)
        p = self._p(obj)
        if kind == "delta":
            return {**self.delta.describe(obj), "object": obj}
        if kind in ("parquet_dataset", "folder"):
            ds = self._dataset(p)
            part = ds.partitioning.schema.names if getattr(ds, "partitioning", None) is not None and ds.partitioning.schema else []
            return {"object": obj, "format": "parquet_dataset", "rows": ds.count_rows(), "files": len(ds.files),
                    "partition_columns": part, "columns": {f.name: str(f.type) for f in ds.schema}}
        if kind == "parquet":
            import pyarrow.parquet as pq

            with self.fs.open_input_file(p) as fh:
                pf = pq.ParquetFile(fh)
                return {"object": obj, "format": "parquet", "rows": pf.metadata.num_rows,
                        "row_groups": pf.metadata.num_row_groups, "columns": {f.name: str(f.type) for f in pf.schema_arrow}}
        head = self._read_file(p, kind, limit=1000)
        return {"object": obj, "format": kind, "columns": {c: str(t) for c, t in head.dtypes.items()}, "sample_rows": len(head)}

    def _dataset(self, p: str) -> Any:
        import pyarrow.dataset as pads

        return pads.dataset(p, format="parquet", partitioning="hive", filesystem=self.fs)

    def _read_file(self, p: str, kind: str, limit: int | None = None, columns: list[str] | None = None,
                   filters: Filters = None) -> pd.DataFrame:
        if kind == "parquet":
            import pyarrow.parquet as pq

            tbl = pq.read_table(p, filesystem=self.fs, columns=columns, filters=_arrow_filter(filters))
            return _arrow_to_pandas(tbl.slice(0, limit) if limit else tbl)
        with self.fs.open_input_stream(p) as fh:
            data = fh.read()
        buf = io.BytesIO(data)
        if kind == "csv":
            df = pd.read_csv(buf, sep="\t" if p.endswith(".tsv") else ",", nrows=limit, usecols=columns)
        elif kind == "excel":
            df = pd.read_excel(buf, nrows=limit, usecols=columns)
        elif kind == "json":
            df = pd.read_json(buf)
        elif kind == "jsonl":
            df = pd.read_json(buf, lines=True, nrows=limit)
        else:
            raise ConnectorError(f"unsupported file type for '{p}' (supported: {sorted(set(READERS.values()))})", code="BAD_FORMAT")
        return df.head(limit) if limit else df

    def read(self, obj_or_query: str | None, limit: int | None = None, *, columns: list[str] | None = None,
             filters: Filters = None, version: int | None = None, timestamp: str | None = None, **opts: Any) -> pd.DataFrame:
        if obj_or_query and looks_like_sql(obj_or_query):
            return self.sql(obj_or_query, limit, tables=opts.get("tables"))
        if not obj_or_query:
            raise ConnectorError("give a file, folder or Delta table path (relative to the container/path)", code="NO_OBJECT")
        kind = self._kind_of(obj_or_query)
        if kind == "delta":
            kw = {k: v for k, v in {"version": version, "timestamp": timestamp}.items() if v is not None}
            return self.delta.read(obj_or_query, limit, columns=columns, filters=filters, **kw)
        if kind in ("parquet_dataset", "folder"):
            tbl = self._dataset(self._p(obj_or_query)).to_table(columns=columns, filter=_arrow_filter(filters))
            return _arrow_to_pandas(tbl.slice(0, limit) if limit else tbl)
        return self._read_file(self._p(obj_or_query), kind, limit, columns, filters)

    def exists(self, table: str) -> bool:
        from pyarrow import fs as pafs

        return self._info(self._p(table) + "/_delta_log").type != pafs.FileType.NotFound

    def tables(self, prefix: str | None = None, depth: int = 3, limit: int = 100) -> list[str]:
        """Delta tables and Parquet datasets under ``prefix``, walking folders up to ``depth`` levels."""
        out: list[str] = []
        for o in self.list_objects(prefix, limit=200):
            if o.get("format") in ("delta", "parquet_dataset"):
                out.append(o["path"])
            elif o.get("format") == "folder" and depth > 1:
                out.extend(self.tables(o["path"], depth - 1, limit))
            if len(out) >= limit:
                break
        return out[:limit]

    def sql(self, query: str, limit: int | None = None, tables: list[str] | None = None) -> pd.DataFrame:
        """Read-only DuckDB SQL. Delta tables and Parquet datasets are views named after their path with '/' -> '_'."""
        import duckdb

        q = ensure_read_only(query, "duckdb", limit)
        names = tables or self.tables()
        con = duckdb.connect()
        try:
            for t in names:
                kind = self._kind_of(t)
                ds = self.delta._dt(t).to_pyarrow_dataset() if kind == "delta" else self._dataset(self._p(t))
                con.register(t.replace("/", "_").replace("-", "_").replace(".", "_"), ds)
            return con.execute(q).df()
        finally:
            con.close()

    def write(self, df: pd.DataFrame, target: str, mode: str = "append", *, keys: list[str] | None = None,
              partition_by: list[str] | None = None, **opts: Any) -> dict[str, Any]:
        """Delta by default (append | overwrite | replace_where | merge); a path with a file suffix writes one file;
        ``format='parquet'`` writes a hive-partitioned Parquet dataset."""
        suffix = Path(target).suffix.lower()
        if suffix in (".parquet", ".pq", ".csv"):
            p = self._p(target)
            parent = p.rsplit("/", 1)[0]
            if parent:
                self.fs.create_dir(parent, recursive=True)
            with self.fs.open_output_stream(p) as fh:
                if suffix == ".csv":
                    fh.write(df.to_csv(index=False).encode())
                else:
                    import pyarrow as pa
                    import pyarrow.parquet as pq

                    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), fh)
            return {"target": target, "rows": len(df), "mode": "overwrite_file", "uri": self.display_root().rstrip("/") + "/" + target}
        if opts.get("format") == "parquet":
            import time

            import pyarrow as pa
            import pyarrow.dataset as pads

            pads.write_dataset(pa.Table.from_pandas(df, preserve_index=False), self._p(target), filesystem=self.fs,
                               format="parquet", partitioning=partition_by or None,
                               partitioning_flavor="hive" if partition_by else None,
                               existing_data_behavior="delete_matching" if mode == "overwrite" else "overwrite_or_ignore",
                               basename_template=f"part-{int(time.time() * 1000)}-{{i}}.parquet")
            return {"target": target, "rows": len(df), "mode": mode, "format": "parquet", "partition_by": partition_by or []}
        kw = {k: v for k, v in opts.items() if k in ("predicate", "description", "schema_mode", "metadata")}
        return self.delta.write(df, target, mode, keys=keys, partition_by=partition_by, **kw)

    def history(self, obj: str, limit: int = 20) -> list[dict[str, Any]]:
        return self.delta.history(obj, limit)
