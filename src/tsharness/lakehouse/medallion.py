"""Medallion lakehouse for demand planning: bronze → silver → gold on Delta Lake, Parquet or Databricks.

BRONZE  raw data exactly as received + ingestion metadata (_ingested_at, _source, _batch_id). Append-only and
        idempotent (a batch is identified by its content hash, so re-ingesting the same extract is a no-op).
SILVER  conformed canonical series (unique_id, ds, y + id columns + covariates). Latest-wins de-duplication across
        batches (restatements update history), *structural* fixes only (duplicates, misaligned periods, unit-of-measure,
        currency, SKU supersession), rows that cannot be trusted go to a quarantine table with a reason, and the
        result is MERGEd on (unique_id, ds) so every change is versioned (Delta time travel).
GOLD    business-ready outputs per planning run (forecast at every hierarchy level, inventory policy, exceptions,
        accuracy, DQ scorecard). Each run is a snapshot keyed by run_id and re-publishing replaces only that run,
        so past forecasts stay available for forecast-value-added and bias tracking.

Modelling choices (stockout imputation, outlier capping, gap filling, trimming a partial period) are applied when a
dataset is prepared for forecasting — not in silver — so silver remains "what happened", corrected only for errors.
"""

from __future__ import annotations

import hashlib
import json
import time
from datetime import UTC, datetime
from typing import Any

import numpy as np
import pandas as pd

from tsharness.connectors.base import Connector
from tsharness.core.artifacts.store import frame_hash
from tsharness.data.schema import DatasetSpec, to_canonical
from tsharness.kernel.errors import ConnectorError

LAYERS = ("bronze", "silver", "gold")
LAYER_DESCRIPTIONS = {
    "bronze": "Raw data as received plus ingestion metadata (_ingested_at, _source, _batch_id). Append-only and "
              "idempotent, so any downstream table can be rebuilt by replaying bronze.",
    "silver": "Cleaned, conformed canonical series (unique_id, ds, y + hierarchy + covariates): latest-wins across "
              "batches (restatements), structural data fixes, untrusted rows quarantined, MERGEd on (unique_id, ds).",
    "gold": "Business-ready planning outputs per run: forecasts at every hierarchy level, inventory policy, "
            "exceptions, accuracy and DQ KPIs. One snapshot per run_id; past runs are kept for bias tracking.",
}
STRUCTURAL_FIXES = ("dedupe", "align_periods", "resample", "drop_future", "convert_uom", "convert_currency", "stitch_supersession")
META_COLS = ("_ingested_at", "_source", "_batch_id", "_row")
AUDIT_TABLE = "audit_runs"


def utcnow() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


def _stable(df: pd.DataFrame) -> pd.DataFrame:
    """Bronze keeps source fidelity: every source column is stored as text exactly as received, so extracts from
    different systems (a Parquet export typing a column as timestamp, a CSV carrying 'not-a-date' in it) always land
    and nothing is lost. Typing happens in silver, where values that do not parse are quarantined."""
    out = pd.DataFrame(index=df.index)
    for c in df.columns:
        col = df[c]
        if pd.api.types.is_datetime64_any_dtype(col):
            txt = col.dt.strftime("%Y-%m-%dT%H:%M:%S")
        elif pd.api.types.is_float_dtype(col):
            txt = col.map(lambda v: repr(float(v)) if pd.notna(v) else None)
        else:
            txt = col.map(lambda v: str(v) if v is not None and not (isinstance(v, float) and pd.isna(v)) and v is not pd.NaT else None)
        out[str(c)] = txt.astype(object).where(col.notna(), None)
    return out


def _retype(df: pd.DataFrame, spec: DatasetSpec) -> pd.DataFrame:
    """Silver typing: columns that are ≥95% numeric become numbers; ids / uom / currency stay text."""
    text_roles = {spec.role("uom"), spec.role("currency")} - {None}
    keep_text = {"unique_id", "ds", *spec.id_cols, *text_roles}
    out = df.copy()
    for c in out.columns:
        if c in keep_text or not (out[c].dtype == object or pd.api.types.is_string_dtype(out[c])):
            continue
        nonnull = out[c].notna()
        num = pd.to_numeric(out[c], errors="coerce")
        if nonnull.sum() and (num.notna() & nonnull).sum() / nonnull.sum() >= 0.95:
            out[c] = num
    return out


class Lakehouse:
    def __init__(self, conn: Connector, layout: dict[str, str] | None = None, audit_prefix: str = "_audit"):
        self.conn = conn
        db = conn.kind == "databricks"
        self.layout = {**({"bronze": "bronze", "silver": "silver", "gold": "gold"} if not db else
                          {"bronze": "tsh_bronze", "silver": "tsh_silver", "gold": "tsh_gold"}), **(layout or {})}
        self.audit_prefix = audit_prefix if not db else self.layout["bronze"]
        self.sep = "." if db else "/"

    # ---------------------------------------------------------------------------------------------- naming / IO
    def table(self, layer: str, name: str) -> str:
        if layer not in LAYERS and layer != "audit":
            raise ConnectorError(f"unknown layer {layer} (bronze|silver|gold)", code="BAD_LAYER")
        prefix = self.audit_prefix if layer == "audit" else self.layout[layer]
        return f"{prefix}{self.sep}{name}"

    def exists(self, table: str) -> bool:
        if hasattr(self.conn, "exists"):
            return bool(self.conn.exists(table))
        try:
            self.conn.describe(table)
            return True
        except Exception:  # noqa: BLE001
            return False

    def read(self, layer: str, name: str, **kw: Any) -> pd.DataFrame:
        return self.conn.read(self.table(layer, name), **kw)

    def _write(self, df: pd.DataFrame, table: str, mode: str, **kw: Any) -> dict[str, Any]:
        caps = self.conn.capabilities
        if mode == "merge" and "merge" not in caps:
            keys = kw.pop("keys")
            if self.exists(table):
                old = self.conn.read(table)
                idx = old.set_index(keys).index
                new_idx = df.set_index(keys).index
                df = pd.concat([old[~idx.isin(new_idx)], df], ignore_index=True)
            return self.conn.write(df, table, mode="overwrite", **{k: v for k, v in kw.items() if k != "predicate"})
        if mode == "replace_where" and self.conn.kind not in ("delta", "databricks"):
            return self.conn.write(df, table, mode="overwrite", partition_by=["run_id"])
        return self.conn.write(df, table, mode=mode, **kw)

    def _audit(self, layer: str, table: str, operation: str, **fields: Any) -> None:
        row = {"ts": utcnow(), "layer": layer, "table": table, "operation": operation,
               "run_id": str(fields.pop("run_id", "") or ""), "batch_ids": json.dumps(fields.pop("batch_ids", [])),
               "rows_in": int(fields.pop("rows_in", 0) or 0), "rows_written": int(fields.pop("rows_written", 0) or 0),
               "details": json.dumps(fields, default=str)}
        self.conn.write(pd.DataFrame([row]), self.table("audit", AUDIT_TABLE), mode="append")

    def audit_log(self, layer: str | None = None, table: str | None = None, limit: int = 50) -> pd.DataFrame:
        t = self.table("audit", AUDIT_TABLE)
        if not self.exists(t):
            return pd.DataFrame(columns=["ts", "layer", "table", "operation", "run_id", "batch_ids", "rows_in", "rows_written", "details"])
        a = self.conn.read(t)
        if layer:
            a = a[a["layer"] == layer]
        if table:
            a = a[a["table"] == table]
        return a.sort_values("ts", ascending=False).head(limit).reset_index(drop=True)

    # ---------------------------------------------------------------------------------------------- bronze
    def ingest_bronze(self, raw: pd.DataFrame, name: str, source: dict[str, Any] | str, batch_id: str | None = None) -> dict[str, Any]:
        src = source if isinstance(source, str) else json.dumps(source, sort_keys=True, default=str)
        bid = batch_id or "b_" + frame_hash(raw)[:16]
        table = self.table("bronze", name)
        if self.exists(table):
            seen = self.conn.read(table, columns=["_batch_id"], filters=[("_batch_id", "=", bid)])
            if len(seen):
                return {"table": table, "batch_id": bid, "status": "already_ingested", "rows": 0}
        df = _stable(raw)
        df["_ingested_at"] = utcnow()
        df["_source"] = src
        df["_batch_id"] = bid
        df["_row"] = np.arange(len(df), dtype="int64")
        res = self.conn.write(df, table, mode="append")
        self._audit("bronze", table, "ingest", batch_ids=[bid], rows_in=len(raw), rows_written=len(df), source=src,
                    columns=list(map(str, raw.columns)))
        return {"table": table, "batch_id": bid, "status": "ingested", "rows": len(df), "columns": len(raw.columns),
                "version": res.get("version")}

    # ---------------------------------------------------------------------------------------------- silver
    def processed_batches(self, silver_table: str) -> set[str]:
        a = self.audit_log("silver", silver_table, limit=100000)
        out: set[str] = set()
        for b in a.get("batch_ids", []):
            out.update(json.loads(b or "[]"))
        return out

    def build_silver(self, bronze_name: str, silver_name: str, spec: DatasetSpec, *, checks: Any, check_ctx: Any,
                     apply_fix: Any, plan_autofix: Any, master: pd.DataFrame | None = None, full_refresh: bool = False,
                     fixes: tuple[str, ...] = STRUCTURAL_FIXES) -> dict[str, Any]:
        btable, stable, qtable = (self.table("bronze", bronze_name), self.table("silver", silver_name),
                                  self.table("silver", f"{silver_name}_quarantine"))
        t0 = time.time()
        bronze = self.conn.read(btable)
        all_batches = sorted(bronze["_batch_id"].unique())
        done = set() if full_refresh else self.processed_batches(stable)
        new_batches = [b for b in all_batches if b not in done]
        if not new_batches:
            return {"table": stable, "status": "up_to_date", "batches": [], "rows": 0}
        # latest-wins: the newest batch's value for a (series, period) is the truth (restated history)
        src = bronze[bronze["_batch_id"].isin(new_batches if not full_refresh else all_batches)].copy()
        src = src.sort_values(["_ingested_at", "_row"])
        raw_cols = [c for c in src.columns if c not in META_COLS]
        reasons = pd.Series("", index=src.index, dtype=object)
        tcol, ycol = spec.time_col, spec.target_col
        ts = pd.to_datetime(src[tcol], errors="coerce") if tcol in src.columns else pd.Series(pd.NaT, index=src.index)
        reasons[ts.isna()] += "unparseable_date;"
        if ycol in src.columns:
            yv = pd.to_numeric(src[ycol], errors="coerce")
            reasons[yv.isna() & src[ycol].notna()] += "non_numeric_target;"
        for c in spec.id_cols:
            if c in src.columns:
                reasons[src[c].isna() | (src[c].astype(str).str.strip() == "")] += f"missing_{c};"
            else:
                reasons[:] += f"missing_column_{c};"
        bad = reasons != ""
        quarantined = src[bad].assign(_reason=reasons[bad].str.rstrip(";"), _quarantined_at=utcnow())
        good = src[~bad]
        n_dupes = 0
        if len(good):
            keys = [c for c in spec.id_cols if c in good.columns] + [tcol]
            before = len(good)
            good = good.assign(**{tcol: pd.to_datetime(good[tcol])}).drop_duplicates(keys, keep="last")
            n_dupes = before - len(good)
        canon, spec2 = to_canonical(good[raw_cols].copy(), spec) if len(good) else (pd.DataFrame(), spec)
        canon = _retype(canon, spec2) if len(canon) else canon
        # structural fixes over the full silver picture (existing silver + incoming rows)
        existing = self.conn.read(stable) if (self.exists(stable) and not full_refresh) else None
        if existing is not None and len(existing):
            keep = existing[~existing.set_index(["unique_id", "ds"]).index.isin(canon.set_index(["unique_id", "ds"]).index)]
            full = pd.concat([keep[[c for c in keep.columns if c in canon.columns or c in existing.columns]], canon], ignore_index=True)
        else:
            full = canon
        issues = checks.run(full, check_ctx(spec2, master)) if len(full) else []
        plan = [s for s in plan_autofix([i.model_dump() for i in issues], include_manual=False) if s["action"] in fixes]
        applied = []
        fixed = full
        for step in plan:
            fixed, log = apply_fix(step["action"], fixed, spec2, step["params"], master)
            applied.append({"action": step["action"], "issue": step["issue"], "log": log})
        restated = 0
        if existing is not None and len(existing):
            m = existing[["unique_id", "ds", "y"]].merge(fixed[["unique_id", "ds", "y"]], on=["unique_id", "ds"], suffixes=("_old", "_new"))
            restated = int((~np.isclose(m["y_old"].astype(float), m["y_new"].astype(float), equal_nan=True)).sum())
        fixed = fixed.copy()
        fixed["_silver_batch"] = new_batches[-1]
        fixed["_updated_at"] = utcnow()
        if applied or existing is None or full_refresh:
            # fixes can re-key rows (supersession, period alignment): rewrite the whole picture (Delta keeps the old version)
            write_mode = "overwrite"
            res = self.conn.write(fixed, stable, mode="overwrite") if self.exists(stable) else self.conn.write(fixed, stable, mode="append")
        else:
            write_mode = "merge"
            incoming = fixed.merge(canon[["unique_id", "ds"]], on=["unique_id", "ds"])
            res = self._write(incoming, stable, "merge", keys=["unique_id", "ds"])
        if len(quarantined):
            self.conn.write(_stable(quarantined), qtable, mode="append")
        rest = {"table": stable, "status": "built", "write_mode": write_mode, "batches": new_batches, "rows_in": int(len(src)),
                "rows_written": int(len(fixed)), "rows_quarantined": int(len(quarantined)),
                "quarantine_reasons": quarantined["_reason"].value_counts().to_dict() if len(quarantined) else {},
                "duplicates_resolved_latest_wins": int(n_dupes), "rows_restated": restated,
                "structural_fixes": applied, "remaining_issues": [{"code": i.code, "severity": i.severity, "message": i.message}
                                                                  for i in issues if i.fix is None or (i.fix or {}).get("action") not in fixes],
                "spec": spec2.model_dump(), "seconds": round(time.time() - t0, 2), "version": res.get("version")}
        self._audit("silver", stable, "build", batch_ids=new_batches, rows_in=len(src), rows_written=len(fixed),
                    quarantined=len(quarantined), restated=restated, spec=spec2.model_dump(), fixes=[a["action"] for a in applied])
        return rest

    def silver_spec(self, silver_name: str) -> DatasetSpec | None:
        a = self.audit_log("silver", self.table("silver", silver_name), limit=1)
        if a.empty:
            return None
        d = json.loads(a.iloc[0]["details"] or "{}").get("spec")
        return DatasetSpec(**d) if d else None

    # ---------------------------------------------------------------------------------------------- gold
    def publish_gold(self, df: pd.DataFrame, name: str, run_id: str, *, description: str = "", lineage: list[str] | None = None) -> dict[str, Any]:
        table = self.table("gold", name)
        out = df.copy()
        out.insert(0, "run_id", run_id)
        out.insert(1, "published_at", utcnow())
        if lineage:
            out["source_handles"] = ",".join(lineage)
        for c in out.columns:
            if out[c].dtype == object:
                out[c] = out[c].map(lambda v: json.dumps(v, default=str) if isinstance(v, (list, dict)) else v)
        if self.exists(table):
            res = self._write(out, table, "replace_where", predicate=f"run_id = '{run_id}'")
        else:
            res = self.conn.write(out, table, mode="append", **({"partition_by": ["run_id"]} if self.conn.kind == "files" else {}))
        self._audit("gold", table, "publish", run_id=run_id, rows_in=len(df), rows_written=len(out), description=description,
                    lineage=lineage or [])
        return {"table": table, "run_id": run_id, "rows": len(out), "version": res.get("version")}

    # ---------------------------------------------------------------------------------------------- inspection
    def overview(self) -> dict[str, Any]:
        layers: dict[str, Any] = {}
        objs: list[dict[str, Any]] = []
        try:
            if self.conn.kind == "databricks":
                for layer in LAYERS:
                    cat = getattr(self.conn, "catalog", None) or ""
                    objs += [{"table": o["table"].split(".", 1)[1] if cat else o["table"]}
                             for o in self.conn.list_objects(f"{cat}.{self.layout[layer]}" if cat else self.layout[layer])]
            else:
                objs = self.conn.list_objects()
        except Exception as e:  # noqa: BLE001
            return {"error": str(e)[:300], "layers": {}}
        for layer in LAYERS:
            pref = self.layout[layer] + self.sep
            tables = []
            for o in objs:
                t = o.get("table") or o.get("path", "")
                if not t.startswith(pref):
                    continue
                entry = {"table": t, "name": t[len(pref):]}
                try:
                    d = self.conn.describe(t)
                    entry.update({k: d.get(k) for k in ("rows", "version", "partition_columns", "files") if k in d})
                    entry["columns"] = len(d.get("columns", {}))
                except Exception as e:  # noqa: BLE001
                    entry["error"] = str(e)[:200]
                last = self.audit_log(table=t, limit=1)
                if len(last):
                    entry["last_operation"] = {"op": last.iloc[0]["operation"], "ts": str(last.iloc[0]["ts"]),
                                               "run_id": last.iloc[0]["run_id"] or None}
                tables.append(entry)
            layers[layer] = {"description": LAYER_DESCRIPTIONS[layer], "tables": tables}
        return {"backend": self.conn.kind, "connection": self.conn.name, "layout": self.layout, "layers": layers}

    def diff(self, layer: str, name: str, from_version: int, to_version: int | None = None,
             keys: tuple[str, ...] = ("unique_id", "ds"), value: str = "y") -> dict[str, Any]:
        """What changed between two versions of a (time-travel capable) table: added, removed, changed rows."""
        if "time_travel" not in self.conn.capabilities:
            raise ConnectorError(f"{self.conn.kind} has no time travel", code="NO_TIME_TRAVEL")
        t = self.table(layer, name)
        a = self.conn.read(t, version=from_version)
        b = self.conn.read(t, version=to_version) if to_version is not None else self.conn.read(t)
        k = [c for c in keys if c in a.columns and c in b.columns]
        m = a[[*k, value]].merge(b[[*k, value]], on=k, how="outer", suffixes=("_from", "_to"), indicator=True)
        changed = m[(m["_merge"] == "both") & ~np.isclose(m[f"{value}_from"].astype(float), m[f"{value}_to"].astype(float), equal_nan=True)]
        return {"table": t, "from_version": from_version, "to_version": to_version, "rows_from": len(a), "rows_to": len(b),
                "added": int((m["_merge"] == "right_only").sum()), "removed": int((m["_merge"] == "left_only").sum()),
                "changed": int(len(changed)),
                "examples": changed.head(10).assign(delta=lambda x: x[f"{value}_to"] - x[f"{value}_from"])
                .drop(columns="_merge").astype({c: str for c in k if c == "ds"}).to_dict("records")}


def new_run_id(prefix: str = "run") -> str:
    return f"{prefix}_{datetime.now().strftime('%Y%m%d_%H%M%S')}_{hashlib.sha1(str(time.time()).encode()).hexdigest()[:4]}"
