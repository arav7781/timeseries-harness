"""Helpers shared by the domain tool plugins."""

from __future__ import annotations

from typing import Any

import pandas as pd

from tsharness.data.schema import DatasetSpec


def spec_of(store: Any, handle: str) -> DatasetSpec:
    return DatasetSpec(**(store.find_param(handle, "spec") or {}))


def bottom_forecast(store: Any, handle: str) -> pd.DataFrame:
    """Return (unique_id, ds, yhat, q..) for the bottom level from either a base forecast (Ensemble rows) or a
    reconciled forecast (is_bottom rows, reconciled values)."""
    fc = store.get_frame(handle)
    if "node" in fc.columns and "reconciled" in fc.columns:
        b = fc[fc["is_bottom"]].rename(columns={"node": "unique_id"}).copy()
        b["yhat"] = b["reconciled"]
        keep = ["unique_id", "ds", "yhat", *[c for c in b.columns if c.startswith("q") and c[1:].isdigit()]]
        return b[keep].reset_index(drop=True)
    if "model" in fc.columns:
        fc = fc[fc["model"] == "Ensemble"]
    keep = ["unique_id", "ds", "yhat", *[c for c in fc.columns if c.startswith("q") and c[1:].isdigit()]]
    return fc[keep].reset_index(drop=True)


def master_key(spec: DatasetSpec, df: pd.DataFrame, master: pd.DataFrame) -> str | None:
    for col in reversed(spec.id_cols):
        if col in master.columns and col in df.columns:
            return col
    for col in master.columns:
        if col in df.columns and col not in ("ds", "y", "unique_id"):
            return col
    return None


def latest_positions(df: pd.DataFrame, spec: DatasetSpec) -> pd.DataFrame | None:
    col = spec.role("on_hand")
    if not col or col not in df.columns:
        return None
    last = df.sort_values("ds").groupby("unique_id").tail(1)
    return pd.DataFrame({"unique_id": last["unique_id"], "on_hand": last[col].astype(float), "on_order": 0.0})


def keys_frame(df: pd.DataFrame, spec: DatasetSpec) -> pd.DataFrame:
    cols = [c for c in spec.id_cols if c in df.columns and c != "unique_id"]
    return df[["unique_id", *cols]].drop_duplicates("unique_id")


def records(df: pd.DataFrame, n: int = 20) -> list[dict[str, Any]]:
    out = df.head(n).copy()
    for c in out.columns:
        if pd.api.types.is_datetime64_any_dtype(out[c]):
            out[c] = out[c].dt.strftime("%Y-%m-%d")
    return out.round(4).to_dict("records")
