"""Reconciliation: the incoherent example from the planning brief (Total 11,000 vs North 6,500 + South 4,000)."""

import numpy as np
import pandas as pd
import pytest

from tsharness.reconcile.core import (
    METHODS,
    aggregate,
    build_hierarchy,
    coherence_report,
    reconcile,
    shrink_covariance,
)


@pytest.fixture
def hier():
    keys = pd.DataFrame({
        "unique_id": ["North/A", "North/B", "South/C", "South/D"],
        "region": ["North", "North", "South", "South"],
        "sku": ["A", "B", "C", "D"],
    })
    return build_hierarchy(keys, ["region", "sku"])


def test_structure(hier):
    assert hier.nodes[:3] == ["Total", "North", "South"]
    assert hier.S.shape == (7, 4)
    assert hier.S[0].sum() == 4 and hier.S[1].tolist() == [1, 1, 0, 0]
    assert hier.children("North") == ["North/A", "North/B"]


def test_incoherent_example_is_detected_and_fixed(hier):
    # base forecasts: Total 11,000; North 6,500; South 4,000; SKUs 3,000/3,300/2,100/2,000
    base = np.array([[11000.0], [6500.0], [4000.0], [3000.0], [3300.0], [2100.0], [2000.0]])
    wide = pd.DataFrame(base.T, columns=hier.nodes)
    rep = coherence_report(wide, hier)
    assert not rep["coherent"]
    total_row = next(p for p in rep["parents"] if p["parent"] == "Total")
    assert total_row["gap"] == pytest.approx(500.0)  # 11,000 − (6,500 + 4,000)

    rng = np.random.default_rng(0)
    res = rng.normal(size=(60, hier.n)) * np.array([30, 20, 20, 10, 10, 10, 10])
    hist = np.abs(rng.normal(100, 10, size=(52, 4)))
    for m in METHODS:
        rec, info = reconcile(base, hier, m, residuals=res, history_bottom=hist, middle_level="region")
        out = coherence_report(pd.DataFrame(rec.T, columns=hier.nodes), hier)
        assert out["coherent"], m
        assert out["max_abs_gap"] < 1e-6, m

    bu, _ = reconcile(base, hier, "bottom_up")
    assert bu[0, 0] == pytest.approx(3000 + 3300 + 2100 + 2000)
    ols, _ = reconcile(base, hier, "ols")
    assert 10400 < ols[0, 0] < 11000  # MinT-OLS lands between the incoherent views
    td, _ = reconcile(base, hier, "top_down_fp")
    assert td[0, 0] == pytest.approx(11000)  # top-down keeps the top forecast


def test_shrinkage_lambda_bounds():
    rng = np.random.default_rng(1)
    W, lam = shrink_covariance(rng.normal(size=(20, 7)))
    assert 0 <= lam <= 1 and W.shape == (7, 7)


def test_aggregate_sums_children(hier):
    df = pd.DataFrame({"unique_id": ["North/A", "North/B", "South/C", "South/D"] * 2,
                       "ds": pd.to_datetime(["2024-01-07"] * 4 + ["2024-01-14"] * 4), "y": [1, 2, 3, 4, 5, 6, 7, 8.0]})
    wide = aggregate(df, hier)
    assert wide["Total"].tolist() == [10, 26] and wide["North"].tolist() == [3, 11]
