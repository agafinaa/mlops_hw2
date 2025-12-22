from __future__ import annotations
from typing import Any, Dict
import pandas as pd


def _normalize_value(v):
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
    except Exception:
        pass
    if isinstance(v, (int, float)):
        return v
    s = str(v).strip()
    if s == "" or s.lower() in {"nan", "none", "null"}:
        return None
    try:
        f = float(s)
        if f.is_integer():
            return int(f)
        return f
    except ValueError:
        return s


def preprocess_one(payload):
    row = dict(payload)
    row.pop("transaction_id", None)

    for k, v in list(row.items()):
        row[k] = _normalize_value(v)

    return pd.DataFrame([row])
