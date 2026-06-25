"""
Dataset Auto-Profiler.
Generates statistical profile of any Delta/Parquet table for LLM consumption.
"""
import os
import json
import logging
from dataclasses import dataclass, asdict
from typing import Any
import pandas as pd

log = logging.getLogger(__name__)

MINIO_ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://minio:9000")
MINIO_ACCESS_KEY = os.getenv("MINIO_ACCESS_KEY", "lakehouse_admin")
MINIO_SECRET_KEY = os.getenv("MINIO_SECRET_KEY", "LakehouseSecret123!")

STORAGE_OPTIONS = {
    "endpoint_url": MINIO_ENDPOINT,
    "aws_access_key_id": MINIO_ACCESS_KEY,
    "aws_secret_access_key": MINIO_SECRET_KEY,
    "region_name": "us-east-1",
    "allow_http": "true",
}


@dataclass
class ColumnProfile:
    name: str
    dtype: str
    null_count: int
    null_pct: float
    distinct_count: int
    distinct_pct: float
    min_val: Any
    max_val: Any
    mean_val: Any
    std_val: Any
    p25: Any
    p50: Any
    p75: Any
    sample_values: list
    is_unique: bool


@dataclass
class TableProfile:
    table_path: str
    table_name: str
    row_count: int
    column_count: int
    size_bytes: int
    delta_version: int
    columns: list
    sample_rows: list
    schema_fingerprint: str
    profiled_at: str


def _safe_stat(series: "pd.Series", stat: str):
    """Return min/max as string, returning None for non-scalar (array/list) columns."""
    if len(series) == 0:
        return None
    try:
        val = getattr(series, stat)()
        return str(val)
    except (TypeError, ValueError):
        return None


def profile_table(table_path: str, sample_size: int = 10000) -> TableProfile:
    """Profile a Delta or Parquet table and return structured stats."""
    import hashlib
    from datetime import datetime
    from deltalake import DeltaTable

    log.info(f"Profiling table: {table_path}")

    try:
        dt = DeltaTable(table_path, storage_options=STORAGE_OPTIONS)
        df = dt.to_pandas()
        version = dt.version()
        schema_str = str(dt.schema().to_arrow())
    except Exception:
        df = pd.read_parquet(table_path, storage_options=STORAGE_OPTIONS)
        version = -1
        schema_str = str(df.dtypes.to_dict())

    if len(df) > sample_size:
        sample_df = df.sample(n=sample_size, random_state=42)
    else:
        sample_df = df

    total_rows = len(df)
    column_profiles = []

    for col in df.columns:
        series = sample_df[col]
        null_count = int(series.isna().sum())
        null_pct = round(null_count / max(len(series), 1) * 100, 2)
        try:
            distinct_count = int(series.nunique())
        except (TypeError, Exception):
            # unhashable types (arrays/lists) — count via string repr
            distinct_count = int(series.dropna().astype(str).nunique())
        distinct_pct = round(distinct_count / max(len(series), 1) * 100, 2)

        is_numeric = pd.api.types.is_numeric_dtype(series)
        clean = series.dropna()

        cp = ColumnProfile(
            name=col,
            dtype=str(series.dtype),
            null_count=null_count,
            null_pct=null_pct,
            distinct_count=distinct_count,
            distinct_pct=distinct_pct,
            min_val=_safe_stat(clean, "min"),
            max_val=_safe_stat(clean, "max"),
            mean_val=round(float(clean.mean()), 4) if is_numeric and len(clean) > 0 else None,
            std_val=round(float(clean.std()), 4) if is_numeric and len(clean) > 0 else None,
            p25=round(float(clean.quantile(0.25)), 4) if is_numeric and len(clean) > 0 else None,
            p50=round(float(clean.quantile(0.50)), 4) if is_numeric and len(clean) > 0 else None,
            p75=round(float(clean.quantile(0.75)), 4) if is_numeric and len(clean) > 0 else None,
            sample_values=[str(v) for v in clean.head(5).tolist()],
            is_unique=distinct_count == len(series),
        )
        column_profiles.append(cp)

    schema_fingerprint = hashlib.md5(schema_str.encode()).hexdigest()[:12]
    sample_rows = sample_df.head(5).fillna("").astype(str).to_dict(orient="records")

    try:
        size_bytes = int(dt.get_add_actions()["size_bytes"].sum())
    except Exception:
        size_bytes = 0

    table_name = table_path.rstrip("/").split("/")[-1]

    return TableProfile(
        table_path=table_path,
        table_name=table_name,
        row_count=total_rows,
        column_count=len(df.columns),
        size_bytes=size_bytes,
        delta_version=version,
        columns=column_profiles,
        sample_rows=sample_rows,
        schema_fingerprint=schema_fingerprint,
        profiled_at=datetime.utcnow().isoformat(),
    )


def profile_to_llm_context(profile: TableProfile) -> str:
    """Convert a profile to a concise text summary for LLM prompt injection."""
    lines = [
        f"Table: {profile.table_name}",
        f"Rows: {profile.row_count:,}  |  Columns: {profile.column_count}  |  Delta version: {profile.delta_version}",
        f"Size: {profile.size_bytes / 1024 / 1024:.1f} MB  |  Schema fingerprint: {profile.schema_fingerprint}",
        "",
        "Column Statistics:",
    ]
    for c in profile.columns:
        line = (
            f"  {c.name} ({c.dtype}): "
            f"null={c.null_pct}%, distinct={c.distinct_count}, "
            f"min={c.min_val}, max={c.max_val}"
        )
        if c.mean_val is not None:
            line += f", mean={c.mean_val}, std={c.std_val}"
        lines.append(line)

    lines.append("")
    lines.append("Sample rows (5):")
    for row in profile.sample_rows[:3]:
        lines.append(f"  {json.dumps(row)}")

    return "\n".join(lines)
