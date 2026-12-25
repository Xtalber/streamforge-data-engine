"""Parquet I/O connector with schema validation for StreamForge pipelines."""

from pathlib import Path
import pandas as pd


class ParquetConnectorError(Exception):
    """Raised when Parquet read/write or schema validation fails."""


def write_parquet(df: pd.DataFrame, path: Path) -> Path:
    if df.empty:
        raise ParquetConnectorError("Cannot write an empty DataFrame to Parquet.")
    path.parent.mkdir(parents=True, exist_ok=True)
    df.to_parquet(path, engine="pyarrow", index=False)
    return path


def read_parquet(path: Path, required_columns: list[str] | None = None) -> pd.DataFrame:
    if not path.exists():
        raise ParquetConnectorError(f"Parquet file not found: {path}")
    df = pd.read_parquet(path, engine="pyarrow")
    if required_columns:
        missing = [c for c in required_columns if c not in df.columns]
        if missing:
            raise ParquetConnectorError(f"Missing required Parquet columns: {missing}")
    return df
