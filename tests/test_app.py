"""Unit & integration tests for StreamForge Data Engine."""
from pathlib import Path
import pandas as pd
import pytest
from fastapi.testclient import TestClient
from src.api import app
from src.engine import DAGOrchestrator, TaskNode
from src.parquet_io import ParquetConnectorError, read_parquet, write_parquet

client = TestClient(app)


def test_cycle_detection():
    dag = DAGOrchestrator()
    dag.add_task(TaskNode("a", lambda _: 1, deps=["b"]))
    dag.add_task(TaskNode("b", lambda _: 2, deps=["a"]))
    with pytest.raises(ValueError):
        dag.execute()


def test_parquet_roundtrip_and_errors(tmp_path: Path):
    p = tmp_path / "sample.parquet"
    df = pd.DataFrame({"id": [1, 2], "val": [10, 20]})
    write_parquet(df, p)
    loaded = read_parquet(p, required_columns=["id", "val"])
    assert len(loaded) == 2

    with pytest.raises(ParquetConnectorError):
        write_parquet(pd.DataFrame(), tmp_path / "empty.parquet")
    with pytest.raises(ParquetConnectorError):
        read_parquet(tmp_path / "missing.parquet")
    with pytest.raises(ParquetConnectorError):
        read_parquet(p, required_columns=["nonexistent"])


def test_demo_pipeline_and_prometheus_metrics():
    r = client.post("/api/v1/pipelines/demo")
    assert r.status_code == 200
    assert r.json()["completed_tasks"] == 4
    assert r.json()["verified_rows"] == 4

    m = client.get("/metrics")
    assert m.status_code == 200
    assert "streamforge_pipeline_runs_total" in m.text
    assert "streamforge_last_duration_ms" in m.text
