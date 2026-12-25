"""Unit & integration tests for StreamForge Data Engine."""
import pytest
from fastapi.testclient import TestClient
from src.api import app
from src.engine import DAGOrchestrator, TaskNode

client = TestClient(app)


def test_cycle_detection():
    dag = DAGOrchestrator()
    dag.add_task(TaskNode("a", lambda _: 1, deps=["b"]))
    dag.add_task(TaskNode("b", lambda _: 2, deps=["a"]))
    with pytest.raises(ValueError):
        dag.execute()


def test_demo_pipeline_api():
    r = client.post("/api/v1/pipelines/demo")
    assert r.status_code == 200
    assert r.json()["completed_tasks"] == 4
    assert r.json()["results"]["load"] == 200
