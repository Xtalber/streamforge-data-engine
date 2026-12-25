"""FastAPI control plane & Prometheus metrics for StreamForge."""
from pathlib import Path
from fastapi import FastAPI
from fastapi.responses import PlainTextResponse
import pandas as pd
from src.engine import DAGOrchestrator, TaskNode
from src.parquet_io import read_parquet, write_parquet

app = FastAPI(title="StreamForge Data Engine", version="1.1.0")
TELEMETRY = {
    "runs_total": 0,
    "tasks_completed_total": 0,
    "dlq_total": 0,
    "last_duration_ms": 0.0,
}


@app.get("/health")
def health():
    return {"status": "ok"}


@app.get("/metrics", response_class=PlainTextResponse)
def prometheus_metrics():
    lines = [
        "# HELP streamforge_pipeline_runs_total Total DAG pipeline runs",
        "# TYPE streamforge_pipeline_runs_total counter",
        f"streamforge_pipeline_runs_total {TELEMETRY['runs_total']}",
        "# HELP streamforge_tasks_completed_total Total completed DAG tasks",
        "# TYPE streamforge_tasks_completed_total counter",
        f"streamforge_tasks_completed_total {TELEMETRY['tasks_completed_total']}",
        "# HELP streamforge_dlq_total Total failed tasks routed to DLQ",
        "# TYPE streamforge_dlq_total counter",
        f"streamforge_dlq_total {TELEMETRY['dlq_total']}",
        "# HELP streamforge_last_duration_ms Last pipeline execution duration in ms",
        "# TYPE streamforge_last_duration_ms gauge",
        f"streamforge_last_duration_ms {TELEMETRY['last_duration_ms']}",
    ]
    return "\n".join(lines) + "\n"


@app.post("/api/v1/pipelines/demo")
def run_demo_pipeline():
    dag = DAGOrchestrator(max_workers=4)
    out_path = Path("data/demo_output.parquet")
    dag.add_task(TaskNode("extract", lambda _: pd.DataFrame({"id": [1, 2, 3, 4], "value": [10, 20, 30, 40]})))
    dag.add_task(
        TaskNode(
            "transform",
            lambda ctx: ctx["extract"].assign(doubled=ctx["extract"]["value"] * 2),
            deps=["extract"],
        )
    )
    dag.add_task(TaskNode("load_parquet", lambda ctx: str(write_parquet(ctx["transform"], out_path)), deps=["transform"]))
    dag.add_task(TaskNode("verify_parquet", lambda ctx: len(read_parquet(Path(ctx["load_parquet"]), ["id", "doubled"])), deps=["load_parquet"]))
    res = dag.execute()
    TELEMETRY["runs_total"] += 1
    TELEMETRY["tasks_completed_total"] += res["completed_tasks"]
    TELEMETRY["dlq_total"] += res["dlq_count"]
    TELEMETRY["last_duration_ms"] = res["duration_ms"]
    return {
        "completed_tasks": res["completed_tasks"],
        "dlq_count": res["dlq_count"],
        "duration_ms": res["duration_ms"],
        "verified_rows": res["results"].get("verify_parquet", 0),
    }
