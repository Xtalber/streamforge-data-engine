"""FastAPI control plane for StreamForge."""
from fastapi import FastAPI
from src.engine import DAGOrchestrator, TaskNode

app = FastAPI(title="StreamForge Data Engine", version="1.0.0")


@app.get("/health")
def health():
    return {"status": "ok"}


@app.post("/api/v1/pipelines/demo")
def run_demo_pipeline():
    dag = DAGOrchestrator(max_workers=4)
    dag.add_task(TaskNode("extract", lambda _: [10, 20, 30, 40]))
    dag.add_task(TaskNode("transform", lambda ctx: [x * 2 for x in ctx["extract"]], deps=["extract"]))
    dag.add_task(TaskNode("validate", lambda ctx: len(ctx["extract"]) == 4, deps=["extract"]))
    dag.add_task(TaskNode("load", lambda ctx: sum(ctx["transform"]), deps=["transform", "validate"]))
    return dag.execute()
