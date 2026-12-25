"""Topological DAG scheduler with worker-pool execution, retries, and DLQ."""
from collections import defaultdict, deque
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
import time
from typing import Callable, Dict, List


@dataclass
class TaskNode:
    name: str
    fn: Callable[[dict], object]
    deps: List[str] = field(default_factory=list)
    max_retries: int = 2


class DAGOrchestrator:
    def __init__(self, max_workers: int = 4):
        self.nodes: Dict[str, TaskNode] = {}
        self.max_workers = max_workers
        self.dlq: list[dict] = []

    def add_task(self, node: TaskNode):
        self.nodes[node.name] = node

    def _topological_layers(self) -> List[List[str]]:
        indeg = {n: len(node.deps) for n, node in self.nodes.items()}
        children = defaultdict(list)
        for n, node in self.nodes.items():
            for d in node.deps:
                if d not in self.nodes:
                    raise ValueError(f"Missing dependency `{d}` for `{n}`")
                children[d].append(n)

        q = deque([n for n, deg in indeg.items() if deg == 0])
        layers, visited = [], 0
        while q:
            layer = list(q)
            q.clear()
            layers.append(layer)
            for u in layer:
                visited += 1
                for v in children[u]:
                    indeg[v] -= 1
                    if indeg[v] == 0:
                        q.append(v)
        if visited != len(self.nodes):
            raise ValueError("Cycle detected in DAG.")
        return layers

    def execute(self) -> dict:
        t0 = time.perf_counter()
        layers = self._topological_layers()
        results = {}
        for layer in layers:
            with ThreadPoolExecutor(max_workers=self.max_workers) as pool:
                futs = {name: pool.submit(self._run_with_retry, self.nodes[name], results) for name in layer}
                for name, fut in futs.items():
                    ok, val = fut.result()
                    if ok:
                        results[name] = val
        return {
            "completed_tasks": len(results),
            "dlq_count": len(self.dlq),
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            "results": results,
        }

    def _run_with_retry(self, node: TaskNode, context: dict):
        for attempt in range(node.max_retries + 1):
            try:
                return True, node.fn(context)
            except Exception as exc:
                if attempt == node.max_retries:
                    self.dlq.append({"task": node.name, "error": str(exc)})
                    return False, None
                time.sleep(0.01 * (2 ** attempt))
