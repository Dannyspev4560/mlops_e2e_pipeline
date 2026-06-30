"""Parse SWE-bench evaluation output into a compact metrics dict."""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from .config import RunConfig


def collect_metrics(run_config: RunConfig, run_dir: Path) -> dict[str, Any]:
    """Read SWE-bench's summary file and compute headline metrics.

    SWE-bench writes ``<model_slug>.<run_id>.json`` in the eval CWD with counts
    like ``resolved_instances`` / ``submitted_instances``. We turn those into a
    small, MLflow-friendly metrics dict and also link the source file.
    """
    eval_dir = run_dir / "run-eval"
    summary_path = eval_dir / f"{run_config.model_slug}.{run_config.run_id}.json"

    if not summary_path.exists():
        # Fall back to any summary-shaped file the harness produced.
        candidates = sorted(eval_dir.glob(f"*.{run_config.run_id}.json"))
        summary_path = candidates[0] if candidates else None

    if summary_path is None or not summary_path.exists():
        raise FileNotFoundError(
            f"No SWE-bench summary file found in {eval_dir}"
        )

    summary = json.loads(summary_path.read_text())

    submitted = int(summary.get("submitted_instances", 0))
    resolved = int(summary.get("resolved_instances", 0))
    resolve_rate = (resolved / submitted) if submitted else 0.0

    metrics = {
        "total_instances": int(summary.get("total_instances", 0)),
        "submitted_instances": submitted,
        "completed_instances": int(summary.get("completed_instances", 0)),
        "resolved_instances": resolved,
        "unresolved_instances": int(summary.get("unresolved_instances", 0)),
        "empty_patch_instances": int(summary.get("empty_patch_instances", 0)),
        "error_instances": int(summary.get("error_instances", 0)),
        "resolve_rate": round(resolve_rate, 4),
        "summary_file": str(summary_path.relative_to(run_dir)),
    }
    return metrics


def write_metrics(metrics: dict[str, Any], run_dir: Path) -> Path:
    """Persist ``metrics.json`` at the run root."""
    path = run_dir / "metrics.json"
    path.write_text(json.dumps(metrics, indent=2))
    return path
