"""Write ``manifest.json`` -- the single index that makes a run self-describing.

Anyone handed a ``runs/<run-id>/`` folder (or its S3 URI) can read the manifest
to find the config, predictions, trajectories, evaluation reports, metrics, and
where the full artifacts live remotely.
"""
from __future__ import annotations

import json
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from .config import RunConfig


def _rel(path: Path, run_dir: Path) -> str | None:
    return str(path.relative_to(run_dir)) if path.exists() else None


def write_manifest(
    run_config: RunConfig,
    run_dir: Path,
    metrics: dict[str, Any],
    artifact_uri: str | None = None,
) -> Path:
    """Build and persist ``manifest.json`` pointing at every important file."""
    agent_dir = run_dir / "run-agent"
    eval_dir = run_dir / "run-eval"

    # Per-instance trajectory files written by mini-swe-agent.
    trajectories = sorted(
        str(p.relative_to(run_dir)) for p in agent_dir.glob("*/*.traj.json")
    )
    # Per-instance SWE-bench reports.
    reports = sorted(
        str(p.relative_to(run_dir))
        for p in eval_dir.glob("logs/run_evaluation/**/report.json")
    )

    manifest = {
        "run_id": run_config.run_id,
        "created_at": run_config.created_at,
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "config": run_config.to_dict(),
        "files": {
            "config": _rel(run_dir / "config.json", run_dir),
            "predictions": _rel(agent_dir / "preds.json", run_dir),
            "metrics": _rel(run_dir / "metrics.json", run_dir),
            "eval_summary": metrics.get("summary_file"),
            "trajectories": trajectories,
            "reports": reports,
        },
        "metrics": {k: v for k, v in metrics.items() if k != "summary_file"},
        "artifact_uri": artifact_uri,
    }

    path = run_dir / "manifest.json"
    path.write_text(json.dumps(manifest, indent=2))
    return path
