"""Log a run's params, metrics, and artifact references to MLflow.

``mlflow`` is imported lazily so that simply importing the DAG (which Airflow
does at parse time, possibly in an env without mlflow) never fails. The
tracking server is taken from ``MLFLOW_TRACKING_URI``; if unset, MLflow logs to
a local ``./mlruns`` directory.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from .config import RunConfig

EXPERIMENT_NAME = os.environ.get("MLFLOW_EXPERIMENT_NAME", "swe-bench-agent-eval")


def log_mlflow_run(
    run_config: RunConfig,
    metrics: dict[str, Any],
    run_dir: Path,
    artifact_uri: str | None = None,
) -> str:
    """Create one MLflow run; return its MLflow run_id."""
    import mlflow  # lazy: keeps DAG import cheap and env-independent

    tracking_uri = os.environ.get("MLFLOW_TRACKING_URI")
    if tracking_uri:
        mlflow.set_tracking_uri(tracking_uri)
    mlflow.set_experiment(EXPERIMENT_NAME)

    with mlflow.start_run(run_name=run_config.run_id) as active:
        mlflow.log_params(
            {
                "run_id": run_config.run_id,
                "split": run_config.split,
                "subset": run_config.subset,
                "workers": run_config.workers,
                "model": run_config.model,
                "task_slice": run_config.task_slice,
                "cost_limit": run_config.cost_limit,
                "dataset_name": run_config.dataset_name,
            }
        )
        # Only numeric values can be MLflow metrics.
        mlflow.log_metrics(
            {k: float(v) for k, v in metrics.items() if isinstance(v, (int, float))}
        )

        if artifact_uri:
            mlflow.set_tag("artifact_uri", artifact_uri)
        mlflow.set_tag("local_run_dir", str(run_dir))

        # Log the small, human-readable index files directly to MLflow so the
        # run is understandable from the MLflow UI alone. Artifact upload is
        # best-effort: params/metrics are the essential record, and the files
        # also live in runs/<run-id>/ (and optionally S3), so a storage hiccup
        # here should not fail the whole pipeline.
        for name in ("config.json", "metrics.json", "manifest.json"):
            f = run_dir / name
            if f.exists():
                try:
                    mlflow.log_artifact(str(f))
                except Exception as exc:  # noqa: BLE001
                    print(f"WARNING: could not log artifact {name} to MLflow: {exc}")

        return active.info.run_id
