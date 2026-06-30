"""Configurable Airflow DAG: run mini-swe-agent on a SWE-bench slice, evaluate
the patches, write a reproducible ``runs/<run-id>/`` folder, and log to MLflow.

Workflow:  prepare_run -> run_agent -> run_eval -> summarize_and_log

Every experiment value comes from Airflow params; nothing is hard-coded. The
DAG is a thin layer over the helpers in ``src/pipeline/`` so the logic stays
testable and reusable.
"""
from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow.decorators import dag, task
from airflow.models.param import Param
from airflow.operators.python import get_current_context

# PROJECT_ROOT is where pyproject.toml + the uv venv live (used as the CWD for
# `uv run`). RUNS_ROOT is where run folders are written. Both default to the
# repo layout but can be overridden by env -- this lets the same DAG run under
# standalone Airflow (repo-relative) and inside the docker-compose container
# (where the project is mounted at a fixed path).
PROJECT_ROOT = Path(
    os.environ.get("PIPELINE_PROJECT_ROOT", Path(__file__).resolve().parents[1])
)
RUNS_ROOT = Path(os.environ.get("PIPELINE_RUNS_ROOT", PROJECT_ROOT / "runs"))

# Make the ``src/`` helpers importable from the DAG.
sys.path.insert(0, str(PROJECT_ROOT / "src"))

from pipeline.config import RunConfig, build_run_config  # noqa: E402
from pipeline.manifest import write_manifest  # noqa: E402
from pipeline.metrics import collect_metrics, write_metrics  # noqa: E402
from pipeline.mlflow_logging import log_mlflow_run  # noqa: E402
from pipeline.runner import (  # noqa: E402
    prepare_run_dir,
    run_agent_batch,
    run_swebench_eval,
)
from pipeline.storage import maybe_upload_run  # noqa: E402

default_args = {
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}


@dag(
    dag_id="evaluate_agent",
    description="Run mini-swe-agent on SWE-bench and evaluate the patches.",
    start_date=datetime(2024, 1, 1),
    schedule=None,
    catchup=False,
    default_args=default_args,
    tags=["swe-bench", "evaluation", "mlops"],
    params={
        # --- required ---
        "split": Param("test", type="string", title="Dataset split"),
        "subset": Param(
            "verified",
            type="string",
            enum=["verified", "lite", "full"],
            title="SWE-bench subset",
        ),
        "workers": Param(5, type="integer", minimum=1, title="Parallel workers"),
        # --- optional / useful ---
        "model": Param(
            "nebius/moonshotai/Kimi-K2.6", type="string", title="Model id"
        ),
        "task_slice": Param(
            "0:3", type="string", title="Instance slice, e.g. 0:3"
        ),
        "run_id": Param(
            None, type=["null", "string"], title="Run id (auto if empty)"
        ),
        "cost_limit": Param(0, type="number", title="Per-task cost limit (USD)"),
    },
)
def evaluate_agent():
    @task(execution_timeout=timedelta(minutes=10))
    def prepare_run() -> dict:
        """Resolve params into a RunConfig and create runs/<run-id>/config.json."""
        ctx = get_current_context()
        run_config = build_run_config(ctx["params"])
        run_dir = prepare_run_dir(run_config, RUNS_ROOT)
        print(f"Prepared run dir: {run_dir}")
        return run_config.to_dict()

    @task(execution_timeout=timedelta(hours=2))
    def run_agent(cfg: dict) -> dict:
        """Run mini-swe-agent; write trajectories + preds.json under run-agent/."""
        run_config = RunConfig(**cfg)
        run_dir = RUNS_ROOT / run_config.run_id
        preds_path = run_agent_batch(run_config, run_dir, PROJECT_ROOT)
        print(f"Predictions written: {preds_path}")
        return cfg

    @task(execution_timeout=timedelta(hours=3))
    def run_eval(cfg: dict) -> dict:
        """Run SWE-bench evaluation; write logs + reports under run-eval/."""
        run_config = RunConfig(**cfg)
        run_dir = RUNS_ROOT / run_config.run_id
        preds_path = run_dir / "run-agent" / "preds.json"
        eval_dir = run_swebench_eval(run_config, preds_path, run_dir, PROJECT_ROOT)
        print(f"Evaluation artifacts: {eval_dir}")
        return cfg

    @task(execution_timeout=timedelta(minutes=20))
    def summarize_and_log(cfg: dict) -> dict:
        """Collect metrics, write metrics.json + manifest.json, push to S3+MLflow."""
        run_config = RunConfig(**cfg)
        run_dir = RUNS_ROOT / run_config.run_id

        metrics = collect_metrics(run_config, run_dir)
        write_metrics(metrics, run_dir)

        # Upload first (if configured) so the manifest can record the URI.
        artifact_uri = maybe_upload_run(run_dir, run_config.run_id)
        write_manifest(run_config, run_dir, metrics, artifact_uri)

        mlflow_run_id = log_mlflow_run(run_config, metrics, run_dir, artifact_uri)
        print(f"MLflow run: {mlflow_run_id} | metrics: {metrics}")
        return {"metrics": metrics, "artifact_uri": artifact_uri}

    cfg = prepare_run()
    cfg = run_agent(cfg)
    cfg = run_eval(cfg)
    summarize_and_log(cfg)


evaluate_agent()
