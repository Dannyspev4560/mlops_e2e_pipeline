"""Filesystem layout + subprocess wrappers for the agent and evaluation steps.

The two heavy steps (mini-swe-agent and SWE-bench) are invoked through
``uv run`` so they execute in the project's locked virtualenv regardless of
what interpreter Airflow itself runs under. The functions only arrange CWD and
output paths so that every artifact lands inside ``runs/<run-id>/``.
"""
from __future__ import annotations

import json
import os
import subprocess
from pathlib import Path

from .config import RunConfig


def _subprocess_env(project_root: Path, **extra: str) -> dict:
    """Environment for the agent/eval subprocesses.

    Points HOME (and caches) at the group-writable project dir so the steps work
    when the container runs as an arbitrary host UID whose real home is not
    writable. On a normal host this just re-homes caches under the repo, which is
    harmless. Airflow's own process keeps its default HOME so its imports work.
    """
    home = str(project_root)
    return {
        **os.environ,
        "HOME": home,
        "XDG_CACHE_HOME": str(project_root / ".cache"),
        "HF_HOME": str(project_root / ".cache" / "huggingface"),
        **extra,
    }


def prepare_run_dir(run_config: RunConfig, runs_root: Path) -> Path:
    """Create ``runs/<run-id>/`` with its subfolders and write ``config.json``."""
    run_dir = runs_root / run_config.run_id
    (run_dir / "run-agent").mkdir(parents=True, exist_ok=True)
    (run_dir / "run-eval").mkdir(parents=True, exist_ok=True)

    config_path = run_dir / "config.json"
    config_path.write_text(json.dumps(run_config.to_dict(), indent=2))
    return run_dir


def _locate_agent_config(project_root: Path) -> str | None:
    """Find mini-swe-agent's swebench benchmark config.

    Prefer the cloned upstream repo (matches the provided batch script); fall
    back to the installed package so the pipeline still works without the clone.
    """
    cloned = (
        project_root
        / "mini-swe-agent"
        / "src"
        / "minisweagent"
        / "config"
        / "benchmarks"
        / "swebench.yaml"
    )
    if cloned.exists():
        return str(cloned)

    try:
        import minisweagent  # noqa: PLC0415  (optional, may live in another env)

        packaged = (
            Path(minisweagent.__file__).parent
            / "config"
            / "benchmarks"
            / "swebench.yaml"
        )
        if packaged.exists():
            return str(packaged)
    except Exception:
        pass
    return None


def run_agent_batch(run_config: RunConfig, run_dir: Path, project_root: Path) -> Path:
    """Run mini-swe-agent on the configured slice; return path to ``preds.json``.

    Mirrors ``scripts/mini-swe-bench-batch.sh`` but with all values driven by
    ``run_config`` and output redirected into ``runs/<run-id>/run-agent/``.
    """
    out_dir = run_dir / "run-agent"
    cmd = [
        "uv", "run", "mini-extra", "swebench",
        "--subset", run_config.subset,
        "--split", run_config.split,
        "--model", run_config.model,
        "--slice", run_config.task_slice,
        "--workers", str(run_config.workers),
        "-o", str(out_dir),
    ]
    agent_config = _locate_agent_config(project_root)
    if agent_config:
        cmd += ["--config", agent_config]

    subprocess.run(
        cmd,
        cwd=project_root,
        check=True,
        env=_subprocess_env(project_root, MSWEA_COST_TRACKING="ignore_errors"),
    )

    preds_path = out_dir / "preds.json"
    if not preds_path.exists():
        raise FileNotFoundError(
            f"Agent step did not produce predictions at {preds_path}"
        )
    return preds_path


def run_swebench_eval(
    run_config: RunConfig, preds_path: Path, run_dir: Path, project_root: Path
) -> Path:
    """Evaluate ``preds.json`` with SWE-bench; return the ``run-eval`` dir.

    SWE-bench writes ``logs/run_evaluation/...`` and the summary file relative
    to its CWD, so we run it with ``cwd=runs/<run-id>/run-eval`` to keep all
    evaluation artifacts inside the run folder.
    """
    eval_dir = run_dir / "run-eval"
    cmd = [
        "uv", "run", "python", "-m", "swebench.harness.run_evaluation",
        "--dataset_name", run_config.dataset_name,
        "--split", run_config.split,
        "--predictions_path", str(preds_path.resolve()),
        "--max_workers", str(run_config.workers),
        "--run_id", run_config.run_id,
    ]
    subprocess.run(cmd, cwd=eval_dir, check=True, env=_subprocess_env(project_root))
    return eval_dir
