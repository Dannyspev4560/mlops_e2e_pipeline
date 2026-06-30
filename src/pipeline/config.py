"""Build a structured, serializable run configuration from Airflow params.

Everything an experiment needs is captured here so that ``config.json`` alone
is enough to understand and reproduce a run. No experiment values are
hard-coded in the DAG; they all flow through ``build_run_config``.
"""
from __future__ import annotations

import re
from dataclasses import asdict, dataclass, field
from datetime import datetime, timezone
from typing import Any

# mini-swe-agent uses short subset names (``--subset verified``) while the
# SWE-bench evaluation harness wants a full HuggingFace dataset name. Keep the
# mapping in one place so a single ``subset`` param drives both steps.
SUBSET_TO_DATASET = {
    "verified": "princeton-nlp/SWE-bench_Verified",
    "lite": "princeton-nlp/SWE-bench_Lite",
    "full": "princeton-nlp/SWE-bench",
    "test": "princeton-nlp/SWE-bench",
}

DEFAULTS = {
    "split": "test",
    "subset": "verified",
    "workers": 5,
    "model": "nebius/moonshotai/Kimi-K2.6",
    "task_slice": "0:3",
    "cost_limit": 0,
}


def _sanitize(value: str) -> str:
    """Make a string safe for use in file/run identifiers."""
    return re.sub(r"[^A-Za-z0-9._-]+", "-", value).strip("-")


@dataclass
class RunConfig:
    """Fully-resolved configuration for a single evaluation run."""

    run_id: str
    split: str
    subset: str
    workers: int
    model: str
    task_slice: str
    cost_limit: float
    dataset_name: str
    # ``model_name_or_path`` with ``/`` replaced by ``__`` -- this is how both
    # mini-swe-agent and SWE-bench name their output files/folders.
    model_slug: str
    created_at: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)


def build_run_config(params: dict[str, Any]) -> RunConfig:
    """Resolve raw Airflow params into a complete :class:`RunConfig`.

    Missing optional params fall back to :data:`DEFAULTS`. ``run_id`` is
    generated from the timestamp + experiment shape when not provided, so every
    run lands in its own folder and is comparable in MLflow.
    """
    split = str(params.get("split") or DEFAULTS["split"])
    subset = str(params.get("subset") or DEFAULTS["subset"])
    workers = int(params.get("workers") or DEFAULTS["workers"])
    model = str(params.get("model") or DEFAULTS["model"])
    task_slice = str(params.get("task_slice") or DEFAULTS["task_slice"])
    cost_limit = float(params.get("cost_limit", DEFAULTS["cost_limit"]))

    dataset_name = SUBSET_TO_DATASET.get(subset.lower())
    if dataset_name is None:
        raise ValueError(
            f"Unknown subset {subset!r}. Known: {sorted(SUBSET_TO_DATASET)}"
        )

    run_id = params.get("run_id")
    if not run_id:
        ts = datetime.now(timezone.utc).strftime("%Y%m%d-%H%M%S")
        slice_tag = _sanitize(task_slice)
        run_id = f"{ts}-{subset}-{slice_tag}"
    run_id = _sanitize(str(run_id))

    return RunConfig(
        run_id=run_id,
        split=split,
        subset=subset,
        workers=workers,
        model=model,
        task_slice=task_slice,
        cost_limit=cost_limit,
        dataset_name=dataset_name,
        model_slug=model.replace("/", "__"),
    )
