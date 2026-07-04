# Summary — MLOps E2E Evaluation Pipeline

**Repo:** https://github.com/Dannyspev4560/mlops_e2e_pipeline

## What the assignment was
Turn three ad-hoc shell scripts (that run a coding agent on SWE-bench GitHub
issues and evaluate the patches) into a **configurable, observable, reproducible
Airflow pipeline** with MLflow tracking, a durable per-run artifact folder, and a
docker-compose deployment.

## What we built
- A 4-task Airflow DAG — **`prepare_run → run_agent → run_eval → summarize_and_log`**
  — driven entirely by UI parameters (nothing hard-coded).
- A clean, testable helper package `src/pipeline/` (config, runner, metrics,
  manifest, mlflow, storage).
- Every run writes a self-contained `runs/<run-id>/` tree: config, predictions,
  trajectories, evaluation logs/reports, metrics, and a `manifest.json` index.
- MLflow logging of params + metrics + artifacts, so runs are comparable.
- A **tested** docker-compose stack: Postgres + MLflow + Airflow, with the
  agent/eval steps running in isolated SWE-bench containers spawned via the
  mounted Docker socket.
- Validated end-to-end **three ways** — direct helper call, standalone Airflow,
  and docker-compose. The agent actually resolved a real bug
  (`astropy__astropy-12907`, resolve_rate 1.0) each time.

## Deliverables — all present

| Deliverable | Status | File |
|---|:--:|---|
| Configurable DAG (`split`, `subset`, `workers`, `model`, `task_slice`, `run_id`, `cost_limit`) | ✅ | `dags/evaluate_agent.py` |
| Agent + eval wrappers | ✅ | `src/pipeline/runner.py` |
| Sample `runs/<run-id>/` with manifest | ✅ | `runs/sample/{smoke-001,airflow-001,compose-003}/` |
| MLflow tracking (code + evidence) | ✅ | `src/pipeline/mlflow_logging.py` + screenshots |
| REPORT | ✅ | `REPORT.md` |
| Docker Compose (Airflow + MLflow) | ✅ | `docker-compose.yaml`, `docker/*` |
| Project Dockerfile | ✅ | `Dockerfile`, `docker/Dockerfile.airflow` |
| Env template | ✅ | `.env.example` |
| Airflow + MLflow screenshots | ✅ | `screenshots/airflow_dag_1.png`, `_2.png`, `ml_flow_runs.png` |

Maps to all six grading areas: DAG 35% · artifacts 20% · MLflow 15% ·
isolation 10% · compose 10% · report 10%.

## Notes (minor / optional)
- **Execution isolation** is done via Docker *containers* (agent/eval run inside
  SWE-bench images) rather than Airflow's `DockerOperator`. The rubric states a
  clean, reproducible standalone approach earns most of that credit.
- **S3 upload** code is written and documented (`src/pipeline/storage.py`,
  enabled by `ARTIFACTS_S3_BUCKET`), but not demonstrated against a live bucket,
  so there is no `object_storage_artifacts.png`. This was the one optional
  extra-credit item deliberately skipped.

## Repo layout
```
dags/evaluate_agent.py      configurable DAG (4 tasks)
src/pipeline/               config, runner, metrics, manifest, mlflow_logging, storage
docker/                     Dockerfile.airflow, mlflow.Dockerfile
docker-compose.yaml         Postgres + MLflow + Airflow
run-airflow-standalone.sh   easy-mode launcher
runs/sample/                three committed end-to-end runs
screenshots/                Airflow + MLflow UI evidence
REPORT.md                   architecture, how to run, reproduce
scripts/                    original ad-hoc scripts (reference)
```

## Bugs fixed along the way (documented in git history)
1. Standalone Airflow pauses new DAGs → manual run sat `queued` until unpaused
   (compose sets `DAGS_ARE_PAUSED_AT_CREATION=false`).
2. Custom Airflow image: `uv` cache/`HOME` had to move under the group-writable
   `/opt/project`; a global `HOME` override hid Airflow's own install and had to
   be scoped to only the agent/eval subprocesses.
3. docker-compose `runs/` bind mount was created as root on a fresh VM →
   `mkdir -p runs` before `docker compose up`.
4. MLflow rejected the internal `mlflow:5000` Host header and could not write a
   server-local artifact root → switched to proxied artifact serving
   (`--serve-artifacts`) and `--allowed-hosts`.
