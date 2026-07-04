# REPORT — Evaluation pipeline for coding-agent experiments

Turns the ad-hoc `scripts/` (mini-swe-agent + SWE-bench) into a configurable,
observable, reproducible **Airflow** pipeline with **MLflow** tracking and a
durable per-run artifact tree.

---

## 1. Architecture

```
Airflow params (split, subset, workers, model, task_slice, run_id, cost_limit)
        │
        ▼
 prepare_run ──▶ run_agent ──────▶ run_eval ────────▶ summarize_and_log
 build config   mini-swe-agent     SWE-bench harness   parse reports →
 + run dir      → preds.json +     → logs + reports     metrics.json +
                trajectories        (real unit tests)   manifest.json →
                                                        S3 (opt) + MLflow
        │
        ▼
 runs/<run-id>/ { config.json, run-agent/, run-eval/, metrics.json, manifest.json }
                              │                              │
                       Object Storage (opt)            MLflow server
```

The DAG (`dags/evaluate_agent.py`) is a thin orchestration layer over pure-Python
helpers in `src/pipeline/`, so the logic is testable and reusable outside Airflow:

| Helper | Responsibility |
|---|---|
| `config.build_run_config` | Resolve Airflow params → `RunConfig` (subset→dataset map, auto `run_id`) |
| `runner.prepare_run_dir` | Create `runs/<run-id>/` + write `config.json` |
| `runner.run_agent_batch` | Run mini-swe-agent into `run-agent/` (writes `preds.json` + trajectories) |
| `runner.run_swebench_eval` | Run SWE-bench with `cwd=run-eval/` (writes logs + reports) |
| `metrics.collect_metrics` | Parse SWE-bench summary → `resolve_rate` etc. |
| `manifest.write_manifest` | Write `manifest.json` indexing every artifact |
| `mlflow_logging.log_mlflow_run` | Log params, metrics, artifacts to MLflow |
| `storage.maybe_upload_run` | Optional upload of the run tree to S3-compatible storage |

**Design choices**
- **No hard-coded experiment values** — all 7 params come from the Airflow UI;
  `subset` maps to the SWE-bench `dataset_name` in one place (`SUBSET_TO_DATASET`).
- **Clean tree for free** — the agent's `-o` points at `run-agent/`; the eval runs
  with `cwd=run-eval/`, so SWE-bench's `logs/` + summary land inside the run folder.
- **Dependency isolation** — agent/eval run via `uv run` in the project venv;
  Airflow only needs `mlflow`/`boto3` (lazy-imported), avoiding dependency clashes.
- **Execution isolation** — mini-swe-agent and SWE-bench each run the task inside
  per-instance Docker containers (`swebench/sweb.eval.*` images).
- **Resilience** — each task has `retries=1` and an `execution_timeout`.

---

## 2. Artifact layout (`runs/<run-id>/`)

```
runs/<run-id>/
  config.json                 # fully-resolved RunConfig (reproduces the run)
  run-agent/
    preds.json                # SWE-bench predictions (instance_id → model_patch)
    <instance_id>/<instance_id>.traj.json   # agent trajectory
    minisweagent.log
  run-eval/
    logs/run_evaluation/<run-id>/<model>/<instance>/   # report.json, test_output.txt, patch.diff
    <model>.<run-id>.json     # SWE-bench summary (counts)
  metrics.json                # parsed headline metrics
  manifest.json               # index of all files + metrics + artifact_uri
```

A committed example lives in [`runs/sample/smoke-001/`](runs/sample/smoke-001/).
Because `config.json` + `manifest.json` capture the configuration and point at every
input/output, a teammate can reconstruct the whole run from the folder alone.

---

## 3. How to trigger a run

### Standalone Airflow (easy mode)
```bash
cp .env.example .env          # set NEBIUS_API_KEY
bash run-airflow-standalone.sh   # also starts/points to MLflow at :5000
# forward ports, then open http://localhost:8080  (admin / admin)
```
In the UI: enable the `evaluate_agent` DAG → **Trigger** → fill params
(`split`, `subset`, `workers`, `model`, `task_slice`, `run_id`, `cost_limit`) → run.

Or from the CLI:
```bash
airflow dags trigger evaluate_agent \
  --conf '{"subset":"verified","split":"test","workers":1,"task_slice":"0:1","run_id":"my-run"}'
```

### Docker Compose (production-style)
```bash
cp .env.example .env          # set NEBIUS_API_KEY, AIRFLOW_UID=$(id -u), DOCKER_GID=$(getent group docker | cut -d: -f3)
mkdir -p runs                 # pre-create the bind-mount dir as your user, else
                              # Docker creates it as root and the container can't write it
docker compose up -d --build
# Airflow http://<vm>:8080 (admin/admin) · MLflow http://<vm>:5000
```
Brings up **Postgres + MLflow + Airflow**. The Airflow container mounts the host
Docker socket so agent/eval steps launch SWE-bench containers; the project venv is
baked into the image (`docker/Dockerfile.airflow`).

---

## 4. MLflow evidence

Experiment **`swe-bench-agent-eval`** — each run logs params (`run_id`, `subset`,
`split`, `workers`, `model`, `task_slice`, `cost_limit`, `dataset_name`), metrics
(`resolved_instances`, `submitted_instances`, `resolve_rate`, …), and the
`config.json`/`metrics.json`/`manifest.json` artifacts. Runs are comparable in the UI.

| runName | subset | task_slice | resolved | resolve_rate | how it was run |
|---|---|---|---:|---:|---|
| compose-003 | verified | 0:1 | 1 | 1.0 | docker-compose stack |
| airflow-001 | verified | 0:1 | 1 | 1.0 | standalone Airflow |
| smoke-001 | verified | 0:1 | 1 | 1.0 | direct helper call |

Under docker-compose, MLflow runs with proxied artifact serving
(`--serve-artifacts`), so the Airflow client uploads artifacts through the
tracking server (experiment artifact location `mlflow-artifacts:/…`). Committed
run folders: `runs/sample/{smoke-001,airflow-001,compose-003}/`.

Screenshots: `screenshots/airflow_dag*.png`, `screenshots/ml_flow_runs.png`.

---

## 5. Reproducing a specific run

1. Read `runs/<run-id>/config.json` for the exact params.
2. Re-trigger with the same `--conf` (set `run_id` to a new value), or
3. Inspect the existing folder directly: `preds.json`, trajectories, `report.json`,
   `metrics.json`. `manifest.json` lists every file and the remote `artifact_uri`
   (when S3 upload is enabled via `ARTIFACTS_S3_BUCKET`).

---

## 6. One completed run

`compose-003` (triggered from Airflow **running under docker-compose**,
`task_slice=0:1`): the agent produced a patch for `astropy__astropy-12907` inside a
SWE-bench container spawned from within the Airflow container via the mounted Docker
socket; SWE-bench ran the real unit tests and the patch **resolved** the issue
(`resolve_rate = 1.0`). All four DAG tasks succeeded; params, metrics, and artifacts
were logged to the MLflow tracking server. The same was verified on standalone
Airflow (`airflow-001`). Committed artifact trees:
`runs/sample/{compose-003,airflow-001,smoke-001}/`.

---

## 7. Remote storage (optional)

`storage.maybe_upload_run` uploads the whole `runs/<run-id>/` tree to S3-compatible
Object Storage when `ARTIFACTS_S3_BUCKET` is set (works with AWS, Nebius Object
Storage, or MinIO via `S3_ENDPOINT_URL` + `AWS_*`). The resulting `s3://…` URI is
recorded in `manifest.json` and tagged on the MLflow run. Without it, runs are
local-only and the folder is still complete.
```
ARTIFACTS_S3_BUCKET=my-bucket
S3_ENDPOINT_URL=https://storage.eu-north1.nebius.cloud:443   # Nebius example
```
