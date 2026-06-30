set -euo pipefail

export AIRFLOW_HOME=~/airflow
export AIRFLOW__CORE__DAGS_FOLDER=$(pwd)/dags
export AIRFLOW__CORE__LOAD_EXAMPLES=false

# Load NEBIUS_API_KEY, MLFLOW_TRACKING_URI, S3 creds, etc. from .env so the DAG
# tasks (and the subprocesses they spawn) inherit them.
if [ -f .env ]; then
  set -a
  . ./.env
  set +a
fi

# Default MLflow to a local server if not configured in .env.
export MLFLOW_TRACKING_URI="${MLFLOW_TRACKING_URI:-http://localhost:5000}"

mkdir -p $AIRFLOW_HOME

echo '{"admin": "admin"}' > $AIRFLOW_HOME/simple_auth_manager_passwords.json.generated

# The DAG's summarize_and_log task imports mlflow/boto3 inside the Airflow
# process, so make them available in the Airflow tool environment.
uv tool run --with mlflow --with boto3 --from apache-airflow airflow standalone
