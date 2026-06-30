# Minimal MLflow tracking server image (with boto3 for optional S3 artifacts).
FROM python:3.12-slim

RUN pip install --no-cache-dir mlflow boto3

EXPOSE 5000
