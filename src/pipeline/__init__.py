"""Reusable helpers for the coding-agent evaluation pipeline.

These functions are deliberately framework-agnostic: the Airflow DAG in
``dags/evaluate_agent.py`` is a thin orchestration layer on top of them, which
keeps the pipeline logic easy to test and to reuse from a plain script.
"""
