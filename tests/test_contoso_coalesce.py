"""The contoso_coalesce DAG's wiring. No Coalesce account is needed.

The operator and its lineage are airflow-provider-coalesce's, tested in that package; these tests check
that the DAG uses them as the deployment sets them up.
"""
from __future__ import annotations

import importlib
import os
import sys

import pytest

_DAGS = os.path.join(os.path.dirname(os.path.dirname(__file__)), "airflow", "dags")
if _DAGS not in sys.path:
    sys.path.insert(0, _DAGS)


def _load(monkeypatch, coalesce_conn: str | None):
    if coalesce_conn is None:
        monkeypatch.delenv("AIRFLOW_CONN_COALESCE_DEFAULT", raising=False)
    else:
        monkeypatch.setenv("AIRFLOW_CONN_COALESCE_DEFAULT", coalesce_conn)
    sys.modules.pop("contoso_coalesce_dag", None)
    return importlib.import_module("contoso_coalesce_dag")


def test_no_dag_without_the_coalesce_connection(monkeypatch):
    pytest.importorskip("airflow")
    module = _load(monkeypatch, None)
    assert not hasattr(module, "dag")


def test_the_dag_uses_the_provider_operator(monkeypatch):
    pytest.importorskip("airflow.sdk")
    pytest.importorskip("airflow.providers.common.sql")
    operators = pytest.importorskip("airflow_provider_coalesce.operators.coalesce")
    module = _load(monkeypatch, '{"conn_type": "coalesce", "password": "tok"}')

    assert set(module.dag.task_ids) == {
        "run_coalesce_customer_orders",
        "snowflake_lineage_check",
        "let_lineage_arrive",
    }
    run = module.dag.get_task("run_coalesce_customer_orders")
    assert isinstance(run, operators.CoalesceRunOperator)
    assert run.coalesce_conn_id == "coalesce_default"
    assert run.snowflake_conn_id == "contoso_snowflake"
    assert run.environment_id == "{{ var.value.coalesce_environment_id }}"
    assert run.job_id == "{{ var.value.coalesce_job_id }}"
    assert run.openlineage_mode == "both"
    assert run.downstream_task_ids == {"snowflake_lineage_check"}
    # Neither task with lineage ends the DAG run (see the DAG's comment).
    assert module.dag.get_task("snowflake_lineage_check").downstream_task_ids == {"let_lineage_arrive"}
