"""Contoso Coalesce: Airflow starts a Coalesce job that builds tables in Snowflake.

The story:
    "Our Snowflake models live in Coalesce. Airflow kicks off the Coalesce job, so
     why doesn't Datadog show Airflow connected to any of our tables?"

run_coalesce_customer_orders starts Coalesce job ``coalesce_job_id`` in environment
``coalesce_environment_id`` through Coalesce's API and waits for it. The job builds
CONTOSO_DW.STAGING.STG_CUSTOMERS and STG_ORDERS from the RAW tables, then joins
them into MART.CUSTOMER_ORDERS. Coalesce runs that SQL, not Airflow, so the
operator, from airflow-provider-coalesce, asks Coalesce which tables the run read
and built. It reports them on the task, and reports each Coalesce node as its own
OpenLineage job nested under the task (docs/coalesce-lineage-test.md).

snowflake_lineage_check runs one statement through Airflow's Snowflake connection,
so OpenLineage reads its tables: it shows the dataset names Datadog expects for
these Snowflake tables.

Manual-only by default, to save Snowflake trial credits and Coalesce's monthly run
allowance; set ``AIRFLOW_COALESCE_SCHEDULE`` to a cron to schedule it. Only defined
when the Coalesce demo is deployed (the ``coalesce_default`` connection set as
``AIRFLOW_CONN_COALESCE_DEFAULT``), which also installs the package.
"""
from __future__ import annotations

import os
from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import DAG
except ImportError:  # pragma: no cover - Airflow 2.x (local docker-compose stack)
    from airflow.models.dag import DAG

CONN_ID = "contoso_snowflake"

LINEAGE_CHECK_SQL = """
CREATE OR REPLACE TABLE CONTOSO_DW.MART.LINEAGE_CHECK AS
SELECT O_ORDERKEY, O_CUSTKEY, O_TOTALPRICE
FROM CONTOSO_DW.RAW.ORDERS
LIMIT 10
"""

if os.environ.get("AIRFLOW_CONN_COALESCE_DEFAULT"):
    from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
    from airflow_provider_coalesce.operators.coalesce import CoalesceRunOperator

    with DAG(
        dag_id="contoso_coalesce",
        description="Start a Coalesce job that builds CONTOSO_DW in Snowflake.",
        start_date=datetime(2026, 1, 1),
        schedule=os.environ.get("AIRFLOW_COALESCE_SCHEDULE") or None,
        catchup=False,
        max_active_runs=1,
        is_paused_upon_creation=False,
        tags=["contoso", "coalesce", "snowflake", "demo"],
    ) as dag:
        run = CoalesceRunOperator(
            task_id="run_coalesce_customer_orders",
            snowflake_conn_id=CONN_ID,
            environment_id="{{ var.value.coalesce_environment_id }}",
            job_id="{{ var.value.coalesce_job_id }}",
            # The task's span in Data Jobs Monitoring has kept only its START's attributes in
            # every run of this operator, deferred or not and with or without child jobs, though
            # its COMPLETE event carries the datasets. Under test (see below); "task" mode and
            # not deferring keep this run comparable with the last one.
            deferrable=False,
            openlineage_mode="task",
        )
        check = SQLExecuteQueryOperator(
            task_id="snowflake_lineage_check",
            conn_id=CONN_ID,
            sql=LINEAGE_CHECK_SQL,
        )
        # Test: in each empty-span run, the task's COMPLETE reached Datadog after (or with) the
        # DAG run's COMPLETE, because the check finishes first and the DAG run ends as soon as
        # this task does. Running the check after it makes the DAG run end ~7 s later.
        run >> check
