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
import time
from datetime import datetime

try:  # Airflow 3
    from airflow.sdk import DAG, task
except ImportError:  # pragma: no cover - Airflow 2.x (local docker-compose stack)
    from airflow.decorators import task
    from airflow.models.dag import DAG

CONN_ID = "contoso_snowflake"
# Long enough for snowflake_lineage_check's COMPLETE, which goes out a few seconds after the
# task ends (the Snowflake provider looks its query up first), to reach Datadog before the DAG
# run's COMPLETE.
LINEAGE_SETTLE_SECONDS = 15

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
        )
        check = SQLExecuteQueryOperator(
            task_id="snowflake_lineage_check",
            conn_id=CONN_ID,
            sql=LINEAGE_CHECK_SQL,
        )

        @task
        def let_lineage_arrive() -> None:
            """Wait so the DAG run doesn't end until both tasks' COMPLETE events are sent."""
            time.sleep(LINEAGE_SETTLE_SECONDS)

        # Data Jobs Monitoring keeps only the status and end time of a task's COMPLETE that
        # arrives after its DAG run's COMPLETE, so the span of whichever task ends the DAG run
        # loses its inputs and outputs (docs/coalesce-lineage-test.md). The check runs after
        # the Coalesce task, and this last task ends the DAG run after both, so neither is last.
        run >> check >> let_lineage_arrive()
