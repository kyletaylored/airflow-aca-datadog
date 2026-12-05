"""CoalesceRunOperator: start a Coalesce job and wait for it to finish."""
from __future__ import annotations

try:  # Airflow 3
    from airflow.sdk import BaseHook, BaseOperator, Variable
except ImportError:  # pragma: no cover - Airflow 2.x
    from airflow.hooks.base import BaseHook
    from airflow.models import Variable
    from airflow.models.baseoperator import BaseOperator

from contoso_coalesce import coalesce_api


class CoalesceRunOperator(BaseOperator):
    """Start a Coalesce job through Coalesce's API and wait for it, like a team that builds Snowflake with Coalesce.

    It reports no lineage: Coalesce runs the SQL, so Airflow's OpenLineage provider
    sees only API calls, and the task's OpenLineage events carry no inputs or outputs.
    Datadog then shows the task with nothing upstream or downstream of it.
    """

    template_fields = ("environment_id", "job_id", "base_url")
    ui_color = "#eaf2ff"

    def __init__(
        self,
        *,
        snowflake_conn_id: str,
        environment_id: str,
        job_id: str,
        base_url: str = "{{ var.value.coalesce_base_url }}",
        token_variable: str = "coalesce_api_token",
        parallelism: int = 16,
        poll_interval: float = 15,
        run_timeout: float = 1800,
        **kwargs,
    ) -> None:
        super().__init__(**kwargs)
        self.snowflake_conn_id = snowflake_conn_id
        self.environment_id = environment_id
        self.job_id = job_id
        self.base_url = base_url
        self.token_variable = token_variable
        self.parallelism = parallelism
        self.poll_interval = poll_interval
        self.run_timeout = run_timeout
        self.run_counter: int | None = None

    def execute(self, context):
        import requests

        token = Variable.get(self.token_variable)
        conn = BaseHook.get_connection(self.snowflake_conn_id)
        credentials = coalesce_api.snowflake_credentials(conn.login, conn.password, conn.extra_dejson)
        with requests.Session() as session:
            self.run_counter = coalesce_api.start_run(
                session,
                self.base_url,
                token,
                self.environment_id,
                self.job_id,
                credentials,
                self.parallelism,
            )
            self.log.info(
                "Started Coalesce job %s in environment %s: run %s",
                self.job_id,
                self.environment_id,
                self.run_counter,
            )
            status = coalesce_api.wait_for_run(
                session,
                self.base_url,
                token,
                self.run_counter,
                poll_interval=self.poll_interval,
                timeout=self.run_timeout,
                log=self.log.info,
            )
        self.log.info("Coalesce run %s completed: %s", self.run_counter, status.get("runLink"))
        return self.run_counter
