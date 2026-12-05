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

    Coalesce runs the SQL, so Airflow's OpenLineage provider has nothing to read
    tables from. ``get_openlineage_facets_on_complete``, which the provider calls on
    any operator that defines it, asks Coalesce instead: the run's nodes are the
    task's outputs and what they depend on its inputs, named the way the Snowflake
    provider names tables (``snowflake://<account>``, ``DATABASE.SCHEMA.TABLE``).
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

    def get_openlineage_facets_on_complete(self, task_instance):
        from airflow.providers.openlineage.extractors import OperatorLineage
        from openlineage.client.event_v2 import Dataset, OutputDataset
        from openlineage.client.facet_v2 import output_statistics_output_dataset

        if self.run_counter is None:
            return OperatorLineage()
        import requests

        with requests.Session() as session:
            lineage = coalesce_api.run_lineage(
                session,
                self.base_url,
                Variable.get(self.token_variable),
                self.environment_id,
                self.run_counter,
            )
        namespace = snowflake_namespace(
            lineage["account"] or BaseHook.get_connection(self.snowflake_conn_id).extra_dejson["account"]
        )
        outputs = []
        for table in lineage["outputs"]:
            facets = {}
            if table["rows"] is not None:
                facets["outputStatistics"] = (
                    output_statistics_output_dataset.OutputStatisticsOutputDatasetFacet(rowCount=table["rows"])
                )
            outputs.append(OutputDataset(namespace=namespace, name=table["name"], outputFacets=facets))
        self.log.info(
            "Coalesce run %s lineage: %s -> %s",
            self.run_counter,
            lineage["inputs"],
            [t["name"] for t in lineage["outputs"]],
        )
        return OperatorLineage(
            inputs=[Dataset(namespace=namespace, name=name) for name in lineage["inputs"]],
            outputs=outputs,
        )


def snowflake_namespace(account: str) -> str:
    """snowflake://<account>, normalized the way the Snowflake provider's OpenLineage support does it."""
    try:
        from airflow.providers.snowflake.utils.openlineage import fix_account_name
    except ImportError:  # pragma: no cover - provider not installed
        return f"snowflake://{account.lower()}"
    return f"snowflake://{fix_account_name(account).lower()}"
