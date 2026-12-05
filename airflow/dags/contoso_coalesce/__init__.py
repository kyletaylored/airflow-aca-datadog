"""Coalesce on Snowflake, started from Airflow (docs/coalesce-lineage-test.md).

``coalesce_run_operator.CoalesceRunOperator`` starts a Coalesce job through
Coalesce's API and waits for it, the way a team that builds its Snowflake tables
with Coalesce would. Coalesce runs the SQL, so Airflow's OpenLineage provider has
no statements to read the tables from.
"""
