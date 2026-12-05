# Coalesce lineage test

A test bed for a common setup: Airflow starts Coalesce jobs, and Coalesce builds the tables in Snowflake. Datadog shows the Airflow tasks, but no lineage between them and the Snowflake tables. This optional DAG, `contoso_coalesce`, reproduces that with a free Coalesce workspace and a Snowflake trial, so a fix can be tested before it's recommended.

It's separate from the [Postgres data pipeline](data-pipeline-demo.md) and changes nothing there.

## Why the lineage is missing

Airflow's OpenLineage provider reports tables only for a task that tells it about them. SQL operators do this by parsing the statements they run. A custom operator does it with `get_openlineage_facets_on_start` or `get_openlineage_facets_on_complete`, or through a registered extractor. An operator that only calls Coalesce's API has no SQL to parse: Coalesce runs the statements on its side. Its task events then have no `inputs` or `outputs`, and no error either, so nothing looks broken.

The DAG uses `CoalesceRunOperator` from [airflow-provider-coalesce](https://github.com/kyletaylored/airflow-provider-coalesce), a community provider that grew out of this test. It starts the job the same way a team's own operator would: it calls `POST /scheduler/startRun`, then polls `GET /scheduler/runStatus` until the run ends.

## The fix: ask Coalesce which tables the run touched

The operator defines `get_openlineage_facets_on_complete` (and `_on_failure`), which the OpenLineage provider calls after the task ends. It reads Coalesce's own graph for the run:

1. `GET /api/v1/runs/{runID}/results` lists the run's nodes and their queries: SQL, Snowflake query ID and rows inserted. The `runCounter` that `startRun` returns is the run's ID.
2. `GET /api/v1/environments/{environmentID}/nodes?detail=true` (paged with `startingFrom`) gives each node's database, schema and table, and its dependencies as storage location and node name.
3. The task's **outputs** are the run's non-Source nodes that completed, with the rows each inserted. Its **inputs** are the nodes those depend on, less the outputs themselves: here `RAW.CUSTOMERS` and `RAW.ORDERS`. A Stage node has no `table` field; its table is named after the node.
4. Each node that ran is also its own OpenLineage job, `contoso_coalesce.run_coalesce_customer_orders.<LOCATION>.<NODE>`, nested under the task by the parent run facet. Its inputs are the node's dependencies and its output is the node's table, so a lineage backend can draw `RAW` → `STAGING` → `MART` step by step rather than one task with every table attached.
5. The datasets use the Snowflake provider's naming: namespace `snowflake://<account>`, from the run's own `userCredentials.snowflakeAccount` (or the connection's `account`), and name `DATABASE.SCHEMA.TABLE` as Coalesce quotes it in its SQL, so the case matches Snowflake's.

A team with its own Coalesce operator can keep it and call the package's `coalesce_lineage` from that method instead; the [package's README](https://github.com/kyletaylored/airflow-provider-coalesce#already-have-your-own-coalesce-operator) shows how. Either way it costs a few API calls per run, after the run has finished.

## What the DAG runs

| Task | What it does | Lineage it reports |
|---|---|---|
| `run_coalesce_customer_orders` | Starts the Coalesce job and waits for it. The job builds `STAGING.STG_CUSTOMERS` and `STAGING.STG_ORDERS` from `RAW.CUSTOMERS` and `RAW.ORDERS`, then joins them into `MART.CUSTOMER_ORDERS`. | Inputs `RAW.CUSTOMERS`, `RAW.ORDERS`; outputs `STAGING.STG_CUSTOMERS`, `STAGING.STG_ORDERS`, `MART.CUSTOMER_ORDERS` |
| `snowflake_lineage_check` | Runs one `CREATE TABLE … AS SELECT` through Airflow's Snowflake connection. | `RAW.ORDERS` → `MART.LINEAGE_CHECK`, named the way OpenLineage names Snowflake tables: namespace `snowflake://<orgname>-<accountname>`, name `CONTOSO_DW.<SCHEMA>.<TABLE>` |

The second task shows the dataset names a fix has to match, using the same connection.

The DAG is manual-only, to save trial credits and Coalesce's monthly allowance. Set `AIRFLOW_COALESCE_SCHEDULE` on the Airflow apps to schedule it.

## Set it up

### 1. Snowflake

In a Snowflake trial, as `ACCOUNTADMIN`, create a warehouse, the database, a role and a key-pair service user. Generate the key first:

```bash
mkdir -p ~/.snowflake/contoso-coalesce && cd ~/.snowflake/contoso-coalesce
openssl genrsa 2048 | openssl pkcs8 -topk8 -inform PEM -nocrypt -out coalesce_rsa_key.p8
openssl rsa -in coalesce_rsa_key.p8 -pubout | grep -v "PUBLIC KEY" | tr -d '\n'
```

Then, in a Snowsight SQL file, paste this with the public key in place of `<public key>` and use **Run All** (⌘⇧↵): the plain Run button runs only the statement under the cursor.

```sql
USE ROLE ACCOUNTADMIN;
CREATE WAREHOUSE IF NOT EXISTS COALESCE_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE;
CREATE DATABASE IF NOT EXISTS CONTOSO_DW;
CREATE SCHEMA IF NOT EXISTS CONTOSO_DW.RAW;
CREATE SCHEMA IF NOT EXISTS CONTOSO_DW.STAGING;
CREATE SCHEMA IF NOT EXISTS CONTOSO_DW.MART;
CREATE OR REPLACE TABLE CONTOSO_DW.RAW.CUSTOMERS AS
  SELECT * FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF1.CUSTOMER LIMIT 10000;
CREATE OR REPLACE TABLE CONTOSO_DW.RAW.ORDERS AS
  SELECT * FROM SNOWFLAKE_SAMPLE_DATA.TPCH_SF1.ORDERS
  WHERE O_CUSTKEY IN (SELECT C_CUSTKEY FROM CONTOSO_DW.RAW.CUSTOMERS);
CREATE ROLE IF NOT EXISTS COALESCE_ROLE;
GRANT ROLE COALESCE_ROLE TO ROLE SYSADMIN;
GRANT USAGE, OPERATE ON WAREHOUSE COALESCE_WH TO ROLE COALESCE_ROLE;
GRANT USAGE ON DATABASE CONTOSO_DW TO ROLE COALESCE_ROLE;
GRANT USAGE ON SCHEMA CONTOSO_DW.RAW TO ROLE COALESCE_ROLE;
GRANT SELECT ON ALL TABLES IN SCHEMA CONTOSO_DW.RAW TO ROLE COALESCE_ROLE;
GRANT SELECT ON FUTURE TABLES IN SCHEMA CONTOSO_DW.RAW TO ROLE COALESCE_ROLE;
GRANT ALL ON SCHEMA CONTOSO_DW.STAGING TO ROLE COALESCE_ROLE;
GRANT ALL ON SCHEMA CONTOSO_DW.MART TO ROLE COALESCE_ROLE;
CREATE USER IF NOT EXISTS COALESCE_SVC
  TYPE = SERVICE DEFAULT_ROLE = COALESCE_ROLE DEFAULT_WAREHOUSE = COALESCE_WH
  RSA_PUBLIC_KEY = '<public key>';
GRANT ROLE COALESCE_ROLE TO USER COALESCE_SVC;
SELECT LOWER(CURRENT_ORGANIZATION_NAME() || '-' || CURRENT_ACCOUNT_NAME()) AS account_identifier;
```

The last statement prints the account identifier (`SNOWFLAKE_ACCOUNT` below).

### 2. Coalesce

In a Coalesce workspace:

1. Connect it to Snowflake with the account identifier, key-pair auth, user `COALESCE_SVC`, role `COALESCE_ROLE` and warehouse `COALESCE_WH`.
2. Add storage locations `RAW`, `STAGING` and `MART`, each mapped to the `CONTOSO_DW` schema of the same name, with `STAGING` as the default (the role can only read `RAW`).
3. Add `RAW.CUSTOMERS` and `RAW.ORDERS` as sources, a Stage node on each, and a Stage node in `MART` that joins them on `"STG_CUSTOMERS"."C_CUSTKEY" = "STG_ORDERS"."O_CUSTKEY"`. Create and run each.
4. Create a job with include selector `+{ location: MART name: CUSTOMER_ORDERS }`.
5. Connect a Git repo (Coalesce deploys from commits), create an environment with the same connection and storage mappings, commit (the environment's mappings are part of the commit), and deploy that commit to it. Run the job there once.
6. Generate an API token: **Deploy → Generate Access Token**.

The environment and job IDs show in the Deploy page's URL: `deploy?environment=2#env-2_job-1` is environment `2`, job `1`.

### 3. This deployment

```bash
read -rs "TOK?Coalesce token: " && azd env set COALESCE_API_TOKEN "$TOK" && unset TOK
azd env set SNOWFLAKE_PRIVATE_KEY "$(base64 < ~/.snowflake/contoso-coalesce/coalesce_rsa_key.p8 | tr -d '\n')"
azd env set SNOWFLAKE_ACCOUNT <orgname-accountname>
azd env set COALESCE_ENVIRONMENT_ID <environment id>
azd env set COALESCE_JOB_ID <job id>
azd env set ENABLE_COALESCE_DEMO true
azd provision
```

For [continuous deployment](continuous-deployment.md), copy the same settings to the GitHub `azure` environment: the two secrets `COALESCE_API_TOKEN` and `SNOWFLAKE_PRIVATE_KEY`, and the variables `ENABLE_COALESCE_DEMO`, `SNOWFLAKE_ACCOUNT`, `COALESCE_ENVIRONMENT_ID` and `COALESCE_JOB_ID` (plus `COALESCE_BASE_URL` if the Coalesce org isn't on `app.coalescesoftware.io`).

The Airflow apps get the token and `COALESCE_BASE_URL` as the connection `coalesce_default` (type `coalesce`, the package's default), the IDs as the Variables `coalesce_environment_id` and `coalesce_job_id`, and the Snowflake connection `contoso_snowflake`, which holds the key. The DAG processor, scheduler and triggerer install the package at startup (`_PIP_ADDITIONAL_REQUIREMENTS`), pinned to a commit by the Bicep parameter `coalesceProviderPackage` until it's on PyPI. Coalesce's `startRun` needs the key too: the job runs with the credentials the caller sends.

## What to look for in Datadog

In Data Jobs Monitoring, the `contoso_coalesce` DAG's `run_coalesce_customer_orders` task has the two `RAW` tables as inputs and the three tables the job built as outputs, in the same namespace as `snowflake_lineage_check`'s `RAW.ORDERS` → `MART.LINEAGE_CHECK`. Each Coalesce node also shows as its own job, nested under the task, with its own inputs and output. The task log has the lines `Coalesce run <n> lineage: [...] -> [...]` and `Emitted OpenLineage child jobs for <n> Coalesce nodes of run <n>`. Datadog links those to its own Snowflake tables only when its Snowflake integration has the same account, so connect the trial account to Datadog to see the tables joined up.

**Why the DAG runs its tasks in a line.** Data Jobs Monitoring keeps only the status and end time of a task's `COMPLETE` event when it arrives after its DAG run's `COMPLETE`: the task's span keeps its `START`'s attributes (state `running`, no duration) and loses its inputs and outputs. With the two tasks in parallel, the check finished first and the DAG run ended as soon as the Coalesce task did, which sends its `COMPLETE` a little later because it reads the lineage from Coalesce after the run. Four runs that way had an empty Coalesce task span, deferred or not and with or without child jobs, though the events validate and carry the datasets. With the check downstream (run `manual__2026-12-05T07:40:13`), the Coalesce span had state `success`, a duration, the two `RAW` inputs and the three outputs, but the check then ended the DAG run and lost its own datasets the same way (run `manual__2026-12-05T08:02:57`). So a last task, `let_lineage_arrive`, waits 15 seconds after the check, long enough for the check's `COMPLETE`, which goes out a few seconds after the task ends, to arrive first. Its own span is the one that can lose its details, and it has none. Any task that ends its DAG run can hit this, not just this operator.
