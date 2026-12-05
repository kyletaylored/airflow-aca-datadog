"""The parts of Coalesce's API that CoalesceRunOperator uses.

Start a run: ``POST /scheduler/startRun`` returns ``{"runCounter": n}``. Its status:
``GET /scheduler/runStatus?runCounter=n``. Both take a bearer token. startRun
needs the Snowflake credentials the run uses; here that's a key pair, sent as PEM.
For lineage, ``run_lineage`` reads the run's results and the environment's nodes
from ``/api/v1``.
"""
from __future__ import annotations

import base64
import time
from collections.abc import Callable

# runStatus values that end a run. The others are initializing, rendering,
# waitingToRun and running.
DONE = {"completed", "failed", "canceled"}


class CoalesceRunFailed(Exception):
    """The run ended failed or canceled, or didn't end in time."""


def snowflake_credentials(login: str, password: str | None, extra: dict) -> dict:
    """startRun's userCredentials for key-pair auth, from Airflow's Snowflake connection.

    The connection keeps the key as base64 of the PEM (what the Snowflake provider
    reads from private_key_content); Coalesce takes the PEM itself. The password,
    if any, is the key's passphrase, as it is for the provider.
    """
    key = extra["private_key_content"]
    pem = key if key.lstrip().startswith("-----BEGIN") else base64.b64decode(key).decode()
    return {
        "snowflakeAuthType": "KeyPair",
        "snowflakeUsername": login,
        "snowflakeKeyPairKey": pem,
        # Required by the API schema; empty for an unencrypted key.
        "snowflakeKeyPairPass": password or "",
        "snowflakeRole": extra["role"],
        "snowflakeWarehouse": extra["warehouse"],
    }


def start_run(
    session,
    base_url: str,
    token: str,
    environment_id: str,
    job_id: str,
    credentials: dict,
    parallelism: int = 16,
) -> int:
    """Start the job's run and return its runCounter."""
    resp = session.post(
        f"{base_url.rstrip('/')}/scheduler/startRun",
        headers=_headers(token),
        json={
            "runDetails": {
                "environmentID": str(environment_id),
                "jobID": str(job_id),
                "parallelism": parallelism,
            },
            "userCredentials": credentials,
        },
        timeout=30,
    )
    _raise_for_status(resp)
    return resp.json()["runCounter"]


def run_status(session, base_url: str, token: str, run_counter: int) -> dict:
    """The run's runStatus, runType and runLink."""
    resp = session.get(
        f"{base_url.rstrip('/')}/scheduler/runStatus",
        headers=_headers(token),
        params={"runCounter": run_counter},
        timeout=30,
    )
    _raise_for_status(resp)
    return resp.json()


def wait_for_run(
    session,
    base_url: str,
    token: str,
    run_counter: int,
    poll_interval: float = 15,
    timeout: float = 1800,
    log: Callable[[str], None] = print,
    sleep: Callable[[float], None] = time.sleep,
    clock: Callable[[], float] = time.monotonic,
) -> dict:
    """Poll until the run ends. Return its last status; raise if it didn't complete."""
    deadline = clock() + timeout
    last = None
    while True:
        status = run_status(session, base_url, token, run_counter)
        state = status.get("runStatus")
        if state != last:
            log(f"Coalesce run {run_counter}: {state}")
            last = state
        if state in DONE:
            break
        if clock() >= deadline:
            raise CoalesceRunFailed(
                f"Coalesce run {run_counter} still {state} after {timeout:.0f}s: {status.get('runLink')}"
            )
        sleep(poll_interval)
    if state != "completed":
        raise CoalesceRunFailed(f"Coalesce run {run_counter} {state}: {status.get('runLink')}")
    return status


def run_lineage(session, base_url: str, token: str, environment_id: str, run_id: int) -> dict:
    """The tables a run read and built, from Coalesce's own graph.

    ``GET /api/v1/runs/{id}/results`` lists the run's nodes (startRun's runCounter is
    the run's ID). The environment's nodes (``detail=true``) give each one's database,
    schema and table, and its dependencies by storage location and node name. The
    outputs are the run's non-Source nodes that completed; the inputs are what those
    depend on, less the outputs themselves. A Stage node has no ``table``: its table
    is named after the node. Names are used as Coalesce quotes them in its SQL, so
    they match Snowflake's case exactly.

    Returns ``{"account", "inputs", "outputs"}``, the tables as DATABASE.SCHEMA.TABLE,
    each output with the rows the run inserted when Coalesce reports them.
    """
    base = base_url.rstrip("/")
    run = _get(session, f"{base}/api/v1/runs/{run_id}", token)
    results = _get(session, f"{base}/api/v1/runs/{run_id}/results", token).get("data", [])
    nodes = list_nodes(session, base, token, environment_id)
    by_name = {(n.get("locationName"), n.get("name")): n for n in nodes.values()}

    outputs = []
    for result in results:
        node = nodes.get(result.get("nodeID"))
        if not node or node.get("nodeType") == "Source" or result.get("runState") != "complete":
            continue
        rows = [q["rowsInserted"] for q in result.get("queryResults", []) if q.get("rowsInserted") is not None]
        outputs.append((node, sum(rows) if rows else None))
    output_ids = {node["id"] for node, _ in outputs}

    inputs = {}
    for node, _ in outputs:
        for mapping in node.get("metadata", {}).get("sourceMapping", []):
            for dep in mapping.get("dependencies", []):
                upstream = by_name.get((dep.get("locationName"), dep.get("nodeName")))
                if upstream and upstream["id"] not in output_ids:
                    inputs[upstream["id"]] = upstream

    return {
        "account": (run.get("userCredentials") or {}).get("snowflakeAccount"),
        "inputs": sorted(table_name(n) for n in inputs.values()),
        "outputs": [{"name": table_name(n), "rows": rows} for n, rows in outputs],
    }


def list_nodes(session, base_url: str, token: str, environment_id: str) -> dict:
    """Every node deployed to the environment, with its metadata, by ID."""
    nodes, starting_from = {}, None
    while True:
        params = {"detail": "true", "limit": 100}
        if starting_from:
            params["startingFrom"] = starting_from
        page = _get(session, f"{base_url.rstrip('/')}/api/v1/environments/{environment_id}/nodes", token, params)
        for node in page.get("data", []):
            nodes[node["id"]] = node
        starting_from = page.get("next")
        if not starting_from:
            return nodes


def table_name(node: dict) -> str:
    return f"{node['database']}.{node['schema']}.{node.get('table') or node['name']}"


def _get(session, url: str, token: str, params: dict | None = None) -> dict:
    resp = session.get(url, headers=_headers(token), params=params, timeout=30)
    _raise_for_status(resp)
    return resp.json()


def _headers(token: str) -> dict:
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
        "Content-Type": "application/json",
    }


def _raise_for_status(resp) -> None:
    """Raise with Coalesce's own error text, which raise_for_status() drops."""
    if resp.status_code >= 400:
        try:
            error = resp.json().get("error", {})
            detail = f"{error.get('errorString')}: {error.get('errorDetail')}"
        except ValueError:
            detail = resp.text[:500]
        raise CoalesceRunFailed(f"Coalesce API {resp.status_code} on {resp.url}: {detail}")
