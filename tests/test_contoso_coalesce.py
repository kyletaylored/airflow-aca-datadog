"""The contoso_coalesce DAG's Coalesce API calls. No Coalesce account is needed."""
from __future__ import annotations

import base64
import os
import sys

import pytest

_DAGS = os.path.join(os.path.dirname(os.path.dirname(__file__)), "airflow", "dags")
if _DAGS not in sys.path:
    sys.path.insert(0, _DAGS)

from contoso_coalesce import coalesce_api  # noqa: E402

PEM = "-----BEGIN PRIVATE KEY-----\nMIIabc\n-----END PRIVATE KEY-----\n"
EXTRA = {
    "account": "myorg-myaccount",
    "warehouse": "COALESCE_WH",
    "database": "CONTOSO_DW",
    "role": "COALESCE_ROLE",
    "private_key_content": base64.b64encode(PEM.encode()).decode(),
}


class _Resp:
    def __init__(self, body, status_code=200, url="https://coalesce.test/x"):
        self._body = body
        self.status_code = status_code
        self.url = url
        self.text = str(body)

    def json(self):
        return self._body


class _Session:
    """Records requests and answers them from a queue."""

    def __init__(self, *responses):
        self.responses = list(responses)
        self.calls = []

    def post(self, url, **kwargs):
        self.calls.append(("POST", url, kwargs))
        return self.responses.pop(0)

    def get(self, url, **kwargs):
        self.calls.append(("GET", url, kwargs))
        return self.responses.pop(0)


def test_credentials_send_the_key_as_pem():
    creds = coalesce_api.snowflake_credentials("COALESCE_SVC", None, EXTRA)
    assert creds == {
        "snowflakeAuthType": "KeyPair",
        "snowflakeUsername": "COALESCE_SVC",
        "snowflakeKeyPairKey": PEM,
        "snowflakeKeyPairPass": "",
        "snowflakeRole": "COALESCE_ROLE",
        "snowflakeWarehouse": "COALESCE_WH",
    }


def test_credentials_take_a_pem_key_as_is():
    creds = coalesce_api.snowflake_credentials("u", "secret", {**EXTRA, "private_key_content": PEM})
    assert creds["snowflakeKeyPairKey"] == PEM
    assert creds["snowflakeKeyPairPass"] == "secret"


def test_start_run_sends_the_job_and_returns_its_counter():
    session = _Session(_Resp({"runCounter": 7}))
    creds = coalesce_api.snowflake_credentials("u", None, EXTRA)
    assert coalesce_api.start_run(session, "https://coalesce.test/", "tok", 2, 1, creds) == 7
    method, url, kwargs = session.calls[0]
    assert (method, url) == ("POST", "https://coalesce.test/scheduler/startRun")
    assert kwargs["headers"]["Authorization"] == "Bearer tok"
    assert kwargs["json"] == {
        "runDetails": {"environmentID": "2", "jobID": "1", "parallelism": 16},
        "userCredentials": creds,
    }


def test_api_errors_carry_coalesces_message():
    session = _Session(_Resp({"error": {"errorString": "Bad token", "errorDetail": "expired"}}, 401))
    with pytest.raises(coalesce_api.CoalesceRunFailed, match="401.*Bad token: expired"):
        coalesce_api.start_run(session, "https://coalesce.test", "tok", 2, 1, {})


def _wait(session, timeout=60):
    clock = iter(range(0, 1000, 15))
    return coalesce_api.wait_for_run(
        session,
        "https://coalesce.test",
        "tok",
        7,
        poll_interval=15,
        timeout=timeout,
        log=lambda _: None,
        sleep=lambda _: None,
        clock=lambda: next(clock),
    )


def test_wait_polls_until_the_run_completes():
    session = _Session(
        _Resp({"runStatus": "waitingToRun"}),
        _Resp({"runStatus": "running"}),
        _Resp({"runStatus": "completed", "runLink": "https://coalesce.test/runs/7"}),
    )
    assert _wait(session)["runStatus"] == "completed"
    assert [c[2]["params"] for c in session.calls] == [{"runCounter": 7}] * 3
    assert session.calls[0][1] == "https://coalesce.test/scheduler/runStatus"


@pytest.mark.parametrize("state", ["failed", "canceled"])
def test_a_run_that_doesnt_complete_fails_the_task(state):
    session = _Session(_Resp({"runStatus": state, "runLink": "https://coalesce.test/runs/7"}))
    with pytest.raises(coalesce_api.CoalesceRunFailed, match=f"run 7 {state}: https://coalesce.test/runs/7"):
        _wait(session)


def test_a_run_that_outlasts_the_timeout_fails_the_task():
    session = _Session(*[_Resp({"runStatus": "running"}) for _ in range(10)])
    with pytest.raises(coalesce_api.CoalesceRunFailed, match="still running after 30s"):
        _wait(session, timeout=30)


def _node(node_id, location, name, node_type="Stage", deps=(), table=None):
    node = {
        "id": node_id,
        "name": name,
        "locationName": location,
        "database": "CONTOSO_DW",
        "schema": location,
        "nodeType": node_type,
        "metadata": {"sourceMapping": [{"dependencies": [{"locationName": loc, "nodeName": n} for loc, n in deps]}]},
    }
    if table:
        node["table"] = table
    return node


# Shaped like a real run of the demo's job: two sources, two stage nodes, one join.
NODES = [
    _node("c", "RAW", "CUSTOMERS", "Source", table="CUSTOMERS"),
    _node("o", "RAW", "ORDERS", "Source", table="ORDERS"),
    _node("sc", "STAGING", "STG_CUSTOMERS", deps=[("RAW", "CUSTOMERS")]),
    _node("so", "STAGING", "STG_ORDERS", deps=[("RAW", "ORDERS")]),
    _node("co", "MART", "CUSTOMER_ORDERS", deps=[("STAGING", "STG_CUSTOMERS"), ("STAGING", "STG_ORDERS")]),
]
RESULTS = [
    {"nodeID": "c", "runState": "complete", "queryResults": [{"name": "Validating Source Exists"}]},
    {"nodeID": "o", "runState": "complete", "queryResults": [{"name": "Validating Source Exists"}]},
    {"nodeID": "sc", "runState": "complete", "queryResults": [{"name": "Truncate"}, {"rowsInserted": 10000}]},
    {"nodeID": "so", "runState": "complete", "queryResults": [{"rowsInserted": 99}]},
    {"nodeID": "co", "runState": "complete", "queryResults": [{"rowsInserted": 99}]},
]


class _ApiSession:
    """Answers GETs by path; the nodes list comes back two at a time."""

    def __init__(self, results=RESULTS, nodes=NODES):
        self.results, self.nodes, self.calls = results, nodes, []

    def get(self, url, params=None, **kwargs):
        self.calls.append((url, params))
        path = url.removeprefix("https://coalesce.test")
        if path == "/api/v1/runs/7":
            return _Resp({"id": 7, "userCredentials": {"snowflakeAccount": "myorg-myaccount"}})
        if path == "/api/v1/runs/7/results":
            return _Resp({"data": self.results})
        if path == "/api/v1/environments/2/nodes":
            ids = [n["id"] for n in self.nodes]
            start = ids.index(params["startingFrom"]) + 1 if params.get("startingFrom") else 0
            page = self.nodes[start : start + 2]
            more = start + 2 < len(self.nodes)
            return _Resp({"data": page, "next": page[-1]["id"] if more else None})
        raise AssertionError(f"unexpected GET {url}")


def test_run_lineage_reads_tables_from_coalesces_graph():
    session = _ApiSession()
    lineage = coalesce_api.run_lineage(session, "https://coalesce.test", "tok", "2", 7)
    assert lineage == {
        "account": "myorg-myaccount",
        "inputs": ["CONTOSO_DW.RAW.CUSTOMERS", "CONTOSO_DW.RAW.ORDERS"],
        "outputs": [
            {"name": "CONTOSO_DW.STAGING.STG_CUSTOMERS", "rows": 10000},
            {"name": "CONTOSO_DW.STAGING.STG_ORDERS", "rows": 99},
            {"name": "CONTOSO_DW.MART.CUSTOMER_ORDERS", "rows": 99},
        ],
    }
    # Every page of nodes, with their metadata.
    node_calls = [p for url, p in session.calls if url.endswith("/nodes")]
    assert len(node_calls) == 3 and all(p["detail"] == "true" for p in node_calls)


def test_run_lineage_counts_an_upstream_node_outside_the_job_as_an_input():
    # A job of just the join: the stage tables it reads are inputs, not outputs.
    session = _ApiSession(results=[RESULTS[4]])
    lineage = coalesce_api.run_lineage(session, "https://coalesce.test", "tok", "2", 7)
    assert lineage["inputs"] == ["CONTOSO_DW.STAGING.STG_CUSTOMERS", "CONTOSO_DW.STAGING.STG_ORDERS"]
    assert [t["name"] for t in lineage["outputs"]] == ["CONTOSO_DW.MART.CUSTOMER_ORDERS"]


def test_run_lineage_leaves_out_nodes_that_didnt_complete():
    results = [*RESULTS[:4], {**RESULTS[4], "runState": "failed"}]
    lineage = coalesce_api.run_lineage(_ApiSession(results=results), "https://coalesce.test", "tok", "2", 7)
    assert "CONTOSO_DW.MART.CUSTOMER_ORDERS" not in [t["name"] for t in lineage["outputs"]]


def test_operator_starts_the_job_and_waits(monkeypatch):
    pytest.importorskip("airflow.sdk")
    from types import SimpleNamespace

    from contoso_coalesce import coalesce_run_operator as mod

    conn = SimpleNamespace(login="COALESCE_SVC", password=None, extra_dejson=EXTRA)
    monkeypatch.setattr(mod.BaseHook, "get_connection", staticmethod(lambda conn_id: conn))
    monkeypatch.setattr(mod.Variable, "get", staticmethod(lambda key: "tok"))
    seen = {}

    def start_run(session, base_url, token, environment_id, job_id, credentials, parallelism):
        seen.update(base_url=base_url, token=token, env=environment_id, job=job_id, creds=credentials)
        return 7

    monkeypatch.setattr(mod.coalesce_api, "start_run", start_run)
    monkeypatch.setattr(mod.coalesce_api, "wait_for_run", lambda *a, **k: {"runStatus": "completed"})
    operator = mod.CoalesceRunOperator(
        task_id="run_coalesce",
        snowflake_conn_id="contoso_snowflake",
        environment_id="2",
        job_id="1",
        base_url="https://coalesce.test",
    )
    assert operator.execute({}) == 7
    assert operator.run_counter == 7
    assert seen["env"] == "2" and seen["job"] == "1" and seen["token"] == "tok"
    assert seen["creds"]["snowflakeKeyPairKey"] == PEM


def test_operator_reports_the_runs_tables_to_openlineage(monkeypatch):
    pytest.importorskip("airflow.providers.openlineage")
    from contoso_coalesce import coalesce_run_operator as mod

    monkeypatch.setattr(mod.Variable, "get", staticmethod(lambda key: "tok"))
    monkeypatch.setattr(
        mod.coalesce_api,
        "run_lineage",
        lambda *a: {
            "account": "MyOrg-MyAccount",
            "inputs": ["CONTOSO_DW.RAW.ORDERS"],
            "outputs": [{"name": "CONTOSO_DW.MART.CUSTOMER_ORDERS", "rows": 99}],
        },
    )
    operator = mod.CoalesceRunOperator(
        task_id="run_coalesce",
        snowflake_conn_id="contoso_snowflake",
        environment_id="2",
        job_id="1",
        base_url="https://coalesce.test",
    )
    assert operator.get_openlineage_facets_on_complete(None).inputs == []  # never ran
    operator.run_counter = 7
    lineage = operator.get_openlineage_facets_on_complete(None)
    assert [(d.namespace, d.name) for d in lineage.inputs] == [
        ("snowflake://myorg-myaccount", "CONTOSO_DW.RAW.ORDERS")
    ]
    (output,) = lineage.outputs
    assert (output.namespace, output.name) == ("snowflake://myorg-myaccount", "CONTOSO_DW.MART.CUSTOMER_ORDERS")
    assert output.outputFacets["outputStatistics"].rowCount == 99
