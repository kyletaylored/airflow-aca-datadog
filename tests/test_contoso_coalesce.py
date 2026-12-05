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
