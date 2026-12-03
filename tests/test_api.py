from __future__ import annotations

import json

import pytest

from app.core import OpsService
from app.metrics_parse import render_samples
from app.ops_web import create_app
from app.sample_source import create_sample_app, SampleState
from app.store import StateStore


class FakeScraper:
    """In-process scraper wired to the real sample-source Flask app."""

    def __init__(self, state):
        self.state = state
        self.calls = []

    def __call__(self, url, timeout):
        self.calls.append(url)
        status, body = self.state.scrape()
        if status != 200:
            raise RuntimeError(f"HTTP {status}")
        if not body.strip():
            raise RuntimeError("empty payload")
        return body


@pytest.fixture()
def sample_state():
    return SampleState()


@pytest.fixture()
def ops_client(sample_state):
    scraper = FakeScraper(sample_state)
    service = OpsService(limit=8, sample_url="http://sample/metrics", scraper=scraper, sample_base="http://sample")

    # In-process sample-source admin, replacing the HTTP proxy.
    def fake_status(timeout=3.0):
        return sample_state.snapshot()

    def fake_configure(payload, timeout=3.0):
        try:
            sample_state.configure(payload)
        except ValueError as exc:
            from app.core import SampleConfigError

            raise SampleConfigError(str(exc)) from exc
        return sample_state.snapshot()

    service.fetch_sample_status = fake_status
    service.configure_sample = fake_configure

    def fake_reset(timeout=3.0):
        sample_state.__init__()
        return sample_state.snapshot()

    service.reset_sample = fake_reset

    app = create_app(service)
    app.config.update(TESTING=True)
    with app.test_client() as client:
        yield client, service, sample_state
    service.shutdown()


def wait_job(client, job_id, tries=80):
    for _ in range(tries):
        response = client.get(f"/api/scrapes/{job_id}")
        job = response.get_json()["job"]
        if job["status"] in {"accepted", "rejected", "failed"}:
            return job
        client.application.config["service"].wait_idle(0.2)
    raise AssertionError(f"job {job_id} did not finish")


def test_index_and_health(ops_client):
    client, _, _ = ops_client
    assert client.get("/healthz").status_code == 200
    page = client.get("/")
    assert page.status_code == 200
    assert "时序准入控制台" in page.get_data(as_text=True)


def test_normal_scrape_publishes_and_serves(ops_client):
    client, service, _ = ops_client
    response = client.post("/api/scrapes", json={"mode": "normal"})
    assert response.status_code == 202
    job = wait_job(client, response.get_json()["job"]["id"])
    assert job["status"] == "accepted"
    assert job["result"]["seq"] == 1

    served = client.get("/metrics")
    assert served.status_code == 200
    assert served.headers["X-Published-Seq"] == "1"
    assert "http_requests_total" in served.get_data(as_text=True)

    state = client.get("/api/state").get_json()
    assert state["last"]["seq"] == 1
    assert state["quota"]["limit"] == 8


def test_trial_collision_rejected_and_reports_original_labels(ops_client):
    client, service, sample_state = ops_client
    first = client.post("/api/scrapes", json={"mode": "normal"})
    wait_job(client, first.get_json()["job"]["id"])
    before = client.get("/metrics").get_data(as_text=True)

    sample_state.configure(
        {
            "dataset": [
                {"name": "m", "labels": {"instance": "a", "user_id": "u1", "region": "eu"}, "value": 1},
                {"name": "m", "labels": {"instance": "b", "user_id": "u1", "region": "eu"}, "value": 2},
            ]
        }
    )
    trial = client.post("/api/scrapes", json={"mode": "trial", "drop_rules": "instance"})
    job = wait_job(client, trial.get_json()["job"]["id"])
    assert job["status"] == "rejected"
    result = job["result"]
    assert result["admission"]["reason"] == "collision"
    conflict = result["admission"]["conflicts"][0]
    assert conflict["series"] == 'm{region="eu", user_id="u1"}'
    assert 'instance="a"' in conflict["originals"][0]
    assert 'instance="b"' in conflict["originals"][1]
    # Nothing changed: rules and served samples stay as published.
    assert client.get("/metrics").get_data(as_text=True) == before
    assert service.current_rules() == ()


def test_trial_quota_rejection_reports_excess(ops_client):
    client, _, sample_state = ops_client
    first = client.post("/api/scrapes", json={"mode": "normal"})
    wait_job(client, first.get_json()["job"]["id"])

    sample_state.configure(
        {
            "dataset": [
                {"name": "new_metric", "labels": {"shard": str(i)}, "value": i}
                for i in range(12)
            ]
        }
    )
    trial = client.post("/api/scrapes", json={"mode": "trial", "drop_rules": ""})
    job = wait_job(client, trial.get_json()["job"]["id"])
    assert job["status"] == "rejected"
    adm = job["result"]["admission"]
    assert adm["reason"] == "quota"
    # 12 new + 8 prior (default dataset distinct series) = 20, limit 8.
    assert adm["distinct_count"] == 20
    assert adm["excess"] == 12
    assert len(adm["overflow_series"]) <= 100


def test_trial_acceptance_applies_rules_and_payload_atomically(ops_client):
    client, service, sample_state = ops_client
    base = [
        {"name": "http_requests_total", "labels": {"job": "payments", "region": "eu"}, "value": 1},
        {"name": "http_requests_total", "labels": {"job": "api", "region": "us"}, "value": 2},
        {"name": "process_open_fds", "labels": {"service": "payments"}, "value": 3},
    ]
    sample_state.configure({"dataset": base})
    first = client.post("/api/scrapes", json={"mode": "normal"})
    assert wait_job(client, first.get_json()["job"]["id"])["status"] == "accepted"

    noisy = [
        dict(item, labels=dict(item["labels"], request_id=f"r{i}"))
        for i, item in enumerate(base)
    ]
    sample_state.configure({"dataset": noisy})
    trial = client.post("/api/scrapes", json={"mode": "trial", "drop_rules": "request_id"})
    job = wait_job(client, trial.get_json()["job"]["id"])
    assert job["status"] == "accepted"
    assert job["result"]["seq"] == 2
    served = client.get("/metrics").get_data(as_text=True)
    assert "request_id=" not in served
    assert 'job="payments"' in served
    assert "process_open_fds" in served
    assert service.current_rules()[0].metric == "*"
    assert service.current_rules()[0].labels == ("request_id",)
    # Round 1 keeps its request-free labels; the served payload is round 2's.
    assert "request_id" not in json.dumps(
        [s.label_text() for s in service.history()[1].samples]
    )


def test_scrape_waits_while_source_is_slow(ops_client):
    client, service, sample_state = ops_client
    client.post("/api/scrapes", json={"mode": "normal"})
    service.wait_idle(3)
    seq_before = service.served_meta()["seq"]

    sample_state.configure({"delay_ms": 800})
    started = __import__("time").time()
    accepted = client.post("/api/scrapes", json={"mode": "normal"})
    job = wait_job(client, accepted.get_json()["job"]["id"])
    elapsed = __import__("time").time() - started
    assert elapsed >= 0.7
    assert job["status"] == "accepted"
    assert service.served_meta()["seq"] == seq_before + 1


def test_failed_scrape_keeps_serving_previous(ops_client):
    client, service, sample_state = ops_client
    client.post("/api/scrapes", json={"mode": "normal"})
    service.wait_idle(3)
    before = client.get("/metrics").get_data(as_text=True)

    sample_state.configure({"mode": "error"})
    response = client.post("/api/scrapes", json={"mode": "normal"})
    job = wait_job(client, response.get_json()["job"]["id"])
    assert job["status"] == "failed"
    assert "503" in job["error"]
    assert client.get("/metrics").get_data(as_text=True) == before
    assert service.served_meta()["seq"] == 1


def test_garbage_payload_fails_without_publishing(ops_client):
    client, service, sample_state = ops_client
    client.post("/api/scrapes", json={"mode": "normal"})
    service.wait_idle(3)
    sample_state.configure({"mode": "garbage"})
    response = client.post("/api/scrapes", json={"mode": "normal"})
    job = wait_job(client, response.get_json()["job"]["id"])
    assert job["status"] == "failed"
    assert "MetricsParseError" in job["error"] or "parse" in job["error"].lower()
    assert service.served_meta()["seq"] == 1


def test_empty_payload_fails(ops_client):
    client, service, sample_state = ops_client
    client.post("/api/scrapes", json={"mode": "normal"})
    service.wait_idle(3)
    sample_state.configure({"mode": "empty"})
    response = client.post("/api/scrapes", json={"mode": "normal"})
    job = wait_job(client, response.get_json()["job"]["id"])
    assert job["status"] == "failed"
    assert service.served_meta()["seq"] == 1


def test_concurrent_scrapes_from_api_are_published_in_order(ops_client):
    client, service, sample_state = ops_client
    # Two jobs submitted back to back; the slower one is submitted first, so it
    # should receive the later sequence number.
    sample_state.configure({"delay_ms": 300})
    slow = client.post("/api/scrapes", json={"mode": "normal"}).get_json()["job"]["id"]
    sample_state.delay_ms = 0
    fast = client.post("/api/scrapes", json={"mode": "normal"}).get_json()["job"]["id"]
    slow_job = wait_job(client, slow)
    fast_job = wait_job(client, fast)
    assert fast_job["result"]["seq"] == 1
    assert slow_job["result"]["seq"] == 2
    assert [r.seq for r in service.history()] == [1, 2]


def test_invalid_trial_rule_returns_400(ops_client):
    client, _, _ = ops_client
    response = client.post("/api/scrapes", json={"mode": "trial", "drop_rules": "not a label!"})
    assert response.status_code == 400
    valid = client.post("/api/drop-rules/validate", json={"drop_rules": "instance, tenant"})
    assert valid.status_code == 200
    assert valid.get_json()["rules_text"] == "*: instance, tenant"


def test_sample_source_config_validation(ops_client):
    client, _, _ = ops_client
    bad = client.post("/api/sample", json={"dataset": [{"name": "m", "value": "x"}]})
    assert bad.status_code == 400  # sample source rejects the payload as a client error
    ok = client.post("/api/sample", json={"delay_ms": 5, "mode": "ok"})
    assert ok.status_code == 200
    assert ok.get_json()["delay_ms"] == 5


def test_sample_app_direct():
    app = create_sample_app()
    client = app.test_client()
    body = client.get("/metrics").get_data(as_text=True)
    assert "http_requests_total" in body
    assert client.post("/api/config", json={"delay_ms": -1}).status_code == 400
    reset = client.post("/api/reset")
    assert reset.status_code == 200
    assert reset.get_json()["delay_ms"] == 0
    assert reset.get_json()["mode"] == "ok"


def test_ops_proxy_reset_and_status(ops_client):
    client, _, sample_state = ops_client
    sample_state.configure({"delay_ms": 1500, "mode": "error"})
    config = client.post("/api/sample/reset")
    assert config.status_code == 200
    assert config.get_json()["delay_ms"] == 0
    assert config.get_json()["mode"] == "ok"
    status = client.get("/api/sample/status")
    assert status.status_code == 200
    assert status.get_json()["sample_count"] == len(sample_state.dataset)


def test_state_reports_persistence_mode(ops_client):
    client, _, _ = ops_client
    state = client.get("/api/state").get_json()
    assert state["persisted"] is False
    assert state["restored"] is False


def test_restart_over_http_restores_and_serves_without_source(tmp_path):
    """Full HTTP path: publish, restart on the same volume, source stays down."""
    state = SampleState()
    volume = str(tmp_path / "data")

    first = OpsService(
        limit=8,
        sample_url="http://sample/metrics",
        scraper=FakeScraper(state),
        sample_base="http://sample",
        store=StateStore(volume),
    )
    app = create_app(first)
    app.config.update(TESTING=True)
    with app.test_client() as client:
        job_id = client.post("/api/scrapes", json={"mode": "normal"}).get_json()["job"]["id"]
        assert wait_job(client, job_id)["status"] == "accepted"
        body = client.get("/metrics").get_data(as_text=True)
        headers = client.get("/metrics").headers
    first.shutdown()

    def refuse(url, timeout):
        raise RuntimeError("sample source offline")

    second = OpsService(
        limit=8,
        sample_url="http://sample/metrics",
        scraper=refuse,
        sample_base="http://sample",
        store=StateStore(volume),
    )
    restarted = create_app(second)
    restarted.config.update(TESTING=True)
    with restarted.test_client() as client:
        served = client.get("/metrics")
        assert served.get_data(as_text=True) == body
        assert served.headers["X-Published-Seq"] == headers["X-Published-Seq"] == "1"
        assert served.headers["X-Published-At"] == headers["X-Published-At"]
        meta = client.get("/api/state").get_json()
        assert meta["restored"] is True and meta["persisted"] is True
        assert meta["last"]["seq"] == 1
        failed_id = client.post("/api/scrapes", json={"mode": "normal"}).get_json()["job"]["id"]
        assert wait_job(client, failed_id)["status"] == "failed"
        assert client.get("/metrics").get_data(as_text=True) == body
    second.shutdown()
