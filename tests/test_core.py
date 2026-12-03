from __future__ import annotations

import threading
import time

import pytest

from app.core import (
    OpsService,
    RuleError,
    ScrapeError,
    apply_rules,
    evaluate_round,
    parse_drop_rules,
)
from app.metrics_parse import MetricsParseError, Sample, parse_samples, render_samples


def sample(name, labels, value=1.0):
    return Sample(name=name, labels=dict(labels), value=value)


def series_keys(round_):
    return set(round_.series)


# ---------------------------------------------------------------------------
# Parsing
# ---------------------------------------------------------------------------


def test_parse_labels_quotes_commas_and_metadata():
    payload = """
# HELP http_requests_total requests
# TYPE http_requests_total counter
http_requests_total{job="payments",instance="a",note="a,b \\"quoted\\""} 42
node_cpu_seconds_total{cpu="0",mode="idle"} 1200
process_open_fds 22
"""
    samples = parse_samples(payload)
    assert [s.name for s in samples] == ["http_requests_total", "node_cpu_seconds_total", "process_open_fds"]
    assert samples[0].labels["note"] == 'a,b "quoted"'
    assert samples[0].value == 42
    assert samples[2].labels == {}


def test_parse_rejects_malformed_lines():
    with pytest.raises(MetricsParseError):
        parse_samples("broken_metric{instance=\"a\" 12")
    with pytest.raises(MetricsParseError):
        parse_samples("http_requests_total 42 abc")
    with pytest.raises(MetricsParseError):
        parse_samples("http_requests_total{a=\"1\",a=\"2\"} 1")


def test_render_round_trips():
    samples = [sample("m", {"a": "1", "b": "2"}, 3), sample("n", {}, 4)]
    rendered = render_samples(samples)
    parsed = parse_samples(rendered)
    assert [s.series_key() for s in parsed] == [s.series_key() for s in samples]


# ---------------------------------------------------------------------------
# Drop rules
# ---------------------------------------------------------------------------


def test_parse_drop_rules_forms():
    rules = parse_drop_rules(
        """
# comment
instance
instance, tenant
*: user_id
http_requests_total: session_id
http_*: request_id
"""
    )
    as_dict = {r.metric: r.labels for r in rules}
    # Bare label lines and the explicit glob form merge into one global rule.
    assert as_dict["*"] == ("instance", "tenant", "user_id")
    assert as_dict["http_requests_total"] == ("session_id",)
    assert as_dict["http_*"] == ("request_id",)


def test_parse_drop_rules_trailing_comma_and_invalid():
    rules = parse_drop_rules("instance, tenant,")
    assert rules == (rules[0],) and rules[0].labels == ("instance", "tenant")
    with pytest.raises(RuleError):
        parse_drop_rules("bad metric!, x")
    with pytest.raises(RuleError):
        parse_drop_rules("m: 1notalabel")
    with pytest.raises(RuleError):
        parse_drop_rules("*:")


def test_apply_rules_scoped_and_global():
    rules = parse_drop_rules("*: instance\nhttp_*: user_id\nnode_cpu_seconds_total: cpu")
    a = apply_rules(sample("http_requests_total", {"instance": "a", "user_id": "u", "region": "eu"}), rules)
    assert a.labels == {"region": "eu"}
    b = apply_rules(sample("node_cpu_seconds_total", {"instance": "a", "cpu": "0", "mode": "idle"}), rules)
    assert b.labels == {"mode": "idle"}
    c = apply_rules(sample("other", {"instance": "a", "user_id": "u"}), rules)
    assert c.labels == {"user_id": "u"}


def test_empty_drop_list_is_noop():
    s = sample("m", {"instance": "a"})
    assert apply_rules(s, ()) == s


# ---------------------------------------------------------------------------
# Admission
# ---------------------------------------------------------------------------


def test_collision_after_drop_is_rejected_with_original_labels():
    samples = [
        sample("m", {"instance": "a", "user_id": "u1", "region": "eu"}),
        sample("m", {"instance": "b", "user_id": "u1", "region": "eu"}),
        sample("m", {"instance": "a", "user_id": "u2", "region": "eu"}),
    ]
    rules = parse_drop_rules("instance")
    adm = evaluate_round(samples, rules, [], limit=10)
    assert not adm.accepted
    assert adm.rejection_reason == "collision"
    assert len(adm.conflicts) == 1
    conflict = adm.conflicts[0]
    assert conflict.name == "m"
    assert conflict.labels == (("region", "eu"), ("user_id", "u1"))
    assert conflict.originals == (
        '{instance="a", region="eu", user_id="u1"}',
        '{instance="b", region="eu", user_id="u1"}',
    )


def test_quota_shrinks_only_after_window_turns_over():
    """Dropping a label helps once two dropped rounds occupy the two-round window.

    A single colliding candidate is *rejected* (by policy), so the only way a
    drop list lowers the accounting is by making later rounds re-use the smaller
    series set of rounds published under the same rules.
    """
    service, _ = make_service(limit=6)
    full = [
        sample("http_requests_total", {"path": "/a", "user_id": "u1"}),
        sample("http_requests_total", {"path": "/b", "user_id": "u2"}),
        sample("http_requests_total", {"path": "/c", "user_id": "u3"}),
    ]
    r1 = service.commit(full)
    r2 = service.commit(full)
    assert r1.accepted and r2.accepted and r2.admission.distinct_count == 3

    dropped = service.commit(full, mode="trial", proposed_rules=parse_drop_rules("user_id"))
    assert dropped.accepted  # 3 old full-label series + 3 path-only series <= 6
    assert dropped.admission.distinct_count == 6

    # Rules are now in force: the next round scrapes the raw data again and the
    # drop list applies, but labels remain distinct via path.
    r4 = service.commit(full)
    assert r4.accepted
    r5 = service.commit(full)
    assert r5.accepted
    assert r5.admission.prior_round_seqs == (3, 4)
    assert r5.admission.distinct_count == 3  # window is now path-only rounds
    assert r5.admission.shared_count == 3

    # A tighter limit shows the transition cost: the union of full-label and
    # dropped-label series must still fit during the hand-over.
    transition, _ = make_service(limit=4)
    assert transition.commit(full).accepted
    assert transition.commit(full).accepted
    refused = transition.commit(full, mode="trial", proposed_rules=parse_drop_rules("user_id"))
    assert not refused.accepted
    assert refused.admission.distinct_count == 6  # 3 old + 3 candidate
    assert refused.admission.excess == 2

    # With enough headroom for the hand-over, the window eventually turns over
    # and the accounting shrinks to the dropped label set.
    roomy, _ = make_service(limit=6)
    assert roomy.commit(full).accepted
    assert roomy.commit(full).accepted
    assert roomy.commit(full, mode="trial", proposed_rules=parse_drop_rules("user_id")).accepted
    assert roomy.commit(full).accepted
    assert roomy.commit(full).accepted
    assert roomy.last_published().admission.distinct_count == 3


# ---------------------------------------------------------------------------
# OpsService: publication, quota window, snapshot
# ---------------------------------------------------------------------------


def base_samples():
    return [
        sample("http_requests_total", {"job": "payments", "instance": "a", "user_id": "u1", "region": "eu"}, 1),
        sample("http_requests_total", {"job": "payments", "instance": "a", "user_id": "u2", "region": "eu"}, 2),
        sample("http_requests_total", {"job": "api", "instance": "b", "user_id": "u3", "region": "us"}, 3),
    ]


def make_service(limit=10, scraper=None, payload=None, timeout=5.0):
    calls = {"n": 0}

    def default_scraper(url, _timeout):
        calls["n"] += 1
        return payload or render_samples(base_samples())

    service = OpsService(
        limit=limit,
        sample_url="http://example/metrics",
        scrape_timeout=timeout,
        scraper=scraper or default_scraper,
        sample_base="http://example",
    )
    return service, calls


def test_normal_commit_publishes_and_serves():
    service, calls = make_service(limit=10)
    result = service.commit(base_samples())
    assert result.accepted and result.seq == 1
    served = service.served_samples()
    assert len(served) == 3
    assert service.render_served().count("\n") == 3
    assert service.current_rules() == ()
    meta = service.served_meta()
    assert meta["seq"] == 1 and meta["sample_count"] == 3


def test_quota_window_is_current_plus_two_previous_rounds():
    service, calls = make_service(limit=3)
    r1 = service.commit(base_samples())
    assert r1.accepted
    r2 = service.commit(base_samples())
    assert r2.accepted and r2.admission.shared_count == 3 and r2.admission.prior_count == 3
    r3 = service.commit(base_samples())
    assert r3.accepted
    # A fourth round of the same data would only compare against rounds 2 and 3.
    r4 = service.commit(base_samples())
    assert r4.accepted

    changed = [
        sample("other_metric", {"instance": "a", "user_id": "z1"}),
        sample("other_metric", {"instance": "a", "user_id": "z2"}),
        sample("other_metric", {"instance": "a", "user_id": "z3"}),
    ]
    refused = service.commit(changed)
    assert not refused.accepted
    assert refused.admission.reason == "quota"
    # 3 new + 3 from rounds 3 & 4 (rounds 1 & 2 fell out of the window) = 6
    assert refused.admission.prior_count == 3
    assert refused.admission.distinct_count == 6
    assert refused.admission.excess == 3
    assert refused.admission.prior_round_seqs == (3, 4)
    assert len(refused.admission.overflow_series) == 3


def test_rejected_round_is_not_published_and_does_not_consume_seq():
    service, _ = make_service(limit=3)
    assert service.commit(base_samples()).seq == 1
    refused = service.commit(
        [sample("x", {"a": str(i)}) for i in range(10)]
    )
    assert not refused.accepted
    assert service.served_meta()["seq"] == 1
    assert service.last_published().seq == 1
    accepted = service.commit(base_samples())
    assert accepted.seq == 2


def test_history_keeps_publish_time_labels():
    service, _ = make_service(limit=7)
    r1 = service.commit(base_samples())
    assert r1.accepted and r1.seq == 1
    assert all("instance" in s.labels for s in service.last_published().samples)

    trial = service.commit(base_samples(), mode="trial", proposed_rules=parse_drop_rules("instance"))
    assert trial.accepted and trial.seq == 2
    assert all("instance" not in s.labels for s in service.last_published().samples)
    # Round 1 still carries instance; round 2 carries user_id-only labels.
    history = service.history()
    assert len(history) == 2
    assert all("instance" in s.labels for s in history[0].samples)
    assert all("instance" not in s.labels for s in history[1].samples)

    # Rounds 2 (instance-dropped) and 3 (raw) are the only ones in the quota
    # window: 3 + 3 distinct series, within the limit of 7.
    later = service.commit(base_samples())
    assert later.admission.prior_count == 6
    assert later.admission.shared_count == 3
    assert later.accepted is True
    # After round 3, rounds 2 (instance-dropped) and 3 (raw) are in the window.
    assert later.admission.prior_round_seqs == (1, 2)
    assert later.accepted is True
    # Round 1 has now fallen out of the window, so it is neither counted there
    # nor re-labelled; it keeps the labels it was published with.
    assert all("instance" in s.labels for s in service.history()[0].samples)
    assert all("instance" not in s.labels for s in service.history()[1].samples)


def test_trial_rejection_leaves_rules_and_served_untouched():
    service, _ = make_service(limit=10)
    first = service.commit(base_samples())
    assert first.accepted
    before_metrics = service.render_served()
    before_rules = service.current_rules()

    colliding = [
        sample("m", {"instance": "a", "user_id": "u1", "region": "eu"}),
        sample("m", {"instance": "b", "user_id": "u1", "region": "eu"}),
    ]
    rejected = service.commit(colliding, mode="trial", proposed_rules=parse_drop_rules("instance"))
    assert not rejected.accepted and rejected.admission.reason == "collision"
    assert service.current_rules() == before_rules
    assert service.render_served() == before_metrics
    assert service.served_meta()["seq"] == first.seq
    assert rejected.proposed_rules != rejected.applied_rules


def test_trial_acceptance_switches_rules_and_samples_together():
    service, _ = make_service(limit=10)
    service.commit(base_samples())
    trial = service.commit(base_samples(), mode="trial", proposed_rules=parse_drop_rules("instance"))
    assert trial.accepted
    assert service.current_rules() == parse_drop_rules("instance")
    assert "instance=" not in service.render_served()
    assert service.served_meta()["rules_text"] == "*: instance"


# ---------------------------------------------------------------------------
# OpsService: scrape jobs, fallback, concurrency
# ---------------------------------------------------------------------------


def test_failed_scrape_serves_last_published():
    def scraper(url, timeout):
        raise ScrapeError("boom")

    service, _ = make_service(limit=10, scraper=scraper)
    service.commit(base_samples())
    job = service.start_scrape(mode="normal", retries=0)
    assert service.wait_idle(5)
    job = service.get_job(job.id)
    assert job.status == "failed" and "boom" in job.error
    assert service.served_meta()["seq"] == 1
    assert len(service.served_samples()) == 3
    service.shutdown()


def test_slow_scrape_serves_previous_while_capturing():
    gate = threading.Event()

    def scraper(url, timeout):
        gate.wait(5)
        return render_samples(base_samples())

    service, _ = make_service(limit=10, scraper=scraper)
    service.commit(base_samples())
    job = service.start_scrape()
    time.sleep(0.05)
    current = service.get_job(job.id)
    assert current.status in {"queued", "capturing", "publishing"}
    assert service.served_meta()["seq"] == 1
    gate.set()
    assert service.wait_idle(5)
    assert service.get_job(job.id).status == "accepted"
    assert service.served_meta()["seq"] == 2
    service.shutdown()


def test_concurrent_scrapes_commit_in_publish_order():
    """A slow first capture finishing last must be accounted after the fast one."""
    gate = threading.Event()

    def scraper(url, timeout):
        if url.endswith("/slow/metrics"):
            gate.wait(5)
            return render_samples([sample("slow_metric", {"id": "s"}, 1)])
        return render_samples([sample("fast_metric", {"id": "f"}, 1)])

    service = OpsService(
        limit=2,
        sample_url="http://x/slow/metrics",
        scraper=scraper,
        sample_base="http://x",
    )
    slow = service.start_scrape("normal", retries=0)
    fast = service.start_scrape("normal", retries=0, sample_url="http://x/fast/metrics")
    time.sleep(0.1)
    assert service.get_job(fast.id).status in {"accepted", "capturing", "publishing", "queued"}
    gate.set()
    assert service.wait_idle(5)
    service.shutdown()

    fast_after = service.get_job(fast.id)
    slow_after = service.get_job(slow.id)
    assert fast_after.status == "accepted" and fast_after.result.seq == 1
    assert slow_after.status == "accepted" and slow_after.result.seq == 2
    # The slow capture was submitted first but committed second; history is
    # ordered by publication, not by capture start.
    assert slow_after.result.admission.prior_round_seqs == (1,)
    assert slow_after.result.admission.shared_count == 0
    assert slow_after.result.admission.distinct_count == 2
    assert [r.seq for r in service.history()] == [1, 2]


def test_concurrent_commits_serialize_and_share_quota():
    service, _ = make_service(limit=6)
    service.commit([sample("m", {"i": "1"}), sample("m", {"i": "2"})])

    results = []
    barrier = threading.Barrier(4)

    def run(n):
        barrier.wait()
        results.append(service.commit([sample("m", {"i": str(n)}), sample("m", {"i": "99"})]))

    threads = [threading.Thread(target=run, args=(n,)) for n in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    seqs = sorted(r.seq for r in results if r.accepted)
    assert seqs == [2, 3, 4, 5]
    assert all(r.accepted for r in results)
    # Every commit adds one fresh series; the two-round window keeps the union
    # below the limit, and publication order is reflected in the sequence.
    assert max(r.admission.distinct_count for r in results) <= 6
    service.shutdown()
