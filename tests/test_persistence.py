from __future__ import annotations

import json
import threading
import time

import pytest

from app.core import OpsService, PublishError, parse_drop_rules
from app.metrics_parse import render_samples, Sample
from app.store import StateStore, StoreError


def sample(name, labels, value=1.0):
    return Sample(name=name, labels=dict(labels), value=value)


def base_samples():
    return [
        sample("http_requests_total", {"job": "payments", "instance": "a", "user_id": "u1", "region": "eu"}, 1),
        sample("http_requests_total", {"job": "payments", "instance": "a", "user_id": "u2", "region": "eu"}, 2),
        sample("http_requests_total", {"job": "api", "instance": "b", "user_id": "u3", "region": "us"}, 3),
    ]


class RecordingScraper:
    def __init__(self, payload=None):
        self.calls = 0
        self.payload = payload or render_samples(base_samples())

    def __call__(self, url, timeout):
        self.calls += 1
        return self.payload


def make_service(tmp_path, limit=10, scraper=None):
    store = StateStore(str(tmp_path / "data"))
    return OpsService(
        limit=limit,
        sample_url="http://example/metrics",
        scraper=scraper or RecordingScraper(),
        sample_base="http://example",
        store=store,
    )


# ---------------------------------------------------------------------------
# StateStore: framing and crash safety
# ---------------------------------------------------------------------------


def test_store_round_trips_last_complete_record(tmp_path):
    store = StateStore(str(tmp_path / "data"))
    assert store.load() is None
    store.append({"seq": 1, "marker": "a"})
    store.append({"seq": 2, "marker": "b"})
    assert store.load() == {"seq": 2, "marker": "b"}


def test_store_ignores_and_truncates_torn_tail(tmp_path):
    store = StateStore(str(tmp_path / "data"))
    store.append({"seq": 1, "marker": "complete"})
    with open(store.path, "ab") as handle:
        handle.write(b"deadbeef " + json.dumps({"version": 1, "state": {"seq": 2}}).encode()[:20])
        handle.flush()
    assert store.load() == {"seq": 1, "marker": "complete"}
    # The torn fragment is gone, so the next append starts on a clean line.
    with open(store.path, "rb") as handle:
        assert handle.read().endswith(b"\n")
    store.append({"seq": 2, "marker": "next"})
    assert store.load() == {"seq": 2, "marker": "next"}


def test_store_ignores_bad_checksum_with_complete_line(tmp_path):
    store = StateStore(str(tmp_path / "data"))
    store.append({"seq": 1})
    with open(store.path, "ab") as handle:
        handle.write(b"0" * 64 + b' {"version":1,"state":{"seq":99}}\n')
    assert store.load() == {"seq": 1}


def test_store_surfaces_unwritable_directory(tmp_path):
    blocker = tmp_path / "not-a-dir"
    blocker.write_text("x")
    store = StateStore(str(blocker / "data"))
    with pytest.raises(StoreError):
        store.append({"seq": 1})


def test_second_store_on_same_directory_is_refused(tmp_path):
    first = StateStore(str(tmp_path / "data"))
    first.append({"seq": 1})
    with pytest.raises(StoreError):
        StateStore(str(tmp_path / "data"))
    first.close()
    replacement = StateStore(str(tmp_path / "data"))
    assert replacement.load() == {"seq": 1}
    replacement.close()


# ---------------------------------------------------------------------------
# Restart recovery
# ---------------------------------------------------------------------------


def test_restart_restores_sequence_rules_history_and_served(tmp_path):
    scraper = RecordingScraper()
    first = make_service(tmp_path, limit=8, scraper=scraper)
    assert first.commit(base_samples()).seq == 1
    trial = first.commit(base_samples(), mode="trial", proposed_rules=parse_drop_rules("instance"))
    assert trial.accepted and trial.seq == 2
    served_before = first.render_served()
    published_at = first.served_meta()["published_at"]
    first.shutdown()

    restarted_scraper = RecordingScraper()
    second = make_service(tmp_path, limit=8, scraper=restarted_scraper)
    # Restoring never scrapes the sample source.
    assert restarted_scraper.calls == 0
    assert second.served_meta()["seq"] == 2
    assert second.served_meta()["published_at"] == published_at
    assert second.served_meta()["sample_count"] == 3
    assert second.render_served() == served_before
    assert second.current_rules() == parse_drop_rules("instance")
    history = second.history()
    assert [r.seq for r in history] == [1, 2]
    # The old round keeps the labels it was admitted with.
    assert all("instance" in s.labels for s in history[0].samples)
    assert all("instance" not in s.labels for s in history[1].samples)
    second.shutdown()


def test_restart_continues_sequence_and_counts_restored_rounds(tmp_path):
    first = make_service(tmp_path, limit=3)
    assert first.commit(base_samples()).seq == 1
    assert first.commit(base_samples()).seq == 2
    first.shutdown()

    second = make_service(tmp_path, limit=3)
    same = second.commit(base_samples())
    assert same.accepted and same.seq == 3
    assert same.admission.prior_round_seqs == (1, 2)
    assert same.admission.shared_count == 3
    assert same.admission.distinct_count == 3

    changed = second.commit(
        [sample("other_metric", {"instance": "a", "user_id": f"z{i}"}) for i in range(3)]
    )
    assert not changed.accepted
    assert changed.admission.prior_round_seqs == (2, 3)
    second.shutdown()

    third = make_service(tmp_path, limit=3)
    assert third.served_meta()["seq"] == 3
    assert third.commit(base_samples()).seq == 4
    third.shutdown()


def test_restart_after_torn_write_restores_only_full_commit(tmp_path):
    first = make_service(tmp_path, limit=10)
    assert first.commit(base_samples()).seq == 1
    store = first._store  # noqa: SLF001 - inspecting the test's own journal
    with open(store.path, "ab") as handle:
        handle.write(b'f' * 64 + b' {"version":1,"state":{"seq":2')
        handle.flush()
        handle.flush()
    first.shutdown()

    second = make_service(tmp_path, limit=10)
    assert second.served_meta()["seq"] == 1
    assert [r.seq for r in second.history()] == [1]
    # The next publication continues after the last complete commit.
    assert second.commit(base_samples()).seq == 2
    second.shutdown()

    third = make_service(tmp_path, limit=10)
    assert third.served_meta()["seq"] == 2
    third.shutdown()


# ---------------------------------------------------------------------------
# Write failure
# ---------------------------------------------------------------------------


class FailingStore(StateStore):
    def __init__(self, data_dir):
        super().__init__(data_dir)
        self.fail = False

    def append(self, state):
        if self.fail:
            raise StoreError("disk full (injected)")
        super().append(state)


def test_failed_write_leaves_previous_state_untouched(tmp_path):
    store = FailingStore(str(tmp_path / "data"))
    service = OpsService(limit=10, sample_url="http://example/metrics", store=store)
    assert service.commit(base_samples()).seq == 1
    before_served = service.render_served()
    before_rules = service.current_rules()
    before_history = [r.seq for r in service.history()]

    store.fail = True
    with pytest.raises(PublishError):
        service.commit(base_samples())
    with pytest.raises(PublishError):
        service.commit(base_samples(), mode="trial", proposed_rules=parse_drop_rules("instance"))

    assert service.served_meta()["seq"] == 1
    assert service.render_served() == before_served
    assert service.current_rules() == before_rules == ()
    assert [r.seq for r in service.history()] == before_history
    # The hole in sequence space is not reused; the next success is #2.
    store.fail = False
    assert service.commit(base_samples()).seq == 2
    service.shutdown()


class FailOnceStore(StateStore):
    def __init__(self, data_dir):
        super().__init__(data_dir)
        self.fail_next = False

    def append(self, state):
        if self.fail_next:
            self.fail_next = False
            raise StoreError("simulated power loss")
        super().append(state)


def test_publish_failure_in_job_is_reported_as_failed(tmp_path):
    store = FailOnceStore(str(tmp_path / "data"))
    service = OpsService(limit=10, sample_url="http://example/metrics", scraper=RecordingScraper(), store=store)
    ok = service.start_scrape()
    assert service.wait_idle(5)
    assert service.get_job(ok.id).status == "accepted"

    store.fail_next = True
    failed = service.start_scrape(mode="trial", drop_rules_text="instance")
    assert service.wait_idle(5)
    job = service.get_job(failed.id)
    assert job.status == "failed"
    assert "persist failed" in job.error
    assert service.served_meta()["seq"] == 1
    assert service.current_rules() == ()
    assert "instance=" in service.render_served()
    assert [r.seq for r in service.history()] == [1]

    # The following round still publishes, continuing from #1 under the old rules.
    again = service.start_scrape()
    assert service.wait_idle(5)
    assert service.get_job(again.id).result.seq == 2
    service.shutdown()


def test_rejected_round_does_not_write_journal(tmp_path):
    service = make_service(tmp_path, limit=3)
    service.commit(base_samples())
    size = service._store.path and __import__("os").path.getsize(service._store.path)  # noqa: SLF001
    refused = service.commit([sample("x", {"a": str(i)}) for i in range(10)])
    assert not refused.accepted
    assert __import__("os").path.getsize(service._store.path) == size  # noqa: SLF001
    service.shutdown()


# ---------------------------------------------------------------------------
# Serving while a journal write is in flight
# ---------------------------------------------------------------------------


class GatedStore(StateStore):
    def __init__(self, data_dir):
        super().__init__(data_dir)
        self.entered = threading.Event()
        self.release = threading.Event()
        self.block = False

    def append(self, state):
        if self.block:
            self.entered.set()
            assert self.release.wait(10), "gate was never released"
        super().append(state)


def test_metrics_serves_previous_round_while_write_is_slow(tmp_path):
    scraper = RecordingScraper()
    store = GatedStore(str(tmp_path / "data"))
    service = OpsService(limit=10, sample_url="http://example/metrics", scraper=scraper, store=store)
    assert service.commit(base_samples()).seq == 1
    previous = service.render_served()
    previous_meta = service.served_meta()

    store.block = True
    first_job = service.start_scrape()
    assert store.entered.wait(5), "first publish never reached the disk write"

    # /metrics must still answer immediately with the last published round.
    served: dict = {}

    def read_served():
        served["body"] = service.render_served()
        served["meta"] = service.served_meta()

    reader = threading.Thread(target=read_served)
    reader.start()
    reader.join(2)
    assert not reader.is_alive(), "served snapshot was blocked by the disk write"
    assert served["body"] == previous
    assert served["meta"]["seq"] == previous_meta["seq"]

    # Another scrape can still be captured while the writer waits on disk.
    calls_before = scraper.calls
    second_job = service.start_scrape()
    deadline = time.time() + 5
    while scraper.calls == calls_before and time.time() < deadline:
        time.sleep(0.01)
    assert scraper.calls > calls_before
    # The second job advanced through capture and is waiting to commit.
    assert service.get_job(second_job.id) is not None

    store.block = False
    store.release.set()
    assert service.wait_idle(10)
    assert service.get_job(first_job.id).status == "accepted"
    assert service.get_job(second_job.id).status == "accepted"
    assert service.served_meta()["seq"] == 3
    assert [r.seq for r in service.history()] == [1, 2, 3]
    service.shutdown()


def test_restart_restores_served_payload_while_sample_source_is_down(tmp_path):
    """The restored snapshot is served even when no sample source is reachable."""
    first = make_service(tmp_path, limit=10)
    first.commit(base_samples())
    expected = first.render_served()
    expected_meta = first.served_meta()
    first.shutdown()

    def dead(url, timeout):
        raise OSError("source is gone")

    second = OpsService(
        limit=10,
        sample_url="http://nowhere/metrics",
        scraper=dead,
        sample_base="http://nowhere",
        store=StateStore(str(tmp_path / "data")),
    )
    assert second.render_served() == expected
    assert second.served_meta()["seq"] == expected_meta["seq"]
    assert second.served_meta()["published_at"] == expected_meta["published_at"]
    assert second.current_rules() == ()
    # A failed scrape now leaves the restored round in place.
    job = second.start_scrape(retries=0)
    assert second.wait_idle(5)
    assert second.get_job(job.id).status == "failed"
    assert second.render_served() == expected
    second.shutdown()
