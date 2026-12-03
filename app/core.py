from __future__ import annotations

import fnmatch
import json
import logging
import re
import threading
import time
import urllib.error
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Sequence, Tuple

from .metrics_parse import MetricsParseError, Sample, parse_samples, render_samples
from .store import StateStore, StoreError

LABEL_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
METRIC_PATTERN_RE = re.compile(r"^[A-Za-z_:*?\[\]0-9-]+$")


class ScrapeError(RuntimeError):
    """The sample source could not produce a usable exposition payload."""


class SampleConfigError(ScrapeError):
    """The sample source rejected a configuration payload (a client error)."""


class RuleError(ValueError):
    """A drop-list could not be parsed."""


class PublishError(RuntimeError):
    """An admitted round could not be written to the data volume."""


# ---------------------------------------------------------------------------
# Drop rules
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class DropRule:
    """Drop ``labels`` from every series whose metric name matches ``metric``.

    ``metric`` is an fnmatch/glob pattern; ``*`` means every metric.  Rules only
    affect future rounds -- published rounds keep the labels they were admitted
    with.
    """

    metric: str
    labels: Tuple[str, ...]


RuleSet = Tuple[DropRule, ...]


def _split_label_list(raw: str, lineno: int) -> List[str]:
    parts = [p.strip() for p in raw.replace(" ", ",").split(",")]
    labels = [p for p in parts if p]
    if not labels:
        raise RuleError(f"line {lineno}: no label names given")
    for label in labels:
        if not LABEL_RE.match(label):
            raise RuleError(f"line {lineno}: invalid label name {label!r}")
    return labels


def parse_drop_rules(text: str) -> RuleSet:
    """Parse a drop list.

    Accepted line forms (blank lines and ``#`` comments are ignored)::

        instance                         # drop ``instance`` on every metric
        instance, tenant                 # drop both, on every metric
        *: instance                      # explicit global form
        http_requests_total: user_id     # scoped to one metric
        http_requests_total user_id      # same, whitespace form
        http_*: session_id               # glob metric selector

    Duplicate rules are merged.  Labels that do not occur are silently no-ops.
    """
    merged: Dict[str, List[str]] = {}
    for lineno, raw in enumerate(text.splitlines(), start=1):
        line = raw.split("#", 1)[0].strip()
        if not line:
            continue
        if ":" in line:
            metric, rest = line.split(":", 1)
            metric = metric.strip()
            labels = _split_label_list(rest, lineno)
        else:
            tokens = line.split()
            if len(tokens) == 1 or any("," in t for t in tokens):
                # A bare label list (``instance`` / ``instance, tenant``)
                # applies to every metric.
                metric = "*"
                labels = _split_label_list(" ".join(tokens), lineno)
            elif len(tokens) == 2:
                metric, labels = tokens[0], _split_label_list(tokens[1], lineno)
            else:
                metric = tokens[0]
                labels = _split_label_list(" ".join(tokens[1:]), lineno)
        if not metric:
            raise RuleError(f"line {lineno}: empty metric selector")
        if not METRIC_PATTERN_RE.match(metric):
            raise RuleError(f"line {lineno}: invalid metric selector {metric!r}")
        bucket = merged.setdefault(metric, [])
        for label in labels:
            if label not in bucket:
                bucket.append(label)
    return tuple(DropRule(metric=m, labels=tuple(sorted(v))) for m, v in sorted(merged.items()))


def rules_to_text(rules: RuleSet) -> str:
    if not rules:
        return ""
    return "\n".join(f"{r.metric}: {', '.join(r.labels)}" for r in rules)


def apply_rules(sample: Sample, rules: RuleSet) -> Sample:
    if not rules:
        return sample
    dropped: List[str] = []
    for rule in rules:
        if fnmatch.fnmatchcase(sample.name, rule.metric):
            dropped.extend(rule.labels)
    if not dropped:
        return sample
    kept = {k: v for k, v in sample.labels.items() if k not in dropped}
    return Sample(name=sample.name, labels=kept, value=sample.value)


# ---------------------------------------------------------------------------
# Admission
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class Conflict:
    name: str
    labels: Tuple[Tuple[str, str], ...]  # effective labels after the drop list
    originals: Tuple[str, ...]  # original sample label sets, as scraped

    @property
    def label_text(self) -> str:
        if not self.labels:
            return "{}"
        return "{" + ", ".join(f'{k}="{v}"' for k, v in self.labels) + "}"


@dataclass(frozen=True)
class Admission:
    accepted: bool
    limit: int
    current_count: int
    prior_count: int
    shared_count: int
    distinct_count: int
    excess: int
    conflicts: Tuple[Conflict, ...]
    effective_samples: Tuple[Sample, ...]
    prior_round_seqs: Tuple[int, ...]
    overflow_series: Tuple[Tuple[str, Tuple[Tuple[str, str], ...]], ...] = ()

    @property
    def rejection_reason(self) -> Optional[str]:
        if self.accepted:
            return None
        if self.conflicts:
            return "collision"
        if self.excess:
            return "quota"
        return None

    # Short alias used by callers and the UI.
    reason = rejection_reason

    def to_dict(self, preview_limit: int = 100) -> dict:
        preview = [
            {
                "name": s.name,
                "labels": dict(s.labels),
                "label_text": s.label_text(),
                "value": s.value,
            }
            for s in self.effective_samples[:preview_limit]
        ]
        return {
            "accepted": self.accepted,
            "reason": self.rejection_reason,
            "limit": self.limit,
            "current_count": self.current_count,
            "prior_count": self.prior_count,
            "shared_count": self.shared_count,
            "distinct_count": self.distinct_count,
            "excess": self.excess,
            "prior_round_seqs": list(self.prior_round_seqs),
            "conflicts": [
                {
                    "name": c.name,
                    "series": f"{c.name}{c.label_text}",
                    "originals": list(c.originals),
                }
                for c in self.conflicts
            ],
            "overflow_series": [
                {"name": name, "labels": dict(labels), "label_text": _label_text(labels)}
                for name, labels in self.overflow_series[:preview_limit]
            ],
            "effective_samples": preview,
            "effective_count": len(self.effective_samples),
        }


def _label_text(labels: Sequence[Tuple[str, str]]) -> str:
    if not labels:
        return "{}"
    return "{" + ", ".join(f'{k}="{v}"' for k, v in labels) + "}"


def _series_key(sample: Sample) -> Tuple[str, Tuple[Tuple[str, str], ...]]:
    return (sample.name, tuple(sorted(sample.labels.items())))


def evaluate_round(samples: Sequence[Sample], rules: RuleSet, history: Sequence["PublishedRound"], limit: int) -> Admission:
    """Evaluate one candidate round against rule set and published history.

    Identity is metric name plus the *effective* label set after the drop list.
    Quota is the number of distinct series in the candidate round plus the two
    most recently published rounds; historical rounds carry the labels they had
    when they were published (they are never re-labelled by a later drop list).
    """
    effective = tuple(apply_rules(s, rules) for s in samples)

    groups: Dict[Tuple[str, Tuple[Tuple[str, str], ...]], List[Sample]] = {}
    for original, transformed in zip(samples, effective):
        groups.setdefault(_series_key(transformed), []).append(original)
    conflicts = tuple(
        Conflict(
            name=key[0],
            labels=key[1],
            originals=tuple(s.label_text() for s in group),
        )
        for key, group in sorted(groups.items())
        if len(group) > 1
    )

    current_series = set(groups.keys())
    prior_rounds = list(history[-2:])
    prior_series = set()
    for round_ in prior_rounds:
        prior_series.update(round_.series)
    distinct = current_series | prior_series
    excess = max(0, len(distinct) - limit)
    accepted = not conflicts and excess == 0
    overflow = tuple(sorted(distinct - prior_series)) if excess else ()
    return Admission(
        accepted=accepted,
        limit=limit,
        current_count=len(current_series),
        prior_count=len(prior_series),
        shared_count=len(current_series & prior_series),
        distinct_count=len(distinct),
        excess=excess,
        conflicts=conflicts,
        effective_samples=effective,
        prior_round_seqs=tuple(r.seq for r in prior_rounds),
        overflow_series=overflow,
    )


# ---------------------------------------------------------------------------
# Published rounds and commit
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class PublishedRound:
    seq: int
    published_at: float
    mode: str  # "normal" | "trial"
    rules: RuleSet
    samples: Tuple[Sample, ...]  # effective samples, frozen at publish time
    series: frozenset
    admission: Admission
    scraped_count: int

    def to_dict(self, preview_limit: int = 100) -> dict:
        return {
            "seq": self.seq,
            "published_at": self.published_at,
            "mode": self.mode,
            "rules": [{"metric": r.metric, "labels": list(r.labels)} for r in self.rules],
            "rules_text": rules_to_text(self.rules),
            "scraped_count": self.scraped_count,
            "distinct_count": len(self.series),
            "admission": self.admission.to_dict(preview_limit=preview_limit),
            "samples": [
                {"name": s.name, "labels": dict(s.labels), "label_text": s.label_text(), "value": s.value}
                for s in self.samples[:preview_limit]
            ],
            "sample_count": len(self.samples),
        }


@dataclass(frozen=True)
class CommitResult:
    accepted: bool
    mode: str
    seq: Optional[int]
    admission: Admission
    applied_rules: RuleSet
    proposed_rules: RuleSet
    published_at: Optional[float]
    scraped_count: int

    def to_dict(self, preview_limit: int = 100) -> dict:
        return {
            "accepted": self.accepted,
            "mode": self.mode,
            "seq": self.seq,
            "published_at": self.published_at,
            "applied_rules": [{"metric": r.metric, "labels": list(r.labels)} for r in self.applied_rules],
            "applied_rules_text": rules_to_text(self.applied_rules),
            "proposed_rules": [{"metric": r.metric, "labels": list(r.labels)} for r in self.proposed_rules],
            "proposed_rules_text": rules_to_text(self.proposed_rules),
            "admission": self.admission.to_dict(preview_limit=preview_limit),
        }


# ---------------------------------------------------------------------------
# Journal serialization
# ---------------------------------------------------------------------------


def _rules_record(rules: RuleSet) -> List[dict]:
    return [{"metric": r.metric, "labels": list(r.labels)} for r in rules]


def _rules_from_record(records) -> RuleSet:
    out: List[DropRule] = []
    for item in records or ():
        if not isinstance(item, dict):
            raise ValueError("drop rule record must be an object")
        metric = item["metric"]
        labels = item["labels"]
        if not isinstance(metric, str) or not isinstance(labels, (list, tuple)):
            raise ValueError("malformed drop rule record")
        for label in labels:
            if not isinstance(label, str) or not LABEL_RE.match(label):
                raise ValueError(f"invalid persisted label name {label!r}")
        out.append(DropRule(metric=metric, labels=tuple(str(x) for x in labels)))
    return tuple(out)


def _sample_record(sample: Sample) -> dict:
    return {"name": sample.name, "labels": dict(sample.labels), "value": sample.value}


def _sample_from_record(record) -> Sample:
    if not isinstance(record, dict):
        raise ValueError("sample record must be an object")
    name = record["name"]
    labels = record.get("labels") or {}
    if not isinstance(name, str) or not isinstance(labels, dict):
        raise ValueError("malformed sample record")
    value = record["value"]
    # Preserve ints as ints so a restored /metrics payload renders byte-for-byte
    # like the one that was published.
    if not isinstance(value, (int, float)) or isinstance(value, bool):
        raise ValueError("sample value must be numeric")
    return Sample(name=name, labels={str(k): str(v) for k, v in labels.items()}, value=value)


def _admission_record(admission: Admission) -> dict:
    return {
        "accepted": admission.accepted,
        "limit": admission.limit,
        "current_count": admission.current_count,
        "prior_count": admission.prior_count,
        "shared_count": admission.shared_count,
        "distinct_count": admission.distinct_count,
        "excess": admission.excess,
        "prior_round_seqs": list(admission.prior_round_seqs),
        "conflicts": [
            {"name": c.name, "labels": [list(pair) for pair in c.labels], "originals": list(c.originals)}
            for c in admission.conflicts
        ],
        "overflow_series": [
            {"name": name, "labels": [list(pair) for pair in labels]}
            for name, labels in admission.overflow_series
        ],
    }


def _admission_from_record(record, samples: Sequence[Sample]) -> Admission:
    if not isinstance(record, dict):
        raise ValueError("admission record must be an object")
    conflicts = tuple(
        Conflict(
            name=str(c["name"]),
            labels=tuple((str(k), str(v)) for k, v in c["labels"]),
            originals=tuple(str(o) for o in c.get("originals", ())),
        )
        for c in record.get("conflicts") or ()
    )
    overflow = tuple(
        (str(item["name"]), tuple((str(k), str(v)) for k, v in item.get("labels") or ()))
        for item in record.get("overflow_series") or ()
    )
    return Admission(
        accepted=bool(record["accepted"]),
        limit=int(record["limit"]),
        current_count=int(record["current_count"]),
        prior_count=int(record["prior_count"]),
        shared_count=int(record["shared_count"]),
        distinct_count=int(record["distinct_count"]),
        excess=int(record["excess"]),
        conflicts=conflicts,
        effective_samples=tuple(samples),
        prior_round_seqs=tuple(int(x) for x in record.get("prior_round_seqs") or ()),
        overflow_series=overflow,
    )


def _round_record(round_: PublishedRound) -> dict:
    return {
        "seq": round_.seq,
        "published_at": round_.published_at,
        "mode": round_.mode,
        "rules": _rules_record(round_.rules),
        "scraped_count": round_.scraped_count,
        "admission": _admission_record(round_.admission),
        "samples": [_sample_record(s) for s in round_.samples],
    }


def _round_from_record(record) -> PublishedRound:
    if not isinstance(record, dict):
        raise ValueError("round record must be an object")
    samples = tuple(_sample_from_record(item) for item in record["samples"])
    admission = _admission_from_record(record["admission"], samples)
    return PublishedRound(
        seq=int(record["seq"]),
        published_at=float(record["published_at"]),
        mode=str(record["mode"]),
        rules=_rules_from_record(record.get("rules")),
        samples=samples,
        series=frozenset(_series_key(s) for s in samples),
        admission=admission,
        scraped_count=int(record.get("scraped_count", len(samples))),
    )


# ---------------------------------------------------------------------------
# Default scraper
# ---------------------------------------------------------------------------


def default_scrape(url: str, timeout: float) -> str:
    request = urllib.request.Request(url, headers={"Accept": "text/plain"})
    try:
        with urllib.request.urlopen(request, timeout=timeout) as response:
            status = getattr(response, "status", 200)
            body = response.read().decode("utf-8", errors="replace")
    except urllib.error.URLError as exc:
        raise ScrapeError(f"scrape {url} failed: {exc}") from exc
    except TimeoutError as exc:
        raise ScrapeError(f"scrape {url} timed out after {timeout}s") from exc
    if status != 200:
        raise ScrapeError(f"scrape {url} returned HTTP {status}")
    if not body.strip():
        raise ScrapeError(f"scrape {url} returned an empty payload")
    return body


# ---------------------------------------------------------------------------
# Service: jobs, commit ordering, published snapshot
# ---------------------------------------------------------------------------


@dataclass
class ScrapeJob:
    id: str
    mode: str
    rules_text: Optional[str]
    status: str = "queued"
    created_at: float = field(default_factory=time.time)
    started_at: Optional[float] = None
    finished_at: Optional[float] = None
    error: Optional[str] = None
    scraped_count: int = 0
    result: Optional[CommitResult] = None
    attempts: int = 0

    TERMINAL = {"accepted", "rejected", "failed"}

    def to_dict(self, preview_limit: int = 100) -> dict:
        return {
            "id": self.id,
            "mode": self.mode,
            "status": self.status,
            "rules_text": self.rules_text,
            "created_at": self.created_at,
            "started_at": self.started_at,
            "finished_at": self.finished_at,
            "error": self.error,
            "scraped_count": self.scraped_count,
            "attempts": self.attempts,
            "result": self.result.to_dict(preview_limit=preview_limit) if self.result else None,
        }


class OpsService:
    """Owns the drop rules, published history and the external /metrics snapshot.

    Commits are serialized by ``_lock``; the round sequence number is assigned
    at commit time, so concurrent scrapes are accounted for in publish order
    regardless of which capture started or finished first.

    When a :class:`~app.store.StateStore` is supplied, every accepted round is
    journaled before it is acknowledged.  The served snapshot is only swapped
    after the record is durable: a failed write leaves the round unpublished,
    the rules untouched and the previous samples on /metrics.  On startup the
    last complete record is restored (sequence, rules, history and served
    samples); no scrape is started automatically.
    """

    def __init__(
        self,
        limit: int,
        sample_url: str,
        scrape_timeout: float = 5.0,
        scraper=None,
        max_workers: int = 4,
        history_limit: int = 100,
        sample_base: Optional[str] = None,
        store: Optional[StateStore] = None,
    ) -> None:
        if limit < 1:
            raise ValueError("series limit must be >= 1")
        self._limit = int(limit)
        self._sample_url = sample_url
        self._scrape_timeout = float(scrape_timeout)
        self._scraper = scraper or default_scrape
        self._sample_base = sample_base or _derive_base(sample_url)
        self._history_limit = max(3, history_limit)
        self._store = store
        self._lock = threading.RLock()  # publication ordering (briefly held around the journal write)
        self._jobs_lock = threading.RLock()  # job bookkeeping, never held while writing to disk
        self._serve_lock = threading.Lock()
        self._idle = threading.Condition(self._jobs_lock)
        self._rules: RuleSet = ()
        self._history: List[PublishedRound] = []
        self._last: Optional[PublishedRound] = None
        self._seq = 0
        self._jobs: Dict[str, ScrapeJob] = {}
        self._active = 0
        self._executor = ThreadPoolExecutor(max_workers=max_workers, thread_name_prefix="scrape")
        self._restored = False
        self.restore()

    # -- persistence --------------------------------------------------------

    def _persist_locked(self, state: dict) -> None:
        if self._store is not None:
            self._store.append(state)

    def restore(self) -> Optional[PublishedRound]:
        """Restore sequence, rules, history and served samples from the volume.

        Only fully committed records are considered.  A corrupt or unreadable
        journal is not fatal: the service starts empty and new publications
        will append a complete record again.  No scrape is triggered here.
        """
        with self._lock:
            if self._store is None:
                self._restored = True
                return self._last
            try:
                state = self._store.load()
            except StoreError as exc:
                logging.getLogger(__name__).error("state restore failed: %s", exc)
                state = None
            if state:
                try:
                    history = [_round_from_record(r) for r in state.get("history") or ()]
                    rules = _rules_from_record(state.get("rules"))
                    seq = int(state.get("seq") or 0)
                    last_seq = state.get("last_seq")
                    if history and max(r.seq for r in history) > seq:
                        seq = max(r.seq for r in history)
                    last: Optional[PublishedRound] = None
                    if last_seq is not None:
                        match = [r for r in history if r.seq == int(last_seq)]
                        if not match:
                            raise ValueError(f"journal names served round #{last_seq} that is missing")
                        last = match[-1]
                    elif history:
                        last = history[-1]
                    if not rules and last is not None:
                        rules = last.rules
                except (KeyError, TypeError, ValueError) as exc:
                    logging.getLogger(__name__).error("state restore rejected malformed record: %s", exc)
                else:
                    self._history = history
                    self._rules = rules
                    self._seq = seq
                    self._last = last
            self._restored = True
            return self._last

    # -- public state -------------------------------------------------------

    @property
    def limit(self) -> int:
        return self._limit

    @property
    def sample_url(self) -> str:
        return self._sample_url

    @property
    def sample_base(self) -> str:
        return self._sample_base

    def current_rules(self) -> RuleSet:
        with self._serve_lock:
            return self._rules

    def last_published(self) -> Optional[PublishedRound]:
        with self._serve_lock:
            return self._last

    def history(self) -> List[PublishedRound]:
        with self._serve_lock:
            return list(self._history)

    def quota_preview(self) -> dict:
        """What the next round would share with the two most recent rounds."""
        with self._serve_lock:
            prior_rounds = self._history[-2:]
            series_map: Dict[Tuple, List[int]] = {}
            for round_ in prior_rounds:
                for key in round_.series:
                    series_map.setdefault(key, []).append(round_.seq)
            entries = [
                {
                    "name": key[0],
                    "labels": dict(key[1]),
                    "label_text": _label_text(key[1]),
                    "rounds": sorted(set(seqs)),
                }
                for key, seqs in sorted(series_map.items())
            ]
            return {
                "limit": self._limit,
                "occupied": len(series_map),
                "remaining": max(0, self._limit - len(series_map)),
                "round_seqs": [r.seq for r in prior_rounds],
                "series": entries,
            }

    def served_samples(self) -> Tuple[Sample, ...]:
        with self._serve_lock:
            last = self._last
        return last.samples if last else ()

    def served_meta(self) -> dict:
        with self._serve_lock:
            last = self._last
        if not last:
            return {"seq": None, "published_at": None, "sample_count": 0}
        return {
            "seq": last.seq,
            "published_at": last.published_at,
            "sample_count": len(last.samples),
            "rules_text": rules_to_text(last.rules),
        }

    def render_served(self) -> str:
        with self._serve_lock:
            last = self._last
        return render_samples(last.samples if last else ())

    def served_snapshot(self) -> Tuple[str, dict]:
        """Render samples and metadata under one lock so headers always match."""
        with self._serve_lock:
            last = self._last
            if not last:
                return "", {"seq": None, "published_at": None, "sample_count": 0}
            meta = {
                "seq": last.seq,
                "published_at": last.published_at,
                "sample_count": len(last.samples),
                "rules_text": rules_to_text(last.rules),
            }
            return render_samples(last.samples), meta

    # -- commits ------------------------------------------------------------

    def _persist_round_locked(self, samples: Sequence[Sample], mode: str, rules: RuleSet, scraped_count: int) -> CommitResult:
        admission = evaluate_round(samples, rules, self._history, self._limit)
        proposed = rules
        if not admission.accepted:
            return CommitResult(
                accepted=False,
                mode=mode,
                seq=None,
                admission=admission,
                applied_rules=self._rules,
                proposed_rules=proposed,
                published_at=None,
                scraped_count=scraped_count,
            )
        seq = self._seq + 1
        now = time.time()
        round_ = PublishedRound(
            seq=seq,
            published_at=now,
            mode=mode,
            rules=rules,
            samples=admission.effective_samples,
            series=frozenset(_series_key(s) for s in admission.effective_samples),
            admission=admission,
            scraped_count=scraped_count,
        )
        history = list(self._history)
        history.append(round_)
        if len(history) > self._history_limit:
            history = history[-self._history_limit :]

        # Journal the complete next state before acknowledging the publish.
        # The write happens under the bookkeeping lock (ordering is preserved),
        # but /metrics reads the previous snapshot through _serve_lock and is
        # never blocked by a slow or stuck disk.
        state = {
            "seq": seq,
            "rules": _rules_record(rules),
            "history": [_round_record(r) for r in history],
            "last_seq": seq,
        }
        try:
            self._persist_locked(state)
        except StoreError as exc:
            raise PublishError(str(exc)) from exc

        # Only now commit to memory: rules and externally served samples change
        # together, under the serve lock, after the record is durable.
        with self._serve_lock:
            self._seq = seq
            self._history = history
            self._rules = rules
            self._last = round_
        return CommitResult(
            accepted=True,
            mode=mode,
            seq=seq,
            admission=admission,
            applied_rules=rules,
            proposed_rules=proposed,
            published_at=now,
            scraped_count=scraped_count,
        )

    def commit(self, samples: Sequence[Sample], mode: str = "normal", proposed_rules: Optional[RuleSet] = None) -> CommitResult:
        if mode not in ("normal", "trial"):
            raise ValueError("mode must be 'normal' or 'trial'")
        if mode == "trial" and proposed_rules is None:
            raise ValueError("trial commits require a proposed drop rule set")
        with self._lock:
            # Writers serialize on _lock, so a plain read here cannot race.
            rules = proposed_rules if mode == "trial" else self._rules
            return self._persist_round_locked(samples, mode, rules, len(samples))

    # -- scraping jobs ------------------------------------------------------

    def start_scrape(
        self,
        mode: str = "normal",
        drop_rules_text: Optional[str] = None,
        retries: int = 0,
        sample_url: Optional[str] = None,
    ) -> ScrapeJob:
        if mode not in ("normal", "trial"):
            raise ValueError("mode must be 'normal' or 'trial'")
        proposed: Optional[RuleSet] = None
        if mode == "trial":
            proposed = parse_drop_rules(drop_rules_text or "")
        job = ScrapeJob(id=uuid.uuid4().hex[:10], mode=mode, rules_text=drop_rules_text if mode == "trial" else None)
        with self._jobs_lock:
            self._jobs[job.id] = job
            self._active += 1
            self._compact_jobs()
        url = sample_url or self._sample_url
        self._executor.submit(self._run_job, job.id, mode, proposed, retries, url)
        return self._snapshot_job(job.id)

    def _run_job(self, job_id: str, mode: str, proposed: Optional[RuleSet], retries: int, url: str) -> None:
        with self._jobs_lock:
            job = self._jobs[job_id]
            job.status = "capturing"
            job.started_at = time.time()
        payload: Optional[str] = None
        error: Optional[str] = None
        for attempt in range(retries + 1):
            with self._jobs_lock:
                job.attempts = attempt + 1
            try:
                payload = self._scraper(url, self._scrape_timeout)
                error = None
                break
            except Exception as exc:  # noqa: BLE001 - surfaced to the UI
                error = f"{type(exc).__name__}: {exc}"
                if attempt < retries:
                    time.sleep(min(2.0, 0.5 * (attempt + 1)))
        samples: Optional[List[Sample]] = None
        if payload is not None:
            try:
                samples = parse_samples(payload)
                if not samples:
                    error = "scrape returned no samples"
                    samples = None
            except MetricsParseError as exc:
                error = f"MetricsParseError: {exc}"
                samples = None

        if samples is None:
            with self._jobs_lock:
                job.status = "failed"
                job.error = error or "scrape failed"
                job.finished_at = time.time()
                self._finish_active()
            return

        # Only the commit crosses the serialization point, so a slow/failed
        # capture never blocks other jobs and never touches served samples.
        # An admitted round whose journal write fails is reported as a failed
        # job: nothing is published, rules/history/previous samples are intact.
        try:
            result = self.commit(samples, mode=mode, proposed_rules=proposed)
        except PublishError as exc:
            with self._jobs_lock:
                job.status = "failed"
                job.error = f"persist failed, round not published: {exc}"
                job.finished_at = time.time()
        except Exception as exc:  # noqa: BLE001 - keep the job observable
            with self._jobs_lock:
                job.status = "failed"
                job.error = f"commit {type(exc).__name__}: {exc}"
                job.finished_at = time.time()
        else:
            with self._jobs_lock:
                job.result = result
                job.scraped_count = result.scraped_count
                job.status = "accepted" if result.accepted else "rejected"
                job.error = None
                job.finished_at = time.time()
        finally:
            with self._jobs_lock:
                self._finish_active()

    def _finish_active(self) -> None:
        self._active = max(0, self._active - 1)
        self._idle.notify_all()

    def _compact_jobs(self, keep: int = 200) -> None:
        if len(self._jobs) <= keep:
            return
        terminal = [j for j in self._jobs.values() if j.status in ScrapeJob.TERMINAL]
        terminal.sort(key=lambda j: j.finished_at or j.created_at)
        for job in terminal[: len(self._jobs) - keep]:
            self._jobs.pop(job.id, None)

    def _snapshot_job(self, job_id: str) -> ScrapeJob:
        with self._jobs_lock:
            job = self._jobs.get(job_id)
            if job is None:
                raise KeyError(job_id)
            return self._copy_job(job)

    @staticmethod
    def _copy_job(job: ScrapeJob) -> ScrapeJob:
        # Dataclass copy so callers can serialize without holding the lock.
        return ScrapeJob(
            id=job.id,
            mode=job.mode,
            rules_text=job.rules_text,
            status=job.status,
            created_at=job.created_at,
            started_at=job.started_at,
            finished_at=job.finished_at,
            error=job.error,
            scraped_count=job.scraped_count,
            result=job.result,
            attempts=job.attempts,
        )

    def get_job(self, job_id: str) -> Optional[ScrapeJob]:
        with self._jobs_lock:
            job = self._jobs.get(job_id)
            return self._copy_job(job) if job else None

    def jobs(self) -> List[ScrapeJob]:
        with self._jobs_lock:
            return [self._copy_job(j) for j in sorted(self._jobs.values(), key=lambda j: j.created_at, reverse=True)]

    def wait_idle(self, timeout: float = 10.0) -> bool:
        deadline = time.time() + timeout
        with self._jobs_lock:
            while self._active > 0:
                remaining = deadline - time.time()
                if remaining <= 0:
                    return False
                self._idle.wait(remaining)
            return True

    def seed(self, retries: int = 2) -> ScrapeJob:
        return self.start_scrape(mode="normal", retries=retries)

    def shutdown(self) -> None:
        self._executor.shutdown(wait=False, cancel_futures=True)
        if self._store is not None:
            self._store.close()

    # -- sample-source proxy ------------------------------------------------

    def fetch_sample_status(self, timeout: float = 3.0) -> dict:
        url = f"{self._sample_base}/api/status"
        try:
            with urllib.request.urlopen(url, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise ScrapeError(f"sample source unreachable at {self._sample_base}: {exc}") from exc

    def configure_sample(self, payload: dict, timeout: float = 3.0) -> dict:
        url = f"{self._sample_base}/api/config"
        data = json.dumps(payload).encode("utf-8")
        request = urllib.request.Request(url, data=data, headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            try:
                detail = exc.read().decode("utf-8")
            except Exception:  # noqa: BLE001
                detail = str(exc)
            if 400 <= exc.code < 500:
                raise SampleConfigError(f"sample source rejected config: {detail.strip()}") from exc
            raise ScrapeError(f"sample source returned HTTP {exc.code}: {detail.strip()}") from exc
        except urllib.error.URLError as exc:
            raise ScrapeError(f"sample source unreachable at {self._sample_base}: {exc}") from exc
        except Exception as exc:  # noqa: BLE001
            raise ScrapeError(f"sample source unreachable at {self._sample_base}: {exc}") from exc

    def reset_sample(self, timeout: float = 3.0) -> dict:
        """Reset the sample source to its defaults."""
        url = f"{self._sample_base}/api/reset"
        request = urllib.request.Request(url, data=b"{}", headers={"Content-Type": "application/json"}, method="POST")
        try:
            with urllib.request.urlopen(request, timeout=timeout) as response:
                return json.loads(response.read().decode("utf-8"))
        except Exception as exc:  # noqa: BLE001
            raise ScrapeError(f"sample source unreachable at {self._sample_base}: {exc}") from exc

    def state(self) -> dict:
        with self._jobs_lock:
            jobs = [self._copy_job(j) for j in sorted(self._jobs.values(), key=lambda j: j.created_at, reverse=True)]
        with self._serve_lock:
            history = list(self._history)
            rules = self._rules
            last = self._last
        quota = self.quota_preview()
        return {
            "limit": self._limit,
            "sample_url": self._sample_url,
            "sample_base": self._sample_base,
            "persisted": self._store is not None,
            "restored": self._restored and last is not None,
            "rules": [{"metric": r.metric, "labels": list(r.labels)} for r in rules],
            "rules_text": rules_to_text(rules),
            "quota": quota,
            "last": last.to_dict() if last else None,
            "history": [r.to_dict() for r in reversed(history)],
            "jobs": [j.to_dict() for j in jobs],
        }


def _derive_base(sample_url: str) -> str:
    if sample_url.endswith("/metrics"):
        return sample_url[: -len("/metrics")]
    return sample_url.rstrip("/")


def format_label_text(labels: Dict[str, str]) -> str:
    return _label_text(tuple(sorted(labels.items())))


__all__ = [
    "Admission",
    "CommitResult",
    "Conflict",
    "DropRule",
    "OpsService",
    "PublishedRound",
    "PublishError",
    "RuleError",
    "RuleSet",
    "SampleConfigError",
    "ScrapeError",
    "ScrapeJob",
    "StateStore",
    "StoreError",
    "apply_rules",
    "default_scrape",
    "evaluate_round",
    "format_label_text",
    "parse_drop_rules",
    "rules_to_text",
]
