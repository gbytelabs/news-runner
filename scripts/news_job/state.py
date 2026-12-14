"""The job's private state (Amendment 1 A1.4): the ledger, the meter, the
14-day list of blocked headlines, each feed's last good fetch, the queue of
headlines that wait for the second tier (T-464), and the log of every headline
a `run` saw with the audit's record (T-465), the headlines users reported
(T-616: counts, never a user id), and each link's publisher URL and date (T-618).

It lives in one folder that the workflow keeps on the job repo's `state`
branch (one force-pushed commit a run). Never published.
"""

import datetime as dt
import json
import pathlib

LEDGER_DAYS = 35
BLOCKED_DAYS = 14
RUNS_KEPT = 800  # about a month of hourly runs
FAILS_TO_BLOCK = 3
QUEUE_HOURS = 24  # a headline that waits longer for tier 2 is dropped, never published
HEADLINES_KEPT = 30_000  # the log's bound: the most recently seen; LEDGER_DAYS bounds it too
REPORTS_KEPT = 5_000  # the most recently reported; LEDGER_DAYS after the last report bounds it
# too (a feed drops a headline at 30 days, so a withheld one cannot come back)


def _load(path: pathlib.Path, default):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default


def _save(path: pathlib.Path, data) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(".tmp")
    tmp.write_text(json.dumps(data, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
    tmp.replace(path)


def iso(at: dt.datetime) -> str:
    return at.astimezone(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def from_iso(raw: str) -> dt.datetime:
    return dt.datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)


class State:
    def __init__(self, folder: pathlib.Path, now: dt.datetime):
        self.folder = folder
        self.now = now
        self.today = now.strftime("%Y-%m-%d")
        ledger = _load(folder / "ledger.json", {})
        # key -> {v: block|allow, c: category, r: reason, p: policy,
        #         m: the model ids in tier order (T-462), d: date}
        self.verdicts: dict[str, dict] = ledger.get("verdicts", {})
        # key -> {n: failed tries, d: date of the last one}
        self.fails: dict[str, dict] = ledger.get("fails", {})
        self.meter: dict = _load(folder / "meter.json", {})
        self.blocked: list[dict] = _load(folder / "blocked.json", [])
        # key -> {lang, title, source, host, hits: [...], p: policy, m: models, q: queued at}
        self.queue: dict[str, dict] = _load(folder / "queue.json", {})
        # key -> {title, source, host, lang, feed, first, last, hits: [...], terms: [...],
        #         status: published|withheld|dropped, pub?: terms|ai, audit?: {v, c, r, p, m, d}}
        self.headlines: dict[str, dict] = _load(folder / "headlines.json", {})
        # {last: start of the last finished audit, pending?: the batch an audit left running}
        self.audit: dict = _load(folder / "audit.json", {})
        # {meta: {queried, issue, comments_at, digest_day, digest_at},
        #  items: {match key: {title, host, link?, first, last, count, feeds, reasons,
        #          status: reported|withheld|kept, changed, withheld?, kept_by?, kept_note?}}}
        self.reports: dict = _load(folder / "reports.json", {})
        self.reports.setdefault("meta", {})
        self.reports.setdefault("items", {})
        # link -> {d: last day seen, u?: publisher URL, at: publisher date | None,
        #          r: date|no_date|page|google, w?: where the date was} (publisher.py, T-618);
        # {d, n: runs Google gave no URL} while it is tried again
        self.publisher: dict[str, dict] = _load(folder / "publisher.json", {})
        month = now.strftime("%Y-%m")
        if self.meter.get("month") != month:
            self.meter.update(month=month, usd=0.0, calls=0, headlines=0,
                              input=0, output=0, cache_write=0, cache_read=0)
        self.meter.setdefault("error_runs", 0)
        self.meter.setdefault("runs", [])

    # ------------------------------------------------------------ ledger
    def verdict(self, key: str) -> dict | None:
        return self.verdicts.get(key)

    def record(self, key: str, verdict: str, category: str, reason: str, policy: int,
               models: str, item: dict) -> None:
        self.verdicts[key] = {"v": verdict, "c": category, "r": reason, "p": policy,
                              "m": models, "d": self.today}
        self.fails.pop(key, None)
        self.queue.pop(key, None)
        if verdict == "block":
            self.blocked.append({"d": self.today, "lang": item["lang"], "title": item["title"],
                                 "source": item["source"], "host": item["host"],
                                 "c": category, "r": reason})

    def fail(self, key: str, policy: int, models: str, item: dict) -> None:
        """One more failed try; the third becomes a block."""
        n = self.fails.get(key, {}).get("n", 0) + 1
        if n >= FAILS_TO_BLOCK:
            self.record(key, "block", "other", f"model failed {n} times", policy, models, item)
        else:
            self.fails[key] = {"n": n, "d": self.today}

    # ------------------------------------------------------------ tier-2 queue
    def enqueue(self, key: str, item: dict, policy: int, models: str) -> None:
        self.queue.setdefault(key, {k: item[k] for k in ("lang", "title", "source", "host")}
                              | {"hits": sorted(item["hits"]), "p": policy, "m": models,
                                 "q": iso(self.now)})

    def prune_queue(self, policy: int | None, models: str) -> tuple[int, int]:
        """An entry queued more than QUEUE_HOURS ago becomes a block, so it is
        never published nor sent up again; with a policy, an entry of another
        policy or other models is dropped (the headline is judged afresh).
        -> (expired, stale)."""
        oldest = self.now - dt.timedelta(hours=QUEUE_HOURS)
        expired = [k for k, e in self.queue.items() if from_iso(e["q"]) < oldest]
        for k in expired:
            e = self.queue[k]
            self.record(k, "block", "other", f"tier 2 did not judge it within {QUEUE_HOURS} h",
                        e["p"], e["m"], e)
        stale = [k for k, e in self.queue.items()
                 if policy is not None and (e["p"], e["m"]) != (policy, models)]
        for k in stale:
            del self.queue[k]
        return len(expired), len(stale)

    # ------------------------------------------------------------ headline log
    def log_headline(self, key: str, item: dict, feed_id: str, status: str, m: str,
                     matched: list[str]) -> None:
        """A `run` saw the headline (T-465). The first sighting keeps title,
        feed and time; each run updates last seen, term hits and status (the
        first feed of a run counts); `pub` is the mode it was first published
        in, and `ai` once the model publishes it (T-621)."""
        now = iso(self.now)
        entry = self.headlines.setdefault(
            key, {k: item[k] for k in ("title", "source", "host", "lang")}
            | {"feed": feed_id, "first": now})
        if entry.get("last") == now:
            return
        entry.update(last=now, hits=sorted(item["hits"]), terms=matched, status=status)
        if status == "published" and (m == "ai" or "pub" not in entry):
            entry["pub"] = m

    # ------------------------------------------------------------ feeds
    def last_feed(self, feed_id: str) -> dict | None:
        return _load(self.folder / "feeds" / f"{feed_id}.json", None)

    def save_feed(self, feed_id: str, fetched: dt.datetime, items: list[dict]) -> None:
        _save(self.folder / "feeds" / f"{feed_id}.json", {"fetched": iso(fetched), "items": items})

    # ------------------------------------------------------------ meter
    def add_run(self, run: dict) -> None:
        for k in ("usd", "calls", "headlines", "input", "output", "cache_write", "cache_read"):
            self.meter[k] = self.meter.get(k, 0) + run.get(k, 0)
        self.meter["usd"] = round(self.meter["usd"], 6)
        self.meter["runs"] = (self.meter["runs"] + [run])[-RUNS_KEPT:]

    def save(self) -> None:
        oldest = (self.now - dt.timedelta(days=LEDGER_DAYS)).strftime("%Y-%m-%d")
        blocked_oldest = (self.now - dt.timedelta(days=BLOCKED_DAYS)).strftime("%Y-%m-%d")
        verdicts = {k: v for k, v in self.verdicts.items() if v["d"] >= oldest}
        fails = {k: v for k, v in self.fails.items() if v["d"] >= oldest}
        _save(self.folder / "ledger.json", {"verdicts": verdicts, "fails": fails})
        _save(self.folder / "meter.json", self.meter)
        _save(self.folder / "blocked.json", [b for b in self.blocked if b["d"] >= blocked_oldest])
        _save(self.folder / "queue.json", self.queue)
        seen = iso(self.now - dt.timedelta(days=LEDGER_DAYS))
        kept = sorted(((k, e) for k, e in self.headlines.items() if e["last"] >= seen),
                      key=lambda kv: kv[1]["last"], reverse=True)[:HEADLINES_KEPT]
        _save(self.folder / "headlines.json", dict(kept))
        _save(self.folder / "audit.json", self.audit)
        reported = sorted(((k, e) for k, e in self.reports["items"].items() if e["last"] >= seen),
                          key=lambda kv: kv[1]["last"], reverse=True)[:REPORTS_KEPT]
        _save(self.folder / "reports.json", {"meta": self.reports["meta"], "items": dict(reported)})
        _save(self.folder / "publisher.json",
              {k: e for k, e in self.publisher.items() if e["d"] >= oldest})
