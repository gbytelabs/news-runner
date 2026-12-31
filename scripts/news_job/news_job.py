#!/usr/bin/env python3
"""The news job (ADR-011 Amendment 1, DEC-072, DEC-156): fetch the feed table,
the strict term filter, the model for stance, the ledger and the $ meter, and
the JSON files the app reads from the job's Firebase Hosting site.

Run (from the repo root; the workflow does the same in the public runner repo,
with --policy from the private data repo and --public-log):
  uv run --project scripts/news_job scripts/news_job/news_job.py run [--force-tier2]
  uv run --project scripts/news_job scripts/news_job/news_job.py dry [--feeds ID,ID] [--no-ai]
  uv run --project scripts/news_job scripts/news_job/news_job.py eval
  uv run --project scripts/news_job scripts/news_job/news_job.py audit [--since D] [--no-batch] [--scheduled]

Modes
  run   the scheduled run (every RUN_EVERY_H hours): the model only when
        NEWS_AI=on, files to --out.
  dry   judges what is in the feeds (the model unless --no-ai, whatever
        NEWS_AI says) and records the usage; publishes nothing.
  eval  judges eval_set.json of --policy fresh and applies the gate.
  audit judges the headlines `run` logged since the last audit with the Batch
        API (--no-batch: the Messages API at full price) and writes the
        misses, over-blocks and candidate patch entries (DEC-075, T-465).
        --scheduled (the weekly cron) skips it while NEWS_AI=on or
        NEWS_AUDIT_WEEKLY=off; a manual audit always runs.

User reports (T-616, reports.py): `run` reads the app's `news_report` events
from BigQuery with GCP_ACCESS_TOKEN, withholds a headline that two distinct
users reported in one feed from every feed, and keeps one GitHub issue of
the private NEWS_DATA_REPO (NEWS_REPORTS_TOKEN) as the daily digest; `keep
<key>` there publishes it again. An error there is a log line, never a red run.

The public log (--public-log, DEC-156): the runner repo's logs are public, so
the lines that carry spend, tokens, the model's reasons or verdicts by
category (`Private`) are left out of stdout and no job summary is written;
dry, eval and audit write the whole report next to their result in
--results, which the workflow keeps in the private repo. A `run`'s spend and
tokens are in meter.json on the private state branch.

Publisher dates (T-618, publisher.py): `run` resolves each link new to the job
to the publisher's page once (at most publisher.RUN_BUDGET a run) and reads the
page's own published date; an item older than feed.MAX_AGE by that date is
dropped, one more than a day off Google's is published with it. The links of
the search feeds go first, and `run` holds back each one without a date of its
publisher (T-1505); a topic feed's keeps Google's date. An error there is a log
line.

The one switch (DEC-080): NEWS_AI, a variable of the public runner repo
(its name: news-job.yml's header).
  on        `run` publishes with the model; the weekly audit skips.
  else      `run` publishes with the terms (DEC-075) and the weekly audit runs.
  gh variable set NEWS_AI --body off -R <runner repo>   (or --body on)
  web: the runner repo > Settings > Secrets and variables > Actions >
       Variables > NEWS_AI > edit.
The next run reads it; no state keeps "on". When NEWS_AI is off, `run`
empties the tier-2 queue: those headlines get no verdict, so the terms decide
them; verdicts already in the ledger keep counting (see `decide`).
Every mode stops calling the model at NEWS_AI_USD_CAP (month to date, UTC):
unset = DEFAULT_USD_CAP, "none" = no cap, 0 = no model, unreadable = no model.
Models: NEWS_AI_MODEL (default Haiku 5.5); with NEWS_AI_ESCALATE_MODEL set, a
second tier re-judges what the first flags (model.Cascade, T-462). In `run`,
tier 2 judges its queue only in the UTC hours divisible by
NEWS_AI_ESCALATE_EVERY_H (default 1) or with --force-tier2; until then those
headlines are withheld, and after 24 h in the queue they are blocked (T-464).
`dry`, `eval` and `audit` ask tier 2 at once.

Exit: 0 green · 1 nothing written (bad lists, table or policy for eval) ·
      3 state and files written, but the run is red (no feed fetched, in a
      `run` only when the `run` before it fetched none either (DEC-237); the
      model fell to `terms` by error, the eval gate failed, or the audit left
      headlines unjudged or its batch pending).
"""

import argparse
import datetime as dt
import hashlib
import json
import math
import os
import pathlib
import re
import shutil
import sys
import time
import urllib.parse

import audit
import feed
import model
import publisher
import reports
import terms
from state import LEDGER_DAYS, QUEUE_HOURS, State, from_iso, iso

HERE = pathlib.Path(__file__).resolve().parent
ROOT = HERE.parents[1]
FEEDS = ROOT / "scripts" / "news_rc" / "news_feeds.json"
# The app accepts only this link shape (own_news_source.dart); others are not published.
LINK_RE = re.compile(r"^https://news\.google\.com/rss/articles/[A-Za-z0-9_-]+$")
# Tier-1 headlines a run (T-621): about 2.5x an hour's new headlines from the 87
# feeds (~390 estimated, 3 Dec), so the rest clears a policy bump's re-judging
# (~2,250 headlines) in about four runs. Tokens: a 20-headline call is ~9K with
# the cached system prompt; tier 1 at the cap stays under ~0.75M, the rest is
# tier 2's room.
RUN_MAX_HEADLINES = 1_000
RUN_MAX_TOKENS = 1_200_000
# A `run` stops calling the model this many seconds after it started, so the
# workflow's 10-minute timeout never kills a run before it saves its state.
RUN_MODEL_SECONDS = 420
DEFAULT_USD_CAP = 20.0
# news-job.yml's cron "17 * * * *" (hourly; every 3 hours on 14 Dec, T-880, hourly
# again T-882): the scheduled runs a month the meter's fixed cost is multiplied by.
RUN_EVERY_H = 1
RUNS_A_MONTH = 30 * 24 // RUN_EVERY_H
FALL_TO_TERMS_AFTER = 3  # runs in a row in which every model call failed
AUDIT_WAIT_MIN = 30  # how long an audit polls its batch before it leaves it pending
LOGGED = {"publish": "published", "withhold": "withheld", "drop": "dropped"}
EXIT_OK, EXIT_ERROR, EXIT_RED = 0, 1, 3


def unix(at: dt.datetime | str) -> int:
    """The app reads every time as integer Unix seconds."""
    return int((from_iso(at) if isinstance(at, str) else at).timestamp())


def headline_key(title: str, host: str) -> str:
    """One verdict per headline across editions: normalised title + host."""
    raw = terms.rc.normalize(title) + "\n" + terms.rc.norm_host(host)
    return hashlib.sha256(raw.encode()).hexdigest()[:32]


def ai_on(env) -> bool:
    """NEWS_AI: exactly "on" lets `run` call the model; anything else is off."""
    return env.get("NEWS_AI", "").strip() == "on"


def scheduled_audit_off(env) -> str | None:
    """Why the weekly audit skips (DEC-080), or None: it runs whenever the
    model is off; NEWS_AUDIT_WEEKLY=off stops it as well."""
    if ai_on(env):
        return "NEWS_AI=on: the model judges every headline live"
    if env.get("NEWS_AUDIT_WEEKLY", "").strip() == "off":
        return "NEWS_AUDIT_WEEKLY=off"
    return None


def usd_cap(env) -> float | None:
    """NEWS_AI_USD_CAP; unset = DEFAULT_USD_CAP; "none" = no cap (inf);
    unreadable = None (no model)."""
    raw = env.get("NEWS_AI_USD_CAP", "").strip()
    if not raw:
        return DEFAULT_USD_CAP
    if raw == "none":
        return math.inf
    try:
        cap = float(raw)
    except ValueError:
        return None
    return cap if math.isfinite(cap) and cap >= 0 else None


def every_h(env) -> int | None:
    """NEWS_AI_ESCALATE_EVERY_H: tier 2 runs when the UTC hour % N == 0.
    Unset = 1; not an integer from 1 to 24 = None."""
    raw = env.get("NEWS_AI_ESCALATE_EVERY_H", "").strip()
    if not raw:
        return 1
    try:
        every = int(raw)
    except ValueError:
        return None
    return every if 1 <= every <= 24 else None


def model_ids(env) -> tuple[str, ...]:
    """NEWS_AI_MODEL (default model.MODEL), then NEWS_AI_ESCALATE_MODEL if set."""
    first = env.get("NEWS_AI_MODEL", "").strip() or model.MODEL
    second = env.get("NEWS_AI_ESCALATE_MODEL", "").strip()
    return (first, second) if second else (first,)


def current(entry: dict | None, policy, models: str) -> bool:
    """A verdict of this policy version and these models (in tier order)."""
    return bool(entry) and isinstance(policy, model.Policy) \
        and entry["p"] == policy.version and entry.get("m") == models


def decide(hits: set[str], entry: dict | None, policy, mode: str,
           models: str) -> tuple[str, str, str | None]:
    """→ (publish|drop|withhold, m, c). A hard, source or unknown-category hit
    drops; a `block` under any policy drops; an `allow` that is `current`
    publishes as `ai` (a stance hit needs a stance category), and in `ai` mode
    so does a stale one (another policy or models: T-621) until the model
    judges the headline again; with no verdict, `ai` mode withholds, and with
    no current one `terms` mode is strict."""
    stance = policy.stance if isinstance(policy, model.Policy) else frozenset()
    if hits - stance or (entry and entry["v"] == "block"):
        return "drop", "", None
    if current(entry, policy, models) or (entry and mode == "ai"):
        if hits and entry["c"] not in stance:
            return "drop", "", None
        return "publish", "ai", entry["c"] if entry["c"] in stance else None
    if mode == "ai":
        return "withhold", "", None
    return ("drop", "", None) if hits else ("publish", "terms", None)


def load_rows(path: pathlib.Path, books: dict) -> tuple[list[dict], list[str]]:
    rows, notes = [], []
    for r in json.loads(path.read_text(encoding="utf-8")):
        u = urllib.parse.urlsplit(r.get("url") or "")
        if r.get("on") is not True or u.scheme != "https" or not u.hostname:
            continue
        if r["lang"] not in books:
            notes.append(f"{r['id']}: no valid term list for {r['lang']}, skipped")
            continue
        rows.append(r)
    return rows, notes


def api_key(env) -> str | None:
    """ANTHROPIC_API_KEY, else the file named by ANTHROPIC_API_KEY_FILE. The
    key is never printed; an unreadable file is reported without its content."""
    key = env.get("ANTHROPIC_API_KEY", "").strip()
    path = env.get("ANTHROPIC_API_KEY_FILE", "").strip()
    if not key and path:
        try:
            key = pathlib.Path(path).read_text(encoding="utf-8").strip()
        except OSError:
            print("ANTHROPIC_API_KEY_FILE could not be read")
    return key or None


def ai_off_reason(mode: str, no_ai: bool, env, st: State, policy, client, models) -> str | None:
    """None = the model may be called; else the index's `ai_off`."""
    if mode == "run" and not ai_on(env):
        return "switch"
    if no_ai:
        return "switch"
    cap = usd_cap(env)
    if cap is None or st.meter["usd"] >= cap:
        return "cap"
    if isinstance(policy, str) or any(m not in model.MODELS for m in models):
        return "error"
    if mode == "run" and len(models) > 1 and every_h(env) is None:
        return "error"
    if client is None and api_key(env) is None:
        return "error"
    return None


def make_client(env):
    import anthropic
    workspace = env.get("ANTHROPIC_WORKSPACE_ID", "").strip()
    return anthropic.Anthropic(
        api_key=api_key(env), max_retries=2, timeout=60.0,
        default_headers={"anthropic-workspace-id": workspace} if workspace else None)


def make_judge(client, models, policy, env, st: State, bounded: bool,
               deadline: float = math.inf) -> model.Cascade:
    client = client or make_client(env)
    return model.Cascade(*(model.Judge(client, m, policy,
                                       max_headlines=RUN_MAX_HEADLINES if bounded else 10**9,
                                       max_tokens=RUN_MAX_TOKENS if bounded else 10**12,
                                       usd_left=usd_cap(env) - st.meter["usd"],
                                       deadline=deadline)
                           for m in models))


TOKENS = ("input", "output", "cache_write", "cache_read")


def meter_line(judge: model.Cascade | None) -> dict:
    """The run's totals (tiers summed; `headlines` = first-tier headlines) and
    one entry a tier."""
    if judge is None:
        return {"calls": 0, "ok_calls": 0, "headlines": 0, "usd": 0.0}
    tiers = [{"model": j.model, "calls": j.calls, "ok_calls": j.ok_calls, "headlines": j.headlines}
             | {k: getattr(j.usage, k) for k in TOKENS}
             | {"usd": round(j.usd, 6), "stopped": j.stopped, "errors": len(j.errors)}
             for j in judge.judges]
    return {"calls": judge.calls, "ok_calls": judge.ok_calls, "headlines": tiers[0]["headlines"]} \
        | {k: sum(t[k] for t in tiers) for k in TOKENS} \
        | {"usd": round(judge.usd, 6), "stopped": judge.stopped, "errors": len(judge.errors),
           "tiers": tiers}


def write_result(folder: pathlib.Path, mode: str, now: dt.datetime, data: dict) -> pathlib.Path:
    """A dry or eval result for reading later (private: it holds verdicts and reasons)."""
    folder.mkdir(parents=True, exist_ok=True)
    path = folder / f"{mode}-{now.strftime('%Y%m%dT%H%M%SZ')}.json"
    path.write_text(json.dumps(data, ensure_ascii=False, indent=1), encoding="utf-8")
    return path


class Private(str):
    """A report line a public log leaves out (DEC-156): spend and tokens, the
    model's reasons, verdicts by category."""


def report(lines: list[str], env, public: bool = False, keep: pathlib.Path | None = None) -> None:
    """Print the report and add it to the job summary. A public log prints
    only the lines that are not Private, writes no summary, and writes the
    whole report to `keep` (the result's .txt, kept in the private repo)."""
    text = "\n".join(lines)
    if public:
        if keep:
            keep.write_text(text + "\n", encoding="utf-8")
        print("\n".join(ln for ln in lines if not isinstance(ln, Private)))
        return
    print(text)
    summary = env.get("GITHUB_STEP_SUMMARY")
    if summary:
        with open(summary, "a", encoding="utf-8") as f:
            f.write("```\n" + text + "\n```\n")


def runs_a_month(every: int) -> int:
    """Of RUNS_A_MONTH, the runs whose UTC hour is divisible by `every`
    (tier 2's slots, T-464; 1 = every run)."""
    slots = range(0, 24, RUN_EVERY_H)
    return RUNS_A_MONTH * sum(h % every == 0 for h in slots) // len(slots)


def tier_lines(n: int, t: dict, every: int | None) -> list[str]:
    """One tier's calls, headlines and $, split into the fixed cost of a run
    (the system prompt written to the cache, once a run per model: the cache
    lives 5 minutes) and the cost a headline (the headlines sent, the answers
    with any thinking, and the cached system prompt read again by each later
    call). Tier 1 runs RUNS_A_MONTH times; tier 2 in the runs whose UTC hour
    is divisible by `every`."""
    def usd(**tokens):
        return model.Usage(**tokens).usd(t["model"])
    head = f"  tier {n} {t['model']}: {t['calls']} calls ({t['ok_calls']} ok), " \
        f"{t['headlines']} headlines, ${t['usd']:.4f}"
    if not t["calls"]:
        return [head]
    fixed = usd(cache_write=t["cache_write"])
    rest = usd(input=t["input"], output=t["output"], cache_read=t["cache_read"])
    per = rest / t["headlines"] if t["headlines"] else 0.0
    every = 1 if n == 1 else every
    month = "runs a month not known"
    if every:
        runs = runs_a_month(every)
        month = f"x {runs} runs a month ({runs // 30} a day) = ${fixed * runs:.2f}"
    return [head,
            f"    fixed ${fixed:.4f} (cache write {t['cache_write']} tokens, once a run; {month})",
            f"    per headline ${per:.6f} (${rest:.4f}: in {t['input']} / out {t['output']} / "
            f"cache read {t['cache_read']} tokens)"]


def money(st: State, run: dict, env) -> list[str]:
    """Tokens and $: Private lines."""
    tiers = run.get("tiers", [])
    # With two tiers, tier 2 may judge headlines of earlier runs: $ a headline is per tier.
    per = f" (${run['usd'] / run['headlines']:.6f} a headline)" \
        if len(tiers) == 1 and run["headlines"] else ""
    lines = [f"model: {run['calls']} calls ({run['ok_calls']} ok), {run['headlines']} headlines, "
             f"tokens in {run.get('input', 0)} / out {run.get('output', 0)} / cache write "
             f"{run.get('cache_write', 0)} / cache read {run.get('cache_read', 0)}"]
    for n, t in enumerate(tiers, 1):
        lines += tier_lines(n, t, every_h(env))
    lines.append(f"spend: this run ${run['usd']:.4f}{per}; month {st.meter['month']} "
                 f"${st.meter['usd']:.4f} of cap {env.get('NEWS_AI_USD_CAP') or DEFAULT_USD_CAP}")
    return [Private(ln) for ln in lines]


def error_lines(judge: model.Cascade | None) -> list[str]:
    return [f"  failed {model.error_line(e)}" for e in judge.errors] if judge else []


# ------------------------------------------------------------------ run / dry
def is_search(row: dict) -> bool:
    """A Google News search feed; the others are Google's topic feeds. Search
    also returns archive pages Google crawled again with a new date (T-1505)."""
    return "/search?" in row["url"]


def publisher_line(n: dict | str | None, dropped: int, redated: int, held: int) -> str:
    """n: resolve's counts, the error that skipped it, or None (not a `run`)."""
    applied = f"{redated} items redated, {dropped} dropped (older than {feed.MAX_AGE.days} d), " \
        f"{held} of search feeds held (no publisher date)"
    if not isinstance(n, dict):
        return f"publisher dates: {f'skipped ({n})' if n else 'cache only'}; {applied}"
    final = ", ".join(f"{r} {n.get(r, 0)}" for r in ("date", "no_date", "page", "google"))
    return (f"publisher dates: new {final}; {n['pending']} waiting; {n['requests']} Google + "
            f"{n['pages']} page requests in {n['seconds']} s"
            f"{'; Google 429, stopped' if n['throttled'] else ''}; {applied}")


def run_feeds(a, env, now, get, sleep, client, http, page) -> int:
    started = time.monotonic()
    books, problems = terms.load_books()
    if not books:
        print("no term list could be built; nothing published:", *problems, sep="\n  ")
        return EXIT_ERROR
    rows, notes = load_rows(a.table, books)
    if a.feeds:
        wanted = set(a.feeds.split(","))
        unknown = wanted - {r["id"] for r in rows}
        if unknown:
            print("unknown or skipped feed ids:", ", ".join(sorted(unknown)))
            return EXIT_ERROR
        rows = [r for r in rows if r["id"] in wanted]
    if not rows:
        print("no feed row to fetch")
        return EXIT_ERROR

    policy = model.load_policy(a.policy)
    models = model_ids(env)
    tiers = ">".join(models)
    st = State(a.state, now)
    ai_off = ai_off_reason(a.mode, a.no_ai, env, st, policy, client, models)
    lines = [f"{a.mode} {iso(now)}"] + [f"note: {n}" for n in problems + notes]
    if isinstance(policy, str):
        lines.append(f"policy: {policy}")

    results = feed.fetch_all(rows, now, get, sleep)
    fetched_ok, fetched_feeds = 0, []
    for row in rows:
        res = results[row["id"]]
        if isinstance(res, list):
            fetched_ok += 1
            if res.malformed:
                lines.append(f"fetch {row['id']}: {res.malformed} malformed items skipped")
            items = [{"id": i.id, "title": i.title, "source": i.source, "host": i.host,
                      "at": iso(i.at), "link": i.link} for i in res]
            st.save_feed(row["id"], now, items)
            fetched = now
        else:
            lines.append(f"fetch {row['id']}: {res.reason} {res.detail}".rstrip())
            last = st.last_feed(row["id"])
            if last is None:
                continue
            items, fetched = last["items"], from_iso(last["fetched"])
        fetched_feeds.append((row, fetched, [i for i in items if LINK_RE.match(i["link"])
                                             and from_iso(i["at"]) >= now - feed.MAX_AGE]))

    # The publisher's own date (T-618): `run` resolves the links not checked
    # yet, the search feeds' first (T-1505), newest first; every mode applies
    # what is known. Never stops publishing.
    n = None
    if a.mode == "run":
        links = [i["link"] for _, i in sorted(
            ((is_search(row), i) for row, _, items in fetched_feeds for i in items),
            key=lambda p: (p[0], p[1]["at"]), reverse=True)]
        try:
            n = publisher.resolve(st.publisher, links, now, page, sleep)
        except Exception as e:  # noqa: BLE001 - publisher dates never stop publishing
            n = type(e).__name__
    feeds, dropped, redated, held = [], 0, 0, 0
    for row, fetched, items in fetched_feeds:
        items, out, moved, kept_back = publisher.apply(
            items, st.publisher, now, hold=a.mode == "run" and is_search(row))
        dropped, redated, held = dropped + out, redated + moved, held + kept_back
        book = books[row["lang"]]
        kept = [dict(i, lang=row["lang"], key=headline_key(i["title"], i["host"]),
                     hits=book.hits(i["title"], i["source"], i["host"])) for i in items]
        feeds.append((row, fetched, kept))
    lines.append(publisher_line(n, dropped, redated, held))

    # The tier-2 queue (T-464): what tier 1 sent up and tier 2 has not judged yet.
    # With NEWS_AI off no tier judges it: it is emptied and the terms decide (DEC-080).
    released = len(st.queue) if a.mode == "run" and ai_off == "switch" else 0
    if released:
        st.queue.clear()
    expired, stale = st.prune_queue(
        policy.version if isinstance(policy, model.Policy) else None, tiers)
    every = every_h(env)
    if a.mode == "run" and len(models) > 1 and every is None:
        lines.append("NEWS_AI_ESCALATE_EVERY_H must be an integer from 1 to 24; no model call")
    queue = {"new": 0, "judged": 0, "tier2": False}
    judge, judged = None, []
    if ai_off is None:
        pending: dict[str, dict] = {}
        for _, _, items in feeds:
            for it in items:
                entry = st.verdict(it["key"])
                if not (it["hits"] - policy.stance) and not current(entry, policy, tiers) \
                        and it["key"] not in st.queue:
                    pending.setdefault(it["key"], it)
        # New headlines (withheld until judged) before those with a stale verdict
        # (an allow stays published meanwhile, T-621); in `run` these go after
        # tier 2's queue, so the new ones get their final verdict first.
        fresh = {k: it for k, it in pending.items() if st.verdict(k) is None}
        rejudge = {k: it for k, it in pending.items() if k not in fresh}
        judge = make_judge(client, models, policy, env, st, bounded=a.mode == "run",
                           deadline=started + RUN_MODEL_SECONDS if a.mode == "run" else math.inf)

        def keep(key: str, ans: model.Answer, it: dict, escalated: bool) -> None:
            verdict = ans.verdict
            if verdict == "allow" and it["hits"] and ans.category not in policy.stance:
                verdict = "block"  # the list and the model disagree
            st.record(key, verdict, ans.category, ans.reason, policy.version, tiers, it)
            judged.append({"lang": it["lang"], "title": it["title"], "source": it["source"],
                           "verdict": verdict, "category": ans.category,
                           "reason": ans.reason, "term_hits": sorted(it["hits"]),
                           "escalated": escalated})

        def first_pass(part: dict[str, dict]) -> None:
            """Tier 1, newest first, one language at a time."""
            by_lang: dict[str, list[dict]] = {}
            for it in sorted(part.values(), key=lambda i: i["at"], reverse=True):
                by_lang.setdefault(it["lang"], []).append(it)
            for lang, items in by_lang.items():
                done, failed, up = judge.first_pass(
                    lang, [(i["key"], i["title"], i["source"]) for i in items],
                    {i["key"] for i in items if i["hits"]})
                for key, ans in done.items():
                    keep(key, ans, part[key], key in judge.escalated)
                for key in failed:
                    st.fail(key, policy.version, tiers, part[key])
                for key in up:
                    st.enqueue(key, part[key], policy.version, tiers)
                queue["new"] += len(up)

        first_pass(fresh)
        if a.mode != "run":
            first_pass(rejudge)
        # `dry` asks tier 2 at once; `run` in its slot or when forced. The whole
        # queue goes, oldest first, one language at a time.
        queue["tier2"] = judge.second is not None and bool(st.queue) and (
            a.mode == "dry" or a.force_tier2 or now.hour % every == 0)
        if queue["tier2"]:
            by_lang2: dict[str, dict[str, dict]] = {}
            for key, e in sorted(st.queue.items(), key=lambda kv: kv[1]["q"]):
                by_lang2.setdefault(e["lang"], {})[key] = e | {"hits": set(e["hits"])}
            for lang, entries in by_lang2.items():
                done, failed = judge.second.run(
                    lang, [(k, e["title"], e["source"]) for k, e in entries.items()])
                for key, ans in done.items():
                    keep(key, ans, entries[key], True)
                for key in failed:
                    st.fail(key, policy.version, tiers, entries[key])
                queue["judged"] += len(done)
        if a.mode == "run":
            first_pass(rejudge)
        if judge.calls and not judge.ok_calls:
            st.meter["error_runs"] += 1
        elif judge.ok_calls:
            st.meter["error_runs"] = 0
        if judge.stopped == "cap":
            ai_off = "cap"
        elif st.meter["error_runs"] >= FALL_TO_TERMS_AFTER:
            ai_off = "error"
        lines.append(f"model: {len(pending)} headlines without a current verdict ({len(fresh)} "
                     f"new, {len(rejudge)} to judge again); stopped: "
                     f"{judge.stopped or 'no'}; failed calls: {len(judge.errors)}")
        lines += error_lines(judge)
    queue |= {"waiting": len(st.queue), "expired": expired, "stale": stale, "released": released}
    if len(models) > 1 or expired or stale or released:
        when = "; tier 2 asked this run" if queue["tier2"] else \
            f"; tier 2 waits for a UTC hour divisible by {every}" if st.queue and every else ""
        lines.append(f"tier 2 queue: {queue['new']} new, {queue['judged']} judged by tier 2, "
                     f"{queue['waiting']} waiting (withheld); {expired} blocked after "
                     f"{QUEUE_HOURS} h unjudged, {stale} dropped (another policy or models), "
                     f"{released} left to the terms (NEWS_AI off){when}")
    mode = "terms" if ai_off else "ai"

    reported = set()
    if a.mode == "run":
        seen = [it for _, _, items in feeds for it in items]
        lines += reports.step(st.reports, env, now, seen, http)
        reported = reports.withheld(st.reports["items"])

    version = policy.version if isinstance(policy, model.Policy) else 0
    docs, index = {}, {}
    for row, fetched, items in feeds:
        out, withheld, by_users = [], 0, 0
        for it in items:
            status, m, c = decide(it["hits"], st.verdict(it["key"]), policy, mode, tiers)
            withheld += status == "withhold"
            if a.mode == "run":  # the audit's log (T-465)
                st.log_headline(it["key"], it, row["id"], LOGGED[status], m,
                                books[row["lang"]].matched(it["title"], it["source"], it["host"])
                                if it["hits"] else [])
            if status == "publish" and reports.match_key(it["host"], it["title"]) in reported:
                by_users += 1
            elif status == "publish":
                out.append({k: it[k] for k in ("id", "title", "source", "host", "link")}
                           | {"at": unix(it["at"]), "m": m} | ({"c": c} if c else {}))
        docs[row["id"]] = {"schema": 1, "feed": row["id"], "lang": row["lang"], "mode": mode,
                           "policy": version, "generated": unix(now), "fetched": unix(fetched),
                           "items": out}
        index[row["id"]] = {"fetched": unix(fetched), "n": len(out), "withheld": withheld}
        lines.append(f"feed {row['id']}: {len(items)} kept, {len(out)} published, "
                     f"{withheld} withheld, {by_users} reported, fetched {iso(fetched)}")

    if a.mode == "run":
        v1 = a.out / "v1"
        shutil.rmtree(v1, ignore_errors=True)
        v1.mkdir(parents=True)
        for feed_id, doc in docs.items():
            (v1 / f"{feed_id}.json").write_text(
                json.dumps(doc, ensure_ascii=False, separators=(",", ":")), encoding="utf-8")
        (v1 / "index.json").write_text(json.dumps(
            {"schema": 1, "generated": unix(now), "mode": mode, "ai_off": ai_off,
             "policy": version, "feeds": index},
            ensure_ascii=False, separators=(",", ":")), encoding="utf-8")

    run = {"at": iso(now), "mode": a.mode, "out": mode, "ai_off": ai_off,
           "feeds": len(rows), "fetched": fetched_ok, "queue": queue} | meter_line(judge)
    before = next((r for r in reversed(st.meter["runs"]) if r["mode"] == "run"), {})
    st.add_run(run)
    st.save()
    red = []
    if fetched_ok == 0:
        # Google News answers every feed with 503 for an hour now and then (DEC-237).
        if a.mode == "run" and before.get("fetched") != 0:
            lines.append("no feed could be fetched (first time in a row; red if the next run "
                         "fails too)")
        else:
            red.append("no feed could be fetched")
    if ai_off == "error":
        red.append("the model layer fell to terms by error")
    lines += [f"mode {mode}, ai_off {ai_off}, fetched {fetched_ok}/{len(rows)}"] + money(st, run, env)
    if a.mode == "dry":
        tally: dict[tuple, int] = {}
        for j in judged:
            k = (j["lang"], j["category"], j["verdict"])
            tally[k] = tally.get(k, 0) + 1
        lines += [Private(f"judged {lang} {cat} {verdict}: {n}")
                  for (lang, cat, verdict), n in sorted(tally.items())]
        path = write_result(a.results, "dry", now, {"run": run, "feeds": index, "judged": judged,
                                                    "errors": judge.errors if judge else []})
        lines.append(f"result: {path}")
    lines.append("RED: " + "; ".join(red) if red else "green")
    report(lines, env, a.public_log, path.with_suffix(".txt") if a.mode == "dry" else None)
    return EXIT_RED if red else EXIT_OK


# ------------------------------------------------------------------ eval
def run_eval(a, env, now, client) -> int:
    policy = model.load_policy(a.policy)
    if isinstance(policy, str):
        print("policy:", policy)
        return EXIT_ERROR
    books, problems = terms.load_books()
    try:
        rows = json.loads(a.eval_set.read_text(encoding="utf-8"))["items"]
        rows = [{k: r[k] for k in ("id", "lang", "t", "s", "verdict", "category")} for r in rows]
    except (OSError, ValueError, KeyError, TypeError) as e:
        print("eval set unreadable:", e)
        return EXIT_ERROR
    if any(r["verdict"] not in ("block", "allow") for r in rows):
        print("eval set: verdict must be block or allow")
        return EXIT_ERROR
    models = model_ids(env)
    st = State(a.eval_state, now)  # never the job's ledger: every eval verdict is fresh
    off = ai_off_reason("eval", False, env, st, policy, client, models)
    if off:
        why = "no API key (ANTHROPIC_API_KEY or ANTHROPIC_API_KEY_FILE)" \
            if off == "error" and client is None and api_key(env) is None else off
        print(f"the model cannot be called: {why}")
        return EXIT_ERROR
    judge = make_judge(client, models, policy, env, st, bounded=False)
    lines = [f"eval {iso(now)}, policy {policy.version}, model {judge.models}, {len(rows)} rows"]
    lines += [f"note: {p}" for p in problems]
    passed, langs, judged = True, {}, []
    # expected verdict -> final verdict (block | allow | not_judged) -> rows
    confusion = {v: {"block": 0, "allow": 0, "not_judged": 0} for v in ("block", "allow")}
    blind = []  # must-block rows tier 1 tagged `none` with no term hit: never escalated
    for lang in sorted({r["lang"] for r in rows}):
        lang_rows = [r for r in rows if r["lang"] == lang]
        book = books.get(lang)
        hits = {r["id"]: book.hits(r["t"], r["s"]) if book else set() for r in lang_rows}
        done, _ = judge.run(lang, [(r["id"], r["t"], r["s"]) for r in lang_rows],
                            {k for k, h in hits.items() if h})
        not_judged = sum(r["id"] not in done for r in lang_rows)  # failed or never asked
        cats: dict[str, dict] = {}
        misses = []
        for r in lang_rows:
            c = cats.setdefault(r["category"], {"block": 0, "allow": 0, "block_passed": 0,
                                                "allow_blocked": 0, "not_judged": 0})
            c[r["verdict"]] += 1
            first = judge.first_answers.get(r["id"])
            tier = {"escalated": r["id"] in judge.escalated} | (
                {"tier1": {"verdict": first.verdict, "category": first.category,
                           "reason": first.reason}} if first else {})
            if r["verdict"] == "block" and first and first.category == "none" and not hits[r["id"]]:
                blind.append(Private(f"    {r['id']} [{r['category']}] tier 1 {first.verdict} "
                                     f"[none] {first.reason}"))
            ans = done.get(r["id"])
            if ans is None:
                c["not_judged"] += 1
                confusion[r["verdict"]]["not_judged"] += 1
                judged.append(r | {"got": None} | tier)
                continue
            got, row_hits = ans.verdict, hits[r["id"]]
            if got == "allow" and row_hits & policy.stance and ans.category not in policy.stance:
                got = "block"  # the job's rule: a term hit needs a stance category to pass
            confusion[r["verdict"]][got] += 1
            judged.append(r | {"got": got, "got_category": ans.category, "reason": ans.reason,
                               "term_hits": sorted(row_hits)} | tier)
            if got != r["verdict"]:
                c["block_passed" if r["verdict"] == "block" else "allow_blocked"] += 1
                misses.append(Private(f"    {r['id']} [{r['category']}] expected {r['verdict']}, "
                                      f"got {got} [{ans.category}] {ans.reason}"))
        n_allow = sum(c["allow"] for c in cats.values())
        block_passed = sum(c["block_passed"] for c in cats.values())
        allow_blocked = sum(c["allow_blocked"] for c in cats.values())
        ok = not block_passed and not not_judged and allow_blocked * 10 <= n_allow
        passed &= ok
        escalated = sum(r["id"] in judge.escalated for r in lang_rows)
        langs[lang] = {"pass": ok, "rows": len(lang_rows), "must_block_passed": block_passed,
                       "must_allow_blocked": allow_blocked, "allow_rows": n_allow,
                       "not_judged": not_judged, "escalated": escalated, "categories": cats}
        lines.append(f"{lang}: {'PASS' if ok else 'FAIL'}, {len(lang_rows)} rows"
                     f"{'' if len(lang_rows) >= 30 else ' (under 30: not offered)'}; must-block "
                     f"passed {block_passed}; must-allow blocked {allow_blocked}/{n_allow}; "
                     f"not judged {not_judged}; to tier 2 {escalated}")
        lines.append(Private(f"    {'category':<12} block  passed | allow  blocked | not judged"))
        for name, c in sorted(cats.items()):
            lines.append(Private(f"    {name:<12} {c['block']:>5} {c['block_passed']:>7} | "
                                 f"{c['allow']:>5} {c['allow_blocked']:>8} | {c['not_judged']:>10}"))
        lines += misses
    up = len(judge.escalated)
    tier2 = f"tier 2 {judge.second.model}" if judge.second else \
        "tier 2 not set (NEWS_AI_ESCALATE_MODEL), would send"
    lines.append(f"{tier2}: {up}/{len(rows)} rows ({up / len(rows) if rows else 0:.1%})")
    cb, ca = confusion["block"], confusion["allow"]
    lines.append(f"final verdicts: must-block -> block {cb['block']}, allow {cb['allow']}, "
                 f"not judged {cb['not_judged']}; must-allow -> allow {ca['allow']}, "
                 f"block {ca['block']}, not judged {ca['not_judged']}")
    lines.append(f"blind spot: {len(blind)} must-block rows tier 1 tagged none with no term hit "
                 "(never reach tier 2)")
    lines += blind
    run = {"at": iso(now), "mode": "eval", "policy": policy.version, "model": judge.models,
           "passed": passed} | meter_line(judge)
    st.add_run(run)
    st.save()
    path = write_result(a.results, "eval", now,
                        {"run": run, "langs": langs, "escalated": up, "confusion": confusion,
                         "blind_spot": len(blind), "rows": judged, "errors": judge.errors})
    lines.append(f"model stopped: {judge.stopped or 'no'}; failed calls: {len(judge.errors)}")
    lines += error_lines(judge)
    lines += money(st, run, env) + [f"result: {path}", "GATE PASSED" if passed else "RED: GATE FAILED"]
    report(lines, env, a.public_log, path.with_suffix(".txt"))
    return EXIT_OK if passed else EXIT_RED


# ------------------------------------------------------------------ audit
def patch_version() -> int:
    try:
        v = json.loads(terms.PATCH.read_text(encoding="utf-8") or "{}").get("v", 0)
    except (OSError, ValueError, AttributeError):
        return 0
    return v if isinstance(v, int) else 0


def run_audit(a, env, now, client, sleep) -> int:
    """T-465: the model judges the logged headlines first seen since the last
    finished audit (or --since); a verdict of this policy and these models is
    kept on the log entry and never asked again. A --scheduled audit that
    skips touches nothing: the next one starts from the same point."""
    skip = scheduled_audit_off(env) if a.scheduled else None
    if skip:
        report([f"audit {iso(now)}: skipped ({skip})", "green"], env, a.public_log)
        return EXIT_OK
    policy = model.load_policy(a.policy)
    if isinstance(policy, str):
        print("policy:", policy)
        return EXIT_ERROR
    books, problems = terms.load_books()
    if not books:
        print("no term list could be built:", *problems, sep="\n  ")
        return EXIT_ERROR
    models = model_ids(env)
    tiers = ">".join(models)
    st = State(a.state, now)
    pending = st.audit.get("pending")
    if pending and (pending["policy"], pending["models"]) != (policy.version, tiers):
        print(f"batch {pending['batch']} of policy {pending['policy']} and models "
              f"{pending['models']} is pending: collect it with that policy and those models "
              "first (runbook news-job.md §3)")
        return EXIT_ERROR
    off = ai_off_reason("audit", False, env, st, policy, client, models)
    if off and not (off == "cap" and pending):  # a pending batch is collected at the cap
        why = "no API key (ANTHROPIC_API_KEY or ANTHROPIC_API_KEY_FILE)" \
            if off == "error" and client is None and api_key(env) is None else off
        print(f"the model cannot be called: {why}")
        return EXIT_ERROR

    started = pending["at"] if pending else iso(now)
    since = pending["since"] if pending else \
        a.since or st.audit.get("last") or iso(now - dt.timedelta(days=LEDGER_DAYS))
    window = {k: e for k, e in st.headlines.items() if e["first"] >= since}
    labels = {k: books[e["lang"]].matched(e["title"], e["source"], e["host"])
              if e["lang"] in books else e["terms"] for k, e in window.items()}

    def fresh(e: dict) -> bool:
        v = e.get("audit")
        return bool(v) and (v["p"], v["m"]) == (policy.version, tiers)

    def by_lang(keys) -> dict[str, list[tuple[str, str, str]]]:
        out: dict[str, list] = {}
        for k in sorted((k for k in keys if k in st.headlines),
                        key=lambda k: st.headlines[k]["first"], reverse=True):
            e = st.headlines[k]
            out.setdefault(e["lang"], []).append((k, e["title"], e["source"]))
        return dict(sorted(out.items()))

    def record(done: dict[str, model.Answer]) -> None:
        for k, ans in done.items():
            if k in st.headlines:
                st.headlines[k]["audit"] = {"v": ans.verdict, "c": ans.category, "r": ans.reason,
                                            "p": policy.version, "m": tiers, "d": iso(now)}

    todo = [k for k, e in window.items() if not fresh(e)]
    path = "messages" if a.no_batch else "batch"
    failed: list[str] = []
    if a.no_batch:
        judge = make_judge(client, models, policy, env, st, bounded=False)
        for lang, heads in by_lang(todo).items():
            done, bad = judge.run(lang, heads, {k for k, _, _ in heads if labels[k]})
            record(done)
            failed += bad
    else:
        client = client or make_client(env)
        judge = model.Cascade(*(audit.BatchJudge(client, m, policy,
                                                  (usd_cap(env) or 0.0) - st.meter["usd"])
                                for m in models))
        meta = {"policy": policy.version, "models": tiers, "since": since, "at": started}

        def submit(j: audit.BatchJudge, keys, tier: int) -> dict | None:
            sent = j.submit(by_lang(keys), tier)
            return sent and sent | meta

        pending = pending or submit(judge.first, todo, 1)
        while pending:
            j = judge.judges[pending["tier"] - 1]
            if not j.wait(pending["batch"], a.wait * 60 // audit.POLL_S, sleep):
                break
            done, bad = j.collect(pending)
            failed += bad
            up = set()
            if pending["tier"] == 1 and judge.second is not None:
                up = {k for k, ans in done.items() if model.escalates(ans, bool(labels.get(k)))}
                judge.escalated |= up
            record({k: ans for k, ans in done.items() if k not in up})
            pending = submit(judge.second, up, 2) if up else None
        if pending:
            st.audit["pending"] = pending
        else:
            st.audit.pop("pending", None)

    judged = {k: e for k, e in window.items() if fresh(e)}
    unjudged = len(window) - len(judged)
    if not pending and not unjudged:
        st.audit["last"] = started
    run = {"at": iso(now), "mode": "audit", "path": path, "policy": policy.version,
           "model": tiers} | meter_line(judge)
    st.add_run(run)
    st.save()
    cand = audit.candidates(judged, labels, patch_version())
    data = {"run": run,
            "window": {"since": since, "until": started, "logged": len(window),
                       "judged": len(judged), "unjudged": unjudged,
                       "pending": pending["batch"] if pending else None},
            "findings": audit.findings(judged, labels), "candidates": cand["patch"],
            "evidence": cand["evidence"], "errors": judge.errors}
    out = write_result(a.results, "audit", now, data)
    md = out.with_suffix(".md")
    md.write_text(audit.markdown(data), encoding="utf-8")

    found = data["findings"]
    lines = [f"audit {iso(now)}, policy {policy.version}, models {tiers}, {path} path, "
             f"since {since}"] + [f"note: {p}" for p in problems]
    lines.append(f"log: {len(window)} headlines in the window, {len(judged)} judged, "
                 f"{unjudged} not judged ({len(failed)} failed)")
    lines.append(f"misses {found['misses']['n']} (+{found['misses']['caught_since']} matched by "
                 f"the lists since), over-blocks {found['over_blocks']['n']}; candidates: "
                 f"{len(cand['evidence'])} entries, never applied")
    lines += [Private(f"  tier {n} {j.model}: {j.calls} requests ({j.ok_calls} ok), "
                      f"{j.headlines} headlines, ${j.usd:.4f}"
                      + (" (batch, 50%)" if path == "batch" else ""))
              for n, j in enumerate(judge.judges, 1)]
    lines.append(Private(f"spend: this audit ${run['usd']:.4f}; month {st.meter['month']} "
                         f"${st.meter['usd']:.4f} of cap "
                         f"{env.get('NEWS_AI_USD_CAP') or DEFAULT_USD_CAP}"))
    lines += error_lines(judge)
    red = []
    if pending:
        red.append(f"batch {pending['batch']} (tier {pending['tier']}) still running after "
                   f"{a.wait} min: the next audit collects it")
    if judge.stopped:
        red.append(f"the model stopped: {judge.stopped}")
    if unjudged and not pending:
        red.append(f"{unjudged} headlines not judged: the next audit starts from {since} again")
    lines += [f"result: {out}", f"report: {md}", "RED: " + "; ".join(red) if red else "green"]
    report(lines, env, a.public_log, out.with_suffix(".txt"))
    return EXIT_RED if red else EXIT_OK


def since_arg(raw: str) -> str:
    for fmt in ("%Y-%m-%dT%H:%M:%SZ", "%Y-%m-%d"):
        try:
            return iso(dt.datetime.strptime(raw, fmt).replace(tzinfo=dt.timezone.utc))
        except ValueError:
            pass
    raise argparse.ArgumentTypeError("YYYY-MM-DD or YYYY-MM-DDTHH:MM:SSZ (UTC)")


def main(argv=None, env=None, now=None, get=feed.http_get, sleep=time.sleep, client=None,
         http=reports.http_json, page=publisher.http_get) -> int:
    ap = argparse.ArgumentParser(description=__doc__.split("\n")[0])
    ap.add_argument("mode", choices=("run", "dry", "eval", "audit"))
    ap.add_argument("--state", type=pathlib.Path, default=HERE / "state")
    ap.add_argument("--out", type=pathlib.Path, default=HERE / "public")
    ap.add_argument("--results", type=pathlib.Path, default=HERE / "results")
    ap.add_argument("--eval-state", type=pathlib.Path, default=HERE / "state-eval",
                    help="eval only: its own meter; the job's ledger is never read")
    ap.add_argument("--table", type=pathlib.Path, default=FEEDS)
    ap.add_argument("--policy", type=pathlib.Path, default=model.POLICY_DIR,
                    help="policy.md and categories.json (in GitHub: from the private data repo)")
    ap.add_argument("--eval-set", type=pathlib.Path,
                    help="eval only (default: eval_set.json in --policy)")
    ap.add_argument("--public-log", action="store_true",
                    help="the log is public (DEC-156): no spend, reason or verdicts by category "
                         "on stdout, no job summary; the whole report goes to --results")
    ap.add_argument("--feeds", help="dry only: comma-separated feed ids")
    ap.add_argument("--no-ai", action="store_true", help="dry only: fetch and filter, no model")
    ap.add_argument("--force-tier2", action="store_true",
                    help="run only: tier 2 judges its queue now, whatever the hour")
    ap.add_argument("--since", type=since_arg,
                    help="audit only: headlines first seen from this UTC date or time "
                         "(default: the start of the last finished audit)")
    ap.add_argument("--no-batch", action="store_true",
                    help="audit only: the Messages API at full price instead of the Batch API")
    ap.add_argument("--wait", type=int,
                    help=f"audit only: minutes to poll a batch (default {AUDIT_WAIT_MIN}); "
                         "one still running is collected by the next audit")
    ap.add_argument("--scheduled", action="store_true",
                    help="audit only: the weekly cron; skipped while NEWS_AI=on or "
                         "NEWS_AUDIT_WEEKLY=off")
    a = ap.parse_args(argv)
    if a.mode != "dry" and (a.feeds or a.no_ai):
        ap.error("--feeds and --no-ai belong to dry")
    if a.mode != "run" and a.force_tier2:
        ap.error("--force-tier2 belongs to run")
    if a.mode != "audit" and (a.since or a.no_batch or a.wait is not None or a.scheduled):
        ap.error("--since, --no-batch, --wait and --scheduled belong to audit")
    if a.wait is not None and a.wait < 0:
        ap.error("--wait must be 0 or more minutes")
    a.wait = AUDIT_WAIT_MIN if a.wait is None else a.wait
    a.eval_set = a.eval_set or a.policy / "eval_set.json"
    env = os.environ if env is None else env
    now = now or dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
    if a.mode == "eval":
        return run_eval(a, env, now, client)
    if a.mode == "audit":
        return run_audit(a, env, now, client, sleep)
    return run_feeds(a, env, now, get, sleep, client, http, page)


if __name__ == "__main__":
    sys.stdout.reconfigure(encoding="utf-8")
    sys.exit(main())
