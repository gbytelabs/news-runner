"""Headlines the app's users report (T-616, DEC-092).

The app logs `news_report` (T-615) with `feed_id`, `host`, `title` (the first
100 characters of the headline as shown) and `reason`. A `run` reads those
events from the GA4 BigQuery export at most every EVERY_H hours (the daily
tables of the last DAYS days and any intraday table), groups them by feed,
host and normalised title prefix, and counts distinct users. A headline that
USERS_TO_WITHHOLD distinct users report in one feed is withheld from every
feed from then on. Once a UTC day, when something changed, one GitHub issue
of the private data repo (NEWS_DATA_REPO, DEC-156) lists the reported
headlines; a comment line `keep <key>` from a member of the repo publishes
that headline again. The token is NEWS_REPORTS_TOKEN (Issues read and write on
that repo only), never GITHUB_TOKEN: the job runs in a public repo whose
issues anyone can read.

The user ids stay in memory: the state keeps counts, never an id. A BigQuery
or GitHub error is one log line; publishing goes on with the state it has.
"""

import datetime as dt
import hashlib
import json
import re
import urllib.error
import urllib.request

import terms
from state import from_iso, iso

PROJECT = "qibla-compass-and-prayer-times"
DATASET = "analytics_519295361"
DAYS = 7
EVERY_H = 3  # BigQuery bills the scanned columns of every table in the window
SLACK = dt.timedelta(minutes=30)  # a scheduled run GitHub starts late still reads
MAX_ROWS = 10_000
MAX_BYTES_BILLED = 2_000_000_000  # the query fails rather than bill more
USERS_TO_WITHHOLD = 2
PREFIX = 48  # normalised characters of the title; the app sends 100 raw ones
REASONS = ("offensive", "inappropriate", "wrong", "other")
NO_HOST = "none"  # what the app sends for an item without a source host (T-615)
ISSUE_TITLE = "News reports digest"
DIGEST_ROWS = 200
TRUSTED = {"OWNER", "MEMBER", "COLLABORATOR"}
KEEP_RE = re.compile(r"^\s*keep\s+([0-9a-f]{12})\s*$", re.IGNORECASE | re.MULTILINE)
TIMEOUT_S = 60

BQ_URL = f"https://bigquery.googleapis.com/bigquery/v2/projects/{PROJECT}/queries"
QUERY = """WITH r AS (
  SELECT user_pseudo_id AS user, event_timestamp AS t,
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'feed_id') AS feed_id,
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'host') AS host,
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'title') AS title,
    (SELECT value.string_value FROM UNNEST(event_params) WHERE key = 'reason') AS reason
  FROM `{project}.{dataset}.events_*`
  WHERE (_TABLE_SUFFIX BETWEEN '{start}' AND '{end}'
         OR _TABLE_SUFFIX BETWEEN 'intraday_{start}' AND 'intraday_{end}')
    AND event_name = 'news_report')
SELECT feed_id, host, title, reason, user, MIN(t) AS first, MAX(t) AS last
FROM r WHERE feed_id IS NOT NULL AND host IS NOT NULL AND title IS NOT NULL AND user IS NOT NULL
GROUP BY feed_id, host, title, reason, user
LIMIT {limit}"""


class ReportError(Exception):
    pass


def match_key(host: str, title: str) -> str:
    """One key for a headline in every feed: host + the normalised title prefix."""
    prefix = " ".join(terms.rc.normalize(title).split())[:PREFIX]
    raw = terms.rc.norm_host(host) + "\n" + prefix
    return hashlib.sha256(raw.encode()).hexdigest()[:12]


def http_json(method: str, url: str, headers: dict, body=None) -> tuple[int, object]:
    data = None if body is None else json.dumps(body).encode("utf-8")
    if data is not None:
        headers = headers | {"Content-Type": "application/json"}
    req = urllib.request.Request(url, data=data, method=method, headers=headers)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            return resp.status, json.loads(resp.read() or b"null")
    except urllib.error.HTTPError as e:
        try:
            return e.code, json.loads(e.read() or b"null")
        except ValueError:
            return e.code, None


def _message(data) -> str:
    if not isinstance(data, dict):
        return ""
    err = data.get("error")
    msg = err.get("message") if isinstance(err, dict) else data.get("message")
    return str(msg or "")[:200]


# ------------------------------------------------------------------ BigQuery
def read_bigquery(token: str, now: dt.datetime, http) -> tuple[list[dict], dict]:
    """-> (rows, {billed, cut}); raises ReportError."""
    end = now.date()
    sql = QUERY.format(project=PROJECT, dataset=DATASET, limit=MAX_ROWS,
                       start=(end - dt.timedelta(days=DAYS)).strftime("%Y%m%d"),
                       end=end.strftime("%Y%m%d"))
    status, data = http("POST", BQ_URL, {"Authorization": f"Bearer {token}"},
                        {"query": sql, "useLegacySql": False, "timeoutMs": TIMEOUT_S * 1000,
                         "maxResults": MAX_ROWS, "maximumBytesBilled": str(MAX_BYTES_BILLED)})
    if status != 200:
        raise ReportError(f"HTTP {status} {_message(data)}".rstrip())
    if not data.get("jobComplete"):
        raise ReportError(f"the query did not finish in {TIMEOUT_S} s")
    names = [f["name"] for f in data["schema"]["fields"]]
    rows = [dict(zip(names, (c["v"] for c in r["f"]))) for r in data.get("rows", [])]
    return rows, {"billed": int(data.get("totalBytesBilled") or 0),
                  "cut": "pageToken" in data}


def _micros(raw) -> str:
    return iso(dt.datetime.fromtimestamp(int(raw) / 1e6, dt.timezone.utc))


def tally(rows: list[dict]) -> dict[str, dict]:
    """Rows (one a user, feed, host, title and reason) -> match key ->
    {title, host, first, last, feeds: {feed: users}, reasons: {reason: users},
    count: the most users of one feed}."""
    groups: dict[str, dict] = {}
    for r in rows:
        if r["host"] == NO_HOST:
            r = r | {"host": ""}
        key = match_key(r["host"], r["title"])
        g = groups.setdefault(key, {"title": r["title"], "host": r["host"], "first": _micros(r["first"]),
                                    "last": _micros(r["last"]), "feeds": {}, "reasons": {}})
        g["first"] = min(g["first"], _micros(r["first"]))
        g["last"] = max(g["last"], _micros(r["last"]))
        g["feeds"].setdefault(r["feed_id"], set()).add(r["user"])
        reason = r["reason"] if r["reason"] in REASONS else "other"
        g["reasons"].setdefault(reason, set()).add(r["user"])
    for g in groups.values():
        g["feeds"] = {f: len(u) for f, u in g["feeds"].items()}
        g["reasons"] = {r: len(u) for r, u in g["reasons"].items()}
        g["count"] = max(g["feeds"].values())
    return groups


def merge(items: dict[str, dict], tallied: dict[str, dict], now: dt.datetime) -> int:
    """Counts only grow (the window moves); `reported` turns `withheld` at
    USERS_TO_WITHHOLD; `kept` stays. -> how many entries changed."""
    changed = 0
    for key, t in tallied.items():
        e = items.setdefault(key, {"title": t["title"], "host": t["host"], "first": t["first"],
                                   "last": t["last"], "count": 0, "feeds": {}, "reasons": {},
                                   "status": "reported"})
        before = (e["count"], e["feeds"], e["reasons"], e["status"])
        feeds = e["feeds"] | {f: max(n, e["feeds"].get(f, 0)) for f, n in t["feeds"].items()}
        reasons = e["reasons"] | {r: max(n, e["reasons"].get(r, 0)) for r, n in t["reasons"].items()}
        count = max(feeds.values())
        status = "withheld" if e["status"] == "reported" and count >= USERS_TO_WITHHOLD \
            else e["status"]
        e.update(first=min(e["first"], t["first"]), last=max(e["last"], t["last"]),
                 feeds=feeds, reasons=reasons, count=count, status=status)
        if (count, feeds, reasons, status) != before:
            e["changed"] = iso(now)
            if status == "withheld" and before[3] == "reported":
                e["withheld"] = iso(now)
            changed += 1
    return changed


def withheld(items: dict[str, dict]) -> set[str]:
    return {k for k, e in items.items() if e["status"] == "withheld"}


# ------------------------------------------------------------------ GitHub
class GitHub:
    def __init__(self, token: str, repo: str, api: str, http):
        self.base = f"{api.rstrip('/')}/repos/{repo}"
        self.headers = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.github+json",
                        "X-GitHub-Api-Version": "2022-11-28", "User-Agent": "news-job"}
        self.http = http

    def call(self, method: str, path: str, body=None, ok=(200,)) -> tuple[int, object]:
        status, data = self.http(method, self.base + path, self.headers, body)
        if status not in ok:
            raise ReportError(f"{method} {path.split('?')[0]}: HTTP {status} {_message(data)}".rstrip())
        return status, data


def read_keeps(gh: GitHub, meta: dict, items: dict[str, dict], now: dt.datetime) -> list[str]:
    """`keep <key>` lines in the issue's comments since the last read, from a
    member of the repo (never a bot): the headline is published again."""
    if "issue" not in meta:
        return []
    since = f"&since={meta['comments_at']}" if meta.get("comments_at") else ""
    _, comments = gh.call("GET", f"/issues/{meta['issue']}/comments?per_page=100{since}")
    lines = []
    for c in comments:
        if c["user"]["type"] == "Bot" or c.get("author_association") not in TRUSTED:
            continue
        for key in KEEP_RE.findall(c.get("body") or ""):
            key = key.lower()
            e = items.get(key)
            if e is None:
                lines.append(f"reports: keep {key}: no such report")
            elif e["status"] != "kept":
                e.update(status="kept", kept_by=c["user"]["login"], kept_note=c["html_url"],
                         changed=iso(now))
                lines.append(f"reports: keep {key} by {c['user']['login']}")
    meta["comments_at"] = iso(now)
    return lines


def _code(text: str) -> str:
    """A table cell that renders no link, mention or markup."""
    return "`" + " ".join(text.replace("`", "'").split()).replace("|", "\\|") + "`"


def _row(key: str, e: dict) -> str:
    link = f"[open]({e['link']})" if e.get("link") else ""
    feeds = ", ".join(f"{f} ({n})" for f, n in sorted(e["feeds"].items()))
    reasons = ", ".join(f"{r} {n}" for r, n in sorted(e["reasons"].items()))
    state = {"withheld": "yes", "reported": "no", "kept": f"no, kept by {e.get('kept_by', '?')}"}
    return f"| `{key}` | {_code(e['title'])} {link} | {_code(e['host'])} | {feeds} | {e['count']} " \
        f"| {reasons} | {state[e['status']]} |"


def render(entries: list[tuple[str, dict]], head: str) -> str:
    rows = sorted(entries, key=lambda kv: kv[1]["last"], reverse=True)
    lines = [head, "",
             "| key | title | host | feeds (users) | users | reasons | withheld |",
             "|---|---|---|---|---|---|---|"] + [_row(k, e) for k, e in rows[:DIGEST_ROWS]]
    if len(rows) > DIGEST_ROWS:
        lines.append(f"\n{len(rows) - DIGEST_ROWS} older entries are not listed.")
    return "\n".join(lines)


BODY_HEAD = (f"Headlines the app's users reported (`news_report`, T-616). A headline that "
             f"{USERS_TO_WITHHOLD} or more distinct users report in one feed is withheld from "
             f"every feed. To publish one again, comment a line `keep <key>`; the next run reads it. "
             f"Counts cover the last {DAYS} days of the analytics export and never go down.")


def digest(gh: GitHub, meta: dict, items: dict[str, dict], now: dt.datetime) -> list[str]:
    """Once a UTC day, when an entry changed since the last digest: the issue's
    body lists every entry and a comment the changed ones (the comment is the
    mail); the first digest opens the issue."""
    today = now.strftime("%Y-%m-%d")
    fresh = [(k, e) for k, e in items.items() if e.get("changed", "") > meta.get("digest_at", "")]
    if meta.get("digest_day") == today or not fresh:
        return []
    body = render(list(items.items()), BODY_HEAD)
    issue = meta.get("issue")
    if issue:
        status, _ = gh.call("PATCH", f"/issues/{issue}", {"body": body, "state": "open"},
                            ok=(200, 404, 410))
        if status != 200:
            issue = None
    if issue:
        gh.call("POST", f"/issues/{issue}/comments",
                {"body": render(fresh, f"Changed since the last digest ({today}):")}, ok=(201,))
        line = f"reports: digest comment on issue #{issue}, {len(fresh)} changed"
    else:
        _, data = gh.call("POST", "/issues", {"title": ISSUE_TITLE, "body": body}, ok=(201,))
        meta["issue"] = data["number"]
        line = f"reports: digest issue #{data['number']} opened, {len(items)} entries"
    meta.update(digest_day=today, digest_at=iso(now))
    return [line]


# ------------------------------------------------------------------ the step
def _error(e: Exception) -> str:
    return str(e) if isinstance(e, ReportError) else f"{type(e).__name__}: {e}"[:200]


def step(reports: dict, env, now: dt.datetime, feed_items: list[dict], http=http_json) -> list[str]:
    """A `run`'s reports step on the state's `reports` ({meta, items});
    never raises. -> log lines."""
    meta, items = reports["meta"], reports["items"]
    lines = []
    token = env.get("GCP_ACCESS_TOKEN", "").strip()
    due = "queried" not in meta or now - from_iso(meta["queried"]) >= dt.timedelta(hours=EVERY_H) - SLACK
    if not token:
        lines.append("reports: no GCP_ACCESS_TOKEN; BigQuery not read")
    elif due:
        try:
            rows, info = read_bigquery(token, now, http)
            changed = merge(items, tally(rows), now)
            meta["queried"] = iso(now)
            lines.append(f"reports: BigQuery {len(rows)} rows{' (cut)' if info['cut'] else ''}, "
                         f"{info['billed']} bytes billed, {changed} headlines changed")
        except Exception as e:  # noqa: BLE001 - a report error never stops publishing
            lines.append(f"reports: BigQuery skipped ({_error(e)})")
    for it in feed_items:
        e = items.get(match_key(it["host"], it["title"]))
        if e is not None and "link" not in e:
            e.update(title=it["title"], link=it["link"])
    gh_token, repo = env.get("NEWS_REPORTS_TOKEN", "").strip(), env.get("NEWS_DATA_REPO", "").strip()
    if not gh_token or not repo:
        lines.append("reports: no NEWS_REPORTS_TOKEN or NEWS_DATA_REPO; issue not read")
    else:
        gh = GitHub(gh_token, repo, env.get("GITHUB_API_URL") or "https://api.github.com", http)
        try:
            lines += read_keeps(gh, meta, items, now)
            lines += digest(gh, meta, items, now)
        except Exception as e:  # noqa: BLE001 - a report error never stops publishing
            lines.append(f"reports: GitHub skipped ({_error(e)})")
    n = {s: sum(e["status"] == s for e in items.values()) for s in ("withheld", "kept", "reported")}
    lines.append(f"reports: {n['withheld']} withheld, {n['kept']} kept, "
                 f"{n['reported']} below {USERS_TO_WITHHOLD} users")
    return lines
