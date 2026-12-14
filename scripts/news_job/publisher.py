"""The publisher's own date (T-618). Google News gives an old article a new
pubDate when it crawls it again (Haber 7 "Kadir Gecesi'ne doğru", 30 Jun 2016,
was published as 30 Nov 2026), so each link new to the job is resolved once:

1. The publisher URL. An article id is base64url protobuf. The old form holds
   the URL itself and is decoded here; the current form ("AU_yqL...") holds an
   opaque token, and Google answers no HTTP redirect for it (the article page
   is a 200 that redirects in JavaScript). It is resolved the way the article
   page's own script does: the page carries `data-n-a-ts` and `data-n-a-sg`,
   and the batchexecute RPC `Fbv4je` ("garturlreq") turns id + ts + sg into the
   URL. That RPC is undocumented: if Google changes it, every link counts as
   unresolved and keeps Google's date (the job publishes as before).
2. The page's published date: JSON-LD datePublished, meta article:published_time,
   og:published_time, itemprop datePublished, then the first <time datetime>.

`apply` then drops an item whose publisher date is older than feed.MAX_AGE and
shows the publisher date when it differs from Google's by more than DIFF.
Nothing here stops publishing: every failure leaves Google's date.
"""

import base64
import datetime as dt
import html.parser
import json
import re
import socket
import time
import urllib.error
import urllib.parse
import urllib.request
from concurrent.futures import ThreadPoolExecutor

import feed

RUN_BUDGET = 150  # links resolved a run; the rest wait for the next run
RUN_SECONDS = 180  # Google requests stop after this; started page reads finish
GOOGLE_GAP_S = 5.0  # 3 Dec, 12 s apart: one 429 in about 15 article pages, gone in 150 s
BATCH_SIZE = 10  # article ids in one batchexecute request
PAGE_TIMEOUT_S = 6
PAGE_MAX_BYTES = 1024 * 1024  # what is read of a page; the date is in its head
GOOGLE_MAX_BYTES = 2 * 1024 * 1024  # Google's article page: ~0.6 MB, the signature at its end
PAGE_WORKERS = 8
GOOGLE_TRIES = 3  # runs in which Google gave no URL before the link counts as unresolved
DIFF = dt.timedelta(days=1)
BATCH_URL = "https://news.google.com/_/DotsSplashUi/data/batchexecute"
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}


class Throttled(Exception):
    """Google answered 429: no more Google requests this run."""


def http_get(url: str, data: bytes | None = None, headers: dict | None = None
             ) -> tuple[int, bytes]:
    """One request, redirects followed, at most PAGE_MAX_BYTES read
    (GOOGLE_MAX_BYTES from Google). Returns (status, body); raises on timeout
    or network error."""
    req = urllib.request.Request(url, data=data, headers=HEADERS | (headers or {}))
    cap = GOOGLE_MAX_BYTES if url.startswith("https://news.google.com/") else PAGE_MAX_BYTES
    try:
        with urllib.request.urlopen(req, timeout=PAGE_TIMEOUT_S) as resp:
            return resp.status, resp.read(cap)
    except urllib.error.HTTPError as e:
        return e.code, b""


# ------------------------------------------------------------------ the URL
def article_id(link: str) -> str:
    return link.rsplit("/", 1)[-1]


def decode_offline(link: str) -> str | None:
    """The URL inside an old-form id (0x08 0x13 0x22 <len> <url>); None for
    the current form or anything unreadable."""
    raw = article_id(link)
    try:
        data = base64.urlsafe_b64decode(raw + "=" * (-len(raw) % 4))
    except ValueError:
        return None
    if data[:3] != b"\x08\x13\x22":
        return None
    n, shift, i = 0, 0, 3
    while i < len(data):
        n |= (data[i] & 0x7F) << shift
        shift += 7
        i += 1
        if not data[i - 1] & 0x80:
            break
    url = data[i:i + n]
    if not url.startswith((b"https://", b"http://")):
        return None
    return url.decode("utf-8", "replace")


_TS = re.compile(rb'data-n-a-ts="(\d+)"')
_SG = re.compile(rb'data-n-a-sg="([A-Za-z0-9_-]+)"')


def signature(page: bytes) -> tuple[int, str] | None:
    ts, sg = _TS.search(page), _SG.search(page)
    return (int(ts[1]), sg[1].decode()) if ts and sg else None


def batch_body(entries: list[tuple[str, int, str]]) -> bytes:
    """One batchexecute request for (id, ts, sg) entries; the answers carry
    the entry's index ("1", "2", ...)."""
    rpcs = []
    for n, (gid, ts, sg) in enumerate(entries, 1):
        req = ["garturlreq", [["X", "X", ["X", "X"], None, None, 1, 1, "US:en", None, 1, None,
                               None, None, None, None, 0, 1], "X", "X", 1, [1, 1, 1], 1, 1,
                              None, 0, 0, None, 0], gid, ts, sg]
        rpcs.append(["Fbv4je", json.dumps(req, separators=(",", ":")), None, str(n)])
    return urllib.parse.urlencode({"f.req": json.dumps([rpcs], separators=(",", ":"))}).encode()


def batch_urls(body: bytes, entries: list[tuple[str, int, str]]) -> dict[str, str]:
    """id -> URL for the answers that hold one."""
    text = body.decode("utf-8", "replace")
    out = {}
    for m in re.finditer(r'\[\s*"wrb\.fr"', text):
        try:
            env, _ = json.JSONDecoder().raw_decode(text, m.start())
            ans = json.loads(env[2])
            n = int(env[6]) if env[6] != "generic" else 1
        except (ValueError, TypeError, IndexError):
            continue
        if isinstance(ans, list) and len(ans) > 1 and ans[0] == "garturlres" \
                and isinstance(ans[1], str) and ans[1].startswith(("https://", "http://")) \
                and 1 <= n <= len(entries):
            out[entries[n - 1][0]] = ans[1]
    return out


# ------------------------------------------------------------------ the date
_ISO = re.compile(r"(\d{4})-(\d{2})-(\d{2})(?:[T ](\d{2}):(\d{2})(?::(\d{2})(?:\.\d+)?)?)?"
                  r"\s*(Z|[+-]\d{2}:?\d{2})?")


def parse_date(raw: str, now: dt.datetime) -> dt.datetime | None:
    """ISO 8601 date or time → aware UTC (no zone = UTC); None when unreadable,
    before 1995 or more than a day ahead."""
    m = _ISO.search(raw or "")
    if not m:
        return None
    try:
        at = dt.datetime(int(m[1]), int(m[2]), int(m[3]), int(m[4] or 0), int(m[5] or 0),
                         int(m[6] or 0), tzinfo=dt.timezone.utc)
    except ValueError:
        return None
    zone = m[7]
    if zone and zone != "Z":
        z = zone.replace(":", "")
        offset = dt.timedelta(hours=int(z[1:3]), minutes=int(z[3:5]))
        at = at - offset if z[0] == "+" else at + offset
    if at.year < 1995 or at > now + dt.timedelta(days=1):
        return None
    return at


class _Dates(html.parser.HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.ld, self.meta, self.itemprop, self.time = [], {}, None, None
        self._in_ld = False

    def handle_starttag(self, tag, attrs):
        a = {k.lower(): (v or "") for k, v in attrs}
        if tag == "script" and a.get("type", "").lower().strip() == "application/ld+json":
            self._in_ld = True
            self.ld.append("")
        if tag == "meta":
            name = (a.get("property") or a.get("name") or "").lower()
            if name in ("article:published_time", "og:published_time") and a.get("content"):
                self.meta.setdefault(name, a["content"])
        if a.get("itemprop", "").lower() == "datepublished" and self.itemprop is None:
            self.itemprop = a.get("content") or a.get("datetime") or None
        if tag == "time" and a.get("datetime") and self.time is None:
            self.time = a["datetime"]

    def handle_endtag(self, tag):
        if tag == "script":
            self._in_ld = False

    def handle_data(self, data):
        if self._in_ld:
            self.ld[-1] += data


def _ld_date(blocks: list[str]) -> str | None:
    def walk(node):
        if isinstance(node, dict):
            if isinstance(node.get("datePublished"), str):
                return node["datePublished"]
            nodes = list(node.values())
        elif isinstance(node, list):
            nodes = node
        else:
            return None
        for n in nodes:
            found = walk(n)
            if found:
                return found
        return None

    for block in blocks:
        try:
            found = walk(json.loads(block))
        except ValueError:
            m = re.search(r'"datePublished"\s*:\s*"([^"]+)"', block)
            found = m and m[1]
        if found:
            return found
    return None


def published(page: bytes, now: dt.datetime) -> tuple[dt.datetime, str] | None:
    """The page's own published date and where it was found
    (ld · article · og · itemprop · time); None when the page has none."""
    p = _Dates()
    try:
        p.feed(page.decode("utf-8", "replace"))
        p.close()
    except (AssertionError, ValueError):
        pass
    for where, raw in (("ld", _ld_date(p.ld)), ("article", p.meta.get("article:published_time")),
                       ("og", p.meta.get("og:published_time")), ("itemprop", p.itemprop),
                       ("time", p.time)):
        at = parse_date(raw, now) if raw else None
        if at:
            return at, where
    return None


def page_date(url: str, now: dt.datetime, get=http_get) -> dict:
    """A cache entry for a publisher page: {at, r: date|no_date|page, w?}."""
    try:
        status, body = get(url)
    except Exception:  # noqa: BLE001 - e.g. http.client.IncompleteRead: this page only (T-671)
        return {"at": None, "r": "page"}
    if status != 200:
        return {"at": None, "r": "page"}
    found = published(body, now)
    if not found:
        return {"at": None, "r": "no_date"}
    return {"at": found[0].strftime("%Y-%m-%dT%H:%M:%SZ"), "r": "date", "w": found[1]}


# ------------------------------------------------------------------ a run
def resolve(cache: dict, links: list[str], now: dt.datetime, get=http_get, sleep=time.sleep,
            clock=time.monotonic) -> dict:
    """Resolves the links not yet in `cache` (newest first is the caller's
    order), at most RUN_BUDGET, Google requests GOOGLE_GAP_S apart for at most
    RUN_SECONDS. A final entry is {d, at, r, w?, u?}; a link Google gave no URL
    for is tried in GOOGLE_TRIES runs ({d, n}) before it is final as `google`.
    -> counts: requests (to Google), pages, throttled, one per reason of the
    links that became final, pending (links still to do) and seconds."""
    today = now.strftime("%Y-%m-%d")
    for link in links:
        if link in cache:
            cache[link]["d"] = today
    todo = [l for l in dict.fromkeys(links) if "r" not in cache.get(l, {})][:RUN_BUDGET]
    n = {"requests": 0, "pages": 0, "throttled": False}
    start = clock()
    pool = ThreadPoolExecutor(PAGE_WORKERS)
    reads = {}

    def read(link: str, url: str) -> None:
        n["pages"] += 1
        reads[link] = (url, pool.submit(page_date, url, now, get))

    def google(url: str, data: bytes | None = None, headers=None) -> bytes | None:
        if n["requests"]:
            sleep(GOOGLE_GAP_S)
        n["requests"] += 1
        status, body = get(url, data, headers) if data else get(url)
        if status == 429:
            raise Throttled
        return body if status == 200 else None

    signed = []  # (link, (id, ts, sg)) waiting for one batchexecute request
    try:
        for link in todo:
            url = decode_offline(link)
            if url:
                read(link, url)
                continue
            if clock() - start > RUN_SECONDS:
                break
            try:
                sig = signature(google(link) or b"")
            except (TimeoutError, socket.timeout, urllib.error.URLError, OSError):
                sig = None
            except Throttled:  # the signatures already read still get their URLs
                n["throttled"] = True
                break
            if sig:
                signed.append((link, (article_id(link), *sig)))
            else:
                missed(cache, link, today)
            if len(signed) == BATCH_SIZE:
                batch(signed, google, read, cache, today)
                signed = []
        if signed:
            batch(signed, google, read, cache, today)
    except Throttled:
        n["throttled"] = True
    finally:
        pool.shutdown(wait=True)
    for link, (url, fut) in reads.items():
        cache[link] = {"d": today, "u": url} | fut.result()
    for link in todo:
        r = cache.get(link, {}).get("r")
        if r:
            n[r] = n.get(r, 0) + 1
    n["pending"] = sum("r" not in cache.get(l, {}) for l in dict.fromkeys(links))
    n["seconds"] = round(clock() - start)
    return n


def missed(cache: dict, link: str, today: str) -> None:
    tries = cache.get(link, {}).get("n", 0) + 1
    cache[link] = {"d": today, "at": None, "r": "google"} if tries >= GOOGLE_TRIES \
        else {"d": today, "n": tries}


def batch(signed, google, read, cache, today) -> None:
    entries = [e for _, e in signed]
    try:
        body = google(BATCH_URL, batch_body(entries),
                      {"Content-Type": "application/x-www-form-urlencoded;charset=UTF-8"})
    except (TimeoutError, socket.timeout, urllib.error.URLError, OSError):
        body = None
    urls = batch_urls(body, entries) if body else {}
    for link, (gid, _, _) in signed:
        if gid in urls:
            read(link, urls[gid])
        else:
            missed(cache, link, today)


def apply(items: list[dict], cache: dict, now: dt.datetime) -> tuple[list[dict], int, int]:
    """Items ({at: iso, link}) with the publisher's date: older than
    feed.MAX_AGE = dropped; more than DIFF from Google's = `at` replaced.
    -> (items, dropped, redated)."""
    out, dropped, redated = [], 0, 0
    for it in items:
        raw = cache.get(it["link"], {}).get("at")
        if not raw:
            out.append(it)
            continue
        at = dt.datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc)
        google_at = dt.datetime.strptime(it["at"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=dt.timezone.utc)
        if at < now - feed.MAX_AGE:
            dropped += 1
        elif abs(at - google_at) > DIFF:
            redated += 1
            out.append(it | {"at": raw})
        else:
            out.append(it)
    return out, dropped, redated
