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
2. The page's own published date, in this order: JSON-LD datePublished of the
   article, meta article:published_time, og:published_time, the other date
   metas (META_DATES), itemprop datePublished, a JSON `"published_at": <epoch>`,
   JSON-LD datePublished of the page. A bare <time> is no date: it is as often a
   story card's or the clock's. Marks of one kind that disagree are no date, and
   neither is a page that answered with the site's home page. A page that did
   not answer is read again in later runs.

`apply` then drops an item whose publisher date is older than feed.MAX_AGE and
shows the publisher date when it differs from Google's by more than DIFF. A
/2015/09/22/ in the URL older than that drops the item whatever the page says; a
page without a date is judged and dated by the day in its URL, if it has one.

Google lets about 30 links a run through, and the feeds bring ~175 new ones an
hour, so most links are never checked (31 Dec: 2,546 of 3,120). Re-crawled
archive pages come up in the search feeds (T-1505: Haber 7, 22 Sep 2015, shown
as 30 Dec 2026), which bring ~14 unchecked links a run: the caller puts those first
and holds back each one whose true date is not known, for want of a check or of
a date on the page. A topic feed's link without a date keeps Google's.
"""

import base64
import datetime as dt
import html.parser
import http.client
import json
import re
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
PAGE_TRIES = 3  # runs in which the publisher's page did not answer before that is final
READERS = 2  # raise it with a new date reader: the undated pages are read once more
DIFF = dt.timedelta(days=1)
HOME_PATH = re.compile(r"/?|/[a-z]{2}([-_][a-z]{2})?/?|/(index|default|home)\.\w+", re.I)
# Google requests: one that fails this way costs its links one try.
NETWORK_ERRORS = (OSError, http.client.HTTPException)
BATCH_URL = "https://news.google.com/_/DotsSplashUi/data/batchexecute"
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "text/html,application/xhtml+xml"}


class Throttled(Exception):
    """Google answered 429: no more Google requests this run."""


def http_get(url: str, data: bytes | None = None, headers: dict | None = None
             ) -> tuple[int, bytes, str]:
    """One request, redirects followed, at most PAGE_MAX_BYTES read
    (GOOGLE_MAX_BYTES from Google). Returns (status, body, final URL); raises on
    timeout or network error."""
    req = urllib.request.Request(url, data=data, headers=HEADERS | (headers or {}))
    cap = GOOGLE_MAX_BYTES if url.startswith("https://news.google.com/") else PAGE_MAX_BYTES
    try:
        with urllib.request.urlopen(req, timeout=PAGE_TIMEOUT_S) as resp:
            return resp.status, resp.read(cap), resp.geturl()
    except urllib.error.HTTPError as e:
        return e.code, b"", url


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
_SLASH_DAY = re.compile(r"/((?:19|20)\d\d)/([01]\d)/([0-3]\d)(?!\d)")
_URL_DAY = re.compile(r"(?<!\d)((?:19|20)\d\d)(?P<sep>[/_-]?)([01]\d)(?P=sep)([0-3]\d)"
                      r"(?:(?:[01]\d|2[0-3])[0-5]\d[0-5]\d\d{0,3})?(?!\d)")
_EPOCH = re.compile(r'\\?"published_at\\?"\s*:\s*\\?"?(\d{10})(?:\d{3})?(?!\d)')
_LD_DATE = re.compile(r"""["']datePublished["']\s*:\s*["']([^"']+)["']""")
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
        zone = m[7]
        if zone and zone != "Z":
            z = zone.replace(":", "")
            offset = dt.timedelta(hours=int(z[1:3]), minutes=int(z[3:5]))
            at = at - offset if z[0] == "+" else at + offset
    except (ValueError, OverflowError):  # 0001-01-01T00:00:00+03:00 is .NET's "no date"
        return None
    if at.year < 1995 or at > now + dt.timedelta(days=1):
        return None
    return at


def url_date(url: str, now: dt.datetime, form: re.Pattern = _URL_DAY) -> dt.datetime | None:
    """The day in a URL's path (/2026/12/30/, 2026-12-30, 20261230, or a 14 to 17
    digit timestamp); None without one. A number that is no calendar day, before
    1995 or more than a day ahead is a serial number, not a day. `form`
    _SLASH_DAY reads /2026/12/30/ only."""
    try:
        path = urllib.parse.urlsplit(url).path
    except ValueError:
        return None
    for m in form.finditer(path):
        y, mon, day = [g for g in m.groups() if g and g.isdigit()]
        at = parse_date(f"{y}-{mon}-{day}", now)
        if at:
            return at
    return None


META_DATES = ("datepublished", "date", "pubdate", "dc.date.issued", "parsely-pub-date")


class _Dates(html.parser.HTMLParser):
    def __init__(self):
        super().__init__(convert_charrefs=True)
        self.ld, self.meta, self.itemprop = [], {}, []
        self._in_ld = False

    def handle_starttag(self, tag, attrs):
        a = {k.lower(): (v or "") for k, v in attrs}
        if tag == "script" \
                and a.get("type", "").split(";")[0].strip().lower() == "application/ld+json":
            self._in_ld = True
            self.ld.append("")
        if tag == "meta" and a.get("content"):
            self.meta.setdefault((a.get("property") or a.get("name") or "").lower(), a["content"])
        if a.get("itemprop", "").lower() == "datepublished":
            self.itemprop.append(a.get("content") or a.get("datetime") or "")

    def handle_endtag(self, tag):
        if tag == "script":
            self._in_ld = False

    def handle_data(self, data):
        if self._in_ld:
            self.ld[-1] += data


def _ld_nodes(node):
    """The JSON-LD things that describe the page itself: the top level, @graph
    and mainEntity, not what an item list, a related link or a comment holds."""
    if isinstance(node, list):
        for n in node:
            yield from _ld_nodes(n)
    elif isinstance(node, dict):
        yield node
        for key in ("@graph", "mainEntity", "mainEntityOfPage"):
            yield from _ld_nodes(node.get(key))


def _ld_dates(blocks: list[str], paths: set[str]) -> tuple[list[str], list[str]]:
    """datePublished of the article(s) and of the page (WebPage, no type). An
    article whose URL is one of `paths` rules out the others."""
    own, articles, page = [], [], []
    for block in blocks:
        try:
            nodes = list(_ld_nodes(json.loads(block, strict=False)))
        except RecursionError:
            continue
        except ValueError:  # shorouknews.com writes its JSON in single quotes
            articles += _LD_DATE.findall(block)
            continue
        for n in nodes:
            raw, kind = n.get("datePublished"), str(n.get("@type") or "")
            if not isinstance(raw, str):
                continue
            if re.search(r"(Article|Posting)\b", kind):
                main = n.get("mainEntityOfPage")
                urls = (n.get("url"), n.get("@id"), main.get("@id") if isinstance(main, dict) else main)
                (own if paths & {_path(u) for u in urls} else articles).append(raw)
            elif not kind or "WebPage" in kind or "CreativeWork" in kind:
                page.append(raw)
    return own or articles, page


def _path(url) -> str | None:
    """A URL's path for comparison; None for none and for a home page."""
    try:
        path = urllib.parse.unquote(urllib.parse.urlsplit(url).path) if isinstance(url, str) else ""
    except ValueError:
        return None
    return path.rstrip("/").lower() or None


def published(page: bytes, now: dt.datetime, urls: tuple[str, ...] = ()
              ) -> tuple[dt.datetime, str] | None:
    """The page's own published date and where it was found (ld · article · og ·
    meta · itemprop · json · ldpage); None when the page has none. `urls`: the
    page's address, asked and final."""
    text = page.decode("utf-8", "replace")
    p = _Dates()
    try:
        p.feed(text)
        p.close()
    except (AssertionError, ValueError):
        pass
    articles, ld_page = _ld_dates(p.ld, {_path(u) for u in urls} - {None})
    epochs = [dt.datetime.fromtimestamp(int(n), dt.timezone.utc).isoformat()
              for n in _EPOCH.findall(text)]
    for where, raws in (("ld", articles), ("article", [p.meta.get("article:published_time")]),
                        ("og", [p.meta.get("og:published_time")]),
                        *(("meta", [p.meta.get(name)]) for name in META_DATES),
                        ("itemprop", p.itemprop), ("json", epochs), ("ldpage", ld_page)):
        found = [at for at in (parse_date(raw, now) for raw in raws) if at]
        if found and max(found) - min(found) <= DIFF:
            return found[0], where
    return None


def page_date(url: str, now: dt.datetime, get=http_get) -> dict:
    """A cache entry for a publisher page: {at, r: date|no_date|page, w?, v?}.
    Whatever goes wrong with a page is that page's (T-1505)."""
    try:
        status, body, *final = get(url)
        if status != 200:
            return {"at": None, "r": "page"}
        final = final[0] if final else url
        home = HOME_PATH.fullmatch(urllib.parse.urlsplit(final).path) and _path(final) != _path(url)
        found = None if home else published(body, now, (url, final))
    except Exception:  # noqa: BLE001 - e.g. http.client.IncompleteRead (T-671)
        return {"at": None, "r": "page"}
    if not found:
        return {"at": None, "r": "no_date", "v": READERS}
    return {"at": found[0].strftime("%Y-%m-%dT%H:%M:%SZ"), "r": "date", "w": found[1]}


# ------------------------------------------------------------------ a run
def checked(entry: dict | None) -> bool:
    """The entry is final. An unanswered page (`page`; no `n` = one try) is
    final after PAGE_TRIES; an undated page and one dated by a bare <time> (both
    of before READERS) are read again."""
    if not entry or "r" not in entry or entry.get("w") == "time":
        return False
    if entry["r"] == "no_date":
        return entry.get("v") == READERS
    return entry["r"] != "page" or entry.get("n", 1) >= PAGE_TRIES


def resolve(cache: dict, links: list[str], now: dt.datetime, get=http_get, sleep=time.sleep,
            clock=time.monotonic) -> dict:
    """Resolves the links not yet checked in `cache` in the caller's order, at
    most RUN_BUDGET, Google requests GOOGLE_GAP_S apart for at most
    RUN_SECONDS. A final entry is {d, at, r, w?, u?}; a link Google gave no URL
    for is tried in GOOGLE_TRIES runs ({d, n}) before it is final as `google`,
    and a page that did not answer is read again (no Google request, RUN_BUDGET
    of its own) until it is final.
    The pages read are in the cache even when this raises.
    -> counts: requests (to Google), pages, throttled, one per reason of the
    links that became final, pending (links still to do) and seconds."""
    today = now.strftime("%Y-%m-%d")
    for link in links:
        if link in cache:
            cache[link]["d"] = today
    left = [l for l in dict.fromkeys(links) if not checked(cache.get(l))]
    again = [l for l in left if "u" in cache.get(l, {})][:RUN_BUDGET]
    todo = [l for l in left if "u" not in cache.get(l, {})][:RUN_BUDGET]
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
        status, body, *_ = get(url, data, headers) if data else get(url)
        if status == 429:
            raise Throttled
        return body if status == 200 else None

    signed = []  # (link, (id, ts, sg)) waiting for one batchexecute request
    try:
        for link in again:
            read(link, cache[link]["u"])
        for link in todo:
            url = decode_offline(link)
            if url:
                read(link, url)
                continue
            if clock() - start > RUN_SECONDS:
                break
            try:
                sig = signature(google(link) or b"")
            except NETWORK_ERRORS:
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
        for link, (url, fut) in reads.items():  # kept whatever stopped the step
            entry = {"d": today, "u": url} | fut.result()
            if entry["r"] == "page":
                before = cache.get(link, {})
                entry["n"] = before.get("n", 1) + 1 if "u" in before else 1
            cache[link] = entry
    for link in again + todo:
        r = cache.get(link, {}).get("r")
        if r:
            n[r] = n.get(r, 0) + 1
    n["pending"] = sum(not checked(cache.get(l)) for l in dict.fromkeys(links))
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
    except NETWORK_ERRORS:
        body = None
    urls = batch_urls(body, entries) if body else {}
    for link, (gid, _, _) in signed:
        if gid in urls:
            read(link, urls[gid])
        else:
            missed(cache, link, today)


def apply(items: list[dict], cache: dict, now: dt.datetime, hold: bool = False
          ) -> tuple[list[dict], int, int, int]:
    """Items ({at: iso, link}) with the publisher's date: older than
    feed.MAX_AGE = dropped; more than DIFF from Google's = `at` replaced. A
    /2015/09/22/ in the URL older than MAX_AGE drops the item whatever the page
    says; with no page date, the day in the URL is the item's date (dropped, or
    `at` = that day). `hold` leaves out the items with neither date (not checked
    yet, or undated). -> (items, dropped, redated, held)."""
    out, dropped, redated, held = [], 0, 0, 0
    for it in items:
        entry = cache.get(it["link"], {})
        raw = entry.get("at") if entry.get("w") != "time" else None
        url = entry.get("u", "")
        day = url_date(url, now, _SLASH_DAY) or (None if raw else url_date(url, now))
        if day and day < now - feed.MAX_AGE:
            dropped += 1
            continue
        if not raw and not day:
            held += hold
            out += [] if hold else [it]
            continue
        at = dt.datetime.strptime(raw, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=dt.timezone.utc) \
            if raw else min(day, now)
        google_at = dt.datetime.strptime(it["at"], "%Y-%m-%dT%H:%M:%SZ").replace(
            tzinfo=dt.timezone.utc)
        if at < now - feed.MAX_AGE:
            dropped += 1
            continue
        moved = abs(at - google_at) > DIFF
        redated += moved
        out.append(it | {"at": at.strftime("%Y-%m-%dT%H:%M:%SZ")} if moved or not raw else it)
    return out, dropped, redated, held
