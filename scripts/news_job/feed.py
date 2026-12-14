"""Fetch and parse the Google News RSS feeds (ADR-011 §1, Amendment 1 A1.2).

The parser mirrors lib/services/news/feed/google_news_rss_source.dart: the
headline minus its " - <source>" suffix, source name + host, date, link without
its query; dropped are a non-https link, no date, no source, older than 30 days
and beyond 40 items. If the two disagree, the Dart code wins and this copy is
fixed. One drop is the job's own (T-610): an item whose source host is a social
network (SOCIAL_HOSTS or a subdomain) is a post, not news.
"""

import datetime as dt
import re
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from dataclasses import dataclass

MAX_ITEMS = 40
MAX_AGE = dt.timedelta(days=30)
MAX_BYTES = 1024 * 1024
TIMEOUT_S = 10
LANE_GAP_S = 2.0
MAX_429_IN_A_ROW = 3
SOCIAL_HOSTS = ("facebook.com", "instagram.com", "x.com", "twitter.com", "tiktok.com",
                "youtube.com")
HEADERS = {"User-Agent": "Mozilla/5.0", "Accept": "application/rss+xml, application/xml"}


@dataclass(frozen=True)
class Item:
    id: str
    title: str
    source: str
    host: str
    at: dt.datetime
    link: str


class Items(list):
    """One feed's items; `malformed` counts the items whose parse raised, skipped (T-671)."""
    malformed = 0


@dataclass(frozen=True)
class FeedError:
    """`reason`: http · timeout · offline · error · too_large · parse · lang_mismatch ·
    throttled."""
    reason: str
    detail: str = ""


_MONTHS = {m: i + 1 for i, m in enumerate(
    "jan feb mar apr may jun jul aug sep oct nov dec".split())}
_RFC822 = re.compile(
    r"^(?:[A-Za-z]{3},\s*)?(\d{1,2})\s+([A-Za-z]{3})\s+(\d{4})\s+"
    r"(\d{2}):(\d{2})(?::(\d{2}))?\s*(GMT|UTC?|Z|[+-]\d{4})?$")


def parse_rfc822(raw: str) -> dt.datetime | None:
    """RSS `pubDate` → aware UTC; None when unreadable."""
    m = _RFC822.match(raw.strip())
    if not m or m[2].lower() not in _MONTHS:
        return None
    try:
        at = dt.datetime(int(m[3]), _MONTHS[m[2].lower()], int(m[1]), int(m[4]),
                         int(m[5]), int(m[6] or 0), tzinfo=dt.timezone.utc)
    except ValueError:
        return None
    zone = m[7]
    if zone and zone[0] in "+-":
        offset = dt.timedelta(hours=int(zone[1:3]), minutes=int(zone[3:5]))
        at = at - offset if zone[0] == "+" else at + offset
    return at


def _primary(tag: str) -> str:
    return re.split(r"[-_]", tag)[0].lower()


def _text(e: ET.Element, name: str) -> str:
    return (e.findtext(name) or "").strip()


_SCHEME = re.compile(r"^[A-Za-z][A-Za-z0-9+.-]*://")


def source_name(raw: str) -> str:
    """A source Google News gives as a URL ('https://www.sabanew.net/', T-625) → its
    host without `www.` ('sabanew.net'); any other name is returned unchanged."""
    if _SCHEME.match(raw):
        host = urllib.parse.urlsplit(raw).hostname or ""
    elif raw.endswith("/") and "." in raw and not any(c.isspace() for c in raw):
        host = raw.split("/", 1)[0].lower()
    else:
        return raw
    host = host.removeprefix("www.")
    return host or raw


def _item(e: ET.Element) -> Item | None:
    raw_title = _text(e, "title")
    source_el = e.find("source")
    source = (source_el.text or "").strip() if source_el is not None else ""
    at = parse_rfc822(_text(e, "pubDate"))
    link = urllib.parse.urlsplit(_text(e, "link"))
    if not raw_title or not source or at is None:
        return None
    if link.scheme != "https" or not link.hostname:
        return None
    suffix = f" - {source}"
    title = raw_title[: -len(suffix)].strip() if raw_title.endswith(suffix) else raw_title
    if not title:
        return None
    bare = urllib.parse.urlunsplit(("https", link.netloc, link.path, "", ""))
    guid = _text(e, "guid")
    source_url = urllib.parse.urlsplit(source_el.get("url", "")) if source_el is not None else None
    host = (source_url.hostname or "").lower() if source_url else ""
    if any(host == s or host.endswith("." + s) for s in SOCIAL_HOSTS):
        return None
    return Item(id=guid or bare, title=title, source=source_name(source), host=host, at=at,
                link=bare)


def parse(body: bytes, lang: str, now: dt.datetime) -> Items | FeedError:
    try:
        root = ET.fromstring(body.decode("utf-8"))
    except (UnicodeDecodeError, ET.ParseError) as e:
        return FeedError("parse", str(e))
    channel = root.find("channel") if root.tag == "rss" else None
    if channel is None:
        return FeedError("parse", "not rss")
    feed_lang = _text(channel, "language")
    if _primary(feed_lang) != _primary(lang):
        return FeedError("lang_mismatch", feed_lang or "none")
    oldest = now - MAX_AGE
    ids, items = set(), Items()
    for element in channel.findall("item"):
        try:
            item = _item(element)
        except Exception:  # noqa: BLE001 - a bad link (urlsplit's ValueError): this item only
            items.malformed += 1
            continue
        if item is None or item.at < oldest or item.id in ids:
            continue
        ids.add(item.id)
        items.append(item)
        if len(items) == MAX_ITEMS:
            break
    return items or FeedError("parse", f"no valid item ({items.malformed} malformed)"
                                       if items.malformed else "no valid item")


def http_get(url: str) -> tuple[int, bytes]:
    """One GET, no retry. Returns (status, body); raises on timeout or network error."""
    req = urllib.request.Request(url, headers=HEADERS)
    try:
        with urllib.request.urlopen(req, timeout=TIMEOUT_S) as resp:
            return resp.status, resp.read(MAX_BYTES + 1)
    except urllib.error.HTTPError as e:
        return e.code, b""


def fetch_one(row: dict, now: dt.datetime, get=http_get) -> Items | FeedError:
    """Never raises: whatever goes wrong fails this feed only (T-671); a raise
    here would leave the row without a result and stop the whole run."""
    try:
        status, body = get(row["url"])
    except (TimeoutError, socket.timeout):
        return FeedError("timeout")
    except (urllib.error.URLError, OSError) as e:
        return FeedError("offline", type(e).__name__)
    except Exception as e:  # noqa: BLE001 - e.g. http.client.IncompleteRead
        return FeedError("error", type(e).__name__)
    if status != 200:
        return FeedError("http", str(status))
    if len(body) > MAX_BYTES:
        return FeedError("too_large", f">{MAX_BYTES}")
    try:
        return parse(body, row["lang"], now)
    except Exception as e:  # noqa: BLE001
        return FeedError("parse", type(e).__name__)


def fetch_all(rows: list[dict], now: dt.datetime, get=http_get,
              sleep=time.sleep) -> dict[str, Items | FeedError]:
    """One lane per language, LANE_GAP_S apart inside a lane; three HTTP 429
    in a row (across lanes) end this run's fetching."""
    lanes: dict[str, list[dict]] = {}
    for row in rows:
        lanes.setdefault(row["lang"], []).append(row)
    results: dict[str, Items | FeedError] = {}
    lock = threading.Lock()
    in_a_row = [0]

    def lane(lane_rows: list[dict]) -> None:
        for i, row in enumerate(lane_rows):
            with lock:
                stopped = in_a_row[0] >= MAX_429_IN_A_ROW
            if stopped:
                results[row["id"]] = FeedError("throttled", "3 x 429")
                continue
            if i:
                sleep(LANE_GAP_S)
            res = fetch_one(row, now, get)
            with lock:
                is_429 = isinstance(res, FeedError) and res.reason == "http" and res.detail == "429"
                in_a_row[0] = in_a_row[0] + 1 if is_429 else 0
                results[row["id"]] = res

    threads = [threading.Thread(target=lane, args=(r,)) for r in lanes.values()]
    for t in threads:
        t.start()
    for t in threads:
        t.join()
    return results
