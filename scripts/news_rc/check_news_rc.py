#!/usr/bin/env python3
# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""Checks the news filter lists and the RC console values before they ship (T-445).

Run:   uv run scripts/news_rc/check_news_rc.py            # lists + feeds + patch + samples
       uv run scripts/news_rc/check_news_rc.py --patch my_patch.json
       uv run scripts/news_rc/check_news_rc.py --probe en-all-religious   # ONE live GET
Exit:  0 = ok · 1 = an error (do not publish) · 2 = a file could not be read.

What it checks
- assets/data/news_filter_<lang>.json and news_filter_global.json against the
  strict schema of lib/services/news/filter/news_filter_book.dart (T-444):
  only the keys v/terms (+ sources in global), int v, {t, c} terms, c matching
  [a-z][a-z0-9_]{0,31} and not "source"/"error", `*` only at the end, ≥ 20
  own terms per language, hosts matching the app's host rule. An asset list
  may also hold pair rules {"pair": [[A…], [B…]], c} (DEC-075, T-466): a term
  of each side in the same text blocks; a third side [C…] (T-469) must match
  too; the patch takes none.
- No term blocks a bare religious word (Quran, Islam, Allah, Diyanet, Hajj …):
  the false-positive guard. Every term must hit something offensive *with*
  context, never the sacred word alone; a pair may name one on one side,
  never on two.
- samples.json: every `block` headline is blocked and every `pass` headline
  passes, using a Python copy of the app's normaliser and matcher.
- news_feeds.json rows: keys, unique id, closed category set, https
  news.google.com URL whose hl/gl/ceid agree with lang/cc, one "*" row per
  (lang, cat), and every feed language has a filter list.
- news_filter_patch.json (or --patch FILE): the patch schema.

The Python matcher mirrors news_text_normalizer.dart / news_filter.dart as of
78faf4d1, plus the pair rule of T-466 and its third side (T-469). The app's own test (T-446 rc_console_values_test) is the final word;
if the two disagree, the Dart code wins and this copy is fixed.
"""

import argparse
import json
import pathlib
import re
import sys
import unicodedata
import urllib.parse
import urllib.request

ROOT = pathlib.Path(__file__).resolve().parents[2]
HERE = pathlib.Path(__file__).resolve().parent
DATA = ROOT / "assets" / "data"
# Every language with a list in assets/data (T-613): a new
# news_filter_<lang>.json is checked without editing this file.
LANGS = tuple(sorted(
    f.stem.removeprefix("news_filter_") for f in DATA.glob("news_filter_*.json")
    if f.stem != "news_filter_global"))
MIN_TERMS = 20
CATS_FEED = {"religious", "world", "nation", "business", "technology",
             "science", "health", "sports"}
CAT_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
RESERVED = {"source", "error"}
HOST_RE = re.compile(r"^[a-z0-9-]+(\.[a-z0-9-]+)+$")
LANG_RE = re.compile(r"^[a-z]{2,3}$")
CC_RE = re.compile(r"^[A-Z]{2}$")
ID_RE = re.compile(r"^[a-z0-9_-]{1,40}$")  # news_feed.dart NewsFeed._id

# Words that must never be blocked on their own (normalised before use).
PROTECTED = [
    "allah", "islam", "islamic", "muslim", "muslims", "quran", "koran", "qur",
    "prophet", "muhammad", "mohammed", "mosque", "hajj", "umrah", "ramadan",
    "eid", "imam", "hijab", "diyanet", "mecca", "makkah", "medina", "madinah",
    "kaaba", "sharia", "fatwa", "zakat", "pilgrims", "pilgrimage",
    "kuran", "kur", "peygamber", "hz", "cami", "camii", "namaz", "ezan", "oruç",
    "hac", "umre", "bayram", "ramazan", "kurban", "müftü", "müftülüğü",
    "başörtüsü", "din", "dini", "kandil",
    "الله", "الإسلام", "الاسلام", "إسلام", "مسلم", "المسلمين", "مسلمين",
    "القرآن", "القران", "المصحف", "مصحف", "النبي", "الرسول", "محمد", "المسجد",
    "الحج", "العمرة", "رمضان", "العيد", "الهلال", "الأزهر", "الإفتاء",
    "الحرمين", "الحرام", "النبوي", "الصلاة", "الحجاب", "الأذان", "الدين",
    "حظك", "برج", "الأبراج", "الفلك", "الجنسية", "جنسية", "عار", "منجم",
    "كتاب", "الله", "صلاة",
    # fr / es (T-613)
    "alá", "coran", "corán", "coranes", "coranique", "coránico", "prophète", "prophete",
    "profeta", "mahomet", "mahoma", "mosquée", "mosquées", "mezquita", "mezquitas",
    "musulman", "musulmans", "musulmane", "musulmanes", "musulmán", "imán", "imanes",
    "ramadán", "aïd", "omra", "umra", "pèlerinage", "pèlerins", "peregrinación",
    "peregrinos", "voile", "velo", "hiyab", "prière", "oración", "rezo", "mecque", "meca",
    "médine", "caaba", "charia", "sharía", "fetua", "religion", "religión", "islamique",
    "islámico", "islámica", "cfcm", "dieu", "dios", "fidèles", "fieles", "ayuno", "jeûne",
    "adhan", "muezzin", "almuédano", "habous", "oulémas", "magal", "gamou", "sourate",
    "sura", "verset", "versículo", "tabaski", "khalife", "mufti", "muftí",
    # it (T-617)
    "corano", "corani", "coranico", "coranica", "maometto", "moschea", "moschee", "musulmano",
    "musulmani", "musulmana", "islamico", "islamica", "islamici", "islamiche", "preghiera",
    "digiuno", "pellegrinaggio", "pellegrini", "mecca", "medina", "fedeli", "dio", "versetto",
    "ucoii", "coreis",
    # de
    "korans", "korane", "koranschule", "mohammed", "propheten", "moschee", "moscheen", "muslime",
    "muslimen", "muslimisch", "muslimische", "muslimin", "islamisch", "islamische", "gebet",
    "freitagsgebet", "fasten", "pilger", "pilgerfahrt", "hadsch", "kopftuch", "mekka", "gott",
    "gläubige", "scharia", "ditib", "islamrat", "zentralrat",
    # ru
    "коран", "корана", "аллах", "аллаха", "пророк", "пророка", "мухаммед", "мухаммад", "мечеть",
    "мечети", "мусульмане", "мусульман", "мусульманин", "ислам", "ислама", "исламский", "хадж",
    "умра", "рамадан", "ураза", "намаз", "хиджаб", "муфтий", "муфтият", "мекка", "медина", "бог",
    "верующие", "молитва", "азан", "ифтар", "курбан",
    # id / ms
    "alquran", "nabi", "rasulullah", "masjid", "surau", "mushaf", "kabah", "kaabah", "kakbah", "mekah",
    "agama", "umat", "salat", "sholat", "shalat", "solat", "puasa", "haji", "jemaah", "jamaah", "jilbab",
    "tudung", "kerudung", "ulama", "ustaz", "ustadz", "kiai", "santri", "pesantren", "mui", "kemenag",
    "jakim", "tahfiz", "doa", "zikir", "tuhan", "syariah", "syariat",
    # nl
    "profeet", "moskee", "moskeeën", "moslim", "moslims", "moslima", "islamitisch", "islamitische",
    "gebed", "vasten", "bedevaart", "pelgrims", "hadj", "hoofddoek", "god", "gelovigen",
    # bn (T-619)
    "আল্লাহ", "নবী", "নবীজি", "মহানবী", "রাসুল", "রাসূল", "রসুল", "রাসুলুল্লাহ", "কোরআন",
    "কুরআন", "কোরান", "কুরান", "মসজিদ", "কাবা", "ইসলাম", "ইসলামী", "ইসলামি", "ইসলামিক",
    "মুসলিম", "মুসলমান", "নামাজ", "আজান", "রোজা", "রমজান", "হজ", "ওমরাহ", "ঈদ", "হিজাব", "ইমাম",
    "আলেম", "মুফতি", "মাদ্রাসা", "হাদিস", "ধর্ম", "ধর্মীয়", "মুহাম্মদ", "হযরত", "বায়তুল",
    "মোকাররম", "ইফতার", "জাকাত", "কোরবানি", "খুতবা", "জুমা", "দোয়া",
    # hi
    "अल्लाह", "इस्लाम", "इस्लामी", "इस्लामिक", "मुस्लिम", "मुस्लिमों", "मुसलमान", "मुसलमानों",
    "क़ुरान", "क़ुरान", "कुरान", "क़ुरआन", "क़ुरआन", "कुरआन", "पैग़ंबर", "पैग़ंबर", "पैगंबर",
    "पैग़म्बर", "पैग़म्बर", "पैगम्बर", "मोहम्मद", "मुहम्मद", "नबी", "रसूल", "हज़रत", "हज़रत",
    "हजरत", "मस्जिद", "मस्जिदों", "मस्जिदें", "हज", "उमरा", "रमज़ान", "रमज़ान", "रमजान", "ईद",
    "इमाम", "हिजाब", "बुर्क़ा", "बुर्क़ा", "बुर्का", "मक्का", "मदीना", "काबा", "काबे", "शरीयत",
    "शरिया", "फ़तवा", "फ़तवा", "फतवा", "ज़कात", "ज़कात", "जकात", "नमाज़", "नमाज़", "नमाज", "अज़ान",
    "अज़ान", "अजान", "रोज़ा", "रोज़ा", "रोजा", "रोज़े", "रोज़े", "रोजे", "मदरसा", "मदरसे",
    "मौलाना", "मुफ़्ती", "मुफ़्ती", "मुफ्ती", "उलेमा", "दरगाह", "ख़ुदा", "ख़ुदा", "खुदा", "भगवान",
    "ईश्वर", "धर्म", "धार्मिक", "इबादत", "दुआ", "हाजी", "हाजियों", "वक़्फ़", "वक़्फ़", "वक़्फ",
    "वक़्फ", "वक्फ़", "वक्फ़", "वक्फ", "जमीयत", "आयत", "सूरह", "ईमान", "इफ़्तार", "इफ़्तार",
    "इफ्तार", "सहरी", "जुमा",
    # ja
    "アッラー", "アラー", "預言者", "ムハンマド", "コーラン", "クルアーン", "聖典", "モスク", "ジャーミイ", "東京ジャーミイ", "マスジド",
    "イスラム", "イスラーム", "イスラム教", "イスラム教徒", "ムスリム", "礼拝", "金曜礼拝", "巡礼", "巡礼者", "ハッジ", "ウムラ", "ラマダン",
    "ラマダーン", "断食", "イード", "犠牲祭", "ヒジャブ", "ヒジャーブ", "スカーフ", "カアバ", "カーバ", "メッカ", "マッカ", "メディナ",
    "マディーナ", "アザーン", "イマーム", "ハラール", "シャリーア", "ファトワ", "ザカート", "神", "信者", "日本ムスリム協会",
    # ko
    "꾸란", "코란", "쿠란", "성꾸란", "알라", "알라신", "하나님", "예언자", "선지자", "무함마드", "모스크", "이슬람", "이슬람교",
    "이슬람교도", "무슬림", "무슬림들", "이슬람사원", "사원", "성원", "마스지드", "카바", "카아바", "메카", "메디나", "하지", "순례",
    "순례자", "성지순례", "움라", "라마단", "이드", "이맘", "무프티", "히잡", "할랄", "기도", "예배", "금식", "아잔", "샤리아",
    "파트와", "자카트", "종교", "신앙", "신자", "교회", "성당", "한국이슬람교중앙회", "서울중앙성원",
    # zh
    "古兰经", "可兰经", "古兰", "先知", "穆罕默德", "先知穆罕默德", "穆圣", "安拉", "真主", "伊斯兰", "伊斯兰教", "穆斯林", "清真寺",
    "清真", "朝觐", "副朝", "斋月", "开斋节", "古尔邦节", "宰牲节", "伊玛目", "阿訇", "头巾", "礼拜", "主麻", "宣礼", "麦加",
    "麦地那", "天房", "克尔白", "天课", "穆夫提", "回族", "中国伊斯兰教协会", "伊斯兰教协会", "宗教", "信教群众",
]

# ------------------------------------------------------------- normaliser
_REMOVED = [(0x0300, 0x036F), (0x1AB0, 0x1AFF), (0x1DC0, 0x1DFF),
            (0x20D0, 0x20FF), (0xFE20, 0xFE2F), (0x0610, 0x061A),
            (0x064B, 0x065F), (0x0670, 0x0670), (0x06D6, 0x06DC),
            (0x06DF, 0x06E4), (0x06E7, 0x06E8), (0x06EA, 0x06ED),
            (0x0640, 0x0640), (0x00AD, 0x00AD), (0x200B, 0x200F),
            (0x202A, 0x202E), (0x2060, 0x2064), (0xFEFF, 0xFEFF)]
_FOLD = {0x0131: "i", 0x0622: "ا", 0x0623: "ا", 0x0625: "ا",
         0x0671: "ا", 0x0649: "ي", 0x06CC: "ي", 0x06A9: "ك"}
_COMPOSE = set("çşğăäëïöüÿáéíóúàèìòùâêîôûãñõå")
_UNSEG = re.compile(r"[぀-ヿ一-鿿฀-໿ក-៿က-႟]")


def _removed(cp: int) -> bool:
    return any(a <= cp <= b for a, b in _REMOVED)


def normalize(text: str) -> str:
    s = text.lower()
    out, i = [], 0
    while i < len(s):
        if i + 1 < len(s):
            pair = unicodedata.normalize("NFC", s[i:i + 2])
            if len(pair) == 1 and pair in _COMPOSE:
                out.append(pair)
                i += 2
                continue
        cp = ord(s[i])
        if not _removed(cp):
            out.append(_FOLD.get(cp, s[i]))
        i += 1
    return "".join(out)


def tokens(norm: str) -> list[str]:
    # Dart: [\p{L}\p{N}\p{M}]+. Python's \w leaves out combining marks (Mn/Mc),
    # which split Devanagari and Bengali words at every vowel sign (T-619), so
    # the general category is read directly.
    out, cur = [], []
    for ch in norm:
        if unicodedata.category(ch)[0] in "LNM":
            cur.append(ch)
        elif cur:
            out.append("".join(cur))
            cur = []
    if cur:
        out.append("".join(cur))
    return out


class Term:
    def __init__(self, raw: str, cat: str):
        body = raw.strip()
        self.prefix = body.endswith("*")
        if self.prefix:
            body = body[:-1]
        if "*" in body:
            raise ValueError("`*` not at the end")
        norm = normalize(body)
        self.tokens = tokens(norm)
        if not self.tokens:
            raise ValueError("empty after normalisation")
        self.substring = bool(_UNSEG.search(norm))
        self.cat = cat
        self.raw = raw

    @property
    def key(self) -> str:
        return " ".join(self.tokens) + ("*" if self.prefix else "")

    def matches(self, words: list[str], joined: str) -> bool:
        if self.substring:
            return " ".join(self.tokens) in joined
        n = len(self.tokens)
        for i in range(len(words) - n + 1):
            ok = True
            for j in range(n):
                w = words[i + j]
                if self.prefix and j == n - 1:
                    ok = w.startswith(self.tokens[j])
                else:
                    ok = w == self.tokens[j]
                if not ok:
                    break
            if ok:
                return True
        return False


class PairTerm:
    """A pair rule (DEC-075): {"pair": [[A…], [B…]], "c": …} matches when a term
    of each side matches the same text; a third side [C…] (T-469) must match
    too. Asset lists only, never the patch."""

    def __init__(self, sides, cat: str):
        if not isinstance(sides, list) or not 2 <= len(sides) <= 3 or any(
                not isinstance(s, list) or not s or
                not all(isinstance(t, str) for t in s) for s in sides):
            raise ValueError("pair must be two or three non-empty lists of strings")
        self.sides = [[Term(t, cat) for t in s] for s in sides]
        self.tokens, self.prefix, self.substring = [], False, False
        self.cat = cat
        self.raw = (f"pair {'+'.join(s[0].raw for s in self.sides)} "
                    f"({'x'.join(str(len(s)) for s in self.sides)})")

    @property
    def key(self) -> str:
        return "+".join("(" + "|".join(t.key for t in s) + ")" for s in self.sides)

    def matches(self, words: list[str], joined: str) -> bool:
        return all(any(t.matches(words, joined) for t in s) for s in self.sides)


def norm_host(h: str) -> str:
    h = h.strip().lower().rstrip(".")
    return h[4:] if h.startswith("www.") else h


def first_hit(terms, hosts, title, source="", host=""):
    hn = norm_host(host)
    for b in hosts:
        if hn and (hn == b or hn.endswith("." + b)):
            return f"source:{b}"
    for field in (title, source, host):
        words = tokens(normalize(field))
        joined = " ".join(words)
        for t in terms:
            if t.matches(words, joined):
                return f"{t.cat}:{t.raw}"
    return None


# ------------------------------------------------------------- checks
class Report:
    def __init__(self):
        self.errors, self.warnings = [], []

    def err(self, msg):
        self.errors.append(msg)

    def warn(self, msg):
        self.warnings.append(msg)


def load_json(path: pathlib.Path):
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        print(f"cannot read {path}")
        sys.exit(2)
    except json.JSONDecodeError as e:
        print(f"{path.name}: not JSON ({e})")
        sys.exit(1)


def parse_terms(entries, where, rep, allow_bare=False):
    out = []
    if not isinstance(entries, list):
        rep.err(f"{where}: terms is not a list")
        return out
    for i, e in enumerate(entries):
        if allow_bare and isinstance(e, str):
            make, t, c = Term, e, "patch"
        elif isinstance(e, dict) and set(e) == {"t", "c"} and \
                isinstance(e["t"], str) and isinstance(e["c"], str):
            make, t, c = Term, e["t"], e["c"]
        elif not allow_bare and isinstance(e, dict) and set(e) == {"pair", "c"} and \
                isinstance(e["c"], str):
            make, t, c = PairTerm, e["pair"], e["c"]
        else:
            rep.err(f"{where}[{i}]: not {{t, c}}{'' if allow_bare else ' or {pair, c}'}: {e!r}")
            continue
        if not CAT_RE.match(c) or c in RESERVED:
            rep.err(f"{where}[{i}]: bad category {c!r}")
        try:
            out.append(make(t, c))
        except ValueError as ex:
            rep.err(f"{where}[{i}]: {t!r}: {ex}")
    return out


def parse_hosts(raw, where, rep):
    if not isinstance(raw, list):
        rep.err(f"{where}: not a list")
        return set()
    hosts = set()
    for h in raw:
        if not isinstance(h, str) or not HOST_RE.match(norm_host(h)):
            rep.err(f"{where}: bad host {h!r}")
        else:
            hosts.add(norm_host(h))
    return hosts


PROTECTED_N = {normalize(w) for w in PROTECTED}


def _bare_hits(t) -> list[str]:
    """The protected words a one-word term would match on their own."""
    if t.substring:
        # Han/kana terms match inside a run of text (T-619): a term blocks a
        # bare word when it is found inside that word.
        key = " ".join(t.tokens)
        return sorted(w for w in PROTECTED_N if key in w)
    if len(t.tokens) != 1:
        return []
    tok = t.tokens[0]
    return sorted(w for w in PROTECTED_N if (w.startswith(tok) if t.prefix else w == tok))


def guard(terms, where, rep):
    seen = {}
    for t in terms:
        if t.key in seen:
            rep.warn(f"{where}: duplicate {t.raw!r} (= {seen[t.key]!r})")
        seen[t.key] = t.raw
        if isinstance(t, PairTerm):
            # One side names the sacred word; no other side may name one too.
            bare = [hits[0] for hits in ([w for s in side for w in _bare_hits(s)]
                                         for side in t.sides) if hits]
            if len(bare) > 1:
                rep.err(f"{where}: {t.raw!r} would block two bare words "
                        f"together ({bare[0]!r} + {bare[1]!r})")
            continue
        bad = _bare_hits(t)
        if bad:
            rep.err(f"{where}: {t.raw!r} would block the bare word {bad[0]!r}")


def check_lists(rep):
    g = load_json(DATA / "news_filter_global.json")
    if not isinstance(g, dict) or not set(g) <= {"v", "terms", "sources"} \
            or not isinstance(g.get("v"), int) or "terms" not in g:
        rep.err("global: keys must be v, terms, sources; v an int")
        g = {"terms": [], "sources": []}
    gterms = parse_terms(g["terms"], "global.terms", rep)
    hosts = parse_hosts(g.get("sources", []), "global.sources", rep)
    guard(gterms, "global", rep)
    books = {}
    for lang in LANGS:
        d = load_json(DATA / f"news_filter_{lang}.json")
        if not isinstance(d, dict) or not set(d) <= {"v", "terms"} \
                or not isinstance(d.get("v"), int) or "terms" not in d:
            rep.err(f"{lang}: keys must be exactly v, terms; v an int")
            continue
        own = parse_terms(d["terms"], f"{lang}.terms", rep)
        if len({t.key for t in own}) < MIN_TERMS:
            rep.err(f"{lang}: fewer than {MIN_TERMS} own terms")
        guard(own, lang, rep)
        books[lang] = own + gterms
        print(f"  list {lang}: v{d['v']}, {len(own)} own terms")
    print(f"  list global: v{g.get('v')}, {len(gterms)} terms, {len(hosts)} hosts")
    return books, hosts


def check_samples(books, hosts, rep):
    s = load_json(HERE / "samples.json")
    n = 0
    for lang, cases in s.items():
        if lang.startswith("_"):
            continue
        terms = books.get(lang)
        if terms is None:
            rep.err(f"samples: no list for {lang}")
            continue
        for title in cases.get("block", []):
            n += 1
            if not first_hit(terms, hosts, title):
                rep.err(f"samples {lang}: should be BLOCKED: {title}")
        for title in cases.get("pass", []):
            n += 1
            hit = first_hit(terms, hosts, title)
            if hit:
                rep.err(f"samples {lang}: should PASS: {title}  <- {hit}")
        for host in cases.get("block_hosts", []):
            n += 1
            if not first_hit(terms, hosts, "x", "x", host):
                rep.err(f"samples {lang}: host should be blocked: {host}")
    print(f"  samples: {n} headlines checked")


def check_feeds(books, rep):
    rows = load_json(HERE / "news_feeds.json")
    if not isinstance(rows, list):
        rep.err("news_feeds: not a list")
        return []
    ids, defaults = set(), set()
    for i, r in enumerate(rows):
        where = f"news_feeds[{i}]"
        if not isinstance(r, dict) or set(r) != {"id", "lang", "cc", "cat", "url", "on"}:
            rep.err(f"{where}: keys must be id, lang, cc, cat, url, on")
            continue
        if not isinstance(r["id"], str) or not ID_RE.match(r["id"]) or r["id"] in ids:
            rep.err(f"{where}: id missing or repeated: {r['id']!r}")
        ids.add(r["id"])
        lang, cc, cat = r["lang"], r["cc"], r["cat"]
        if not isinstance(lang, str) or not LANG_RE.match(lang):
            rep.err(f"{where}: bad lang {lang!r}")
        elif lang not in books:
            rep.warn(f"{where}: lang {lang} has no checked filter list here "
                     "(the app offers it only if the list or RC patch covers it)")
        if cc != "*" and not (isinstance(cc, str) and CC_RE.match(cc)):
            rep.err(f"{where}: bad cc {cc!r}")
        if cat not in CATS_FEED:
            rep.err(f"{where}: cat {cat!r} is not in the code's closed set; the app skips it")
        if not isinstance(r["on"], bool):
            rep.err(f"{where}: on must be true/false")
        if (lang, cc, cat) in defaults:
            rep.err(f"{where}: second row for ({lang}, {cc}, {cat})")
        defaults.add((lang, cc, cat))
        u = urllib.parse.urlsplit(r["url"]) if isinstance(r["url"], str) else None
        if not u or u.scheme != "https" or u.netloc != "news.google.com" \
                or not u.path.startswith("/rss"):
            rep.err(f"{where}: url must be https://news.google.com/rss…")
            continue
        q = urllib.parse.parse_qs(u.query)
        hl, gl, ceid = (q.get(k, [""])[0] for k in ("hl", "gl", "ceid"))
        if not hl.lower().startswith(lang):
            rep.err(f"{where}: hl={hl} does not start with {lang}")
        # A script subtag is allowed after the language (T-619: CN:zh-Hans).
        if ceid != f"{gl}:{lang}" and not re.fullmatch(
                rf"{re.escape(gl)}:{lang}-[A-Z][a-z]{{3}}", ceid):
            rep.err(f"{where}: ceid={ceid} should be {gl}:{lang}")
        if cc != "*" and gl != cc:
            rep.err(f"{where}: gl={gl} but cc={cc}")
        if (cat == "religious") != u.path.startswith("/rss/search"):
            rep.warn(f"{where}: religious rows are searches, general rows topics")
    for lang, _, cat in defaults:
        if (lang, "*", cat) not in defaults:
            rep.err(f"news_feeds: {lang}/{cat} has country rows but no \"*\" row")
    size = len(json.dumps(rows, ensure_ascii=False, separators=(",", ":")).encode())
    print(f"  news_feeds: {len(rows)} rows, {size} bytes minified")
    return rows


def check_patch(path, rep):
    if not path.exists():
        rep.err(f"{path.name}: missing")
        return
    raw = path.read_text(encoding="utf-8")
    if not raw.strip():
        print(f"  patch {path.name}: empty (no patch)")
        return
    try:
        p = json.loads(raw)
    except json.JSONDecodeError as e:
        rep.err(f"{path.name}: not JSON ({e}) — the app would HIDE the whole section")
        return
    if not isinstance(p, dict) or not set(p) <= {"v", "langs", "all", "sources_off"} \
            or not isinstance(p.get("v"), int):
        rep.err(f"{path.name}: keys v (int, required), langs, all, sources_off only")
        return
    for lang, e in (p.get("langs") or {}).items():
        if not LANG_RE.match(lang) or not isinstance(e, dict) or not set(e) <= {"add", "drop"}:
            rep.err(f"{path.name}: langs.{lang}: only add/drop")
            continue
        add = parse_terms(e.get("add", []), f"patch.langs.{lang}.add", rep, allow_bare=True)
        guard(add, f"patch.{lang}", rep)
        for d in e.get("drop", []):
            if not isinstance(d, str):
                rep.err(f"{path.name}: langs.{lang}.drop: strings only")
    a = p.get("all") or {}
    if not isinstance(a, dict) or not set(a) <= {"add"}:
        rep.err(f"{path.name}: all: only add")
    else:
        guard(parse_terms(a.get("add", []), "patch.all.add", rep, allow_bare=True),
              "patch.all", rep)
    parse_hosts(p.get("sources_off", []), "patch.sources_off", rep)
    size = len(json.dumps(p, ensure_ascii=False, separators=(",", ":")).encode())
    print(f"  patch {path.name}: v{p['v']}, {size} bytes minified")


def probe(feed_id, books, hosts):
    rows = load_json(HERE / "news_feeds.json")
    row = next((r for r in rows if r["id"] == feed_id), None)
    if row is None:
        print(f"no row {feed_id}")
        return 1
    import xml.etree.ElementTree as ET
    req = urllib.request.Request(row["url"], headers={"User-Agent": "Mozilla/5.0"})
    with urllib.request.urlopen(req, timeout=10) as resp:
        body = resp.read()
    root = ET.fromstring(body)
    ch = root.find("channel")
    print(f"{feed_id}: language={ch.findtext('language')}")
    terms = books[row["lang"]]
    blocked = 0
    for it in ch.findall("item")[:40]:
        title = it.findtext("title") or ""
        src = it.find("source")
        sname = src.text if src is not None else ""
        shost = urllib.parse.urlsplit(src.get("url", "")).netloc if src is not None else ""
        if sname and title.endswith(" - " + sname):
            title = title[: -len(sname) - 3]
        hit = first_hit(terms, hosts, title, sname or "", shost)
        blocked += bool(hit)
        print(("BLOCK " + hit + " | " if hit else "pass  | ") + title)
    print(f"{blocked} blocked")
    return 0


def main() -> int:
    sys.stdout.reconfigure(encoding="utf-8")
    ap = argparse.ArgumentParser()
    ap.add_argument("--patch", default=str(HERE / "news_filter_patch.json"))
    ap.add_argument("--probe", metavar="FEED_ID",
                    help="fetch ONE feed and show what the filter does (Google answers 429 "
                         "after ~70 requests; keep it to a few)")
    a = ap.parse_args()
    rep = Report()
    books, hosts = check_lists(rep)
    if a.probe:
        return probe(a.probe, books, hosts)
    check_samples(books, hosts, rep)
    check_feeds(books, rep)
    check_patch(pathlib.Path(a.patch), rep)
    example = HERE / "news_filter_patch.example.json"
    if example.exists() and pathlib.Path(a.patch) != example:
        check_patch(example, rep)
    for w in rep.warnings:
        print("warn:", w)
    for e in rep.errors:
        print("ERROR:", e)
    print("OK" if not rep.errors else f"{len(rep.errors)} error(s)")
    return 1 if rep.errors else 0


if __name__ == "__main__":
    sys.exit(main())
