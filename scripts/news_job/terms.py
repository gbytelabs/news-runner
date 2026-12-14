"""The strict term filter in the job (Amendment 1 A1.3).

Builds each language's effective list the way news_filter_book.dart does
(asset + global + the console patch, drops, at least 20 own terms) and matches
with the normaliser and matcher of scripts/news_rc/check_news_rc.py, which this
module imports and never edits. Any problem with the global list or the patch
means no language at all (the app hides the section on the same errors).
"""

import json
import pathlib
import sys

ROOT = pathlib.Path(__file__).resolve().parents[2]
sys.path.insert(0, str(ROOT / "scripts" / "news_rc"))
import check_news_rc as rc  # noqa: E402

DATA = ROOT / "assets" / "data"
PATCH = ROOT / "scripts" / "news_rc" / "news_filter_patch.json"
MIN_TERMS = 20
SOURCE = "source"  # the category of a blocked source host


class Book:
    def __init__(self, terms: list, hosts: set[str]):
        self.terms = terms
        self.hosts = hosts

    def hits(self, title: str, source: str = "", host: str = "") -> set[str]:
        """Every category that matches, where check_news_rc.first_hit stops at
        the first; the same fields and the same matcher."""
        found = set()
        hn = rc.norm_host(host)
        if hn and any(hn == b or hn.endswith("." + b) for b in self.hosts):
            found.add(SOURCE)
        for field in (title, source, host):
            words = rc.tokens(rc.normalize(field))
            joined = " ".join(words)
            for t in self.terms:
                if t.cat not in found and t.matches(words, joined):
                    found.add(t.cat)
        return found

    def matched(self, title: str, source: str = "", host: str = "") -> list[str]:
        """Every blocked host and term that matches, labelled as
        check_news_rc.first_hit labels its one hit (`source:<host>`,
        `<category>:<term>`); the headline log and the audit group by them."""
        hn = rc.norm_host(host)
        out = [f"{SOURCE}:{b}" for b in sorted(self.hosts)
               if hn and (hn == b or hn.endswith("." + b))]
        fields = [rc.tokens(rc.normalize(f)) for f in (title, source, host)]
        return out + [f"{t.cat}:{t.raw}" for t in self.terms
                      if any(t.matches(words, " ".join(words)) for words in fields)]


def _read(path: pathlib.Path):
    return json.loads(path.read_text(encoding="utf-8"))


def _dedupe(terms: list, drop: set[str]) -> list:
    seen = set(drop)
    return [t for t in terms if t.key not in seen and not seen.add(t.key)]


def load_books(data: pathlib.Path = DATA,
               patch_path: pathlib.Path = PATCH) -> tuple[dict[str, Book], list[str]]:
    """Returns ({lang: Book}, problems). Fails closed: a bad global list or
    patch → no book; a bad or short language list → no book for that language."""
    problems: list[str] = []
    try:
        g = _read(data / "news_filter_global.json")
        raw_patch = patch_path.read_text(encoding="utf-8")
        p = json.loads(raw_patch) if raw_patch.strip() else {"v": 0}
    except (OSError, json.JSONDecodeError) as e:
        return {}, [f"global list or patch unreadable: {e}"]
    rep = rc.Report()
    if not isinstance(g, dict) or not set(g) <= {"v", "terms", "sources"} \
            or not isinstance(g.get("v"), int) or "terms" not in g:
        rep.err("global: keys must be v, terms, sources; v an int")
    if not isinstance(p, dict) or not set(p) <= {"v", "langs", "all", "sources_off"} \
            or not isinstance(p.get("v"), int):
        rep.err("patch: keys v (int), langs, all, sources_off only")
    if rep.errors:
        return {}, rep.errors
    gterms = rc.parse_terms(g["terms"], "global.terms", rep)
    hosts = rc.parse_hosts(g.get("sources", []), "global.sources", rep)
    hosts |= rc.parse_hosts(p.get("sources_off", []), "patch.sources_off", rep)
    all_add = rc.parse_terms((p.get("all") or {}).get("add", []), "patch.all.add", rep,
                             allow_bare=True)
    adds, drops = {}, {}
    langs = p.get("langs") or {}
    if not isinstance(langs, dict):
        rep.err("patch: langs is not an object")
        langs = {}
    for lang, e in langs.items():
        if not isinstance(e, dict) or not set(e) <= {"add", "drop"}:
            rep.err(f"patch.langs.{lang}: only add/drop")
            continue
        adds[lang] = rc.parse_terms(e.get("add", []), f"patch.langs.{lang}.add", rep,
                                    allow_bare=True)
        try:
            drops[lang] = {rc.Term(d, "drop").key for d in e.get("drop", [])}
        except (ValueError, AttributeError) as ex:
            rep.err(f"patch.langs.{lang}.drop: {ex}")
    if rep.errors:
        return {}, rep.errors

    assets = {f.stem.removeprefix("news_filter_"): f for f in data.glob("news_filter_*.json")
              if f.stem != "news_filter_global"}
    books = {}
    for lang in sorted(set(assets) | set(langs)):
        if not rc.LANG_RE.match(lang):
            problems.append(f"{lang}: not a language code")
            continue
        own_terms = []
        if lang in assets:
            lrep = rc.Report()
            try:
                d = _read(assets[lang])
            except (OSError, json.JSONDecodeError) as e:
                problems.append(f"{lang}: list unreadable: {e}")
                continue
            if not isinstance(d, dict) or not set(d) <= {"v", "terms"} \
                    or not isinstance(d.get("v"), int) or "terms" not in d:
                problems.append(f"{lang}: keys must be exactly v, terms; v an int")
                continue
            own_terms = rc.parse_terms(d["terms"], f"{lang}.terms", lrep)
            if lrep.errors:
                problems.extend(lrep.errors)
                continue
        drop = drops.get(lang, set())
        own = _dedupe(own_terms + adds.get(lang, []), drop)
        if len(own) < MIN_TERMS:
            problems.append(f"{lang}: fewer than {MIN_TERMS} own terms")
            continue
        books[lang] = Book(_dedupe(own + gterms + all_add, drop), hosts)
    return books, problems
