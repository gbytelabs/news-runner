"""The periodic audit (DEC-075, T-465): the model judges the headlines the
hourly `run` logged, and its verdicts are set against what the term filter did.
Nothing here is applied: the result lists the misses, the over-blocks and
candidate entries in the shape of scripts/news_rc/news_filter_patch.json for
the user to approve.

The Batch API path sends one batch a tier, each request the one model.request
builds (up to model.BATCH headlines of one language), and polls it until it
ends. A batch still running when the wait is over is kept in the state
(`audit.json` `pending`) and collected by the next audit. A batch costs half
the Messages prices (BATCH_PRICE).
"""

import json
from collections import Counter
from dataclasses import dataclass, field

import anthropic

import model
import terms

BATCH_PRICE = 0.5
POLL_S = 30
CREATE_TIMEOUT_S = 300.0  # one upload holds every request of the tier
MIN_ADD = 2  # misses of one language that share a word no allowed headline of it has
MIN_DROP = 3  # headlines a term matched, every one allowed by the model
MIN_SOURCE = 3  # headlines of one host, every one blocked by the model
ADD_PER_LANG = 20
MD_ITEMS = 30  # items a group in the .md; the .json keeps all


@dataclass
class BatchJudge:
    """model.Judge's counters over the Batch API (model.Cascade holds two of
    them as it holds two Judges). `calls` = requests whose results were read,
    `ok_calls` = those answered in full; tokens and $ count when the results
    are read, so a batch left pending costs the audit that collects it."""
    client: object
    model: str
    policy: model.Policy
    usd_left: float
    usage: model.Usage = field(default_factory=model.Usage)
    calls: int = 0
    ok_calls: int = 0
    headlines: int = 0
    stopped: str | None = None  # cap · error
    errors: list[dict] = field(default_factory=list)
    peer: "BatchJudge | None" = field(default=None, repr=False, compare=False)

    @property
    def usd(self) -> float:
        return self.usage.usd(self.model) * BATCH_PRICE

    def ceiling(self, params: dict) -> float:
        """An upper bound of one request's $: a token a character of the
        system prompt (written to the cache), the schema and the headlines,
        and max_tokens of output."""
        chars = len(params["system"][0]["text"]) + len(str(params["output_config"])) \
            + len(params["messages"][0]["content"])
        return model.Usage(cache_write=chars, output=params["max_tokens"]).usd(self.model) \
            * BATCH_PRICE

    def submit(self, heads: dict[str, list[tuple[str, str, str]]], tier: int) -> dict | None:
        """heads = {lang: [(key, title, source)]}. Sends as many requests as
        the $ left allows by `ceiling`. -> {batch, tier, model, chunks:
        {custom_id: {lang, keys}}}, or None when nothing was sent."""
        budget = self.usd_left - self.usd - (self.peer.usd if self.peer else 0.0)
        requests, chunks = [], {}
        for lang, items in heads.items():
            for start in range(0, len(items), model.BATCH):
                chunk = items[start:start + model.BATCH]
                params = model.request(self.model, self.policy, lang, [(t, s) for _, t, s in chunk])
                budget -= self.ceiling(params)
                if budget < 0:
                    self.stopped = "cap"
                    break
                custom_id = f"{lang}-{len(requests) + 1}"
                requests.append({"custom_id": custom_id, "params": params})
                chunks[custom_id] = {"lang": lang, "keys": [k for k, _, _ in chunk]}
            if self.stopped:
                break
        if not requests:
            return None
        where = {"model": self.model, "call": "create", "lang": "*",
                 "headlines": sum(len(c["keys"]) for c in chunks.values())}
        try:
            batch = self.client.messages.batches.create(requests=requests,
                                                        timeout=CREATE_TIMEOUT_S)
        except anthropic.APIStatusError as e:
            return self._failed(where | model.api_error(e))
        except anthropic.APIConnectionError as e:
            return self._failed(where | {"type": type(e).__name__, "status": None,
                                         "message": model.clean(str(e)), "request_id": None})
        return {"batch": batch.id, "tier": tier, "model": self.model, "chunks": chunks}

    def _failed(self, err: dict) -> None:
        self.errors.append(err)
        self.stopped = "error"
        return None

    def wait(self, batch_id: str, polls: int, sleep) -> bool:
        """True once the batch has ended; polls every POLL_S seconds. A failed
        poll counts as not ended (the SDK has retried it already)."""
        for n in range(polls + 1):
            try:
                if self.client.messages.batches.retrieve(batch_id).processing_status == "ended":
                    return True
            except anthropic.APIError:
                pass
            if n < polls:
                sleep(POLL_S)
        return False

    def collect(self, pending: dict) -> tuple[dict[str, model.Answer], list[str]]:
        """The ended batch's answers by headline key, and the keys of the
        requests that failed (each failed request is one entry in `errors`)."""
        done: dict[str, model.Answer] = {}
        failed: list[str] = []
        for res in self.client.messages.batches.results(pending["batch"]):
            chunk = pending["chunks"].get(res.custom_id)
            if chunk is None:
                continue
            keys = chunk["keys"]
            self.calls += 1
            self.headlines += len(keys)
            out = res.result
            if out.type == "succeeded":
                self.usage.add(model.read_usage(out.message))
                answers = model.read_answers(out.message, self.policy, len(keys))
                if not isinstance(answers, str):
                    self.ok_calls += 1
                    done.update(zip(keys, answers))
                    continue
                err = {"type": "answer", "status": None, "message": answers, "request_id": None}
            elif out.type == "errored":
                err = {"type": out.error.error.type, "status": None,
                       "message": model.clean(out.error.error.message),
                       "request_id": out.error.request_id}
            else:
                err = {"type": out.type, "status": None, "message": f"request {out.type}",
                       "request_id": None}
            self.errors.append({"model": self.model, "call": res.custom_id,
                                "lang": chunk["lang"], "headlines": len(keys)} | err)
            failed += keys
        return done, failed


# ------------------------------------------------------------------ findings
def _item(e: dict, labels: list[str]) -> dict:
    a = e["audit"]
    return {k: e[k] for k in ("title", "source", "host", "lang", "feed", "first", "status")} \
        | {"terms": labels, "model": {"verdict": a["v"], "category": a["c"], "reason": a["r"]}}


def _cat(label: str) -> str:
    return label.split(":", 1)[0]


def findings(judged: dict[str, dict], labels: dict[str, list[str]]) -> dict:
    """judged = log entries with a current audit verdict; labels = the terms
    the current lists match in each. A miss was published in `terms` mode, the
    model blocks it and no current term matches it (one a list caught since is
    only counted); an over-block is matched by a current term and the model
    allows it."""
    misses: dict[str, list] = {}
    by_cat: dict[str, list] = {}
    by_term: dict[str, list] = {}
    caught = 0
    for k, e in judged.items():
        verdict = e["audit"]["v"]
        if verdict == "block" and e.get("pub") == "terms":
            if labels[k]:
                caught += 1
            else:
                misses.setdefault(e["audit"]["c"], []).append(_item(e, []))
        if verdict == "allow" and labels[k]:
            it = _item(e, labels[k])
            for cat in sorted({_cat(lab) for lab in labels[k]}):
                by_cat.setdefault(cat, []).append(it)
            for lab in labels[k]:
                by_term.setdefault(lab, []).append(it)
    return {"misses": {"n": sum(map(len, misses.values())), "caught_since": caught,
                       "by_category": dict(sorted(misses.items()))},
            "over_blocks": {"n": sum(1 for k, e in judged.items()
                                     if e["audit"]["v"] == "allow" and labels[k]),
                            "by_category": dict(sorted(by_cat.items())),
                            "by_term": dict(sorted(by_term.items()))}}


def candidates(judged: dict[str, dict], labels: dict[str, list[str]], patch_v: int) -> dict:
    """Proposals in the patch shape, never applied:
    add          a word (normalised, 3+ characters, not a protected word) in
                 MIN_ADD or more misses of one language and in none of the
                 headlines of that language the model allows; the category
                 most of those misses got;
    drop         a term of one language that matched MIN_DROP or more
                 headlines, every one allowed by the model;
    sources_off  a host with MIN_SOURCE or more headlines, every one blocked by
                 the model, not blocked by a list already.
    -> {patch: {v, langs?, sources_off?}, evidence: [...]}"""
    langs: dict[str, dict] = {}
    evidence = []
    terms_seen: dict[tuple, Counter] = {}
    hosts: dict[str, Counter] = {}
    for k, e in judged.items():
        verdict = e["audit"]["v"]
        for lab in labels[k]:
            if _cat(lab) != terms.SOURCE:
                terms_seen.setdefault((e["lang"], lab), Counter())[verdict] += 1
        host = terms.rc.norm_host(e["host"])
        if host and not any(_cat(lab) == terms.SOURCE for lab in labels[k]):
            hosts.setdefault(host, Counter())[verdict] += 1

    for lang in sorted({e["lang"] for e in judged.values()}):
        allowed, found, cats, examples = set(), Counter(), {}, {}
        for k, e in judged.items():
            if e["lang"] != lang:
                continue
            words = set(terms.rc.tokens(terms.rc.normalize(e["title"])))
            if e["audit"]["v"] == "allow":
                allowed |= words
            elif e.get("pub") == "terms" and not labels[k] and e["audit"]["c"] != "none":
                for w in words:
                    found[w] += 1
                    cats.setdefault(w, Counter())[e["audit"]["c"]] += 1
                    examples.setdefault(w, []).append(e["title"])
        picks = sorted((-n, w) for w, n in found.items()
                       if n >= MIN_ADD and w not in allowed and len(w) >= 3 and not w.isdigit()
                       and w not in terms.rc.PROTECTED_N)[:ADD_PER_LANG]
        for n, w in picks:
            cat = max(sorted(cats[w].items()), key=lambda kv: kv[1])[0]
            langs.setdefault(lang, {}).setdefault("add", []).append({"t": w, "c": cat})
            evidence.append({"entry": f"langs.{lang}.add", "value": {"t": w, "c": cat},
                             "why": f"in {-n} misses, in no allowed {lang} headline",
                             "examples": examples[w][:5]})

    for (lang, lab), seen in sorted(terms_seen.items()):
        if seen["allow"] >= MIN_DROP and not seen["block"]:
            raw = lab.split(":", 1)[1]
            langs.setdefault(lang, {}).setdefault("drop", []).append(raw)
            evidence.append({"entry": f"langs.{lang}.drop", "value": raw,
                             "why": f"matched {seen['allow']} headlines, the model allowed all",
                             "examples": [e["title"] for k, e in judged.items()
                                          if e["lang"] == lang and lab in labels[k]][:5]})

    sources_off = sorted(h for h, seen in hosts.items()
                         if seen["block"] >= MIN_SOURCE and not seen["allow"])
    for h in sources_off:
        evidence.append({"entry": "sources_off", "value": h,
                         "why": f"{hosts[h]['block']} headlines, the model blocked all",
                         "examples": [e["title"] for e in judged.values()
                                      if terms.rc.norm_host(e["host"]) == h][:5]})
    patch = {"v": patch_v + 1} | ({"langs": langs} if langs else {}) \
        | ({"sources_off": sources_off} if sources_off else {})
    return {"patch": patch, "evidence": evidence}


# ------------------------------------------------------------------ report
def _lines(items: list[dict]) -> list[str]:
    out = [f"- [{it['lang']}] {it['title']} — {it['source']} ({it['host']}); model "
           f"{it['model']['verdict']} [{it['model']['category']}]: {it['model']['reason']}"
           for it in items[:MD_ITEMS]]
    if len(items) > MD_ITEMS:
        out.append(f"- … {len(items) - MD_ITEMS} more in the .json")
    return out


def markdown(data: dict) -> str:
    run, w = data["run"], data["window"]
    found, cand = data["findings"], data["candidates"]
    lines = [f"# News audit {run['at']}", "",
             f"Policy {run['policy']}, models {run['model']}, {run['path']} path. Headlines first "
             f"seen from {w['since']} to {w['until']}: {w['logged']} logged, {w['judged']} judged, "
             f"{w['unjudged']} not judged" + (f", batch {w['pending']} pending" if w["pending"]
                                               else "") + f". Cost ${run['usd']:.4f}.", "",
             "Proposals only: nothing here is applied. Approved entries go into "
             "`scripts/news_rc/news_filter_patch.json` (kept entries stay; bump `v`) or the asset "
             "lists (runbook news-job.md §3).", "",
             f"## Misses: {found['misses']['n']}",
             "Published in `terms` mode, the model blocks it, no current term matches "
             f"({found['misses']['caught_since']} more are matched by the lists since).", ""]
    for cat, items in found["misses"]["by_category"].items():
        lines += [f"### {cat} ({len(items)})", *_lines(items), ""]
    lines += [f"## Over-blocks: {found['over_blocks']['n']}",
              "A current term matches it, the model allows it.", "", "### By term category", ""]
    for cat, items in found["over_blocks"]["by_category"].items():
        lines.append(f"- {cat}: {len(items)}")
    lines += ["", "### By matched term", ""]
    for lab, items in sorted(found["over_blocks"]["by_term"].items(),
                             key=lambda kv: (-len(kv[1]), kv[0])):
        lines += [f"#### `{lab}` ({len(items)})", *_lines(items), ""]
    lines += ["## Candidate patch entries", "", "```json",
              json.dumps(cand, ensure_ascii=False, indent=1), "```", ""]
    for ev in data["evidence"]:
        lines += [f"- `{ev['entry']}` `{json.dumps(ev['value'], ensure_ascii=False)}`: {ev['why']}",
                  *[f"  - {t}" for t in ev["examples"]]]
    if data["errors"]:
        lines += ["", f"## Failed requests: {len(data['errors'])}",
                  *[f"- {model.error_line(e)}" for e in data["errors"]]]
    return "\n".join(lines) + "\n"
