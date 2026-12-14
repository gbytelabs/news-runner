"""The model layer: policy, one classification call, batching and the meter
(Amendment 1 A1.4, A1.5).

One call = the policy as the system prompt + `{lang, items:[{id, t, s}]}`, at
most 20 headlines of one language, call-local ids. The answer comes through
structured outputs; the job then checks it: exactly the ids sent, each once.
A failed batch is asked again one headline at a time; a headline that fails
alone is reported back as failed (the caller withholds it).

Optional second tier (T-462): a `Cascade` judges every headline with the first
model and asks the second model again only where `escalates` says so; the
second answer is final. The hourly run may hold the second tier back to its
own interval (T-464): `first_pass` then returns what tier 2 must judge.
"""

import json
import math
import pathlib
import re
import time
from dataclasses import dataclass, field

import anthropic

POLICY_DIR = pathlib.Path(__file__).resolve().parents[2] / "scripts" / "news_policy"
MODEL = "claude-haiku-5-5"
BATCH = 20
FAILS_IN_A_ROW = 3
CAT_RE = re.compile(r"^[a-z][a-z0-9_]{0,31}$")
KEY_RE = re.compile(r"sk-ant-[A-Za-z0-9_-]+")


@dataclass(frozen=True)
class Spec:
    """What one model costs and how it is asked. Prices are $ per million
    tokens; cache writes (5 min) cost 1.25x input, cache reads `cache_read`x."""
    price_in: float
    price_out: float
    cache_read: float
    thinking: dict | None  # the request's `thinking`; None = left out
    max_tokens: int


# Source: the claude-api skill (Current Models table, cached 2026-11-03, and its
# per-model migration notes), first-party API prices. Haiku's price holds for
# prompts up to 100K tokens; a call here is a few thousand. Every call asks at
# effort `low`.
MODELS = {
    # Thinking off: `disabled` is accepted at effort high or below.
    "claude-haiku-5-5": Spec(0.10, 0.50, 0.1, {"type": "disabled"}, 2000),
    # `disabled` is a 400 on Sonnet 5.5; `between_tools` is its thinking-off
    # setting (effort high or below, no other field). Cache reads $0.10.
    "claude-sonnet-5-5": Spec(2.00, 10.00, 0.05, {"type": "between_tools"}, 2000),
    # Thinking cannot be turned off on Opus 5.5 (any off setting is a 400): it
    # runs adaptive at effort low, and thinking counts toward max_tokens.
    # Cache reads $0.20.
    "claude-opus-5-5": Spec(4.00, 20.00, 0.05, None, 8000),
}


@dataclass(frozen=True)
class Policy:
    version: int
    text: str
    hard: frozenset[str]
    stance: frozenset[str]

    @property
    def categories(self) -> list[str]:
        return ["none", *sorted(self.hard), *sorted(self.stance)]


def load_policy(folder: pathlib.Path = POLICY_DIR) -> Policy | str:
    """The policy, or why it cannot be used (fail closed: no model call).
    categories.json {policy: int, prompt_marker, hard: [...], stance: [...]};
    the system prompt is policy.md after the line that equals prompt_marker
    (the user's summary above it is never sent)."""
    try:
        md = (folder / "policy.md").read_text(encoding="utf-8")
        cats = json.loads((folder / "categories.json").read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as e:
        return f"policy unreadable: {e}"
    if not isinstance(cats, dict):
        return "categories.json is not an object"
    marker = cats.get("prompt_marker")
    lines = md.splitlines()
    if not isinstance(marker, str) or not marker.strip() or \
            [ln.strip() for ln in lines].count(marker.strip()) != 1:
        return "policy.md must hold the prompt_marker line exactly once"
    at = [ln.strip() for ln in lines].index(marker.strip())
    text = "\n".join(lines[at + 1:]).strip()
    if not text:
        return "policy text is empty"
    version, hard, stance = cats.get("policy"), cats.get("hard"), cats.get("stance")
    if not isinstance(version, int) or isinstance(version, bool) or version < 1:
        return "categories.json: policy must be a positive integer"
    for name, cat_set in (("hard", hard), ("stance", stance)):
        if not isinstance(cat_set, list) or \
                not all(isinstance(c, str) and CAT_RE.match(c) for c in cat_set):
            return f"categories.json: {name} must be a list of category names"
    if not stance:
        return "categories.json: stance is empty"
    if set(hard) & set(stance) or {"none", "source", "patch"} & (set(hard) | set(stance)):
        return "categories.json: hard and stance overlap or use a reserved name"
    return Policy(version, text, frozenset(hard), frozenset(stance))


@dataclass
class Usage:
    input: int = 0
    output: int = 0
    cache_write: int = 0
    cache_read: int = 0

    @property
    def tokens(self) -> int:
        return self.input + self.output + self.cache_write + self.cache_read

    def usd(self, model: str) -> float:
        spec = MODELS[model]
        return (self.input * spec.price_in + self.cache_write * spec.price_in * 1.25
                + self.cache_read * spec.price_in * spec.cache_read
                + self.output * spec.price_out) / 1e6

    def add(self, other: "Usage") -> None:
        self.input += other.input
        self.output += other.output
        self.cache_write += other.cache_write
        self.cache_read += other.cache_read


@dataclass(frozen=True)
class Answer:
    verdict: str  # block | allow
    category: str
    reason: str


def _schema(policy: Policy) -> dict:
    return {
        "type": "object",
        "properties": {"items": {"type": "array", "items": {
            "type": "object",
            "properties": {
                "id": {"type": "string"},
                "reason": {"type": "string"},
                "category": {"type": "string", "enum": policy.categories},
                "verdict": {"type": "string", "enum": ["block", "allow"]},
            },
            "required": ["id", "reason", "category", "verdict"],
            "additionalProperties": False,
        }}},
        "required": ["items"],
        "additionalProperties": False,
    }


def request(model: str, policy: Policy, lang: str, heads: list[tuple[str, str]]) -> dict:
    """One call's Messages parameters; the Batch API (T-465) sends the same."""
    payload = {"lang": lang,
               "items": [{"id": str(i + 1), "t": t, "s": s} for i, (t, s) in enumerate(heads)]}
    spec = MODELS[model]
    params = {
        "model": model,
        "max_tokens": spec.max_tokens,
        "system": [{"type": "text", "text": policy.text, "cache_control": {"type": "ephemeral"}}],
        "output_config": {"effort": "low",
                          "format": {"type": "json_schema", "schema": _schema(policy)}},
        "messages": [{"role": "user", "content": json.dumps(payload, ensure_ascii=False)}],
    }
    if spec.thinking is not None:
        params["thinking"] = spec.thinking
    return params


def read_usage(resp) -> Usage:
    u = resp.usage
    return Usage(u.input_tokens or 0, u.output_tokens or 0,
                 getattr(u, "cache_creation_input_tokens", 0) or 0,
                 getattr(u, "cache_read_input_tokens", 0) or 0)


def clean(text: str) -> str:
    return KEY_RE.sub("sk-ant-...", text)[:500]


def api_error(e: anthropic.APIStatusError) -> dict:
    """The API's own error type and message; the request (and its key) is not read."""
    body = e.body if isinstance(e.body, dict) else {}
    err = body.get("error") if isinstance(body.get("error"), dict) else {}
    return {"type": err.get("type") or type(e).__name__, "status": e.status_code,
            "message": clean(str(err.get("message") or e)),
            "request_id": getattr(e, "request_id", None)}


def error_line(err: dict) -> str:
    status = f" {err['status']}" if err.get("status") else ""
    rid = f" ({err['request_id']})" if err.get("request_id") else ""
    return (f"{err['model']} call {err['call']} {err['lang']} x{err['headlines']}: "
            f"{err['type']}{status}: {err['message']}{rid}")


def read_answers(resp, policy: Policy, n: int) -> list[Answer] | str:
    if resp.stop_reason != "end_turn":
        details = getattr(resp, "stop_details", None)
        category = getattr(details, "category", None) if details else None
        return f"stop_reason {resp.stop_reason}" + (f" ({category})" if category else "")
    text = next((b.text for b in resp.content if b.type == "text"), None)
    try:
        items = json.loads(text)["items"]
        by_id = {}
        for it in items:
            if it["id"] in by_id or it["verdict"] not in ("block", "allow") \
                    or it["category"] not in policy.categories \
                    or not isinstance(it["reason"], str):
                return "invalid item"
            by_id[it["id"]] = it
    except (TypeError, KeyError, ValueError):
        return "invalid answer"
    if set(by_id) != {str(i + 1) for i in range(n)}:
        return "ids differ from the ids sent"
    out = []
    for i in range(n):
        it = by_id[str(i + 1)]
        verdict = it["verdict"]
        if verdict == "allow" and it["category"] in policy.hard:
            verdict = "block"
        out.append(Answer(verdict, it["category"], it["reason"]))
    return out


@dataclass
class Judge:
    """Classifies headlines within this run's limits. `client` is an
    anthropic.Anthropic or a test double with the same messages.create."""
    client: object
    model: str
    policy: Policy
    max_headlines: int
    max_tokens: int
    usd_left: float
    deadline: float = math.inf  # the time.monotonic() at which it stops asking (T-621)
    usage: Usage = field(default_factory=Usage)
    calls: int = 0
    ok_calls: int = 0
    headlines: int = 0
    stopped: str | None = None  # limit · cap · error · time
    errors: list[dict] = field(default_factory=list)  # one per failed call
    # The other tier of a cascade: its $ and tokens count against these limits too.
    peer: "Judge | None" = field(default=None, repr=False, compare=False)
    _fails_in_a_row: int = 0

    @property
    def usd(self) -> float:
        return self.usage.usd(self.model)

    def _stop(self) -> bool:
        usd, tokens = self.usd, self.usage.tokens
        if self.peer is not None:
            usd, tokens = usd + self.peer.usd, tokens + self.peer.usage.tokens
        if self.stopped is None:
            if usd >= self.usd_left:
                self.stopped = "cap"
            elif self._fails_in_a_row >= FAILS_IN_A_ROW:
                self.stopped = "error"
            elif self.headlines >= self.max_headlines or tokens >= self.max_tokens:
                self.stopped = "limit"
            elif time.monotonic() >= self.deadline:
                self.stopped = "time"
        return self.stopped is not None

    def _call(self, lang: str, heads: list[tuple[str, str]]) -> list[Answer] | None:
        self.calls += 1
        self.headlines += len(heads)
        where = {"model": self.model, "call": self.calls, "lang": lang, "headlines": len(heads)}
        try:
            resp = self.client.messages.create(**request(self.model, self.policy, lang, heads))
        except anthropic.APIStatusError as e:
            return self._failed(where | api_error(e))
        except anthropic.APIConnectionError as e:
            return self._failed(where | {"type": type(e).__name__, "status": None,
                                         "message": clean(str(e)), "request_id": None})
        self.usage.add(read_usage(resp))
        answers = read_answers(resp, self.policy, len(heads))
        if isinstance(answers, str):
            return self._failed(where | {"type": "answer", "status": None, "message": answers,
                                         "request_id": None})
        self.ok_calls += 1
        self._fails_in_a_row = 0
        return answers

    def _failed(self, err: dict) -> None:
        self._fails_in_a_row += 1
        self.errors.append(err)
        return None

    def run(self, lang: str, heads: list[tuple[str, str, str]]
            ) -> tuple[dict[str, Answer], list[str]]:
        """heads = [(key, title, source)] of one language. Returns ({key:
        Answer}, keys that failed alone); keys left out were not asked."""
        done: dict[str, Answer] = {}
        failed: list[str] = []
        for start in range(0, len(heads), BATCH):
            if self._stop():
                break
            room = self.max_headlines - self.headlines
            chunk = heads[start:start + min(BATCH, room)]
            answers = self._call(lang, [(t, s) for _, t, s in chunk])
            if answers is not None:
                done.update({k: a for (k, _, _), a in zip(chunk, answers)})
                continue
            if len(chunk) == 1:
                failed.append(chunk[0][0])
                continue
            for key, t, s in chunk:
                if self._stop():
                    break
                one = self._call(lang, [(t, s)])
                if one is None:
                    failed.append(key)
                else:
                    done[key] = one[0]
            if self.stopped:
                break
        return done, failed


def escalates(first: Answer, term_hit: bool) -> bool:
    """T-462: the second tier re-judges a headline the first pass gave any
    category, and every headline with a term hit whatever the first verdict."""
    return term_hit or first.category != "none"


@dataclass
class Cascade:
    """The model layer of one run: `first` judges every headline; with a
    `second`, the headlines `escalates` picks are judged again and its answer
    is final. One the second tier fails is reported as failed, one it never
    asks (stopped) is left out; the caller withholds both. Both tiers share the
    run's $ and token limits. Without a second tier, `escalated` still records
    what would have gone up (the eval reports it)."""
    first: Judge
    second: Judge | None = None
    first_answers: dict[str, Answer] = field(default_factory=dict)
    escalated: set[str] = field(default_factory=set)

    def __post_init__(self):
        if self.second is not None:
            self.first.peer, self.second.peer = self.second, self.first

    @property
    def judges(self) -> list[Judge]:
        return [self.first] + ([self.second] if self.second is not None else [])

    @property
    def models(self) -> str:
        """Both model ids, in tier order; the ledger keeps it with each verdict."""
        return ">".join(j.model for j in self.judges)

    @property
    def usd(self) -> float:
        return sum(j.usd for j in self.judges)

    @property
    def calls(self) -> int:
        return sum(j.calls for j in self.judges)

    @property
    def ok_calls(self) -> int:
        return sum(j.ok_calls for j in self.judges)

    @property
    def errors(self) -> list[dict]:
        return [e for j in self.judges for e in j.errors]

    @property
    def stopped(self) -> str | None:
        reasons = [j.stopped for j in self.judges if j.stopped]
        return "cap" if "cap" in reasons else next(iter(reasons), None)

    def first_pass(self, lang: str, heads: list[tuple[str, str, str]], term_hits: set[str]
                   ) -> tuple[dict[str, Answer], list[str], set[str]]:
        """Tier 1 only (T-464: the job may ask tier 2 in a later run). Returns
        (final answers, keys that failed, keys tier 2 must judge); without a
        second tier every answer is final and the last set is empty."""
        done, failed = self.first.run(lang, heads)
        self.first_answers.update(done)
        up = {k for k, a in done.items() if escalates(a, k in term_hits)}
        self.escalated |= up
        if self.second is None:
            return done, failed, set()
        return {k: a for k, a in done.items() if k not in up}, failed, up

    def run(self, lang: str, heads: list[tuple[str, str, str]], term_hits: set[str]
            ) -> tuple[dict[str, Answer], list[str]]:
        """Like Judge.run, both tiers at once; term_hits = the keys the term
        filter matched."""
        done, failed, up = self.first_pass(lang, heads, term_hits)
        if not up:
            return done, failed
        final, failed_second = self.second.run(lang, [h for h in heads if h[0] in up])
        return done | final, failed + failed_second
