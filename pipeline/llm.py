"""Pluggable LLM provider for every Horizon model call.

Horizon's model calls (T4.6 explanations, T5.3 SOW breakdown, T5.4 PR matching,
T5.9 findings and the lead-matching extraction) all use one small surface: the
Anthropic Messages API's ``client.messages.create(...)`` with a system prompt,
messages, tools and ``tool_choice``, reading back ``tool_use`` blocks.

``HORIZON_LLM_PROVIDER`` picks who answers:

* ``anthropic`` (default): the Anthropic SDK client, unchanged.
* ``gemini``: :class:`GeminiClient`, which speaks the same surface over Google's
  Gemini REST API, so call sites do not change when the provider does.

Every provider only drafts structured output that Horizon validates; scores are
never produced by a model. This module imports neither Dagster nor pipeline
resources, so the API server can use it too.
"""

from __future__ import annotations

import random
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Mapping, Sequence

PROVIDERS = ("anthropic", "gemini")
DEFAULT_MODELS = {"anthropic": "claude-sonnet-5-5", "gemini": "gemini-3.8-flash"}
GEMINI_API_URL = "https://generativelanguage.googleapis.com/v1beta"
MAX_RATE_LIMIT_WAIT = 65.0  # seconds; a longer requested wait moves on to the next model
THINKING_LEVELS = ("low", "medium", "high")
DEFAULT_EMBEDDING_MODEL = "gemini-embedding-2"
EMBEDDING_DIMENSIONS = 768
MAX_EMBED_BATCH = 100          # Gemini's cap per request, and the free tier's cap per minute
MAX_EMBED_BATCH_CHARS = 60_000  # keeps a batch inside the free tier's tokens per minute
MODEL_COOLDOWN_SECONDS = 300.0  # skip a model that just failed every attempt, so later calls go
                                # straight to the fallback instead of re-waiting out its backoff
_COOLDOWN_UNTIL: dict[str, float] = {}  # model -> time.monotonic() deadline, shared by all clients


def reset_cooldowns() -> None:
    _COOLDOWN_UNTIL.clear()  # Gemini 3 thinkingLevel; 3.8 Flash rejects "minimal"


# --- errors (names match the Anthropic SDK so existing retry checks keep working) ---

class LLMError(RuntimeError):
    def __init__(self, message: str, *, status_code: int | None = None, model: str | None = None,
                 retry_after: float | None = None, daily_quota: bool = False):
        super().__init__(message)
        self.status_code = status_code
        self.model = model
        self.retry_after = retry_after  # seconds the provider asked us to wait, if it said
        self.daily_quota = daily_quota  # the model's daily quota is spent: waiting will not help


class APIStatusError(LLMError):
    """The provider answered with an error status that retrying will not fix."""


class RateLimitError(LLMError):
    """429: rate limit or exhausted quota."""


class OverloadedError(LLMError):
    """500, 503 or 504: the provider is overloaded or failing for now."""


class APIConnectionError(LLMError):
    """The provider could not be reached or timed out."""


# --- response objects shaped like the Anthropic SDK's ---

@dataclass(frozen=True)
class TextBlock:
    text: str
    type: str = "text"


@dataclass(frozen=True)
class ToolUseBlock:
    id: str
    name: str
    input: dict[str, Any]
    type: str = "tool_use"


@dataclass(frozen=True)
class Usage:
    input_tokens: int = 0
    output_tokens: int = 0
    thoughts_tokens: int = 0  # Gemini thinking, billed as output and counted against max_tokens
    cached_tokens: int = 0


@dataclass(frozen=True)
class Message:
    model: str
    content: list[Any]
    stop_reason: str
    usage: Usage = field(default_factory=Usage)
    role: str = "assistant"
    type: str = "message"
    provider: str = "gemini"


# --- configuration ---

def _split_models(value: str | Iterable[str] | None) -> tuple[str, ...]:
    if value is None:
        return ()
    items = value.split(",") if isinstance(value, str) else list(value)
    return tuple(dict.fromkeys(item.strip() for item in items if item and item.strip()))


def _secret(value: Any) -> str:
    if value is None:
        return ""
    reveal = getattr(value, "get_secret_value", None)
    return (reveal() if callable(reveal) else str(value)).strip()


@dataclass(frozen=True)
class LLMConfig:
    """The provider, key and model(s) every model call uses."""

    provider: str = "anthropic"
    api_key: str = field(default="", repr=False)
    model: str = DEFAULT_MODELS["anthropic"]
    fallback_models: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        if self.provider not in PROVIDERS:
            raise ValueError(f"HORIZON_LLM_PROVIDER must be one of {', '.join(PROVIDERS)}; got {self.provider!r}.")

    @property
    def key_variable(self) -> str:
        return "GEMINI_API_KEY" if self.provider == "gemini" else "ANTHROPIC_API_KEY"

    @property
    def configured(self) -> bool:
        return bool(self.api_key)

    def client(self, *, timeout_seconds: float = 90.0):
        """A client with ``messages.create``; raises ValueError when no key is set."""

        if not self.api_key:
            raise ValueError(f"{self.key_variable} is required for an uncached model operation.")
        if self.provider == "gemini":
            return GeminiClient(self.api_key, fallback_models=self.fallback_models,
                                timeout_seconds=timeout_seconds)
        from .anthropic_factory import create_anthropic_client
        return create_anthropic_client(self.api_key, timeout_seconds=timeout_seconds)

    def client_or_none(self, *, timeout_seconds: float = 90.0):
        return self.client(timeout_seconds=timeout_seconds) if self.api_key else None


def llm_config(settings: Any) -> LLMConfig:
    """Resolve the LLM settings of the pipeline or the API server."""

    provider = (getattr(settings, "llm_provider", None) or "anthropic").strip().lower()
    if provider == "gemini":
        return LLMConfig(
            provider="gemini",
            api_key=_secret(getattr(settings, "gemini_api_key", None)),
            model=(getattr(settings, "gemini_model", None) or DEFAULT_MODELS["gemini"]).strip(),
            fallback_models=_split_models(getattr(settings, "gemini_fallback_models", None)),
        )
    return LLMConfig(
        provider=provider,
        api_key=_secret(getattr(settings, "anthropic_api_key", None)),
        model=(getattr(settings, "anthropic_model", None) or DEFAULT_MODELS["anthropic"]).strip(),
    )


# --- Gemini ---

def _gemini_parts(content: Any) -> list[dict[str, Any]]:
    if isinstance(content, str):
        return [{"text": content}]
    parts: list[dict[str, Any]] = []
    for block in content or []:
        if isinstance(block, str):
            parts.append({"text": block})
            continue
        kind = block.get("type")
        if kind == "text":
            parts.append({"text": block["text"]})
        elif kind in ("document", "image"):
            source = block.get("source") or {}
            if source.get("type") != "base64":
                raise ValueError(f"Gemini adapter supports base64 {kind} blocks only.")
            parts.append({"inlineData": {"mimeType": source["media_type"], "data": source["data"]}})
        elif kind == "tool_use":
            parts.append({"functionCall": {"name": block["name"], "args": block.get("input") or {}}})
        elif kind == "tool_result":
            result = block.get("content")
            text = result if isinstance(result, str) else " ".join(
                item.get("text", "") for item in result or [] if isinstance(item, Mapping))
            parts.append({"functionResponse": {"name": block.get("name") or block.get("tool_use_id", "tool"),
                                               "response": {"content": text}}})
        else:
            raise ValueError(f"Gemini adapter does not support {kind!r} content blocks.")
    return parts


def gemini_request(*, max_tokens: int, system: Any = None, messages: Sequence[Mapping[str, Any]],
                   tools: Sequence[Mapping[str, Any]] | None = None,
                   tool_choice: Mapping[str, Any] | None = None,
                   temperature: float | None = None,
                   thinking_level: str | None = None) -> dict[str, Any]:
    """Translate an Anthropic Messages request into a Gemini generateContent body."""

    contents = []
    for message in messages:
        role = "model" if message["role"] == "assistant" else "user"
        parts = _gemini_parts(message["content"])
        if contents and contents[-1]["role"] == role:
            contents[-1]["parts"].extend(parts)
        else:
            contents.append({"role": role, "parts": parts})
    if contents and contents[-1]["role"] == "model":
        # Gemini answers only a user turn; Anthropic-style retries end with an assistant note.
        contents.append({"role": "user", "parts": [{"text": "Continue, following the note above."}]})
    body: dict[str, Any] = {"contents": contents, "generationConfig": {"maxOutputTokens": int(max_tokens)}}
    if temperature is not None:
        body["generationConfig"]["temperature"] = temperature
    if thinking_level is not None:
        if thinking_level not in THINKING_LEVELS:
            raise ValueError(f"Gemini thinking_level must be one of {', '.join(THINKING_LEVELS)}.")
        # Thinking tokens count against maxOutputTokens; without a level the model thinks at its
        # default, which can starve a large tool call of output budget.
        body["generationConfig"]["thinkingConfig"] = {"thinkingLevel": thinking_level}
    if system:
        text = system if isinstance(system, str) else "\n\n".join(
            block.get("text", "") for block in system if isinstance(block, Mapping))
        body["systemInstruction"] = {"parts": [{"text": text}]}
    if tools:
        body["tools"] = [{"functionDeclarations": [
            {"name": tool["name"], "description": tool.get("description", ""),
             "parametersJsonSchema": tool.get("input_schema") or {"type": "object", "properties": {}}}
            for tool in tools]}]
        choice = (tool_choice or {"type": "auto"}).get("type", "auto")
        if choice == "tool":
            config = {"mode": "ANY", "allowedFunctionNames": [tool_choice["name"]]}
        elif choice == "any":
            config = {"mode": "ANY"}
        elif choice == "none":
            config = {"mode": "NONE"}
        else:
            # Anthropic "auto": the model may call the tool or answer in text. Gemini's
            # VALIDATED mode keeps that choice but checks calls against the schema;
            # plain AUTO returned malformed arguments for 8 of 8 live explanation inputs.
            config = {"mode": "VALIDATED"}
        body["toolConfig"] = {"functionCallingConfig": config}
    return body


_FINISH = {"STOP": "end_turn", "MAX_TOKENS": "max_tokens"}
_MALFORMED = ("MALFORMED_FUNCTION_CALL", "UNEXPECTED_TOOL_CALL")


def gemini_message(payload: Mapping[str, Any], requested_model: str) -> Message:
    """Translate a Gemini generateContent answer into an Anthropic-shaped Message."""

    candidates = payload.get("candidates") or []
    if not candidates:
        reason = (payload.get("promptFeedback") or {}).get("blockReason", "no candidates")
        raise APIStatusError(f"Gemini returned no answer ({reason}).", status_code=200, model=requested_model)
    candidate = candidates[0]
    blocks: list[Any] = []
    for index, part in enumerate((candidate.get("content") or {}).get("parts") or []):
        if part.get("thought"):
            continue
        if "functionCall" in part:
            call = part["functionCall"]
            blocks.append(ToolUseBlock(id=call.get("id") or f"call_{index}", name=call["name"],
                                       input=dict(call.get("args") or {})))
        elif "text" in part:
            blocks.append(TextBlock(text=part["text"]))
    finish = candidate.get("finishReason", "STOP")
    if finish in _MALFORMED:
        # The model tried to call the tool but produced arguments Gemini could not parse. It is a
        # transient generation failure, retried like an empty answer.
        raise APIStatusError(f"Gemini returned a malformed tool call ({finish}).", status_code=200,
                             model=requested_model)
    if finish == "MAX_TOKENS":
        stop = "max_tokens"  # even with a function call present: its arguments may be cut short
    elif any(block.type == "tool_use" for block in blocks):
        stop = "tool_use"
    else:
        stop = _FINISH.get(finish, finish.lower())
    usage = payload.get("usageMetadata") or {}
    return Message(model=payload.get("modelVersion") or requested_model, content=blocks, stop_reason=stop,
                   usage=Usage(int(usage.get("promptTokenCount") or 0),
                               int(usage.get("candidatesTokenCount") or 0),
                               int(usage.get("thoughtsTokenCount") or 0),
                               int(usage.get("cachedContentTokenCount") or 0)))


def _retry_details(error: Mapping[str, Any]) -> tuple[float | None, bool]:
    """Gemini's RetryInfo delay and whether a per-day quota is the one exceeded."""

    delay, daily = None, False
    for detail in error.get("details") or []:
        kind = str(detail.get("@type", ""))
        if kind.endswith("RetryInfo"):
            text = str(detail.get("retryDelay", "")).rstrip("s")
            try:
                delay = float(text)
            except ValueError:
                pass
        elif kind.endswith("QuotaFailure"):
            daily = daily or any("PerDay" in str(v.get("quotaId", "")) for v in detail.get("violations") or [])
    return delay, daily


def _status_error(status: int, body: Any, model: str) -> LLMError:
    error = (body.get("error") or {}) if isinstance(body, Mapping) else {}
    message = str(error.get("message") or "")
    text = f"Gemini {model} answered {status}: {message[:300]}".rstrip(": ")
    if status == 429:
        delay, daily = _retry_details(error)
        return RateLimitError(text, status_code=status, model=model, retry_after=delay, daily_quota=daily)
    if status in (500, 503, 504):
        return OverloadedError(text, status_code=status, model=model)
    return APIStatusError(text, status_code=status, model=model)


def _backoff(attempt: int) -> float:
    """Exponential backoff with equal jitter: about 2-4 s, 4-8 s, 8-16 s, capped at 30 s."""

    ceiling = min(30.0, 4.0 * 2 ** attempt)
    return ceiling / 2 + random.uniform(0, ceiling / 2)


def is_unavailable(error: BaseException) -> bool:
    """Whether ``error`` means the provider could not answer now (overload, rate limit,
    connection, an empty or malformed answer), as opposed to a request Horizon got wrong."""

    status = getattr(error, "status_code", None)
    name = type(error).__name__
    if name in ("OverloadedError", "RateLimitError", "APIConnectionError", "APITimeoutError",
                "InternalServerError"):
        return True
    return status in (200, 429, 500, 502, 503, 504, 529)


def output_budget(client: Any, tokens: int) -> int:
    """``max_tokens`` for a deep-thinking call. Gemini counts its thinking against the output limit,
    so it needs twice the room; other providers keep ``tokens``."""

    return tokens * 2 if isinstance(client, GeminiClient) else tokens


def thinking(client: Any, level: str) -> dict[str, Any]:
    """Extra ``messages.create`` arguments that set Gemini's thinking level; empty for other
    providers, whose SDKs would reject the argument."""

    return {"thinking_level": level} if isinstance(client, GeminiClient) else {}


class _Messages:
    def __init__(self, client: "GeminiClient"):
        self._client = client

    def create(self, *, model: str, max_tokens: int, messages: Sequence[Mapping[str, Any]],
               system: Any = None, tools: Sequence[Mapping[str, Any]] | None = None,
               tool_choice: Mapping[str, Any] | None = None, temperature: float | None = None,
               thinking_level: str | None = None, **_ignored: Any) -> Message:
        body = gemini_request(max_tokens=max_tokens, system=system, messages=messages, tools=tools,
                              tool_choice=tool_choice, temperature=temperature, thinking_level=thinking_level)
        return self._client.generate(model, body)


class GeminiClient:
    """Gemini behind the Anthropic ``messages.create`` surface.

    Overload (500/503/504) is retried with backoff; when a model stays
    overloaded, or its quota is exhausted, the next fallback model answers.
    ``Message.model`` always names the model that actually answered.
    """

    def __init__(self, api_key: str, *, fallback_models: Sequence[str] = (), timeout_seconds: float = 90.0,
                 attempts_per_model: int = 4, base_url: str = GEMINI_API_URL,
                 sleep: Callable[[float], None] = time.sleep, transport: Any = None):
        key = (api_key or "").strip()
        if not key:
            raise ValueError("GEMINI_API_KEY is required for an uncached model operation.")
        if not (1.0 <= timeout_seconds <= 300.0):
            raise ValueError("Gemini timeout_seconds must be within 1–300 seconds.")
        import httpx

        self._http = httpx.Client(base_url=base_url, timeout=timeout_seconds, transport=transport,
                                  headers={"x-goog-api-key": key, "Content-Type": "application/json"})
        self._fallbacks = tuple(fallback_models)
        self._attempts = max(1, attempts_per_model)
        self._sleep = sleep
        self.messages = _Messages(self)

    def close(self) -> None:
        self._http.close()

    def _post(self, model: str, body: Mapping[str, Any]) -> Message:
        import httpx

        try:
            response = self._http.post(f"/models/{model}:generateContent", json=body)
        except httpx.HTTPError as error:
            raise APIConnectionError(f"Gemini {model} could not be reached: {type(error).__name__}",
                                     model=model) from error
        try:
            payload = response.json()
        except ValueError:
            payload = None
        if response.status_code != 200:
            raise _status_error(response.status_code, payload, model)
        return gemini_message(payload or {}, model)

    def _embed_batch(self, model: str, texts: Sequence[str]) -> list[list[float]]:
        import httpx

        body = {"requests": [{"model": f"models/{model}", "content": {"parts": [{"text": text}]},
                              "outputDimensionality": EMBEDDING_DIMENSIONS} for text in texts]}
        try:
            response = self._http.post(f"/models/{model}:batchEmbedContents", json=body)
            payload = response.json()
        except httpx.HTTPError as error:
            raise APIConnectionError(f"Gemini {model} could not be reached: {type(error).__name__}",
                                     model=model) from error
        except ValueError:
            payload = None
        if response.status_code != 200:
            raise _status_error(response.status_code, payload, model)
        vectors = [item.get("values") for item in (payload or {}).get("embeddings") or []]
        if len(vectors) != len(texts) or not all(vectors):
            raise APIStatusError(f"Gemini {model} returned {len(vectors)} embeddings for {len(texts)} texts.",
                                 status_code=200, model=model)
        return vectors

    def embed(self, model: str, texts: Sequence[str], *,
              on_batch: Callable[[Sequence[int], list[list[float]]], None]) -> None:
        """Embed ``texts`` in batches; ``on_batch(indexes, vectors)`` runs after each, so finished
        batches are kept when a later one fails. A per-minute limit is waited out."""

        batches: list[list[int]] = []
        size = 0
        for index, text in enumerate(texts):
            if not batches or len(batches[-1]) >= MAX_EMBED_BATCH or size + len(text) > MAX_EMBED_BATCH_CHARS:
                batches.append([])
                size = 0
            batches[-1].append(index)
            size += len(text)
        for batch in batches:
            for attempt in range(self._attempts):
                try:
                    vectors = self._embed_batch(model, [texts[index] for index in batch])
                    break
                except (OverloadedError, APIConnectionError, RateLimitError) as error:
                    wait = error.retry_after if error.retry_after is not None else _backoff(attempt)
                    if attempt + 1 == self._attempts or error.daily_quota or wait > MAX_RATE_LIMIT_WAIT:
                        raise
                    self._sleep(wait + random.random())
            on_batch(batch, vectors)

    def generate(self, model: str, body: Mapping[str, Any]) -> Message:
        models = tuple(dict.fromkeys((model, *self._fallbacks)))
        last: LLMError | None = None
        for candidate in models:
            if candidate != models[-1] and _COOLDOWN_UNTIL.get(candidate, 0.0) > time.monotonic():
                continue  # it failed every attempt moments ago; the last model is always tried
            exhausted = True
            for attempt in range(self._attempts):
                try:
                    return self._post(candidate, body)
                except (OverloadedError, APIConnectionError) as error:
                    last = error
                except RateLimitError as error:
                    last = error
                    if error.daily_quota or (error.retry_after or 0) > MAX_RATE_LIMIT_WAIT:
                        break  # spent for the day (or a long wait): try the next model
                    if error.retry_after is not None and attempt + 1 < self._attempts:
                        self._sleep(error.retry_after + random.random())  # per-minute limit: wait it out
                        continue
                except APIStatusError as error:
                    if error.status_code == 200:
                        last = error  # an empty answer under load: retry, then fall back
                        if attempt + 1 < self._attempts:
                            self._sleep(_backoff(attempt))
                        continue
                    if error.status_code == 404 and candidate != models[-1]:
                        last = error
                        exhausted = False
                        break  # model retired or unknown; try the next one
                    raise
                if attempt + 1 < self._attempts:
                    self._sleep(_backoff(attempt))
            if exhausted and candidate != models[-1]:
                _COOLDOWN_UNTIL[candidate] = time.monotonic() + MODEL_COOLDOWN_SECONDS
        assert last is not None
        raise last
