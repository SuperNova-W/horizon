"""The pluggable LLM layer (pipeline/llm.py): Gemini behind the Anthropic surface."""

import json
from types import SimpleNamespace

import httpx
import pytest

from pipeline import llm
from pipeline.ranking import explanations
from pipeline.resources import SowBreakdownClient

TOOL = {"name": "record", "description": "Record tasks", "input_schema": {
    "type": "object", "additionalProperties": False, "required": ["tasks"],
    "properties": {"tasks": {"type": "array", "items": {"$ref": "#/$defs/Task"}}},
    "$defs": {"Task": {"type": "object", "properties": {"title": {"type": "string"}}}}}}


def answer(args, *, model="gemini-3.8-flash-001", thought=True):
    parts = [{"text": "thinking", "thought": True}] if thought else []
    parts.append({"functionCall": {"id": "call_1", "name": "record", "args": args}})
    return {"candidates": [{"content": {"role": "model", "parts": parts}, "finishReason": "STOP"}],
            "usageMetadata": {"promptTokenCount": 12, "candidatesTokenCount": 7}, "modelVersion": model}


@pytest.fixture(autouse=True)
def _no_shared_cooldowns():
    llm.reset_cooldowns()
    yield
    llm.reset_cooldowns()


def client_with(responses, **options):
    """A GeminiClient whose HTTP calls are answered in order from ``responses``."""

    seen = []

    def handler(request):
        seen.append((request.url.path, json.loads(request.content), request.headers.get("x-goog-api-key")))
        status, body = responses.pop(0)
        return httpx.Response(status, json=body)

    client = llm.GeminiClient("test-key", transport=httpx.MockTransport(handler), sleep=lambda _: None, **options)
    return client, seen


def test_request_translation_covers_system_documents_tools_and_choice():
    body = llm.gemini_request(
        max_tokens=512, system="Be exact.",
        messages=[{"role": "user", "content": [
            {"type": "text", "text": "Analyze"},
            {"type": "document", "source": {"type": "base64", "media_type": "application/pdf", "data": "UERG"}}]},
            {"role": "assistant", "content": "The prior result was invalid. Retry."}],
        tools=[TOOL], tool_choice={"type": "tool", "name": "record"})
    assert body["systemInstruction"] == {"parts": [{"text": "Be exact."}]}
    assert body["contents"][0] == {"role": "user", "parts": [
        {"text": "Analyze"}, {"inlineData": {"mimeType": "application/pdf", "data": "UERG"}}]}
    # Gemini only answers a user turn, so a trailing assistant note gets one.
    assert [c["role"] for c in body["contents"]] == ["user", "model", "user"]
    declaration = body["tools"][0]["functionDeclarations"][0]
    assert declaration["parametersJsonSchema"] == TOOL["input_schema"]
    assert body["toolConfig"] == {"functionCallingConfig": {"mode": "ANY", "allowedFunctionNames": ["record"]}}
    assert body["generationConfig"] == {"maxOutputTokens": 512}
    auto = llm.gemini_request(max_tokens=1, messages=[{"role": "user", "content": "x"}],
                              tools=[TOOL], tool_choice={"type": "auto"})
    assert auto["toolConfig"]["functionCallingConfig"] == {"mode": "VALIDATED"}


def test_unsupported_blocks_fail_loudly():
    with pytest.raises(ValueError, match="does not support"):
        llm.gemini_request(max_tokens=1, messages=[{"role": "user", "content": [{"type": "audio"}]}])


def test_response_is_anthropic_shaped():
    client, seen = client_with([(200, answer({"tasks": [{"title": "Login"}]}))])
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=100, system="s",
                                     messages=[{"role": "user", "content": "SOW"}], tools=[TOOL],
                                     tool_choice={"type": "tool", "name": "record"})
    [block] = message.content  # the thought part is dropped
    assert (block.type, block.name, block.input) == ("tool_use", "record", {"tasks": [{"title": "Login"}]})
    assert message.stop_reason == "tool_use" and message.model == "gemini-3.8-flash-001"
    assert (message.usage.input_tokens, message.usage.output_tokens) == (12, 7)
    path, _body, key = seen[0]
    assert path.endswith("/models/gemini-3.8-flash:generateContent") and key == "test-key"


def test_overload_retries_then_succeeds_on_the_same_model():
    client, seen = client_with([(503, {"error": {"message": "high demand"}}), (200, answer({"tasks": []}))])
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=10,
                                     messages=[{"role": "user", "content": "x"}])
    assert len(seen) == 2 and message.content[0].input == {"tasks": []}


def test_persistent_overload_and_spent_quota_fall_back_in_order():
    overloaded = (503, {"error": {"message": "high demand"}})
    client, seen = client_with(
        [overloaded, overloaded, overloaded, overloaded,
         (429, {"error": {"message": "You exceeded your current quota", "details": [
             {"@type": "type.googleapis.com/google.rpc.QuotaFailure",
              "violations": [{"quotaId": "GenerateRequestsPerDayPerProjectPerModel-FreeTier"}]},
             {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "8168s"}]}}),
         (200, answer({"tasks": []}, model="gemini-3.5-flash-lite"))],
        fallback_models=["gemini-pro-latest", "gemini-3.5-flash-lite"])
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=10,
                                     messages=[{"role": "user", "content": "x"}])
    models = [path.split("/models/")[1].split(":")[0] for path, _, _ in seen]
    assert models == ["gemini-3.8-flash"] * 4 + ["gemini-pro-latest", "gemini-3.5-flash-lite"]
    assert message.model == "gemini-3.5-flash-lite"  # results record who actually answered


def test_retired_model_falls_back_but_bad_requests_raise():
    client, _ = client_with([(404, {"error": {"message": "no longer available"}}), (200, answer({"tasks": []}))],
                            fallback_models=["gemini-3.5-flash-lite"])
    client.messages.create(model="gemini-2.5-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    client, seen = client_with([(400, {"error": {"message": "bad schema"}})],
                               fallback_models=["gemini-3.5-flash-lite"])
    with pytest.raises(llm.APIStatusError, match="bad schema"):
        client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    assert len(seen) == 1


def test_exhausted_fallbacks_raise_an_error_the_retry_logic_recognises():
    client, _ = client_with([(503, {"error": {"message": "busy"}})] * 4)
    with pytest.raises(llm.OverloadedError) as error:
        client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    assert explanations._is_rate_limit(error.value)


def test_settings_pick_the_provider_and_default_to_claude():
    claude = llm.llm_config(SimpleNamespace(anthropic_api_key="a-key", anthropic_model="claude-sonnet-5-5"))
    assert (claude.provider, claude.model, claude.key_variable) == ("anthropic", "claude-sonnet-5-5", "ANTHROPIC_API_KEY")
    gemini = llm.llm_config(SimpleNamespace(
        llm_provider="gemini", gemini_api_key=SimpleNamespace(get_secret_value=lambda: " g-key "),
        gemini_model="gemini-3.8-flash", gemini_fallback_models="gemini-3.5-flash-lite, gemini-3.5-flash-lite"))
    assert (gemini.provider, gemini.api_key, gemini.fallback_models) == (
        "gemini", "g-key", ("gemini-3.5-flash-lite",))
    assert isinstance(gemini.client(), llm.GeminiClient)
    assert llm.LLMConfig(provider="gemini").client_or_none() is None
    with pytest.raises(ValueError, match="HORIZON_LLM_PROVIDER"):
        llm.LLMConfig(provider="openai")


def test_breakdown_resource_names_the_missing_key_for_its_provider():
    from pipeline.config import PipelineConfigError

    resource = SowBreakdownClient(provider="gemini", model_name="gemini-3.8-flash")
    with pytest.raises(PipelineConfigError, match="GEMINI_API_KEY"):
        resource.client()
    ready = SowBreakdownClient(provider="gemini", model_name="gemini-3.8-flash", api_key="k",
                               fallback_models="gemini-3.5-flash-lite")
    assert isinstance(ready.client(), llm.GeminiClient)


def test_explanations_run_unchanged_on_the_gemini_adapter():
    data = {"buckets": {"code": {"score": 80}}, "overall_score": 80.0, "status": "ranked"}
    args = {"summary": "Strong code contribution.", "bucket_notes": {"code": "Many merged PRs."}, "data_gaps": []}
    payload = answer(args, thought=False)
    payload["candidates"][0]["content"]["parts"][0]["functionCall"]["name"] = explanations.TOOL_NAME
    client, seen = client_with([(503, {"error": {"message": "busy"}}), (200, payload)])
    result = explanations.explain(client, "gemini-3.8-flash", data, sleep=lambda _: None)
    assert result["generated"] is True and result["model"] == "gemini-3.8-flash-001"
    assert result["bucket_notes"] == {"code": "Many merged PRs."}
    # tool_choice auto maps to Gemini's VALIDATED mode: optional, but schema-checked.
    assert seen[-1][1]["toolConfig"] == {"functionCallingConfig": {"mode": "VALIDATED"}}


def test_an_empty_answer_is_retried_then_falls_back():
    empty = (200, {"candidates": [], "promptFeedback": {}})
    client, seen = client_with([empty, empty, empty, (200, answer({"tasks": []}, model="gemini-3.5-flash-lite"))],
                               fallback_models=["gemini-3.5-flash-lite"])
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    assert len(seen) == 4 and message.model == "gemini-3.5-flash-lite"


def test_sow_breakdown_reports_the_model_that_answered():
    from datetime import date

    from pipeline.projects.sow_breakdown import structured_call

    raw = {"tasks": [], "warnings": []}
    payload = answer(raw, model="gemini-3.5-flash-lite", thought=False)
    payload["candidates"][0]["content"]["parts"][0]["functionCall"]["name"] = "sow_breakdown"
    client, _ = client_with([(200, payload)])
    used: list[str] = []
    try:
        structured_call(client, model="gemini-3.8-flash", messages=[{"role": "user", "content": "SOW"}], system="s",
                        window_start=date(2026, 8, 31), window_end=date(2026, 12, 11), used_models=used)
    except ValueError:
        pass  # an empty task list may fail validation; the provenance is what is under test
    assert used == ["gemini-3.5-flash-lite"]


def test_a_per_minute_limit_waits_the_requested_delay_on_the_same_model():
    waits = []
    per_minute = (429, {"error": {"message": "You exceeded your current quota", "details": [
        {"@type": "type.googleapis.com/google.rpc.QuotaFailure",
         "violations": [{"quotaId": "GenerateRequestsPerMinutePerProjectPerModel-FreeTier"}]},
        {"@type": "type.googleapis.com/google.rpc.RetryInfo", "retryDelay": "21s"}]}})
    client, seen = client_with([per_minute, (200, answer({"tasks": []}))], fallback_models=["gemini-3.5-flash-lite"])
    client._sleep = waits.append
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    models = [path.split("/models/")[1].split(":")[0] for path, _, _ in seen]
    assert models == ["gemini-3.8-flash", "gemini-3.8-flash"] and 21 <= waits[0] < 22
    assert message.content[0].input == {"tasks": []}


def test_thinking_level_is_sent_only_when_asked_and_validated():
    body = llm.gemini_request(max_tokens=10, messages=[{"role": "user", "content": "x"}], thinking_level="low")
    assert body["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "low"}
    assert "thinkingConfig" not in llm.gemini_request(max_tokens=10, messages=[{"role": "user", "content": "x"}])["generationConfig"]
    with pytest.raises(ValueError):
        llm.gemini_request(max_tokens=10, messages=[{"role": "user", "content": "x"}], thinking_level="minimal")
    client, seen = client_with([(200, answer({"tasks": []}))])
    assert llm.thinking(client, "low") == {"thinking_level": "low"}
    client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}],
                           **llm.thinking(client, "low"))
    assert seen[0][1]["generationConfig"]["thinkingConfig"] == {"thinkingLevel": "low"}
    assert llm.thinking(object(), "low") == {}  # other SDKs would reject the argument


def test_truncated_tool_call_reports_max_tokens_and_usage_counts_thinking():
    payload = {"candidates": [{"finishReason": "MAX_TOKENS", "content": {"parts": [
        {"functionCall": {"name": "sow_match", "args": {"matches": []}}}]}}],
        "usageMetadata": {"promptTokenCount": 7, "candidatesTokenCount": 3, "thoughtsTokenCount": 11,
                          "cachedContentTokenCount": 5}}
    message = llm.gemini_message(payload, "gemini-3.8-flash")
    assert message.stop_reason == "max_tokens"
    assert (message.usage.thoughts_tokens, message.usage.cached_tokens) == (11, 5)


def test_malformed_function_call_is_retried():
    malformed = (200, {"candidates": [{"finishReason": "MALFORMED_FUNCTION_CALL", "content": {"parts": []}}]})
    client, seen = client_with([malformed, (200, answer({"tasks": []}))])
    message = client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    assert message.stop_reason == "tool_use" and len(seen) == 2


def test_unavailable_errors_are_told_apart_from_request_errors():
    assert llm.is_unavailable(llm.OverloadedError("busy", status_code=503))
    assert llm.is_unavailable(llm.RateLimitError("slow down", status_code=429))
    assert llm.is_unavailable(llm.APIConnectionError("down"))
    assert llm.is_unavailable(llm.APIStatusError("empty", status_code=200))
    assert not llm.is_unavailable(llm.APIStatusError("bad schema", status_code=400))
    assert not llm.is_unavailable(ValueError("bug"))


def test_a_model_that_failed_every_attempt_is_skipped_for_a_while():
    overloaded = (503, {"error": {"message": "high demand"}})
    ok = (200, answer({"tasks": []}, model="gemini-3.5-flash-lite"))
    client, seen = client_with([overloaded] * 4 + [ok, ok], fallback_models=["gemini-3.5-flash-lite"])
    for _ in range(2):
        client.messages.create(model="gemini-3.8-flash", max_tokens=10, messages=[{"role": "user", "content": "x"}])
    models = [path.split("/models/")[1].split(":")[0] for path, _, _ in seen]
    # The second call goes straight to the fallback instead of waiting out four more 503s.
    assert models == ["gemini-3.8-flash"] * 4 + ["gemini-3.5-flash-lite"] * 2
