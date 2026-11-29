"""Gemini Interactions API adapter and scripted test doubles for Cortea autonomous agents."""

from __future__ import annotations

import json
import logging
import os
import re
import threading
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Protocol, runtime_checkable

from dotenv import dotenv_values

logger = logging.getLogger(__name__)
REPO_ROOT = Path(__file__).resolve().parents[1]


@dataclass
class ToolSpec:
    """Specification of a callable function tool."""

    name: str
    description: str
    parameters: dict[str, Any]

    def to_gemini_dict(self) -> dict[str, Any]:
        return {
            "type": "function",
            "name": self.name,
            "description": self.description,
            "parameters": self.parameters,
        }


@dataclass
class ToolCall:
    """A tool invocation emitted by the model."""

    id: str
    name: str
    arguments: dict[str, Any]


@dataclass
class LlmTurnResponse:
    """Unified response from a model turn."""

    text: str = ""
    tool_calls: list[ToolCall] = field(default_factory=list)
    raw: Any = None


@runtime_checkable
class AgentLlmClient(Protocol):
    """Protocol for LLM interactions used by Discovery and Investigator agents."""

    def generate_json(
        self,
        *,
        model: str,
        system_instruction: str,
        prompt: str,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        """Generate structured JSON adhering to the provided JSON Schema."""
        ...

    def run_tool_loop(
        self,
        *,
        model: str,
        system_instruction: str,
        initial_prompt: str,
        tools: Sequence[ToolSpec],
        tool_handler: Callable[[str, dict[str, Any]], Any],
        max_turns: int = 10,
        stop_on_tool: Callable[[str, Any], bool] | None = None,
    ) -> str:
        """Run a multi-turn function calling conversation and return final plain-text output."""
        ...


def _clean_json_markdown(text: str) -> str:
    """Strip markdown code fence blocks if returned by the model."""
    text = text.strip()
    match = re.search(r"```(?:json)?\s*([\s\S]*?)\s*```", text)
    if match:
        return match.group(1).strip()
    return text


def _redact_secrets(message: str, api_key: str | None) -> str:
    if api_key and api_key in message:
        return message.replace(api_key, "[REDACTED_API_KEY]")
    return message


class LiveGeminiInteractionsClient:
    """Live Google GenAI client implementing the v1 Interactions API with retry and backoff."""

    def __init__(
        self,
        api_key: str | None = None,
        env_file: Path | None = None,
        timeout: float = 120.0,
    ) -> None:
        resolved_key = api_key
        if not resolved_key:
            target_env = env_file or (Path(".env") if Path(".env").is_file() else REPO_ROOT / ".env")
            if target_env.is_file():
                resolved_key = dotenv_values(target_env).get("GEMINI_API_KEY")
        if not resolved_key:
            resolved_key = os.environ.get("GEMINI_API_KEY")
        self.api_key = (resolved_key or "").strip() or None
        if not self.api_key:
            raise ValueError("GEMINI_API_KEY is required for LiveGeminiInteractionsClient")
        self.timeout = timeout
        self._tls = threading.local()

    def _get_client(self) -> Any:
        client = getattr(self._tls, "client", None)
        if client is None:
            from google import genai

            client = genai.Client(api_key=self.api_key)
            self._tls.client = client
        return client

    def _execute_with_retry(self, fn: Callable[[], Any], max_attempts: int = 4) -> Any:
        last_exc: Exception | None = None
        for attempt in range(1, max_attempts + 1):
            try:
                return fn()
            except Exception as exc:
                last_exc = exc
                err_msg = _redact_secrets(str(exc), self.api_key)
                err_low = err_msg.lower()
                is_retryable = any(
                    token in err_msg
                    for token in ("429", "500", "502", "503", "504", "RESOURCE_EXHAUSTED", "UNAVAILABLE")
                ) or any(
                    tok in err_low
                    for tok in ("timeout", "timed out", "connection", "reset by peer", "protocol", "eof")
                )
                if is_retryable:
                    self._tls.client = None
                if not is_retryable or attempt == max_attempts:
                    logger.error("Interactions API call failed on attempt %d/%d: %s", attempt, max_attempts, err_msg)
                    raise RuntimeError(f"Interactions API call failed: {err_msg}") from exc
                backoff = (2 ** (attempt - 1)) + 0.2
                logger.warning("Interactions API transient error on attempt %d: %s. Retrying in %.1fs...", attempt, err_msg, backoff)
                time.sleep(backoff)
        raise RuntimeError(f"Interactions API failed after {max_attempts} attempts: {last_exc}")

    def generate_json(
        self,
        *,
        model: str,
        system_instruction: str,
        prompt: str,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        def _call() -> str:
            interaction = self._get_client().interactions.create(
                model=model,
                system_instruction=system_instruction,
                input=prompt,
                response_format={
                    "type": "text",
                    "mime_type": "application/json",
                    "schema": schema,
                },
                store=False,
                timeout=self.timeout,
            )
            return interaction.output_text or "{}"

        raw_text = self._execute_with_retry(_call)
        clean = _clean_json_markdown(raw_text)
        try:
            return json.loads(clean)
        except json.JSONDecodeError as exc:
            raise RuntimeError(f"Failed to parse LLM structured output as JSON: {clean[:500]}") from exc

    def run_tool_loop(
        self,
        *,
        model: str,
        system_instruction: str,
        initial_prompt: str,
        tools: Sequence[ToolSpec],
        tool_handler: Callable[[str, dict[str, Any]], Any],
        max_turns: int = 10,
        stop_on_tool: Callable[[str, Any], bool] | None = None,
    ) -> str:
        formatted_tools = [t.to_gemini_dict() for t in tools]
        interaction_id: str | None = None
        current_input: Any = initial_prompt
        last_text: str = ""

        for turn in range(1, max_turns + 1):
            kwargs: dict[str, Any] = {
                "model": model,
                "system_instruction": system_instruction,
                "input": current_input,
                "tools": formatted_tools,
                "store": True,
            }
            if interaction_id:
                kwargs["previous_interaction_id"] = interaction_id

            bound_kwargs = dict(kwargs)
            interaction = self._execute_with_retry(
                lambda kw=bound_kwargs: self._get_client().interactions.create(timeout=self.timeout, **kw)
            )
            interaction_id = interaction.id
            if interaction.output_text:
                last_text = interaction.output_text

            steps = interaction.steps or []
            tool_call_steps = [s for s in steps if getattr(s, "type", None) == "function_call"]

            if not tool_call_steps:
                return last_text

            call_results: list[tuple[Any, Any]] = []
            should_stop = False
            for s in tool_call_steps:
                name = getattr(s, "name", "")
                args_val = getattr(s, "arguments", {})
                if isinstance(args_val, str):
                    try:
                        args_dict = json.loads(args_val or "{}")
                    except json.JSONDecodeError:
                        args_dict = {"raw": args_val}
                elif isinstance(args_val, dict):
                    args_dict = args_val
                else:
                    args_dict = {}

                try:
                    res = tool_handler(name, args_dict)
                except (RuntimeError, ValueError, TypeError, KeyError, AttributeError, OSError) as exc:
                    res = {"ok": False, "error": f"Tool execution exception: {exc}"}

                if stop_on_tool is not None and stop_on_tool(name, res):
                    should_stop = True

                if turn == max_turns - 1:
                    if isinstance(res, dict):
                        res = {
                            **res,
                            "_urgent_turn_notice": (
                                "FINAL TURN NEXT: You MUST call your concluding tool immediately on your next response "
                                "(do NOT issue any more exploratory SQL/search calls)."
                            ),
                        }
                    else:
                        res = {
                            "data": res,
                            "_urgent_turn_notice": (
                                "FINAL TURN NEXT: You MUST call your concluding tool immediately on your next response."
                            ),
                        }
                call_results.append((s, res))

            if should_stop:
                return last_text

            def _serialize_res(val: Any) -> str:
                raw = json.dumps(val, default=str)
                if len(raw) > 18000:
                    return raw[:18000] + "... [truncated to 18000 chars; refine query if needed]"
                return raw

            current_input = [
                {
                    "type": "function_result",
                    "name": s.name,
                    "call_id": s.id,
                    "result": [{"type": "text", "text": _serialize_res(res)}],
                }
                for s, res in call_results
            ]

        return last_text


class ScriptedLlmClient:
    """Deterministic scriptable LLM client for fast offline testing."""

    def __init__(self) -> None:
        self._json_queue: list[dict[str, Any]] = []
        self._json_handlers: list[Callable[[str, str, dict[str, Any]], dict[str, Any]]] = []
        self._tool_loops: list[tuple[list[tuple[str, dict[str, Any]]], str]] = []
        self._tool_loop_handlers: list[Callable[[str, str, Callable[[str, dict[str, Any]], Any]], str]] = []

    def queue_json(self, response: dict[str, Any]) -> None:
        self._json_queue.append(response)

    def queue_tool_loop(
        self,
        steps: Sequence[tuple[str, dict[str, Any]]],
        final_text: str = "",
    ) -> None:
        self._tool_loops.append((list(steps), final_text))

    def add_json_handler(
        self,
        handler: Callable[[str, str, dict[str, Any]], dict[str, Any]],
    ) -> None:
        self._json_handlers.append(handler)

    def add_tool_loop_handler(
        self,
        handler: Callable[[str, str, Callable[[str, dict[str, Any]], Any]], str],
    ) -> None:
        self._tool_loop_handlers.append(handler)

    def generate_json(
        self,
        *,
        model: str,
        system_instruction: str,
        prompt: str,
        schema: dict[str, Any],
    ) -> dict[str, Any]:
        if self._json_handlers:
            return self._json_handlers[0](system_instruction, prompt, schema)
        if self._json_queue:
            return self._json_queue.pop(0)
        return {}

    def run_tool_loop(
        self,
        *,
        model: str,
        system_instruction: str,
        initial_prompt: str,
        tools: Sequence[ToolSpec],
        tool_handler: Callable[[str, dict[str, Any]], Any],
        max_turns: int = 10,
        stop_on_tool: Callable[[str, Any], bool] | None = None,
    ) -> str:
        if self._tool_loop_handlers:
            return self._tool_loop_handlers[0](system_instruction, initial_prompt, tool_handler)
        if self._tool_loops:
            steps, final_text = self._tool_loops.pop(0)
            for tool_name, args in steps:
                res = tool_handler(tool_name, args)
                if stop_on_tool is not None and stop_on_tool(tool_name, res):
                    break
            return final_text
        return ""
