"""A failed or stopped question must never leak into the next one (no network needed)."""
import sys
from pathlib import Path
from types import SimpleNamespace

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import agent  # noqa: E402
from google.genai import types  # noqa: E402


def make_agent():
    a = object.__new__(agent.ChatAgent)  # skip __init__: no API client, no database
    a.history, a._generation, a._cfg = [], 0, None
    return a


def answer(text):
    content = types.Content(role="model", parts=[types.Part.from_text(text=text)])
    return SimpleNamespace(candidates=[SimpleNamespace(content=content)])


def test_failed_question_is_not_remembered():
    a = make_agent()

    def down(contents, cfg=None):
        raise agent.AgentUnavailable("I couldn't reach Gemini.")

    a._generate = down
    turn = a.ask("Which suppliers were paid fast?")
    assert turn.failed and "couldn't reach Gemini" in turn.text
    assert a.history == []


def test_stopped_question_is_not_remembered():
    a = make_agent()

    def slow(contents, cfg=None):
        a.cancel()  # Stop pressed while Gemini was working
        return answer("late answer")

    a._generate = slow
    a.ask("first question")
    assert a.history == []


def test_answered_question_is_remembered():
    a = make_agent()
    a._generate = lambda contents, cfg=None: answer("250 suppliers")
    turn = a.ask("How many suppliers?")
    assert turn.text == "250 suppliers" and not turn.failed
    assert len(a.history) == 2


def test_network_errors_are_recognised():
    class ConnectError(Exception):
        pass

    ConnectError.__module__ = "httpx"
    assert agent._is_network_error(ConnectError("getaddrinfo failed"))
    assert not agent._is_network_error(ValueError("bad"))
