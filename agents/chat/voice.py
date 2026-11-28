"""Gradium voice: speech-to-text for questions, text-to-speech for answers.

REST API (https://docs.gradium.ai): POST /speech/asr (audio -> NDJSON text) and
POST /speech/tts (text -> audio). Key in GRADIUM_API_KEY; never logged or shown.
"""
from __future__ import annotations

import base64
import hashlib
import json
import os
import re

from pathlib import Path

import requests
from dotenv import load_dotenv

load_dotenv(Path(__file__).resolve().parents[2] / ".env")  # settings below are read at import

# One pooled HTTPS connection for all voice calls: no new TLS handshake per request.
_http = requests.Session()
_http.mount("https://", requests.adapters.HTTPAdapter(pool_connections=2, pool_maxsize=4))
_speech_cache: dict[str, bytes] = {}  # same answer -> same audio, no second request
_CACHE_MAX = 64

BASE_URL = os.getenv("GRADIUM_BASE_URL", "https://api.gradium.ai/api")
VOICE_ID = os.getenv("GRADIUM_VOICE_ID", "Bla6SbVMczYnOhfK")  # a library voice from Gradium's docs
LANGUAGE = os.getenv("GRADIUM_LANGUAGE", "en")
MAX_SPOKEN_CHARS = 700
TIMEOUT = 60


class VoiceError(RuntimeError):
    """A voice request failed; the message is safe to show to the user."""


def enabled() -> bool:
    return bool(os.getenv("GRADIUM_API_KEY"))


def _headers(content_type: str) -> dict:
    return {"x-api-key": os.getenv("GRADIUM_API_KEY", ""), "Content-Type": content_type}


def transcribe(audio: bytes, content_type: str = "audio/wav") -> str:
    """Turn a recorded question (WAV) into text."""
    if not enabled():
        raise VoiceError("Voice is off: add GRADIUM_API_KEY to .env")
    try:
        with _http.post(f"{BASE_URL}/speech/asr", params={"json_config": json.dumps({"language": LANGUAGE})},
                           data=audio, headers=_headers(content_type), stream=True, timeout=TIMEOUT) as resp:
            if resp.status_code != 200:
                raise VoiceError(f"Speech-to-text failed (HTTP {resp.status_code})")
            parts = []
            for line in resp.iter_lines(decode_unicode=True):
                if not line:
                    continue
                msg = json.loads(line)
                if msg.get("type") == "text":
                    parts.append(msg.get("text", ""))
                elif msg.get("type") == "error":
                    raise VoiceError(f"Speech-to-text error: {msg.get('message', 'unknown')}")
    except requests.RequestException as exc:
        raise VoiceError(f"Speech-to-text unreachable ({type(exc).__name__})") from exc
    return " ".join(p.strip() for p in parts if p.strip())


def speakable(markdown: str) -> str:
    """Plain sentences from a markdown answer: no code, tables, links or symbols."""
    text = re.sub(r"```.*?```", " ", markdown, flags=re.DOTALL)
    text = "\n".join(line for line in text.splitlines() if not line.strip().startswith("|"))
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)
    text = re.sub(r"(?<=\w)_(?=\w)", " ", text)  # general_ledger -> "general ledger"
    text = re.sub(r"[`*_#>]", "", text)
    text = re.sub(r"^\s*[-•]\s*", "", text, flags=re.MULTILINE)
    text = re.sub(r"\s+", " ", text).strip()
    if len(text) > MAX_SPOKEN_CHARS:
        cut = text[:MAX_SPOKEN_CHARS].rsplit(". ", 1)[0]
        text = cut.rstrip(".") + ". The full details are on screen."
    return text


def speak(markdown: str) -> bytes:
    """Read an answer aloud: returns WAV bytes."""
    if not enabled():
        raise VoiceError("Voice is off: add GRADIUM_API_KEY to .env")
    text = speakable(markdown)
    if not text:
        raise VoiceError("Nothing to read aloud")
    key = hashlib.sha1(f"{VOICE_ID}:{text}".encode()).hexdigest()
    if key in _speech_cache:
        return _speech_cache[key]
    try:
        resp = _http.post(f"{BASE_URL}/speech/tts", headers=_headers("application/json"), timeout=TIMEOUT,
                          json={"text": text, "voice_id": VOICE_ID, "output_format": "wav",
                                "only_audio": True})
    except requests.RequestException as exc:
        raise VoiceError(f"Text-to-speech unreachable ({type(exc).__name__})") from exc
    if resp.status_code != 200:
        raise VoiceError(f"Text-to-speech failed (HTTP {resp.status_code})")
    audio = fix_wav_sizes(resp.content)
    if len(_speech_cache) >= _CACHE_MAX:
        _speech_cache.pop(next(iter(_speech_cache)))
    _speech_cache[key] = audio
    return audio


def speak_with_timing(markdown: str) -> dict:
    """Read an answer aloud with word timings, for the read-along highlight.

    Returns {"audio": bytes (Ogg Opus, ~10x smaller than WAV), "mime": "audio/ogg",
    "words": [{"w": word, "s": start_s, "e": end_s}, ...]}. Gradium times short phrases;
    each phrase's time is shared over its words by length.
    """
    if not enabled():
        raise VoiceError("Voice is off: add GRADIUM_API_KEY to .env")
    text = speakable(markdown)
    if not text:
        raise VoiceError("Nothing to read aloud")
    key = "timed:" + hashlib.sha1(f"{VOICE_ID}:{text}".encode()).hexdigest()
    if key in _speech_cache:
        return _speech_cache[key]
    audio, words = bytearray(), []
    try:
        with _http.post(f"{BASE_URL}/speech/tts", headers=_headers("application/json"), timeout=TIMEOUT,
                        stream=True, json={"text": text, "voice_id": VOICE_ID, "output_format": "opus",
                                           "only_audio": False}) as resp:
            if resp.status_code != 200:
                raise VoiceError(f"Text-to-speech failed (HTTP {resp.status_code})")
            for line in resp.iter_lines(decode_unicode=True):
                if not line:
                    continue
                msg = json.loads(line)
                kind = msg.get("type")
                if kind == "audio":
                    audio += base64.b64decode(msg.get("audio", ""))
                elif kind == "text":
                    words += split_segment(msg.get("text", ""), msg.get("start_s", 0.0), msg.get("stop_s", 0.0))
                elif kind == "error":
                    raise VoiceError(f"Text-to-speech error: {msg.get('message', 'unknown')}")
    except requests.RequestException as exc:
        raise VoiceError(f"Text-to-speech unreachable ({type(exc).__name__})") from exc
    if not audio:
        raise VoiceError("Text-to-speech returned no audio")
    result = {"audio": bytes(audio), "mime": "audio/ogg", "words": words or split_segment(text, 0.0, 0.0)}
    if len(_speech_cache) >= _CACHE_MAX:
        _speech_cache.pop(next(iter(_speech_cache)))
    _speech_cache[key] = result
    return result


def split_segment(text: str, start: float, stop: float) -> list[dict]:
    """Share a phrase's time span over its words, in proportion to word length."""
    words = text.split()
    if not words:
        return []
    total = sum(len(w) + 1 for w in words)
    span, t, out = max(stop - start, 0.0), start, []
    for w in words:
        d = span * (len(w) + 1) / total
        out.append({"w": w, "s": round(t, 3), "e": round(t + d, 3)})
        t += d
    return out


def fix_wav_sizes(audio: bytes) -> bytes:
    """Streamed WAV files carry placeholder sizes in their header (a 10 s clip claims to
    last hours), which breaks the player's duration and seek bar. Write the real sizes."""
    if len(audio) < 44 or audio[:4] != b"RIFF" or audio[8:12] != b"WAVE":
        return audio
    data = bytearray(audio)
    pos = 12
    while pos + 8 <= len(data):
        chunk, size = bytes(data[pos:pos + 4]), int.from_bytes(data[pos + 4:pos + 8], "little")
        if chunk == b"data":
            data[pos + 4:pos + 8] = (len(data) - pos - 8).to_bytes(4, "little")
            data[4:8] = (len(data) - 8).to_bytes(4, "little")
            return bytes(data)
        pos += 8 + size + (size % 2)
    return audio
