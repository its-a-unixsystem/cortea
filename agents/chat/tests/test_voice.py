"""Tests for the Gradium voice helpers (no network)."""
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
import voice  # noqa: E402


def test_speakable_strips_markdown_tables_and_code():
    md = ("**Vera H. Marlcombe** (`p-00236`) approved the most lines.\n\n"
          "| a | b |\n|---|---|\n| 1 | 2 |\n\n```sql\nSELECT 1\n```\n- Next: Kofi")
    out = voice.speakable(md)
    assert out == "Vera H. Marlcombe (p-00236) approved the most lines. Next: Kofi"


def test_speakable_reads_table_names_as_words():
    assert voice.speakable("Source: `general_ledger` and **staff_directory**.") == \
        "Source: general ledger and staff directory."


def test_split_segment_shares_time_by_length():
    words = voice.split_segment("Vera approved lines", 0.0, 2.0)
    assert [w["w"] for w in words] == ["Vera", "approved", "lines"]
    assert words[0]["s"] == 0.0 and abs(words[-1]["e"] - 2.0) < 0.01
    assert words[1]["e"] - words[1]["s"] > words[0]["e"] - words[0]["s"]  # longer word, more time


def test_speakable_caps_long_answers():
    out = voice.speakable("This is a sentence. " * 100)
    assert len(out) <= voice.MAX_SPOKEN_CHARS + 40
    assert out.endswith("The full details are on screen.")


def test_fix_wav_sizes_writes_real_lengths():
    import io
    import wave

    buf = io.BytesIO()
    with wave.open(buf, "wb") as w:
        w.setnchannels(1)
        w.setsampwidth(2)
        w.setframerate(48000)
        w.writeframes(b"\x00\x00" * 4800)  # 0.1 s
    streamed = bytearray(buf.getvalue())
    streamed[4:8] = b"\xff\xff\xff\xff"  # placeholder sizes like a streamed file
    streamed[40:44] = b"\xff\xff\xff\xff"
    fixed = voice.fix_wav_sizes(bytes(streamed))
    with wave.open(io.BytesIO(fixed)) as w:
        assert w.getnframes() == 4800
    assert voice.fix_wav_sizes(b"not a wav") == b"not a wav"


def test_without_key_voice_is_off(monkeypatch):
    monkeypatch.delenv("GRADIUM_API_KEY", raising=False)
    assert not voice.enabled()
    with pytest.raises(voice.VoiceError):
        voice.speak("hello")
    with pytest.raises(voice.VoiceError):
        voice.transcribe(b"RIFF")
