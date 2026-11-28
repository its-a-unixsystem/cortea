"""Design-system guard: keeps colours, icons and fonts consistent (see agents/chat/DESIGN.md)."""
import re
import tomllib
from pathlib import Path

UI = Path(__file__).resolve().parents[1]
HEX = re.compile(r"#[0-9A-Fa-f]{6}\b")
MATERIAL = re.compile(r":material/([a-z_]+):")
EMOJI = re.compile("[\U0001F300-\U0001FAFF☀-➿]")


def ui_files():
    return [p for p in UI.glob("*.py")]


def test_hex_colours_only_in_theme():
    offenders = [p.name for p in ui_files() if p.name != "theme.py" and HEX.search(p.read_text(encoding="utf-8"))]
    assert offenders == [], f"hex colours outside theme.py: {offenders}"


def test_no_raw_material_icons_or_emoji():
    for p in ui_files():
        text = p.read_text(encoding="utf-8")
        if p.name != "theme.py":
            assert not MATERIAL.search(text), f"{p.name}: use theme.icon(key), not a raw :material: string"
        assert not EMOJI.search(text), f"{p.name}: emoji are not part of the icon set"


def test_icon_keys_used_are_registered():
    import sys

    sys.path.insert(0, str(UI))
    from theme import ICONS

    used = set()
    for p in ui_files():
        if p.name == "theme.py":
            continue
        used |= set(re.findall(r"icon\(\s*[\"']([a-z_]+)[\"']\s*\)", p.read_text(encoding="utf-8")))
    assert used <= set(ICONS), f"unregistered icon keys: {used - set(ICONS)}"


def test_config_mirrors_theme_tokens():
    import sys

    sys.path.insert(0, str(UI))
    from theme import DARK, LIGHT

    cfg = tomllib.loads((UI / ".streamlit" / "config.toml").read_text(encoding="utf-8"))["theme"]
    for mode, tokens in (("light", LIGHT), ("dark", DARK)):
        t = cfg[mode]
        assert t["primaryColor"] == tokens["accent"]
        assert t["backgroundColor"] == tokens["canvas"]
        assert t["secondaryBackgroundColor"] == tokens["surface"]
        assert t["textColor"] == tokens["text"]
        assert t["borderColor"] == tokens["border"]
        assert t["redColor"] == tokens["proven"]
        assert t["orangeColor"] == tokens["suspected"]
        assert t["greenColor"] == tokens["clean"]
        assert t["violetColor"] == tokens["accent"], "no purple: violet maps to the accent"
    assert cfg["font"].startswith("IBM Plex Sans:")
    assert cfg["codeFont"].startswith("IBM Plex Mono:")


def test_readonly_sql_guard():
    import sys

    import pytest

    sys.path.insert(0, str(UI))
    from backends import ReadOnlyError, check_readonly_sql

    assert check_readonly_sql("SELECT 1;") == "SELECT 1"
    assert check_readonly_sql("WITH a AS (SELECT 1) SELECT * FROM a")
    assert check_readonly_sql("SELECT 'drop table x' AS note")  # words inside strings are fine
    for bad in ["DROP TABLE ledger", "SELECT 1; DELETE FROM ledger", "INSERT INTO t VALUES (1)",
                "SELECT * FROM t INTO OUTFILE 'x'", "/* hi */ ALTER TABLE t DELETE WHERE 1", ""]:
        with pytest.raises(ReadOnlyError):
            check_readonly_sql(bad)
