# Cortea: Audit Clue ("Who Cooked the Books?")

Big Berlin Hack 2026, Cortea track. An agentic investigation tool for auditors:
the auditor uploads a company's ledger and records, an AI agent normalises them
into a database, red-flag checks find leads, and documents requested from the
PBC API prove (or clear) each person. **No proof, no accusation.**

## Repo layout
```
app/      Streamlit UI (upload page, suspect board, case files)
agents/   AI agents: ingestion, investigation, reporting (Gemini)
core/     config, database, schema, validation (plain Python, no AI)
tests/    pytest tests
data/
  practice/   practice ledger + records (committed)
  final/      final dataset (gitignored: too large for GitHub)
```

## Setup
Requires Python 3.11+.
```bash
python -m pip install -r requirements.txt
cp .env.example .env        # then fill in your own keys
python -m core.config       # shows which settings are set (never prints values)
```

## Partner technologies
| Technology | Use |
|---|---|
| ClickHouse | storage + red-flag SQL |
| Google Gemini | ingestion agent, document reading, cited summaries |
| Vonage Verify | 2FA login for the auditor |
| Aikido | security scan of this repo |

More docs follow as the components are built.
