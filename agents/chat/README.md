# Audit Clue chat app (`agents/chat/`)

Streamlit chat for the auditor. A Gemini **Chat Agent** answers questions about the
company's books through the team's investigation engine (`app/`, the `cortea` CLI on
PostgreSQL), shows the answer
(naming the tables and IDs it relied on) with its steps live and in a "How I worked it out" panel, and never spends metered units or accuses anyone without a click.

Design rules: [DESIGN.md](DESIGN.md) (colours, IBM Plex fonts, Material Symbols icons).
`tests/test_design.py` enforces them.

## Run
```bash
uv sync --project app                               # the investigation engine
uv run --project app cortea --dataset practice --ingest --json   # load data once (needs PostgreSQL)

# Start the chat app with uv (opens http://localhost:8501; pass extra Streamlit flags at the end):
uv run --python 3.12 --with-requirements agents/chat/requirements.txt python agents/chat/run.py

# Or with pip (Python 3.12+):
pip install -r agents/chat/requirements.txt
python agents/chat/run.py
```

## How it uses the engine
Following the team rule in the root README, the Chat Agent never opens the database
itself: every call is a `cortea --dataset <DATASET> --json ...` command, and the app
reads the JSON envelope (`ok`, `data`, `error`).

| Chat need | Engine command |
|---|---|
| layout of the data | `schema`, `schema <table>` |
| answer with SQL | `query "<SELECT ...>" --limit N` (validated + READ ONLY transaction in the engine) |
| policies and documents | `docs list`, `docs search`, `docs show` |
| red flags | `detect`, `findings`, `sanity` (0 Metered Units) |
| suspects and cases | `clusters`, `suspects`, `sample`, `inspect`, `dossier show`, `accuse list`, `eval`, `rules run` |
| case dossiers | `dossier create / update / exonerate / draft-reasoning / export` after the auditor confirms |
| PBC documents | `pbc <GJ-...> --dry-run` first, then `pbc <GJ-...>` after the auditor confirms |
| accusations | `accuse submit <slug> --confirm` / `withdraw` only after the auditor confirms (the app adds `--confirm`) |
| uploads | `ingest --ledger <csv> --records <folder or zip>` |

Dynamic Rules (`rules set-config`, `add-sql`, `disable`) belong to the Discovery Agent
and are refused from the chat.

## Settings (root `.env`)
| Variable | Use |
|---|---|
| `DATA_BACKEND` | `engine` (default, the investigation engine) or `clickhouse` (analytics copy) |
| `DATABASE_URL` or `PG*` | PostgreSQL, read by the engine (see `app/README.md`) |
| `CLICKHOUSE_HOST/PORT/USER/PASSWORD/DB/SECURE` | ClickHouse connection (only with `clickhouse`) |
| `GEMINI_API_KEY` | Gemini |
| `CHAT_GEMINI_MODEL` | chat model, default `gemini-3.8-flash` (fast replies) |
| `GRADIUM_API_KEY` | voice: speech-to-text questions and spoken answers (Gradium) |
| `GRADIUM_VOICE_ID`, `GRADIUM_LANGUAGE` | optional: voice and language (default `en`) |
| `DATASET` | `practice` or `final` |

## Files
| File | Role |
|---|---|
| `main.py` | the page: slim sidebar (new chat, chats) and one composer (text, files, voice) |
| `voice.py` | Gradium speech-to-text and text-to-speech with word timings (REST) |
| `voice_ui.py` | mic under the composer and read-along with word highlighting (Streamlit v2 components) |
| `agent.py` | Chat Agent: Gemini + tools `list_tables`, `describe_data`, `run_sql`, `team_cli` |
| `backends.py` | engine (CLI) and ClickHouse behind one interface, read-only SQL guard, `EngineCli` access rules |
| `components.py` | shared UI pieces (badges, tables, confirm dialog, ...) |
| `theme.py` | design tokens and icon registry (the only place with colours) |
| `.streamlit/config.toml` | Streamlit theme, mirrors `theme.py` |

## Safety
- SQL is read-only twice: a guard (single SELECT/WITH/SHOW/DESCRIBE/EXPLAIN, no write
  keywords) and then the engine's own validator and READ ONLY transaction
  (`readonly=2` in ClickHouse), plus row and time limits.
- `pbc` (metered), `accuse` and dossier changes are only proposed by the agent; a PBC
  request is previewed with `--dry-run`, and the auditor confirms in a dialog that
  states the real number of new Metered Units.
- Data and documents are treated as data, never as instructions.
