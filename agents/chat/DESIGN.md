# Audit Clue UI design system

The single source of truth for how the Audit Clue auditor app looks (named after the
hackathon track, "Audit Clue: Who cooked the books?"). Every screen
follows it; `tests/test_design.py` fails the build when code breaks the rules
that can be checked automatically.

Character: **a calm forensic workbench.** Paper-like surfaces, one ink-teal
accent, document typography. Evidence and numbers are the loudest things on
screen, never decoration. Rules adapted from ibelick/ui-skills `baseline-ui`
(MIT) and the dataviz skill.

## 1. Colour tokens

Tokens live in `agents/chat/theme.py` (`LIGHT`, `DARK`) and are mirrored in
`agents/chat/.streamlit/config.toml`. **No other file may contain a hex colour.**

| Token | Role | Light | Dark |
|---|---|---|---|
| `canvas` | page background | `#F6F5F1` | `#121413` |
| `surface` | cards, chat bubbles, sidebar | `#FFFFFF` | `#1B1E1C` |
| `sunken` | code, inputs, table headers | `#EEEDE7` | `#242826` |
| `border` | hairlines | `#DEDCD3` | `#2F3431` |
| `text` | primary ink | `#1B1C1A` | `#ECEBE6` |
| `muted` | secondary ink, captions | `#5E5D57` | `#A6A59E` |
| `accent` | the ONE accent: primary buttons, links, focus | `#0B6B63` | `#4DBDB1` |
| `accent_soft` | accent background (selected, info) | `#E2F0EE` | `#173330` |

### Status colours (reserved meanings, never decoration)
| Token | Meaning | Light | Dark | Icon |
|---|---|---|---|---|
| `proven` | fraud proven by a document; errors | `#B3261E` | `#F2837A` | `gavel` / `error` |
| `suspected` | suspected, not proven; **costs metered units**; warnings | `#A14A06` | `#F2A65A` | `help` / `toll` |
| `clean` | cleared / explained; success | `#17703B` | `#5CC98A` | `verified` / `check_circle` |

Each has a `*_soft` background (light `#FBEAE8` `#FCEFDF` `#E6F3EA`, dark
`#3A1F1D` `#3A2A18` `#1B3124`). All text tokens pass WCAG AA (>= 4.5:1) on
`canvas`, `surface` and their soft background, in both modes.

Rules
- One accent per view. Status colours only for status, always with icon + label.
- No gradients, no glows, no purple (Streamlit's violet is mapped to the accent).
- Streamlit's named colours are remapped: `blue`/`violet` -> accent, `red` -> proven,
  `orange`/`yellow` -> suspected, `green` -> clean, `gray` -> muted. So `st.badge`
  and `:red[...]` stay inside the palette.

### Charts (validated with the dataviz skill's validator)
Categorical order (fixed, never cycled), light / dark:
`#2a78d6 #eb6834 #1baf7a #eda100 #e87ba4 #008300 #6250d6 #e34948` /
`#3987e5 #d95926 #199e70 #c98500 #d55181 #0ca30c #9085e9 #e66767`.
Passes all checks on our surfaces; three light slots are below 3:1, so every
chart ships with direct labels or a table view. Max 3 series for scatter-like
charts. Sequential: one hue (blue ramp), diverging: blue <-> red with gray middle.

## 2. Typography

| Role | Font | Weight | Use |
|---|---|---|---|
| UI + headings | **IBM Plex Sans** | 400 body, 600 headings | everything |
| Data | **IBM Plex Mono** | 400 / 500 | IDs (`GJ-2025-…`, `p-00197`), amounts, SQL, file paths |

- Loaded from Google Fonts by Streamlit's theme (`config.toml`).
- Numbers in tables and metrics use `tabular-nums`. IDs and amounts always mono.
- Sizes: page title 1.5rem, section 1.125rem, body 0.9375rem, caption 0.8125rem.
- Never change letter-spacing. Sentence case for every label and button.

## 3. Icons

**Material Symbols Rounded only**, via Streamlit's `:material/<name>:`. No emoji,
no other icon sets. Every icon comes from `ICONS` in `theme.py`; a new icon is
added there first, with its meaning. Icons always sit next to a text label
(icon-only buttons need a `help=` tooltip).

| Key | Symbol | Meaning |
|---|---|---|
| `app` | `manage_search` | the product |
| `agent` | `smart_toy` | the assistant (chat avatar) |
| `user` | `person` | the auditor (chat avatar) |
| `upload` | `upload_file` | add files |
| `table` | `table_chart` | a database table |
| `document` | `description` | a stored document |
| `database` | `database` | backend / connection |
| `sql` | `code` | a query that was run |
| `step` | `arrow_right` | an agent step |
| `ok` | `check_circle` | success |
| `warning` | `warning` | warning |
| `error` | `error` | failure |
| `metered` | `toll` | action that costs metered units |
| `proven` | `gavel` | proven |
| `suspected` | `help` | suspected |
| `clean` | `verified` | clean |
| `evidence` | `receipt_long` | evidence / PBC document |
| `log` | `history` | activity log |
| `settings` | `tune` | settings |
| `new_chat` | `add_comment` | start a new chat |
| `chat` | `chat_bubble` | a past conversation |
| `voice` | `volume_up` | spoken answers |
| `mic` | `mic` | question asked by voice |

## 4. Shape and spacing
- Radius 6px everywhere (`baseRadius`), buttons too. Hairline 1px borders, no shadows.
- Spacing steps 4 / 8 / 12 / 16 / 24 / 32 px.
- No animation except Streamlit's own spinners.

## 5. Layout (minimal chat)
- Chat column up to 1080px wide, 24px side padding, 32px top padding: little empty space.
- Sidebar holds only: the product name at the very top (same row as the collapse
  arrow), New chat, a "Chats" heading with a divider under it, then the chats
  (those with at least one message, newest first, current one highlighted) or the
  placeholder "No chats yet" when there are none. No settings panel: problems (database, API key) appear as an error
  in the chat area only when something is wrong.
- Messages line up with the composer: no avatars, no side padding. The user's own
  message is a soft bubble tinted from the text colour; answers are plain text.
- One composer at the bottom, always one row: + | text | mic | send. Long text wraps
  beside the + (it never pushes + and send to a second row), grows to about 5 lines,
  then scrolls inside.
- Empty chat: product name, one line of purpose, example questions as pills.

## 6. Voice (Gradium)
- Dictation: a mic icon (icon only) is a real item of the composer row, just left of
  send, centred with + and send at any screen size. Its
  progress shows UNDER the composer: red mic, "Listening… 0:05", level meter, Done,
  Cancel, then "Transcribing your question…"; Gradium's words then appear IN the composer.
  Nothing is sent until the user presses the arrow.
- A dictated question is answered aloud automatically; every answer also has Listen.
- Read-along instead of an audio player: the word being heard is highlighted IN the answer
  text itself (CSS Custom Highlight API, accent tint); heard words turn muted; no second
  copy of the text. One Listen / Pause / Resume button. Highlights clear when it ends.
  Timings come from Gradium (per phrase, shared over its words).
- Spoken text is plain sentences only (no tables or code), table names read as words,
  capped at ~700 characters with "the full details are on screen".
- While an answer is prepared: a "Thinking…" (or "Reading the files…") spinner shows IN
  the chat under the question, the composer is disabled with the stage as placeholder,
  and the mic becomes a Stop button. Stop cancels at once (slow work runs in a background
  thread; a late result is discarded) and leaves a muted "Stopped." note.
- The answer text appears first, speech follows. Spoken answers are cached.
- Without GRADIUM_API_KEY the controls stay visible and explain what is missing.

## 7. Behaviour
- **Irreversible or metered actions** (PBC requests, accusations) open a confirm
  dialog that states the cost. The assistant can never run them alone.
- The answer text comes first (with a small table when useful). While the agent works,
  a status box lists its steps live (plain-English label, exact SQL or engine command,
  rows, seconds). Under each answer the same steps stay in a collapsed
  "How I worked it out" panel with result previews, so the auditor can check the work.
  Answers still name their sources in words (tables, entry IDs, document paths).
- Errors appear next to the action that caused them, in `proven` colour with `error` icon.
- Empty states give one clear next action.
