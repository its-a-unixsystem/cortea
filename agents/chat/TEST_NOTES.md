# Chat app test notes (design and frontend bugs)

Fresh end-to-end test on 2026-11-29: own ClickHouse Cloud PostgreSQL service, practice data
uploaded through the chat, investigation done in the chat (PBC requests, case files,
bystander clearing, accusations). Status: **fixed** = changed and checked in the browser;
**fixed (tests)** = changed and covered by unit tests, not yet seen live; **open** = not fixed.

| # | Where | What happened | Status |
|---|---|---|---|
| 1 | Page load | Blank page for ~8 s (database status checked before drawing). Now drawn first, status filled in after: welcome visible in 1.5 s. The very first load after a server start still waits for Python imports. | fixed |
| 2 | Welcome | Empty database showed example questions that cannot work. Now an info box says to attach the ledger and records; examples hidden until data is loaded. | fixed (tests) |
| 3 | Upload | "Reading the files…" showed no progress. Now a ticking timer with the expected duration. | fixed (tests) |
| 4 | Upload result | Raw JSON dump. Now a short summary: entries, lines, records, documents, sanity result. | fixed (tests) |
| 5 | Upload result | "Listen" offered on system messages. Load and action results no longer get Listen. | fixed |
| 6 | Chat scroll | Page stayed at old messages. Now scrolls to the newest message while working and when done. | fixed |
| 7 | Agent steps | Failed engine commands showed a green tick. Now `ok: false` is an error step and the model sees the reason. | fixed (tests) |
| 8 | Agent behaviour | Repeated queries, guessed CLI options. Tool description now lists the exact usage of every command; prompt says not to repeat queries. | fixed |
| 9 | PBC wording | "I have submitted a request" for a pending action. Prompt now requires "proposed, waiting for your confirmation"; seen live. | fixed |
| 10 | Layout | Horizontal scrollbar. Long code lines wrap; column clips sideways overflow. | fixed |
| 11 | Confirm dialog | No feedback while working (user clicked 5 times). Now "Working… this can take a few seconds" spinner. | fixed |
| 12 | PBC result | Raw dict with local paths. Now "Received 7 documents … · N new metered units" and a list of file names and IDs. | fixed |
| 13 | Pending card | Card still offered Review after confirming. Now shows "· done" without a button. | fixed |
| 14 | Agent + CLI | `--help` refused, dossier syntax unknown. `--help` is now read-only and allowed; usage in the tool description. | fixed (tests) |
| 15 | Pending cards | Invalid commands could be proposed; long args were a wall of code. Long commands now fold into "Full command"; the exact usage makes invalid proposals rarer. The engine still rejects bad syntax only after Confirm. | partly fixed |
| 16 | Accuse dialog | No warning, generic title. Now "Submit accusation" with a warning that it is final and wrong ones count; readable correct/not correct result. | fixed (tests) |
| 17 | Speed | Broad questions take 1–3 minutes. Each engine call is ~2.3 s (database connection, not `uv`); fewer steps via exact usage and `docs search`. | partly fixed |
| 18 | Action result | Failed confirmed commands said "Confirmed". Now shown as a red error with the engine's reason. | fixed (tests) |

| 19 | PBC download | An 8-entry request was granted and charged (8 units), but only 2 entries finished downloading (server timeouts); the chat said nothing. Re-running `pbc` resumed for free (0 units), it needed 2 tries. The chat should warn and offer "resume download". | open |

## Investigation findings (practice, for the team)
- Tier 2 and even Tier 1 dossiers were wrong (Kofi D. Mercombe, Mei P. Hartson): breaking a
  control is not proof. Kofi's wires were covered by written delegations; Mei's duplicates were
  paid to the supplier's real account. Accuse only when documents link the person to the benefit.
- "Rapid payment" groups ignore real payment terms (Belley Seals: PO terms 5 days, so clean).
- Memo "Void duplicate entry" rows are caught-and-reversed mistakes, not fraud.
