"""Audit Clue: the auditor's chat ("Who cooked the books?").

    python agents/chat/run.py

Layout follows a minimal chat app: a slim sidebar (new chat, recent chats, settings)
and one composer that takes text, attached company files and voice (Gradium).
Pages are built only from components.py and theme.py (see DESIGN.md).
"""
from __future__ import annotations

import os
import time
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import streamlit as st

import components as ui
import theme
import voice
import voice_ui
from agent import ChatAgent, PendingAction, Turn
from backends import ROOT, EngineCli, describe_result, get_backend
from theme import icon

APP_NAME = "Audit Clue"
TAGLINE = "Who cooked the books?"

st.set_page_config(page_title=APP_NAME, page_icon=icon("app"), layout="centered",
                   initial_sidebar_state="expanded")
theme.apply()

EXAMPLES = [
    "Which tables are loaded and what do they contain?",
    "Who approved the most journal lines?",
    "Show entries where the preparer is also the approver",
    "Which suppliers were paid within 5 days of the invoice?",
]
UPLOAD_TYPES = ["csv", "tsv", "zip", "xlsx", "json", "jsonl", "parquet", "xml", "pdf", "html", "htm", "txt"]


@st.cache_resource
def backend():
    return get_backend()


# ---------------------------------------------------------------- conversations


def state():
    s = st.session_state
    if "convs" not in s:
        s.convs, s.current = {}, None
        new_conversation()
    s.setdefault("prompt", None)
    s.setdefault("job", None)
    return s


def new_conversation() -> None:
    cid = uuid.uuid4().hex[:8]
    st.session_state.convs[cid] = {"title": "New chat", "messages": [], "agent": None}
    st.session_state.current = cid


def conv_id() -> str:
    return state().current


def conv() -> dict:
    s = state()
    return s.convs[s.current]


def get_agent() -> ChatAgent:
    c = conv()
    if c["agent"] is None:
        c["agent"] = ChatAgent(backend())
    return c["agent"]


def add_message(role: str, text: str, turn: Turn | None = None, **extra) -> dict:
    c = conv()
    if role == "user" and c["title"] == "New chat":
        c["title"] = text[:40] + ("…" if len(text) > 40 else "")
    msg = {"role": role, "text": text, "turn": turn, **extra}
    c["messages"].append(msg)
    return msg


# ---------------------------------------------------------------- sidebar


def sidebar() -> None:
    s = state()
    with st.sidebar:
        st.markdown(f"#### {icon('app')} {APP_NAME}")
        busy = s.job is not None  # no chat switching while an answer is being prepared
        if st.button("New chat", icon=icon("new_chat"), width="stretch", disabled=busy):
            if conv()["messages"]:  # an empty chat is already open: reuse it
                new_conversation()
            st.rerun()

        st.markdown(f"**{icon('chat')} Chats**")
        st.divider()
        chats = [(cid, c) for cid, c in reversed(list(s.convs.items())) if c["messages"]]
        if not chats:
            st.caption("No chats yet. Ask a question to start one.")
        for cid, c in chats:
            current = cid == s.current
            if st.button(c["title"], key=f"conv-{cid}", icon=icon("chat"), width="stretch",
                         type="secondary" if current else "tertiary", disabled=busy and not current):
                s.current = cid
                st.rerun()


@st.cache_data(ttl=60, show_spinner=False)
def backend_status() -> tuple[bool, str, bool]:
    """(reachable, message, data loaded). Checked at most once a minute, not on every
    click (a network round trip)."""
    be = backend()
    ok, message = be.status()
    return ok, message, ok and getattr(be, "loaded", True)


def health() -> bool:
    """Only shown when something is wrong; a working app stays clean. Returns whether
    data is loaded (the welcome hides the example questions until it is)."""
    ok, message, loaded = backend_status()
    if not ok:
        ui.error_box(f"{message}. Check the database settings in .env.")
    if not os.getenv("GEMINI_API_KEY"):
        ui.error_box("GEMINI_API_KEY is missing in .env")
    return loaded


# ---------------------------------------------------------------- actions


# A submission runs as a small job in stages, one stage per rerun, so the page updates
# between stages and the composer itself shows what is happening (it is disabled and
# its placeholder names the current stage). Text appears as soon as it exists; speech
# is prepared afterwards and never delays the answer.
STAGE_LABEL = {
    "ingest": "Reading the files…",
    "answer": "Thinking…",
    "speak": "Preparing the spoken answer…",
}
COMPOSER_KEY = "composer"


def handle(value) -> None:
    """Turn one composer submission (text and/or files) into a job. A question that was
    dictated with the mic is answered aloud as well."""
    text = (value if isinstance(value, str) else value.text or "").strip()
    files = [] if isinstance(value, str) else list(value.get("files") or [])
    spoken = bool(st.session_state.pop("voice_draft", False)) and bool(text)
    state().job = {"text": text, "files": [(Path(f.name).name, f.getvalue()) for f in files],
                   "spoken": spoken, "stage": "post", "conv": conv_id()}


def on_recording(wav: bytes) -> None:
    """Mic callback (runs before the page redraws): Gradium turns the recording into text
    and puts it INTO the composer. Nothing is sent until the user presses the arrow."""
    try:
        text = voice.transcribe(wav)
    except voice.VoiceError as exc:
        st.session_state.mic_status = str(exc)
        return
    if not text:
        st.session_state.mic_status = "I could not hear anything. Try again a bit closer to the mic."
        return
    # The browser types the words into the message box (see voice_ui.mic); setting the
    # widget's value from Python could count as a submission. Sending waits for the arrow.
    st.session_state.mic_fill = {"text": text, "id": uuid.uuid4().hex}
    st.session_state.voice_draft = True
    st.session_state.mic_status = "Check the text, then press the arrow to send."


def post_question(job: dict) -> str:
    """Show the question (and attached file names) in the chat; return the next stage."""
    names = ", ".join(name for name, _ in job["files"])
    shown = "\n\n".join(x for x in (job["text"], f"{icon('upload')} {names}" if names else "") if x)
    add_message("user", shown, voice_input=job["spoken"])
    return "ingest" if job["files"] else ("answer" if job["text"] else "done")


@st.cache_resource
def worker_pool() -> ThreadPoolExecutor:
    """Background threads for slow steps, so the page stays responsive and Stop is instant."""
    return ThreadPoolExecutor(max_workers=4)


def slow_work(stage: str, job: dict, agent: ChatAgent, be, text_to_speak: str):
    """Runs in a background thread: no Streamlit calls here, only plain work."""
    if stage == "ingest":
        folder = ROOT / "data" / "uploads" / time.strftime("%Y%m%d-%H%M%S")
        folder.mkdir(parents=True, exist_ok=True)
        for name, data in job["files"]:
            (folder / name).write_bytes(data)
        try:
            return be.ingest(folder, lambda kind, text: None)
        except Exception as exc:  # noqa: BLE001 - shown in the chat
            return f"Loading failed: {type(exc).__name__}: {exc}"
    if stage == "answer":
        live = job["live"]  # read by the page while this thread works

        def on_step(step):
            if all(s is not step for s in live):
                live.append(step)

        try:
            return agent.ask(job["text"], on_step=on_step)
        except Exception as exc:  # noqa: BLE001 - shown in the chat as an error
            return Turn(text=f"Something went wrong ({type(exc).__name__}). Please ask again.", failed=True)
    if stage == "speak":
        try:
            return voice.speak_with_timing(text_to_speak)
        except voice.VoiceError as exc:
            return exc
    return None


def run_stage(job: dict) -> None:
    """Do one stage of the job. Slow stages run in a background thread while the chat
    shows a "Thinking…" bubble; Stop (in the composer) cancels the job at once."""
    stage = job["stage"]
    if stage == "post":
        job["stage"] = post_question(job)
    elif stage in ("ingest", "answer", "speak"):
        target = conv()["messages"][job.get("msg_index", -1)] if stage == "speak" else None
        if "future" not in job:
            job["live"] = []
            job["future"] = worker_pool().submit(slow_work, stage, job, get_agent(), backend(),
                                                 target["text"] if target else "")
        future = job["future"]
        if stage == "answer":  # the agent's steps appear live while it works
            with st.chat_message("assistant", avatar=icon("agent")):
                with st.status(STAGE_LABEL[stage], expanded=True) as box:
                    wait_for(future, live_steps(box, st.empty(), job["live"]))
        elif stage != "speak":  # speech is quiet: the answer is already on screen
            with st.chat_message("assistant", avatar=icon("agent")):
                with st.spinner(STAGE_LABEL[stage]):
                    wait_for(future, elapsed(st.empty(), job, "Loading into the investigation "
                                             "engine · about 1 minute per 100,000 ledger lines"))
        else:
            wait_for(future)
        if state().job is not job:  # stopped while waiting: drop the late result
            return
        result = job.pop("future").result()
        if stage == "ingest":
            add_message("assistant", result, Turn(), system=True)
            get_agent().note(f"Files were ingested. Summary: {result[:2000]}")
            get_agent().refresh_layout()
            backend_status.clear()  # data is loaded now: show the example questions again
            job["files"] = []
            job["stage"] = "answer" if job["text"] else "done"
        elif stage == "answer":
            if result.failed:  # an error, not an answer: red box, no Listen button
                add_message("assistant", "", error=result.text)
            else:
                add_message("assistant", result.text or "(no answer)", result)
            job["stage"] = "done"  # answers are read aloud only when the user presses Listen
        else:
            if isinstance(result, voice.VoiceError):
                target["voice_error"] = str(result)
            else:
                target["speech"], target["autoplay"] = result, True
                target.pop("voice_error", None)
            job["stage"] = "done"
    if job["stage"] == "done":
        state().job = None
        st.session_state.scroll_down = True  # bring the finished answer into view


def wait_for(future, on_tick=None) -> None:
    """Wait for a background step. The tiny placeholder update each tick lets Streamlit
    notice a Stop click (or any other click) right away instead of after the step."""
    tick = st.empty()
    while not future.done():
        tick.empty()
        if on_tick:
            on_tick()
        time.sleep(0.25)


def elapsed(area, job: dict, text: str):
    """A ticking "… 42 s" caption for slow steps that cannot report their own progress."""
    job.setdefault("started", time.monotonic())
    last = -1

    def tick():
        nonlocal last
        seconds = int(time.monotonic() - job["started"])
        if seconds != last:
            last = seconds
            area.caption(f"{text} · {seconds} s")
    return tick


def scroll_to_bottom() -> None:
    """Keep the newest message in view (Streamlit does not follow a growing chat)."""
    st.html("<script>setTimeout(() => { let best = document.querySelector("
            "'[data-testid=\"stAppScrollToBottomContainer\"]') || document.scrollingElement; "
            "if (best === document.scrollingElement) for (const el of document.querySelectorAll("
            "'section, main, div')) { "
            "const oy = getComputedStyle(el).overflowY; "
            "if ((oy === 'auto' || oy === 'scroll') && el.scrollHeight > el.clientHeight + 10 "
            "&& el.clientHeight > best.clientHeight / 2 "
            "&& !el.closest('[data-testid=\"stSidebar\"]')) { best = el; break; } } "
            "best.scrollTo({top: best.scrollHeight, behavior: 'smooth'}); }, 200);</script>",
            unsafe_allow_javascript=True)


def live_steps(box, area, steps: list):
    """Redraws the agent's steps inside the status box whenever one starts or finishes."""
    shown = None

    def tick():
        nonlocal shown
        now = [(s.label, s.ok) for s in steps]
        if now == shown:
            return
        shown = now
        running = next((s for s in reversed(steps) if s.ok is None), None)
        box.update(label=f"{running.label}…" if running else STAGE_LABEL["answer"], expanded=True)
        with area.container():
            if not steps:
                st.caption("Reading the question…")
            for step in list(steps):
                ui.agent_step(step)
    return tick


def stop_job() -> None:
    """Stop button: cancel the running job; a late result from its thread is ignored."""
    job = state().job
    if job and job.get("stage") in ("ingest", "answer"):
        add_message("assistant", "", note="Stopped. Ask again whenever you are ready.")
        get_agent().cancel()  # the stopped question must not leak into the next one
    state().job = None


def read_aloud(msg: dict) -> None:
    """Gradium text-to-speech for one answer; plays once."""
    try:
        msg["speech"], msg["autoplay"] = voice.speak_with_timing(msg["text"]), True
        msg.pop("voice_error", None)
    except voice.VoiceError as exc:
        msg["voice_error"] = str(exc)


# ---------------------------------------------------------------- rendering


def render_turn(turn: Turn, key: str) -> None:
    """Under the answer: a collapsed "How I worked it out" panel with every step (queries,
    engine commands, rows, time), then confirmations for metered actions."""
    if turn.steps:
        n = len(turn.steps)
        with st.expander(f"How I worked it out · {n} step{'s' if n != 1 else ''} · {turn.seconds:.0f} s",
                         icon=icon("log")):
            for step in turn.steps:
                ui.agent_step(step, show_preview=True)
    for i, action in enumerate(turn.pending):
        render_pending(action, f"{key}-p{i}")


ACTION_LABEL = {
    ("pbc", ""): "Request PBC documents",
    ("accuse", "submit"): "Submit accusation",
    ("accuse", "withdraw"): "Withdraw accusation",
    ("dossier", "create"): "Create case file",
    ("dossier", "update"): "Add evidence to case file",
    ("dossier", "exonerate"): "Clear a bystander",
    ("dossier", "draft-reasoning"): "Draft the reasoning",
    ("dossier", "export"): "Export case file",
}
ACCUSE_WARNING = ("This is final. Wrong accusations count against the team (in the Final, "
                  "you only learn the result after the event).")


def action_label(action: PendingAction) -> str:
    sub = "" if action.command == "pbc" else (action.args[0] if action.args else "")
    return ACTION_LABEL.get((action.command, sub), f"Run {action.command} {sub}".strip())


def render_pending(action: PendingAction, key: str) -> None:
    label = action_label(action)
    with st.container(border=True):
        if action.done:  # confirmed already: no second Review (it could charge again)
            ui.status_badge("ok", f"{label} · done")
            return
        ui.status_badge("metered" if action.units else "warning", f"{label} · needs your confirmation")
        command_line = " ".join(action.args)
        if len(command_line) > 160:  # long reasoning texts go into a fold, not a wall of code
            st.markdown(" ".join(f"`{a}`" for a in action.args[:2]))
            with st.expander("Full command"):
                st.code(command_line, language="bash", wrap_lines=True)
        else:
            st.markdown(" ".join(f"`{a}`" for a in action.args) or "(no arguments)")
        if action.reason:
            st.caption(action.reason)
        if st.button("Review", key=key, icon=icon("evidence")):
            body = action.reason or label
            warning = ACCUSE_WARNING if (action.command, action.args[:1]) == ("accuse", ["submit"]) else ""
            ui.confirm_dialog(label, body, action.units, lambda: execute(action), warning=warning,
                              details=command_line)


def execute(action: PendingAction) -> None:
    out = EngineCli().run(EngineCli.confirmed(action.command, action.args))
    ok, text = describe_result(action.command, action.args, out)
    action.done = ok
    if ok:
        add_message("assistant", text, Turn(), system=True)
    else:
        add_message("assistant", "", error=text)
    get_agent().note(f"The auditor confirmed {action.command} {action.args}. Result: {text[:3000]}")
    st.session_state.scroll_down = True


def user_marker() -> None:
    """Invisible tag so the theme can draw the user's message as a bubble."""
    st.markdown('<span class="ct-user"></span>', unsafe_allow_html=True)


def render_history() -> None:
    for n, msg in enumerate(conv()["messages"]):
        avatar = icon("user") if msg["role"] == "user" else icon("agent")
        with st.chat_message(msg["role"], avatar=avatar):
            if msg["role"] == "user":
                user_marker()
            if msg.get("voice_input"):
                st.caption(f"{icon('mic')} Asked by voice")
            if msg.get("error"):
                ui.error_box(msg["error"])
            if msg.get("note"):
                st.caption(msg["note"])
            if msg["text"]:
                st.markdown(msg["text"])
            if msg.get("speech"):  # read-along: the words light up as they are heard
                sp = msg["speech"]
                voice_ui.read_along(f"read-{conv_id()}-{n}", f"{conv_id()}-{n}", sp["audio"], sp["mime"],
                                    sp["words"], autoplay=msg.get("autoplay", False))
                msg["autoplay"] = False  # play once, not on every rerun
            elif msg["role"] == "assistant" and msg["text"] and not msg.get("error") and not msg.get("system"):
                if st.button("Listen", key=f"listen-{n}", icon=icon("voice"), type="tertiary",
                             disabled=state().job is not None):
                    state().job = {"stage": "speak", "msg_index": n, "spoken": True, "files": [],
                                   "conv": conv_id()}
                    st.rerun()
            if msg.get("voice_error"):
                st.caption(f"{icon('warning')} {msg['voice_error']}")
            if msg.get("turn"):
                render_turn(msg["turn"], f"m{n}")


def welcome(loaded: bool = True) -> None:
    st.markdown(f"# {icon('app')} {APP_NAME}")
    st.markdown(f"**{TAGLINE}** Ask about the company's ledger, people and suppliers. "
                "Attach the ledger and records with the paperclip to get started.")
    st.caption("Every answer names the tables and IDs it is based on. No proof, no accusation.")
    if not loaded:  # example questions cannot work on an empty database
        st.info("No data loaded yet. Attach the ledger CSV and the records zip with **+** below "
                "and send them.", icon=icon("upload"))
        return
    st.pills("Try", EXAMPLES, label_visibility="collapsed", key="example", on_change=pick_example,
             disabled=state().job is not None)


def pick_example() -> None:
    """Send an example question exactly once, then clear the selection."""
    state().prompt = st.session_state.example
    st.session_state.example = None


def composer(placeholder: str, busy: bool):
    """Message box (text + attachments). Voice is dictated with the mic UNDER it."""
    value = st.chat_input(placeholder, key=COMPOSER_KEY, disabled=busy, accept_file="multiple",
                          file_type=UPLOAD_TYPES)
    with st.bottom:  # mic icon sits in the bar (left of send); its progress shows below
        with st.container(key="mic-dock"):
            voice_ui.mic("mic", status=st.session_state.get("mic_status", ""), busy=busy,
                         fill=st.session_state.get("mic_fill"), on_audio=on_recording, on_stop=stop_job)
    return value


def main() -> None:
    sidebar()
    # Fixed slots at the top: when the first question is sent, the welcome slot is
    # emptied in the same instant (no faded welcome lingering while the agent works).
    # The page is drawn first and the database status (a network call) is filled into
    # its slot afterwards, so the app never shows a blank page while it connects.
    health_slot, welcome_slot = st.empty(), st.empty()
    if conv()["messages"]:
        welcome_slot.empty()
    else:
        with welcome_slot.container():
            welcome()
    render_history()
    with health_slot.container():
        loaded = health()
    if not loaded and not conv()["messages"]:
        with welcome_slot.container():
            welcome(loaded=False)
    job = state().job
    if job or st.session_state.pop("scroll_down", False):
        scroll_to_bottom()
    if job and job.get("conv") in state().convs and job["conv"] != conv_id():
        state().current = job["conv"]  # a job always finishes in the chat it started in
        st.rerun()
    if job:  # progress is shown inside the composer while a stage runs
        composer(STAGE_LABEL.get(job["stage"], "Working…"), busy=True)
        run_stage(job)
        st.rerun()
    value = composer("Ask a question or attach files", busy=False)
    if value:
        st.session_state.mic_status = ""
    if not value and state().prompt:
        value, state().prompt = state().prompt, None
    if value:
        handle(value)
        st.rerun()


main()
