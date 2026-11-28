"""Voice controls built as Streamlit v2 components (they run in the page, not an iframe).

- mic():        a mic button UNDER the composer. Records in the browser, converts to a
                16 kHz WAV and sends it to Python. Python transcribes it with Gradium and
                puts the words INTO the composer; nothing is sent until the user presses
                the arrow.
- read_along(): plays a spoken answer and highlights each word as it is heard (no audio
                player bar).

Colours come from Streamlit's theme variables (--st-*), icons from theme.ICONS, so the
design system stays intact. Only trusted, app-made data is passed to these components.
"""
from __future__ import annotations

import base64

import streamlit as st

from theme import ICONS

_CSS = """
:host { display: block; font-family: inherit; }
.row { display: flex; align-items: center; gap: 10px; min-height: 30px;
       color: var(--st-text-color); font-size: 0.875rem; }
.btn { display: inline-flex; align-items: center; gap: 6px; border: 1px solid var(--st-border-color);
       background: transparent; color: var(--st-text-color); border-radius: 6px;
       padding: 4px 10px; font: inherit; cursor: pointer; }
.btn:hover { border-color: var(--st-primary-color); color: var(--st-primary-color); }
.btn:disabled { opacity: 0.5; cursor: default; }
.icon { font-family: "Material Symbols Rounded"; font-size: 18px; line-height: 1;
        font-variation-settings: "FILL" 0, "wght" 400; }
.live { color: var(--st-red-color); }
.muted { color: var(--st-gray-color); }
.meter { flex: 0 0 120px; height: 4px; border-radius: 2px;
         background: color-mix(in srgb, var(--st-text-color) 12%, transparent); overflow: hidden; }
.meter > div { height: 100%; width: 0%; background: var(--st-primary-color); }
.words { line-height: 1.7; }
.word { border-radius: 4px; padding: 0 1px; }
.word.done { color: var(--st-gray-color); }
.word.now { background: color-mix(in srgb, var(--st-primary-color) 22%, transparent);
            color: var(--st-text-color); }
"""

_MIC_JS = r"""
const recs = new WeakMap();  // per mounted element: recorder state survives re-renders

function wavFromBuffer(buf) {
  const rate = buf.sampleRate, n = buf.length, mono = new Float32Array(n);
  for (let c = 0; c < buf.numberOfChannels; c++) {
    const d = buf.getChannelData(c);
    for (let i = 0; i < n; i++) mono[i] += d[i] / buf.numberOfChannels;
  }
  const bytes = new ArrayBuffer(44 + n * 2), v = new DataView(bytes);
  const s = (o, t) => { for (let i = 0; i < t.length; i++) v.setUint8(o + i, t.charCodeAt(i)); };
  s(0, "RIFF"); v.setUint32(4, 36 + n * 2, true); s(8, "WAVE"); s(12, "fmt ");
  v.setUint32(16, 16, true); v.setUint16(20, 1, true); v.setUint16(22, 1, true);
  v.setUint32(24, rate, true); v.setUint32(28, rate * 2, true); v.setUint16(32, 2, true);
  v.setUint16(34, 16, true); s(36, "data"); v.setUint32(40, n * 2, true);
  for (let i = 0; i < n; i++) {
    const x = Math.max(-1, Math.min(1, mono[i]));
    v.setInt16(44 + i * 2, x < 0 ? x * 0x8000 : x * 0x7fff, true);
  }
  return bytes;
}

async function toWav16k(blob) {
  const raw = await blob.arrayBuffer();
  const ctx = new AudioContext();
  const decoded = await ctx.decodeAudioData(raw);
  ctx.close();
  const target = 16000, frames = Math.ceil(decoded.duration * target);
  const off = new OfflineAudioContext(1, frames, target);
  const src = off.createBufferSource(); src.buffer = decoded; src.connect(off.destination); src.start();
  return wavFromBuffer(await off.startRendering());
}

function b64(bytes) {
  let bin = ""; const u = new Uint8Array(bytes);
  for (let i = 0; i < u.length; i += 0x8000) bin += String.fromCharCode.apply(null, u.subarray(i, i + 0x8000));
  return btoa(bin);
}

// The mic button is a real element INSIDE the message box row (just before the send
// arrow), so it lines up exactly at any screen size; a MutationObserver puts it back if
// Streamlit redraws the box. Progress and hints are drawn BELOW the box.
const G = (window.__ctMic = window.__ctMic || { state: "idle", note: "" });

function ensureButton() {
  const sub = document.querySelector('[data-testid="stChatInputSubmitButton"]');
  if (!sub) return null;
  const wrap = sub.parentElement;
  let b = document.getElementById("ct-mic");
  if (!b) {
    b = document.createElement("button");
    b.id = "ct-mic"; b.type = "button"; b.className = "ct-mic";
    b.onclick = () => G.click && G.click();
  }
  if (b.nextElementSibling !== wrap) wrap.parentElement.insertBefore(b, wrap);
  return b;
}

function paint() {
  const b = ensureButton();
  if (!b || !G.data) return;
  const icons = G.data.icons, busy = G.data.busy;
  let icon = icons.mic, label = "Speak", cls = "", disabled = false;
  if (busy) { icon = icons.stop; label = "Stop"; cls = "stop"; }
  else if (G.state === "recording") { label = "Stop and transcribe"; cls = "live"; }
  else if (G.state === "working") { label = "Transcribing"; disabled = true; }
  b.className = "ct-mic " + cls; b.disabled = disabled;
  b.title = label; b.setAttribute("aria-label", label);
  b.innerHTML = `<span class="ct-mic-icon">${icon}</span>`;
  G.click = busy ? () => G.setTrigger("stop", Date.now())
                 : G.state === "recording" ? () => G.finish(true) : G.start;
}

if (!G.observer) {
  G.observer = new MutationObserver(() => {
    const b = document.getElementById("ct-mic");
    const sub = document.querySelector('[data-testid="stChatInputSubmitButton"]');
    if (sub && (!b || b.nextElementSibling !== sub.parentElement)) paint();
  });
  G.observer.observe(document.body, { childList: true, subtree: true });
}

export default function (component) {
  const { parentElement, data, setTriggerValue } = component;
  const icons = data.icons;
  G.data = data; G.setTrigger = setTriggerValue;
  if (data.status) { G.state = "idle"; G.note = ""; }  // Python finished the last recording

  const root = parentElement.querySelector(".root") || parentElement.appendChild(document.createElement("div"));
  root.className = "root";
  const css = getComputedStyle(root);  // theme colours for the in-box button (page CSS)
  for (const [k, v] of [["accent", "--st-primary-color"], ["muted", "--st-gray-color"],
                        ["red", "--st-red-color"], ["text", "--st-text-color"]]) {
    document.documentElement.style.setProperty(`--ct-${k}`, css.getPropertyValue(v));
  }
  const icon = (k) => `<span class="icon">${icons[k]}</span>`;

  function render() {
    let below = "";
    if (G.state === "recording") {
      below = `<div class="row"><span class="live">${icon("mic")}</span>
        <span>Listening… <span class="t">0:00</span></span><div class="meter"><div></div></div>
        <button class="btn stop">${icon("stop")} Done</button>
        <button class="btn cancel">${icon("cancel")} Cancel</button></div>`;
    } else if (G.state === "working") {
      below = `<div class="row muted">Transcribing your question…</div>`;
    } else if (!data.busy && (G.note || data.status)) {
      below = `<div class="row muted">${G.note || data.status}</div>`;
    }
    root.innerHTML = below;
    if (G.state === "recording") {
      root.querySelector(".stop").onclick = () => G.finish(true);
      root.querySelector(".cancel").onclick = () => G.finish(false);
    }
    paint();
  }

  G.start = async () => {
    try {
      G.stream = await navigator.mediaDevices.getUserMedia({ audio: true });
    } catch (e) {
      G.note = "Microphone blocked. Allow it in the browser and try again.";
      render();
      return;
    }
    G.note = ""; G.chunks = []; G.state = "recording"; G.t0 = Date.now();
    G.rec = new MediaRecorder(G.stream);
    G.rec.ondataavailable = (e) => e.data.size && G.chunks.push(e.data);
    G.rec.start(250);
    const ac = new AudioContext(), an = ac.createAnalyser();
    ac.createMediaStreamSource(G.stream).connect(an); an.fftSize = 512;
    const buf = new Uint8Array(an.fftSize); G.ac = ac;
    render();
    const tick = () => {
      if (G.state !== "recording") return;
      an.getByteTimeDomainData(buf);
      let peak = 0; for (const x of buf) peak = Math.max(peak, Math.abs(x - 128));
      const bar = root.querySelector(".meter > div"); if (bar) bar.style.width = Math.min(100, peak * 1.6) + "%";
      const s = Math.floor((Date.now() - G.t0) / 1000), tt = root.querySelector(".t");
      if (tt) tt.textContent = `${Math.floor(s / 60)}:${String(s % 60).padStart(2, "0")}`;
      requestAnimationFrame(tick);
    };
    tick();
  };

  G.finish = (keep) => {
    const rec = G.rec;
    rec.onstop = async () => {
      G.stream.getTracks().forEach((tr) => tr.stop()); G.ac && G.ac.close();
      if (!keep || !G.chunks.length) { G.state = "idle"; render(); return; }
      G.state = "working"; render();
      try {
        const wav = await toWav16k(new Blob(G.chunks, { type: rec.mimeType }));
        G.setTrigger("audio", b64(wav));
      } catch (e) {
        G.state = "idle"; G.note = "Could not read the recording. Please try again.";
        render();
      }
    };
    rec.stop();
  };

  render();

  // Put dictated words INTO the message box as if typed (once per transcription). This
  // never submits: the user checks the text and presses the arrow to send.
  if (data.fill && data.fill.id !== G.lastFill) {
    G.lastFill = data.fill.id;
    const put = () => {
      const ta = document.querySelector('[data-testid="stChatInputTextArea"]');
      if (!ta) return setTimeout(put, 100);
      const setter = Object.getOwnPropertyDescriptor(HTMLTextAreaElement.prototype, "value").set;
      setter.call(ta, data.fill.text);
      ta.dispatchEvent(new Event("input", { bubbles: true }));
      ta.focus();
    };
    put();
  }
}
"""

_READ_JS = r"""
// Read-along: plays the spoken answer and highlights, IN THE ANSWER TEXT ABOVE, the word
// being heard (CSS Custom Highlight API: the page text itself is never modified).
const players = new WeakMap();
const all = new Set();
const CHUNK = /[\p{L}\p{N}]+/gu;

function answerElement(parentElement) {
  const node = parentElement.host || parentElement.getRootNode().host || parentElement;
  const msg = node.closest ? node.closest('[data-testid="stChatMessage"]') : null;
  if (!msg) return null;
  const blocks = [...msg.querySelectorAll('[data-testid="stMarkdownContainer"]')]
    .filter((el) => !el.closest('[data-testid="stCaptionContainer"]'));
  return blocks.sort((a, b) => b.innerText.length - a.innerText.length)[0] || null;
}

function domChunks(root) {
  const out = [], walker = document.createTreeWalker(root, NodeFilter.SHOW_TEXT, {
    acceptNode: (n) => (n.parentElement && n.parentElement.closest("table, pre")) ? NodeFilter.FILTER_REJECT
                                                                                 : NodeFilter.FILTER_ACCEPT,
  });
  for (let n = walker.nextNode(); n; n = walker.nextNode()) {
    for (const m of n.data.matchAll(CHUNK)) out.push({ t: m[0].toLowerCase(), node: n, s: m.index, e: m.index + m[0].length });
  }
  return out;
}

function buildRanges(root, words) {
  const dom = domChunks(root), ranges = new Array(words.length).fill(null);
  let ptr = 0;
  words.forEach((w, wi) => {
    const hits = [];
    for (const m of w.w.matchAll(CHUNK)) {
      const t = m[0].toLowerCase();
      for (let j = ptr; j < Math.min(dom.length, ptr + 30); j++) {
        if (dom[j].t === t) { hits.push(dom[j]); ptr = j + 1; break; }
      }
    }
    if (hits.length) {
      const r = new Range();
      r.setStart(hits[0].node, hits[0].s); r.setEnd(hits[hits.length - 1].node, hits[hits.length - 1].e);
      ranges[wi] = r;
    }
  });
  return ranges;
}

export default function (component) {
  const { parentElement, data } = component;
  const icons = data.icons;
  const root = parentElement.querySelector(".root") || parentElement.appendChild(document.createElement("div"));
  root.className = "root";
  let p = players.get(parentElement);
  if (p && p.id === data.id) return;  // same answer already mounted: keep playing
  if (p) { p.audio.pause(); all.delete(p); }

  // Theme colours for the page-level ::highlight rules.
  const css = getComputedStyle(root);  // parentElement can be a ShadowRoot, not an Element
  document.documentElement.style.setProperty("--ct-accent", css.getPropertyValue("--st-primary-color"));
  document.documentElement.style.setProperty("--ct-muted", css.getPropertyValue("--st-gray-color"));

  const audio = new Audio(`data:${data.mime};base64,${data.audio}`);
  const words = data.words;
  p = { id: data.id, audio, ranges: null }; players.set(parentElement, p); all.add(p);
  root.innerHTML = `<div class="row"><button class="btn toggle"><span class="icon"></span><span class="lbl"></span></button></div>`;
  const btn = root.querySelector(".toggle");
  const canHighlight = typeof Highlight !== "undefined" && CSS.highlights;

  const clear = () => { if (canHighlight) { CSS.highlights.delete("ct-read-now"); CSS.highlights.delete("ct-read-done"); } };
  const setBtn = () => {
    btn.querySelector(".icon").textContent = audio.paused ? icons.play : icons.pause;
    btn.querySelector(".lbl").textContent = audio.paused ? (audio.currentTime ? "Resume" : "Listen") : "Pause";
  };
  const ranges = () => {
    const ok = p.ranges && p.ranges.every((r) => !r || r.startContainer.isConnected);
    if (!ok) { const el = answerElement(parentElement); p.ranges = el ? buildRanges(el, words) : []; }
    return p.ranges;
  };
  const tick = () => {
    if (audio.ended || (audio.paused && audio.currentTime === 0)) { clear(); return; }  // finished
    if (canHighlight) {
      const t = audio.currentTime, rs = ranges(), done = [];
      let now = null;
      words.forEach((w, i) => {
        if (!rs[i]) return;
        if (t >= w.s && t < w.e) now = rs[i]; else if (t >= w.e) done.push(rs[i]);
      });
      CSS.highlights.set("ct-read-done", new Highlight(...done));
      if (now) CSS.highlights.set("ct-read-now", new Highlight(now)); else CSS.highlights.delete("ct-read-now");
    }
    if (!audio.paused) requestAnimationFrame(tick);
  };
  btn.onclick = () => {
    if (audio.paused) { all.forEach((o) => o !== p && o.audio.pause()); audio.play(); } else audio.pause();
  };
  audio.onplay = () => { setBtn(); requestAnimationFrame(tick); };
  audio.onpause = setBtn;
  audio.onended = () => { clear(); audio.currentTime = 0; setBtn(); };
  setBtn();
  if (data.autoplay) { all.forEach((o) => o !== p && o.audio.pause()); audio.play().catch(setBtn); }
  return () => { audio.pause(); clear(); all.delete(p); };
}
"""

_mic = st.components.v2.component("audit_clue_mic", css=_CSS, js=_MIC_JS)
_reader = st.components.v2.component("audit_clue_read_along", css=_CSS, js=_READ_JS)

_ICONS = {k: ICONS[k] for k in ("mic", "stop", "cancel", "play", "pause")}


def mic(key: str, status: str = "", busy: bool = False, fill: dict | None = None,
        on_audio=None, on_stop=None):
    """Mic in the message box. While busy it turns into a Stop button.
    on_audio(wav_bytes) and on_stop() run before the next script run."""

    def _audio():
        value = st.session_state[key]
        b64 = getattr(value, "audio", None) if value is not None else None
        if b64 and on_audio:
            on_audio(base64.b64decode(b64))

    def _stop():
        if on_stop:
            on_stop()

    return _mic(key=key, data={"icons": _ICONS, "status": status, "busy": busy, "fill": fill},
                on_audio_change=_audio, on_stop_change=_stop)


def read_along(key: str, answer_id: str, audio: bytes, mime: str, words: list[dict], autoplay: bool):
    """Plays the answer and highlights each word while it is heard."""
    # Words are only matched against the page text, never inserted as HTML.
    safe = [{"w": str(w["w"]), "s": float(w["s"]), "e": float(w["e"])} for w in words]
    _reader(key=key, data={"icons": _ICONS, "id": answer_id, "audio": base64.b64encode(audio).decode(),
                           "mime": mime, "words": safe, "autoplay": autoplay})

