/* HTTP/3 trailer + Content-Digest drill page — vanilla JS, no build step.
 * Drives the /api/tail/* session API and renders two-section stream snapshots.
 */
"use strict";

const $ = (sel) => document.querySelector(sel);
const $$ = (sel) => Array.from(document.querySelectorAll(sel));

let state = null;
let samples = null;
let busy = false;
let guidedStop = false;
let selectedCap = 2;
let selectedTamper = "";
let logClearedAfter = 0;

const PHASE_TEXT = {
  pending: "待发送",
  wait_cap: "等名额",
  blocked: "接收端阻塞",
  decoded: "已解码",
  verified: "已解码 ✓",
  failed: "失败/缺失",
};
const LEVEL_TEXT = {
  info: "连接", enc: "编码流", decoder: "接收端", stream: "响应流",
  gate: "闸门", cap: "流控", feedback: "反馈", ack: "确认", block: "阻塞",
  ok: "完成", error: "错误", verify: "校验", body: "正文", warn: "注意",
};
const DIGEST_TEXT = {
  ok: "✅ 校验通过",
  pending: "⏳ 待校验",
  mismatch: "❌ 摘要不符",
  missing_trailer: "⚠ 缺尾字段",
  bad_trailer: "❌ 尾字段异常",
};

function esc(s) {
  return String(s ?? "").replace(/[&<>"']/g, (c) => ({
    "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;",
  }[c]));
}

async function api(path, options = {}) {
  const resp = await fetch(path, {
    headers: { "Content-Type": "application/json" },
    ...options,
  });
  if (!resp.ok) {
    let detail = resp.statusText;
    try { const body = await resp.json(); detail = body.detail || detail; } catch (_) {}
    throw new Error(detail);
  }
  return resp.json();
}

const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

/* ------------------------------------------------------------------ samples */
async function loadSamples() {
  try {
    const data = await api("/api/tail/samples");
    samples = data;
    $("#batchTotals").innerHTML =
      `正文 <b>${data.body.size}B</b>（${data.body.chunk_count} 块 × ${data.body.chunk_size}B）· ` +
      `SHA-256 <code>${data.body.sha256_hex.slice(0, 24)}…</code>`;
    $("#sampleStrip").innerHTML = data.samples.map((s) => `
      <div class="sample-chip ${s.kind}">
        <div class="sc-top">
          <span class="sc-id">${esc(s.id)}</span>
          <span class="sc-sid">stream ${s.stream_id}</span>
        </div>
        <div class="sc-title">${esc(s.title)}</div>
        <div class="sc-meta">首部 ${s.header_fields.length} 字段${s.trailer_fields.length ? ` · 尾字段 ${s.trailer_fields.length} 字段` : ""}${s.has_body ? ` · 正文 ${s.body_size}B / ${s.body_chunks} 块` : ""}</div>
        <div class="sc-blurb">${esc(s.blurb)}</div>
      </div>`).join("");
    $("#digestHint").innerHTML =
      `尾字段携带 <code>Content-Digest</code>（RFC 9530）：<code>${esc(data.body.content_digest)}</code><br>` +
      `即正文 ${data.body.size}B 的 SHA-256 经 base64url（无填充）编码；只有「正文收齐」且「与解出的摘要一致」才判通过，缺尾字段显示待校验，摘要不符报错。`;
  } catch (e) {
    $("#batchTotals").textContent = "样例加载失败：" + e.message;
  }
}

/* ----------------------------------------------------------------- session */
async function createSession(cap, holdEnc, holdFb, tamper) {
  state = await api("/api/tail/sessions", {
    method: "POST",
    body: JSON.stringify({
      cap,
      hold_encoder: holdEnc,
      hold_feedback: holdFb,
      tamper: tamper || null,
    }),
  });
  logClearedAfter = 0;
  render();
  return state;
}

async function doStep() {
  if (busy || !state) return;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/tail/sessions/${state.id}/step`, { method: "POST" });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function doRun() {
  if (busy || !state) return;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/tail/sessions/${state.id}/run`, { method: "POST" });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function toggleGate(channel) {
  if (busy || !state) return;
  const current = channel === "encoder" ? state.gates.encoder.held : state.gates.feedback.held;
  busy = true; setButtonsBusy(true);
  try {
    state = await api(`/api/tail/sessions/${state.id}/gate`, {
      method: "POST",
      body: JSON.stringify({ channel, held: !current }),
    });
    render();
  } catch (e) { showError(e); }
  finally { busy = false; setButtonsBusy(false); }
}

async function guidedDemo() {
  if (busy) return;
  busy = true; guidedStop = false; setButtonsBusy(true);
  try {
    await createSession(selectedCap, $("#initHoldEnc").checked, $("#initHoldFb").checked, selectedTamper);
    setNarration("🎬 连接建立：编码流被扣住，表更新排队。注意 T1 是自包含字面量块，无需动态表即可解。");
    await sleep(900);

    for (let i = 0; i < 48 && !guidedStop; i++) {
      state = await api(`/api/tail/sessions/${state.id}/step`, { method: "POST" });
      render();
      await sleep(480);
      if (state.status === "settled" || state.status === "done") break;
    }

    if (!guidedStop && state.status !== "done") {
      if (state.gates.encoder.held) {
        setNarration("🔓 放行<b>编码流</b>：首部段先续解，尾字段块随后才能交给 pylsqpack；两段的 Section Ack 逐段回到编码端。");
        await sleep(1100);
        state = await api(`/api/tail/sessions/${state.id}/gate`, {
          method: "POST", body: JSON.stringify({ channel: "encoder", held: false }),
        });
        render();
        await sleep(800);
      }
      if (state.gates.feedback.held) {
        setNarration("🔓 放行<b>解码反馈</b>：注意尾字段解码不依赖反馈闸门；被扣的只是逐段 Ack 的回送与名额释放。");
        await sleep(1100);
        state = await api(`/api/tail/sessions/${state.id}/gate`, {
          method: "POST", body: JSON.stringify({ channel: "feedback", held: false }),
        });
        render();
        await sleep(700);
      }
    }

    for (let i = 0; i < 48 && !guidedStop; i++) {
      state = await api(`/api/tail/sessions/${state.id}/step`, { method: "POST" });
      render();
      await sleep(420);
      if (state.status === "done" || state.status === "settled") break;
    }
    if (state && state.status === "done") {
      const ok = state.all_digest_ok;
      setNarration(ok
        ? "✅ 本轮完成：三条下载流的正文 SHA-256 均与尾字段解出的 Content-Digest 一致，清单 M2 全程照常解码。"
        : "⚠ 本轮完成但存在未通过校验的下载流（故障注入生效）：查看右侧核对结论与时间线。");
    }
  } catch (e) {
    showError(e);
  } finally {
    busy = false; setButtonsBusy(false);
  }
}

function setButtonsBusy(b) {
  $("#btnStep").disabled = b || !state;
  $("#btnRun").disabled = b || !state;
  $("#btnNew").disabled = b;
  $("#btnGuided").disabled = b;
  $("#btnStop").disabled = !b;
  $("#gateEncBtn").disabled = b || !state;
  $("#gateFbBtn").disabled = b || !state;
}

function showError(e) {
  setNarration("❌ 请求失败：" + esc(e.message));
  console.error(e);
}

function setNarration(html) { $("#narration").innerHTML = html; }

/* ----------------------------------------------------------------- render */
function render() {
  if (!state) return;
  renderMeta();
  renderGates();
  renderBudget();
  renderLanes();
  renderStreams();
  renderDigestPanel();
  renderLog();
  updateNarration();
  setButtonsBusy(busy);
}

function renderMeta() {
  $("#sessionMeta").textContent =
    `session ${state.id} · cap=${state.cap}${state.tamper ? " · 故障=" + state.tamper : ""} · tick=${state.tick} · status=${state.status}`;
}

function renderGates() {
  const enc = state.gates.encoder, fb = state.gates.feedback;
  $("#gateEncState").textContent = enc.held ? "扣住中" : "放行中";
  $("#gateEncState").className = "gate-state " + (enc.held ? "held" : "open");
  $("#gateFbState").textContent = fb.held ? "扣住中" : "放行中";
  $("#gateFbState").className = "gate-state " + (fb.held ? "held" : "open");
  $("#gateEncBtn").textContent = enc.held ? "▶ 放行编码流" : "⏸ 扣住编码流";
  $("#gateEncBtn").className = "gate-btn " + (enc.held ? "release" : "hold");
  $("#gateFbBtn").textContent = fb.held ? "▶ 放行反馈" : "⏸ 扣住反馈";
  $("#gateFbBtn").className = "gate-btn " + (fb.held ? "release" : "hold");

  $("#gateEncQueue").innerHTML = enc.queue_chunks
    ? `队列 ${enc.queue_chunks} 块 / ${enc.queue_bytes}B：` +
      state.chunks.filter((c) => c.channel === "encoder" && !c.delivered)
        .map((c) => `<span class="qchip enc">${c.seq}# ${esc(c.label)} · ${c.bytes}B</span>`).join("")
    : "队列空";
  $("#gateFbQueue").innerHTML = fb.queue_chunks
    ? `队列 ${fb.queue_chunks} 块 / ${fb.queue_bytes}B：` +
      state.chunks.filter((c) => c.channel === "feedback" && !c.delivered)
        .map((c) => `<span class="qchip fb">${c.seq}# stream ${c.origin_sid} ${c.origin_kind === "header" ? "首部" : "尾字段"} Ack · ${c.bytes}B</span>`).join("")
    : "队列空";
}

function renderBudget() {
  const used = state.slot_usage, cap = state.cap;
  const pct = cap > 0 ? Math.min(100, (used / cap) * 100) : (used > 0 ? 100 : 0);
  $("#budgetFill").style.width = pct + "%";
  const ledger = state.ack_ledger.map((a) =>
    `stream ${a.sid} ${a.kind === "header" ? "首部" : "尾字段"}#${a.tick}`).join("，") || "无";
  $("#budgetText").innerHTML = cap === 0
    ? `cap=0：全部自包含字面量块，无流阻塞（名额恒为 0）`
    : `占用名额 <b>${used}</b> / 上限 ${cap}（按流去重，峰值 ${state.max_slot_usage}）<br>已记账 Ack：${esc(ledger)}`;
}

function chunkChip(c) {
  const pending = !c.delivered;
  const hexPreview = c.hex && c.hex.length <= 40 ? c.hex : (c.hex ? c.hex.slice(0, 40) + "…" : "");
  const kindTag = c.origin_kind
    ? `<span class="kind-tag ${c.origin_kind}-kind">${c.origin_kind === "header" ? "首部" : "尾字段"}</span>`
    : "";
  return `<span class="chunk-chip ${c.channel} ${pending ? "pending" : ""}" title="${esc(c.label)}">
    #${c.seq} ${esc(c.label)}${kindTag} · ${c.bytes}B${pending ? "（未下发）" : " ✓"}
    <span class="chunk-hex">${esc(hexPreview)}</span>
  </span>`;
}

function renderLanes() {
  const encChunks = state.chunks.filter((c) => c.channel === "encoder");
  const fbChunks = state.chunks.filter((c) => c.channel === "feedback");
  $("#encLane").innerHTML = encChunks.length
    ? encChunks.map(chunkChip).join("")
    : `<span class="muted" style="font-size:12px">编码流尚无字节</span>`;
  $("#fbLane").innerHTML = fbChunks.length
    ? fbChunks.map(chunkChip).join("")
    : `<span class="muted" style="font-size:12px">接收端尚未产生反馈（自包含块不产生 Ack；动态段每段一个 Ack）</span>`;
}

function repDescription(rep) {
  switch (rep.kind) {
    case "indexed_static": return `静态索引 #${rep.index}${rep.label ? " → " + esc(rep.label) : ""}`;
    case "indexed_dynamic": return `动态相对索引 #${rep.relative_index}（base=${rep.base}）`;
    case "indexed_post_base": return `Post-Base 索引 #${rep.post_base_index}（绝对≈${rep.absolute_hint}）`;
    case "literal_name_ref_static": return `字面量+静态名 #${rep.name_index}，值 ${rep.value.length}B`;
    case "literal_name_ref_dynamic": return `字面量+动态名 相对#${rep.relative_name_index}，值 ${rep.value.length}B`;
    case "literal_name_ref_post_base": return `Post-Base 名引用 #${rep.post_base_name_index}`;
    case "literal": return `全新字面量：名 ${rep.name.length}B / 值 ${rep.value.length}B`;
    default: return esc(rep.kind);
  }
}

function sectionCard(s, sec, kindCn) {
  const dynBadge = sec.uses_dynamic === null ? ""
    : sec.uses_dynamic
      ? `<span class="pill block">引用动态表</span>`
      : `<span class="pill ok">自包含</span>`;
  const ackBadge = sec.acked
    ? `<span class="pill ok">Ack 已记账 #${sec.ack_tick}</span>`
    : (sec.feedback_hex ? `<span class="pill" style="background:#fef3c7;color:#a16207">Ack 待回送</span>` : "");
  let parsed = "";
  if (sec.block_structure && !sec.block_structure.parse_error && sec.block_bytes) {
    const bs = sec.block_structure;
    parsed = `<div class="parsed">前缀 RIC=${bs.required_insert_count}，ΔBase=${bs.delta_base_sign}${bs.delta_base} → Base=${bs.base}；${bs.representations.length} 个表示：` +
      bs.representations.map((r) => `<span class="rep">· ${repDescription(r)}</span>`).join("") + `</div>`;
  }
  const fieldRows = (sec.expected || []).map((h, i) => {
    const got = sec.decoded ? sec.decoded[i] : null;
    const mismatch = got && (got[0] !== h[0] || got[1] !== h[1]);
    return `<tr class="${mismatch ? "mismatch" : ""}">
      <td class="k">${esc(h[0])}</td><td class="v">${esc(h[1])}</td>
      <td>${got ? (got[0] === h[0] && got[1] === h[1] ? "✓" : "✗ " + esc(got[1])) : "—"}</td></tr>`;
  }).join("");
  return `<div class="sec-card ${sec.kind}-sec">
    <div class="sec-head">
      <span class="sec-kind ${sec.kind}-kind">${kindCn}段</span>
      <span class="phase-pill phase-${sec.phase}">${PHASE_TEXT[sec.phase] || sec.phase}</span>
      ${dynBadge}${ackBadge}
      ${sec.decode_order ? `<span class="metric m-order">解码序 #${sec.decode_order}</span>` : ""}
    </div>
    <div class="sec-metrics">
      <span>头块 <b>${sec.block_bytes}B</b></span>
      <span>表更新 <b>${sec.enc_update_bytes}B</b></span>
      <span>反馈 <b>${sec.feedback_bytes}B</b></span>
      ${sec.slot_held ? `<span style="color:var(--cap)">占阻塞流名额</span>` : ""}
    </div>
    ${sec.awaiting_slot ? `<div class="await-note">头块已到达，等待同流首部段解开后才能交给 pylsqpack（每流同时只保留一个待解块）</div>` : ""}
    ${sec.phase === "blocked" ? `<div class="await-note">StreamBlocked：等待编码流把引用的动态表项送达</div>` : ""}
    <details>
      <summary>字段对照 / QPACK 结构 / hex</summary>
      <table class="htable">
        <thead><tr><th>字段</th><th>样例值</th><th>pylsqpack 解出</th></tr></thead>
        <tbody>${fieldRows}</tbody>
      </table>
      ${parsed}
      <div class="hexblock">HEADER BLOCK ${sec.block_bytes}B<br>${esc(sec.block_hex || "（尚未编码）")}</div>
      ${sec.enc_hex ? `<div class="hexblock">ENCODER STREAM ${sec.enc_update_bytes}B<br>${esc(sec.enc_hex)}</div>` : ""}
      ${sec.feedback_hex ? `<div class="hexblock" style="background:#500724;color:#fbcfe8">FEEDBACK ${sec.feedback_bytes}B<br>${esc(sec.feedback_hex)}</div>` : ""}
    </details>
  </div>`;
}

function bodyCard(s) {
  if (!s.body) return "";
  const b = s.body;
  const dots = Array.from({ length: b.total_chunks }, (_, i) =>
    `<span class="chunk-dot ${i < b.delivered_chunks ? "arrived" : ""}">${i + 1}</span>`).join("");
  return `<div class="body-card">
    <div class="body-head">
      <b>正文（独立于首部解码逐块送达）</b>
      <span>${b.delivered_chunks}/${b.total_chunks} 块 · ${b.delivered_bytes}/${b.total_bytes}B · ${b.status}</span>
    </div>
    <div class="body-bar"><div class="body-bar-fill" style="width:${b.progress_pct}%"></div></div>
    <div class="chunk-dots">${dots}</div>
    <div class="dv-hash">运行中 SHA-256：${esc(b.running_sha256)}</div>
  </div>`;
}

function streamCard(s) {
  const blocked = s.header.phase === "blocked" || (s.trailer && s.trailer.phase === "blocked");
  const cls = blocked ? "is-blocked" : (s.digest_status === "ok" ? "is-decoded" : "");
  const dv = DIGEST_TEXT[s.digest_status] || s.digest_status;
  return `<div class="stream-card tail-stream ${s.kind === "manifest" ? "manifest-stream" : ""} ${cls}" id="card-${s.sample_id}">
    <div class="sc-head">
      <span class="sc-id">${esc(s.sample_id)}</span>
      <span class="sc-sid">stream ${s.sid}</span>
      ${s.kind === "download" ? `<span class="phase-pill phase-${s.digest_status === "ok" ? "verified" : (s.digest_status === "pending" ? "decoded" : "failed")}">${esc(dv)}</span>` : ""}
    </div>
    <div class="sc-title">${esc(s.title)}</div>
    <div class="sc-blurb" style="font-size:12px;color:var(--ink-2)">${esc(s.blurb)}</div>
    <div class="section-stack">
      ${sectionCard(s, s.header, "首部")}
      ${bodyCard(s)}
      ${s.trailer ? sectionCard(s, s.trailer, "尾字段") : ""}
    </div>
  </div>`;
}

function renderStreams() {
  $("#streamGrid").innerHTML = state.streams.map(streamCard).join("");
}

function renderDigestPanel() {
  const rows = state.streams.filter((s) => s.kind === "download").map((s) => {
    const cls = s.digest_status === "ok" ? "ok"
      : s.digest_status === "pending" ? "pending" : "mismatch";
    return `<div class="digest-verdict ${cls}">
      <div class="dv-title">${esc(s.sample_id)} · stream ${s.sid}：${DIGEST_TEXT[s.digest_status] || esc(s.digest_status)}</div>
      <div class="dv-detail">${esc(s.digest_detail || "")}</div>
      ${s.digest_actual_hex ? `<div class="dv-hash">正文实算 SHA-256：${esc(s.digest_actual_hex)}</div>` : ""}
      ${s.digest_expected ? `<div class="dv-hash">尾字段 Content-Digest：${esc(s.digest_expected)}</div>` : ""}
    </div>`;
  }).join("");
  const ledger = state.ack_ledger.map((a) =>
    `<div>· stream ${a.sid} 的${a.kind === "header" ? "首部" : "尾字段"}段 Ack → tick ${a.tick}（线上 stream id=${a.sid}）</div>`).join("");
  $("#digestPanel").innerHTML = rows +
    `<div class="ack-ledger"><div class="ack-h">逐段 Section Ack 记账（首部确认不会算给尾字段）：</div>${ledger || "<div>· 暂无</div>"}</div>`;
}

function renderLog() {
  const box = $("#logConsole");
  const nearBottom = box.scrollHeight - box.scrollTop - box.clientHeight < 60;
  const events = state.events.filter((e) => e.id > logClearedAfter);
  box.innerHTML = events.map((e) => `
    <div class="log-line lvl-${esc(e.level)}">
      <span class="lt">+${(e.elapsed_ms / 1000).toFixed(2)}s</span>
      <span class="lc lc-${esc(e.channel)}">${esc(LEVEL_TEXT[e.channel] || e.channel)}</span>
      <span class="lm">${esc(e.message)}</span>
    </div>`).join("");
  if (nearBottom) box.scrollTop = box.scrollHeight;
}

function updateNarration() {
  if (busy) return;
  const blocked = state.streams
    .filter((s) => s.header.phase === "blocked" || (s.trailer && s.trailer.phase === "blocked"))
    .map((s) => s.sample_id);
  const waitingTrailer = state.streams
    .filter((s) => s.trailer && s.trailer.awaiting_slot)
    .map((s) => s.sample_id);
  if (state.status === "done") {
    setNarration(state.all_digest_ok
      ? "✅ 本轮完成：全部下载流「正文收齐且摘要一致」通过校验。"
      : "⚠ 本轮结束但有下载流未通过校验（待校验/摘要不符/缺尾字段），见右侧结论。");
  } else if (waitingTrailer.length) {
    setNarration(`⏳ <b>${waitingTrailer.join("、")}</b> 的尾字段块已在流上，但同流首部还没解开，pylsqpack 每流只收一个待解块 → 尾字段排队，且不能提前交给摘要校验。`);
  } else if (blocked.length) {
    setNarration(`⏸ <b>${blocked.join("、")}</b> 的首部段 StreamBlocked（动态表项还在被扣的编码流里）。正文分块仍在逐块送达并累计哈希；清单 M2 照常解码。点「放行编码流」观察两段接续。`);
  } else if (state.gates.feedback.held && state.gates.feedback.queue_chunks) {
    setNarration(`⏸ 解码反馈被扣住：尾字段本身已经解出（不妨碍解码与摘要核对），只是逐段 Ack 积压、阻塞流名额未释放。放行反馈即可继续。`);
  } else if (state.status === "settled") {
    setNarration("当前无可推进动作。可切换闸门、单步推进，或开始新一轮（可注入故障看摘要报错/缺尾字段待校验）。");
  } else if (state.tick > 0) {
    setNarration("演练进行中：单步查看每段的发送、解码与确认。");
  }
}

/* ------------------------------------------------------------------ wiring */
$("#capSeg").addEventListener("click", (e) => {
  const btn = e.target.closest("button[data-cap]");
  if (!btn) return;
  selectedCap = Number(btn.dataset.cap);
  $$("#capSeg button").forEach((b) => b.classList.toggle("active", b === btn));
});
$("#tamperSeg").addEventListener("click", (e) => {
  const btn = e.target.closest("button[data-tamper]");
  if (!btn) return;
  selectedTamper = btn.dataset.tamper;
  $$("#tamperSeg button").forEach((b) => b.classList.toggle("active", b === btn));
});
$("#btnNew").addEventListener("click", () =>
  createSession(selectedCap, $("#initHoldEnc").checked, $("#initHoldFb").checked, selectedTamper).catch(showError));
$("#btnStep").addEventListener("click", doStep);
$("#btnRun").addEventListener("click", doRun);
$("#btnGuided").addEventListener("click", guidedDemo);
$("#btnStop").addEventListener("click", () => { guidedStop = true; });
$("#gateEncBtn").addEventListener("click", () => toggleGate("encoder"));
$("#gateFbBtn").addEventListener("click", () => toggleGate("feedback"));
$("#btnClearLog").addEventListener("click", () => { logClearedAfter = state ? state.events.length : 0; renderLog(); });

loadSamples();
createSession(2, true, false, "").catch((e) => { setNarration("初始会话创建失败：" + esc(e.message)); });
