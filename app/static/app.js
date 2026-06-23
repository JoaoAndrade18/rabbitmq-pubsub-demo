"use strict";

// ----------------------------------------------------------------- utils
const $ = (sel, root = document) => root.querySelector(sel);
const $$ = (sel, root = document) => [...root.querySelectorAll(sel)];
const esc = (s) => String(s).replace(/[&<>"]/g, (c) =>
  ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" }[c]));

// Limite alto só como rede de segurança pro navegador. Como tem botão "limpar",
// a lista pode crescer bastante sem sumir (use "limpar" quando quiser zerar).
const MAX_LINES = 5000;

function formToObj(form) {
  const o = {};
  for (const el of form.elements) {
    if (!el.name) continue;
    o[el.name] = el.type === "checkbox" ? el.checked : el.value;
  }
  return o;
}
function setForm(form, obj) {
  for (const [k, v] of Object.entries(obj)) {
    const el = form.elements[k];
    if (!el) continue;
    if (el.type === "checkbox") el.checked = !!v;
    else el.value = v;
  }
}
async function post(url, body) {
  const r = await fetch(url, {
    method: "POST", headers: { "Content-Type": "application/json" },
    body: JSON.stringify(body || {}),
  });
  return r.json();
}
async function del(url) { return fetch(url, { method: "DELETE" }); }

function trim(container) {
  while (container.children.length > MAX_LINES) {
    container.removeChild(container.lastChild);
  }
}

// ----------------------------------------------------------------- log
function logMsg(msg, level = "info") {
  const log = $("#log");
  const div = document.createElement("div");
  div.className = level === "error" ? "err" : "info";
  div.textContent = `[${new Date().toLocaleTimeString()}] ${msg}`;
  log.prepend(div);
  trim(log);
}

// ----------------------------------------------------------------- broker UI
function setBroker(connected, detail) {
  $("#broker-dot").className = "dot " + (connected ? "on" : "off");
  $("#broker-text").textContent = connected
    ? `conectado · ${detail}` : `sem conexão · ${detail || ""}`;
}

// =================================================================
//  WebSocket — recebe TODOS os eventos do backend em tempo real
// =================================================================
let ws;
function connectWS() {
  const proto = location.protocol === "https:" ? "wss" : "ws";
  ws = new WebSocket(`${proto}://${location.host}/ws`);
  ws.onmessage = (e) => handleEvent(JSON.parse(e.data));
  ws.onclose = () => { setBroker(false, "websocket caiu"); setTimeout(connectWS, 1500); };
}

const subCards = new Map();   // id -> elemento do card
const pubChips = new Map();   // id -> elemento do chip

function handleEvent(ev) {
  switch (ev.type) {
    case "broker": setBroker(ev.connected, ev.detail); break;
    case "published": onPublished(ev); break;
    case "publisher_started": onPublisherStarted(ev); break;
    case "publisher_stopped": onPublisherStopped(ev); break;
    case "subscriber_added": onSubscriberAdded(ev); break;
    case "subscriber_removed": onSubscriberRemoved(ev); break;
    case "received": onReceived(ev); break;
    case "stats": onStats(ev); break;
    case "log": logMsg(`[${ev.scope}/${ev.id}] ${ev.msg}`, ev.level); break;
  }
}

// ----------------------------------------------------------------- publisher
let pubTotal = 0;
function onPublished(ev) {
  pubTotal++;
  $("#pub-count").textContent = pubTotal;
  const feed = $("#pub-feed");
  const div = document.createElement("div");
  div.className = "line";
  div.innerHTML =
    `<span class="t">${ev.ts}</span> ` +
    `→ <span class="rk">${esc(ev.routing_key || "(sem chave)")}</span> ` +
    `<span class="t">[${ev.exchange || "(default)"}, ${ev.size}B]</span> ` +
    `${esc(ev.preview)}`;
  feed.prepend(div);
  trim(feed);
}
function onPublisherStarted(ev) {
  const c = ev.config;
  const div = document.createElement("div");
  div.className = "pub-chip";
  div.innerHTML =
    `<div><b>${esc(c.label)}</b> <span class="meta">` +
    `${esc(c.exchange || "(default)")} · ${c.exchange_type} · ` +
    `${c.rate} msg/s · sent <span class="sent">0</span></span></div>`;
  const btn = document.createElement("button");
  btn.className = "danger"; btn.textContent = "parar";
  btn.onclick = () => del(`/api/publisher/${ev.id}`);
  div.appendChild(btn);
  pubChips.set(ev.id, div);
  $("#pub-running").prepend(div);
  logMsg(`publisher iniciado: ${c.label} → ${c.exchange || "(default)"}`);
}
function onPublisherStopped(ev) {
  const chip = pubChips.get(ev.id);
  if (chip) { chip.remove(); pubChips.delete(ev.id); }
  logMsg(`publisher parado (enviou ${ev.sent} msgs)`);
}

// ----------------------------------------------------------------- subscriber
function chip(txt) { return `<span class="chip">${esc(txt)}</span>`; }

function onSubscriberAdded(ev) {
  const c = ev.config;
  const card = document.createElement("div");
  card.className = "sub-card";
  const chips = [
    `${c.exchange || "(default)"} · ${c.exchange_type}`,
    c.exchange_type === "headers"
      ? `match ${c.x_match}: ${JSON.stringify(c.binding_headers)}`
      : (c.exchange_type === "fanout" ? "todos" : `bind: ${(c.binding_keys || []).join(", ") || "—"}`),
    c.auto_ack ? "auto-ack" : "ack manual",
    `prefetch ${c.prefetch || "∞"}`,
  ];
  if (c.process_ms) chips.push(`proc ${c.process_ms}ms`);
  if (c.nack_prob) chips.push(`nack ${Math.round(c.nack_prob * 100)}%`);
  if (c.durable_queue) chips.push("durável");

  card.innerHTML = `
    <div class="head">
      <div>
        <div class="title">${esc(c.label)}</div>
        <div class="queue">${esc(ev.queue)}</div>
      </div>
      <div class="actions"></div>
    </div>
    <div class="counters">
      <div class="c-recv"><b>0</b>recebidas</div>
      <div class="c-ack"><b>0</b>ack</div>
      <div class="c-nack"><b>0</b>nack</div>
    </div>
    <div class="chips">${chips.map(chip).join("")}</div>
    <div class="feed"></div>`;

  const clearBtn = document.createElement("button");
  clearBtn.className = "mini"; clearBtn.textContent = "limpar";
  clearBtn.onclick = () => { $(".feed", card).innerHTML = ""; };
  const rmBtn = document.createElement("button");
  rmBtn.className = "danger"; rmBtn.textContent = "remover";
  rmBtn.onclick = () => del(`/api/subscriber/${ev.id}`);
  $(".actions", card).append(clearBtn, rmBtn);

  subCards.set(ev.id, card);
  $("#subs").prepend(card);
  logMsg(`subscriber adicionado: ${c.label} (fila ${ev.queue})`);
}
function onSubscriberRemoved(ev) {
  const card = subCards.get(ev.id);
  if (card) { card.remove(); subCards.delete(ev.id); }
}
function onReceived(ev) {
  const card = subCards.get(ev.id);
  if (!card) return;
  const feed = $(".feed", card);
  const div = document.createElement("div");
  div.className = "line " + ev.action;
  const redeliv = ev.redelivered ? `<span class="redeliv">↻</span> ` : "";
  div.innerHTML =
    `<span class="t">${ev.ts}</span> ${redeliv}` +
    `<span class="rk">${esc(ev.routing_key || "—")}</span> ` +
    `${esc(ev.body)}` +
    `<span class="tag ${ev.action}">${ev.action}</span>`;
  feed.prepend(div);
  trim(feed);
}

// ----------------------------------------------------------------- stats
function onStats(ev) {
  for (const p of ev.publishers) {
    const chip = pubChips.get(p.id);
    if (chip) $(".sent", chip).textContent = p.sent;
  }
  for (const s of ev.subscribers) {
    const card = subCards.get(s.id);
    if (!card) continue;
    $(".c-recv b", card).textContent = s.received;
    $(".c-ack b", card).textContent = s.acked;
    $(".c-nack b", card).textContent = s.nacked;
  }
}

// =================================================================
//  Mostrar/esconder campos conforme o tipo de exchange
// =================================================================
function syncFields(form) {
  const t = form.elements["exchange_type"].value;
  $$(".rk-field, .bk-field", form).forEach((el) =>
    el.classList.toggle("hidden", t === "fanout" || t === "headers"));
  $$(".headers-field", form).forEach((el) =>
    el.classList.toggle("hidden", t !== "headers"));
}

// =================================================================
//  Cenários prontos (presets)
// =================================================================
const PRESETS = {
  fanout: {
    pub: { exchange: "logs.fanout", exchange_type: "fanout", routing_keys: "",
           body_template: "log #{seq} @ {ts}", rate: "2" },
    sub: { exchange: "logs.fanout", exchange_type: "fanout", queue_name: "",
           binding_keys: "" },
    msg: "FANOUT: clique 'Iniciar publisher' e adicione 2-3 subscribers. Todos recebem TODAS as mensagens (broadcast).",
  },
  direct: {
    pub: { exchange: "cores.direct", exchange_type: "direct",
           routing_keys: "info\nwarning\nerror", rk_mode: "random",
           body_template: "evento #{seq} ({ts})", rate: "2" },
    sub: { exchange: "cores.direct", exchange_type: "direct", queue_name: "",
           binding_keys: "error" },
    msg: "DIRECT: adicione um subscriber com bind 'error' e outro com 'info\\nwarning'. Cada um só recebe a chave exata.",
  },
  topic: {
    pub: { exchange: "demo.topic", exchange_type: "topic",
           routing_keys: "pedido.criado\npedido.pago\nlog.erro\nlog.info",
           rk_mode: "sequence", body_template: "Mensagem #{seq} @ {ts}", rate: "2" },
    sub: { exchange: "demo.topic", exchange_type: "topic", queue_name: "",
           binding_keys: "pedido.*" },
    msg: "TOPIC: experimente subscribers com 'pedido.*', '*.erro' e '#'. Curingas: * = 1 palavra, # = várias.",
  },
  workqueue: {
    pub: { exchange: "", exchange_type: "direct", routing_keys: "tarefas",
           body_template: "tarefa #{seq}", rate: "5" },
    sub: { exchange: "", exchange_type: "direct", queue_name: "tarefas",
           binding_keys: "", prefetch: "1", process_ms: "800", auto_delete: false },
    msg: "WORK QUEUE: adicione 2-3 subscribers (todos na fila 'tarefas', prefetch=1). As tarefas são divididas entre eles (fair dispatch).",
  },
  headers: {
    pub: { exchange: "demo.headers", exchange_type: "headers", routing_keys: "",
           headers: '{"tipo": "pedido", "regiao": "ne"}',
           body_template: "msg #{seq}", rate: "2" },
    sub: { exchange: "demo.headers", exchange_type: "headers", queue_name: "",
           binding_headers: '{"tipo": "pedido"}', x_match: "all", binding_keys: "" },
    msg: "HEADERS: roteamento por cabeçalho, não por routing key. Teste x-match 'all' vs 'any'.",
  },
};

function applyPreset(name) {
  const p = PRESETS[name];
  if (!p) return;
  setForm($("#pub-form"), p.pub);
  setForm($("#sub-form"), p.sub);
  syncFields($("#pub-form"));
  syncFields($("#sub-form"));
  logMsg(p.msg);
}

// =================================================================
//  Ligações de eventos da página
// =================================================================
window.addEventListener("DOMContentLoaded", () => {
  connectWS();

  $("#pub-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    await post("/api/publisher", formToObj(e.target));
  });
  $("#sub-form").addEventListener("submit", async (e) => {
    e.preventDefault();
    await post("/api/subscriber", formToObj(e.target));
  });

  $("#btn-stop-all").onclick = () => post("/api/stop_all");
  $("#btn-check").onclick = () => fetch("/api/broker/check");

  $("#pub-clear").onclick = () => {
    $("#pub-feed").innerHTML = ""; pubTotal = 0; $("#pub-count").textContent = "0";
  };
  $("#log-clear").onclick = () => { $("#log").innerHTML = ""; };

  $$(".preset").forEach((b) => b.onclick = () => applyPreset(b.dataset.preset));

  ["pub-form", "sub-form"].forEach((id) => {
    const form = document.getElementById(id);
    form.elements["exchange_type"].addEventListener("change", () => syncFields(form));
    syncFields(form);
  });
});
