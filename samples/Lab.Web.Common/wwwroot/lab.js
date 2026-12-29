"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const ENV = { Teste: "Teste", Producao: "Produção" };
const APP = { painel: "Painel de estado", qualidade: "Qualidade", receitas: "Serviço de receitas" };
const KEY_COLOR = { "WB-07": "#C8553D", "DA-01": "#2A7F8E", "TST-02": "#6B5CA5", "WB-08": "#C08A1E", "WB-09": "#3F7D3A", "DA-03": "#B0487F" };
const STATE = { "a ligar": "a ligar...", ativo: "ativa", "em espera": "em espera", recusada: "recusada", desligada: "desligada", bloqueada: "bloqueada" };
let state = null;

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 4500);
}

async function post(url) {
  try {
    const r = await fetch(url, { method: "POST" });
    if (!r.ok) toast((await r.json().catch(() => ({}))).error || `Erro ${r.status}`);
  } catch {
    toast("A aplicação não está a responder.");
  }
  refresh();
}

// Só redesenha o que mudou, para os botões não fugirem debaixo do rato.
function set(sel, html) {
  const el = typeof sel === "string" ? $(sel) : sel;
  if (el.dataset.html === html) return;
  el.dataset.html = html;
  el.innerHTML = html;
}

const stat = (label, value, cls = "", extra = "") =>
  `<div class="stat ${cls}"><span>${esc(label)}</span><b>${esc(value)}</b>${extra ? `<small>${esc(extra)}</small>` : ""}</div>`;
const n = (v) => Number(v).toLocaleString("pt-PT");
const plural = (v, one, many) => `${v} ${v === 1 ? one : many}`;

function cards(sel, list, html, empty) {
  const box = $(sel);
  if (!list.length) return set(box, `<div class="empty">${empty}</div>`);
  if (box.dataset.html) { box.innerHTML = ""; box.dataset.html = ""; }
  const names = new Set(list.map((i) => i.name));
  box.querySelectorAll(".card").forEach((c) => names.has(c.dataset.name) || c.remove());
  for (const i of list) {
    let card = box.querySelector(`[data-name="${CSS.escape(i.name)}"]`);
    if (!card) {
      card = document.createElement("div");
      card.dataset.name = i.name;
      box.appendChild(card);
    }
    card.className = `card ${i.group} ${["desligada", "bloqueada"].includes(i.status) ? "off" : ""}`;
    set(card, html(i));
  }
}

const head = (i) => `<div class="card-h"><b>${esc(i.name)}</b><span>${esc(APP[i.group])}</span>
  <span class="state ${esc(i.status.split(" ")[0])}">${esc(STATE[i.status] || i.status)}</span></div>`;
const act = (i, action, text, cls = "", value = "") => `<button class="chip ${cls}" data-instance="${esc(i.name)}" data-action="${action}" data-n="${value}">${text}</button>`;
const alive = (i) => !["desligada", "bloqueada"].includes(i.status);
const ends = (i) => alive(i)
  ? act(i, "sair", "Sair") + act(i, "desligar", "Desligar de repente", "danger") + act(i, "bloquear", "Bloquear", "danger")
  : i.status === "bloqueada" ? act(i, "sair", "Retirar") : "";

function subCard(i) {
  const lines = i.last.map((l) => `<div class="${l.repeated ? "rep" : ""}" title="${esc(l.text)}"><span class="dot" style="background:${KEY_COLOR[l.text.split(" ")[0]] || "#8a919c"}"></span>${esc(l.text)}${l.repeated ? " · repetida" : ""}</div>`).join("");
  return `${head(i)}
    <div class="meta">${i.partitions === null ? "" : `<span>Partições <b>${esc(i.partitions)}</b></span>`}<span>Recebidas <b>${n(i.count)}</b></span>
      ${i.repeated ? `<span class="rep">Repetidas <b>${n(i.repeated)}</b></span>` : ""}${i.errors ? `<span>Falhas <b>${n(i.errors)}</b></span>` : ""}</div>
    <div class="last">${lines || "<div>à espera de mensagens</div>"}</div>
    <div class="chips">${ends(i)}</div>`;
}

function respCard(i) {
  const speeds = [[0, "Normal"], [1000, "Demora 1 s"], [4000, "4 s"]];
  return `${head(i)}
    <div class="meta">${i.partitions === null ? "" : `<span>Partições <b>${esc(i.partitions)}</b></span>`}<span>Tratados <b>${n(i.count)}</b></span>${i.errors ? `<span>Com erro <b>${n(i.errors)}</b></span>` : ""}</div>
    ${alive(i) ? `<div class="chips">${speeds.map(([ms, t]) => act(i, "atraso", t, i.delayMs === ms ? "on" : "", ms)).join("")}${act(i, "erro", "Responde com erro", i.failing ? "on" : "", i.failing ? 0 : 1)}</div>` : ""}
    <div class="chips">${ends(i)}</div>`;
}

function legend(sel, l) {
  $(sel).className = `legend ${l.tone}`;
  $(sel).textContent = l.text;
}

function render(s) {
  state = s;
  const kafka = s.broker === "Kafka";
  document.body.dataset.platform = s.broker;
  document.title = `Laboratório · ${s.broker}`;
  $("#platform").textContent = s.broker;
  $("#top").classList.toggle("prod", s.env === "Producao");
  set("#envs", s.environments.map((e) => `<button data-env="${esc(e)}" class="${e === s.env ? "on" : ""} ${e === "Producao" ? "prod" : ""}">${esc(ENV[e] || e)}</button>`).join(""));
  $("#conn").className = `conn ${s.connected === true ? "ok" : s.connected === false ? "bad" : ""}`;
  $("#conn span").textContent = s.connected === true ? `Ligado a ${s.address}` : s.connected === false ? `Sem ligação a ${s.address}` : "A verificar...";

  $("#mode-label").textContent = kafka ? "Repartição" : "Subscrição";
  set("#modes", s.modes.map((m) => `<button data-mode="${m.id}" title="${esc(m.summary)}" class="${m.id === s.mode ? "on" : ""}">${esc(m.name)}</button>`).join(""));
  $("#commit-box").hidden = !kafka;
  document.querySelectorAll("[data-commit]").forEach((b) => b.classList.toggle("on", b.dataset.commit === s.commit));
  $("#delayed").hidden = !s.modes.find((m) => m.id === s.mode).allowsDelay;

  const p = s.publish;
  $("#publish").textContent = p.running ? "Parar" : "Publicar";
  $("#publish").classList.toggle("stop", p.running);
  document.querySelectorAll("#rate button").forEach((b) => b.classList.toggle("on", Number(b.dataset.ms) === p.intervalMs));
  legend("#pub-legend", p.legend);
  let html = stat("Enviadas", n(p.sent), "", kafka ? `por partição: ${p.lanes.map(n).join(" · ")}` : "");
  for (const g of p.groups) {
    const notes = [g.pending ? `${n(g.pending)} por tratar` : "nada por tratar"];
    if (g.repeated) notes.push(plural(g.repeated, "repetida", "repetidas"));
    if (g.outOfOrder) notes.push(`${n(g.outOfOrder)} fora de ordem`);
    html += stat(APP[g.name], n(g.received), g.pending > 12 ? "bad" : g.repeated || g.outOfOrder ? "warn" : g.received ? "ok" : "", notes.join(" · "));
  }
  html += stat("Fila de erros", n(p.deadLetters), p.deadLetters ? "bad" : "");
  html += stat("Atraso típico", p.delay === null ? "–" : `${n(p.delay)} ms`, "", "inclui 0,2 s de trabalho simulado");
  set("#pub-stats", html);
  cards("#subs", s.instances.filter((i) => i.group !== "receitas"), subCard, "Sem aplicações a ler. Junte instâncias ao Painel de estado ou à Qualidade.");

  const q = s.requests;
  $("#request").textContent = q.running ? "Parar" : "Enviar pedidos";
  $("#request").classList.toggle("stop", q.running);
  legend("#req-legend", q.legend);
  set("#req-stats", stat("Com resposta", n(q.ok), q.ok ? "ok" : "") + stat("Com erro", n(q.errors), q.errors ? "warn" : "")
    + stat("Sem resposta", n(q.timeouts), q.timeouts ? "bad" : "")
    + stat("Tempo de resposta", q.p50 === null ? "–" : `${n(q.p50)} ms`, "", q.p95 === null ? "" : `95% até ${n(q.p95)} ms`));
  cards("#resps", s.instances.filter((i) => i.group === "receitas"), respCard, "Sem serviços de receitas. Sem ninguém a responder, os pedidos ficam sem resposta.");
  const label = { ok: "Resposta", erro: "Erro", "sem-resposta": "Sem resposta" };
  set("#req-results", q.last.length === 0 ? `<div class="empty">Os resultados dos pedidos aparecem aqui.</div>`
    : q.last.map((r) => `<div class="row"><span class="t">${r.time}</span><span>${esc(r.body)}</span><span class="${r.status}">${label[r.status]}</span><span class="t">${n(r.ms)} ms</span><span class="d" title="${esc(r.detail)}">${esc(r.detail)}</span></div>`).join(""));

  $("#log-last").textContent = s.log.length ? `${s.log[0].time} · ${s.log[0].who} ${s.log[0].text}` : "";
  set("#log-body", s.log.map((e) => `<div class="${e.tone}"><span>${e.time}</span><b>${esc(e.who)}</b><span>${esc(e.text)}</span></div>`).join(""));
}

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b || !state) return;
  const d = b.dataset;
  if (d.env) {
    if (d.env !== state.env && confirm(`Mudar para o ambiente ${ENV[d.env] || d.env}?\n\nTodas as instâncias e envios em curso são parados.`)) post(`/api/env/${d.env}`);
  } else if (d.mode) { if (d.mode !== state.mode) post(`/api/mode/${d.mode}`); }
  else if (d.commit) { if (d.commit !== state.commit) post(`/api/commit/${d.commit}`); }
  else if (d.ms) { post(`/api/rate/${d.ms}`); }
  else if (d.send) post(`/api/send/${d.send}`);
  else if (d.add) post(`/api/add/${d.add}`);
  else if (d.instance) post(`/api/instance/${d.instance}/${d.action}?n=${d.n || 0}`);
  else if (d.v) document.querySelectorAll("#req-timeout button").forEach((x) => x.classList.toggle("on", x === b));
  else if (b.id === "publish") post(`/api/publish/${state.publish.running ? 0 : state.publish.intervalMs}`);
  else if (b.id === "rewind") post("/api/rewind");
  else if (b.id === "reset") post("/api/reset");
  else if (b.id === "request") post(state.requests.running ? "/api/requests?count=0&timeout=0&invalid=false"
    : `/api/requests?count=${Number($("#req-count").value) || 10}&timeout=${$("#req-timeout .on").dataset.v}&invalid=${$("#req-invalid").checked}`);
});

async function refresh() {
  try {
    const r = await fetch("/api/state");
    if (r.ok) render(await r.json());
  } catch {
    $("#conn").className = "conn bad";
    $("#conn span").textContent = "A aplicação não está a responder";
  }
}
(async function loop() { await refresh(); setTimeout(loop, 500); })();
