"use strict";

const ENV = { Teste: "Teste", Producao: "Produção" };
const APP = {
  monitorizacao: ["Monitorização da Fábrica", "Mostra o que cada máquina está a fazer"],
  avarias: ["Alertas de Avaria", "Avisa a equipa quando uma máquina pára"],
  lotes: ["Configuração de Lotes", "Diz a cada máquina como produzir o lote"],
};
const KEY_COLOR = { "WB-07": "#C8553D", "DA-01": "#2A7F8E", "TST-02": "#6B5CA5", "WB-08": "#C08A1E", "WB-09": "#3F7D3A", "DA-03": "#B0487F" };
const STATE = { "a ligar": "a ligar...", ativo: "ativa", "em espera": "de reserva", recusada: "não entrou", desligada: "desligada", bloqueada: "bloqueada" };
let state = null;

const n = (v) => Number(v).toLocaleString("pt-PT");
const count = (v, one, many) => `${n(v)} ${v === 1 ? one : many}`;
const alive = (i) => !["desligada", "bloqueada"].includes(i.status);
const of = (g) => state.instances.filter((i) => i.group === g);

async function post(url) {
  let ok = false;
  try {
    const r = await fetch(url, { method: "POST" });
    ok = r.ok;
    if (!ok) toast((await r.json().catch(() => ({}))).error || `Erro ${r.status}`);
  } catch {
    toast("A aplicação não está a responder.");
  }
  await refresh();
  return ok;
}

/* ---------- instâncias ---------- */

const act = (i, action, text, cls = "", value = "") =>
  `<button class="${cls}" data-instance="${esc(i.name)}" data-action="${action}" data-n="${value}">${text}</button>`;

function actions(i) {
  if (!alive(i)) return act(i, "retirar", "Retirar");
  return act(i, "sair", "Sair") + act(i, "desligar", "Desligar de repente") + act(i, "bloquear", "Bloquear");
}

function service(i) {
  if (!alive(i)) return "";
  const speed = [[0, "normal"], [1000, "1 s"], [4000, "4 s"]].map(([ms, t]) => act(i, "atraso", t, i.delayMs === ms ? "on" : "", ms)).join("");
  return `<span class="opt">Demora <span class="seg">${speed}</span></span>
    <label class="opt"><input type="checkbox" data-fail="${esc(i.name)}" ${i.failing ? "checked" : ""}> Responde com erro</label>`;
}

function numbers(i) {
  const parts = [`${count(i.count, i.group === "lotes" ? "resposta" : "mensagem", i.group === "lotes" ? "respostas" : "mensagens")}`];
  if (i.partitions && i.partitions !== "nenhuma") parts.push(`${i.partitions.includes(",") ? "partições" : "partição"} ${esc(i.partitions)}`);
  if (i.partitions === "nenhuma") parts.push("sem partições");
  return parts.map((p) => `<span>${p}</span>`).join("");
}

function messages(i) {
  return i.last.map((l) => {
    // "WB-07 #44 A produzir · p1@15": máquina, número, conteúdo e, no Kafka, partição e posição.
    const [, key, number, content, where] = l.text.match(/^(\S+) (\S+) (.*?)(?: · (\S+))?$/) || [null, l.text, "", "", ""];
    const tip = `${key} ${number} ${content}${where ? `\nPartição e posição: ${where}` : ""}${l.repeated ? "\nJá tinha sido recebida" : ""}`;
    return `<span class="msg" title="${esc(tip)}"><i style="background:${KEY_COLOR[key] || "#8a919c"}"></i><b>${esc(key)}</b> <u>${esc(number)}</u> ${content === "ERRO" ? "mensagem com erro" : esc(content)}${l.repeated ? ` <em class="warn">repetida</em>` : ""}</span>`;
  }).join("");
}

// Cada zona da linha é atualizada à parte: os botões ficam quietos e nenhum clique se perde.
function renderApp(group, summary) {
  const box = $(`[data-group="${group}"]`);
  const list = of(group);
  if (!box.firstChild) {
    box.innerHTML = `<div class="app-h"><h3>${APP[group][0]}</h3><span class="sum"></span><button class="btn" data-add="${group}">Juntar instância</button></div><div class="rows"></div>`;
  }
  set(box.querySelector(".sum"), summary || APP[group][1]);
  const rows = box.querySelector(".rows");
  const names = new Set(list.map((i) => i.name));
  [...rows.children].forEach((r) => names.has(r.dataset.name) || r.remove());
  for (const i of list) {
    let row = [...rows.children].find((r) => r.dataset.name === i.name);
    if (!row) {
      row = document.createElement("div");
      row.dataset.name = i.name;
      row.innerHTML = `<div class="card-h"><b class="name">${esc(i.name)}</b><span class="state"></span></div><div class="nums"></div><div class="${group === "lotes" ? "service" : "msgs"}"></div><div class="acts"></div>`;
      rows.appendChild(row);
    }
    const cls = `card ${i.status.replace(" ", "-")}`;
    if (row.className !== cls) row.className = cls;
    set(row.querySelector(".state"), STATE[i.status] ?? esc(i.status));
    set(row.querySelector(".nums"), numbers(i));
    set(row.querySelector(".acts"), actions(i));
    if (group === "lotes") set(row.querySelector(".service"), service(i));
    else set(row.querySelector(".msgs"), messages(i));
  }
}

function groupSummary(g) {
  if (!g) return "";
  if (g.failure) return `<b class="bad">${esc(g.failure.who)} falhou há ${n(g.failure.seconds)} s</b>`;
  const parts = [];
  if (g.pending > 5) parts.push(`<span class="${g.pending > 12 ? "bad" : ""}">${n(g.pending)} em espera</span>`);
  if (g.repeated) parts.push(`<span class="warn">${count(g.repeated, "repetida", "repetidas")}</span>`);
  if (g.outOfOrder) parts.push(`<span class="warn">${n(g.outOfOrder)} fora de ordem</span>`);
  return parts.join(", ");
}

/* ---------- página ---------- */

function now(sel, l) {
  const el = $(sel);
  el.className = `now ${l.tone}`;
  if (el.textContent !== l.text) el.textContent = l.text;
}

const mark = (sel, on) => document.querySelectorAll(sel).forEach((b) => {
  b.classList.toggle("on", on(b));
  b.setAttribute("aria-pressed", on(b));
});

function result(r) {
  const [text, who] = r.detail.replace(" (inclui abrir a ligação)", "").split(" · ");
  const answer = r.status === "ok" ? esc(text) : r.status === "erro" ? `Erro: ${esc(text)}` : "Sem resposta a tempo";
  const time = r.ms >= 1000 ? `${(r.ms / 1000).toLocaleString("pt-PT", { maximumFractionDigits: 1 })} s` : `${n(r.ms)} ms`;
  return `<tr class="${r.status}"><td>${esc(r.body.replace("INVALIDO", "(inválido)"))}</td><td>${answer}</td><td>${esc(who || "")}</td><td class="num"${r.detail.includes("ligação") ? ` title="O primeiro pedido também abre a ligação"` : ""}>${time}</td></tr>`;
}

function render(s) {
  state = s;
  const kafka = s.broker === "Kafka";
  document.body.dataset.platform = s.broker;
  document.title = `${s.broker} · Laboratório de mensagens`;
  document.querySelectorAll("[data-app]").forEach((a) => a.classList.toggle("on", a.dataset.app === s.broker));
  set($("#envs"), s.environments.slice().sort((a) => (a === "Teste" ? -1 : 1)).map((e) => `<button data-env="${esc(e)}">${esc(ENV[e] || e)}</button>`).join(""));
  mark("[data-env]", (b) => b.dataset.env === s.env);
  $("#conn").className = `conn ${s.connected === true ? "ok" : s.connected === false ? "bad" : ""}`;
  $("#conn").title = s.address;
  $("#conn span").textContent = s.connected === true ? "Ligado" : s.connected === false ? `Sem ligação a ${s.address}` : "A ligar...";

  const p = s.publish, q = s.requests;
  const mode = s.modes.find((m) => m.id === s.mode);
  $("#mode-label").textContent = kafka ? "Repartição" : "Subscrição";
  set($("#modes"), s.modes.map((m) => `<button data-mode="${m.id}">${esc(m.name)}</button>`).join(""));
  mark("[data-mode]", (b) => b.dataset.mode === s.mode);
  mark("[data-commit]", (b) => b.dataset.commit === s.commit);
  $("#mode-text").textContent = mode.summary;
  $("#commit-box").hidden = !kafka;
  $("#delayed").hidden = !mode.allowsDelay;

  $("#publish").textContent = p.running ? "Parar" : "Publicar";
  $("#publish").classList.toggle("stop", p.running);
  mark("#rate button", (b) => Number(b.dataset.ms) === p.intervalMs);
  set($("#sent"), `${count(p.sent, "mensagem enviada", "mensagens enviadas")}${p.deadLetters ? `, <span class="warn">${n(p.deadLetters)} na fila de erros</span>` : ""}`);
  now("#pub-legend", p.legend);
  for (const g of ["monitorizacao", "avarias"]) renderApp(g, groupSummary(p.groups.find((x) => x.name === g)));

  $("#request").textContent = q.running ? "Parar" : "Enviar pedidos";
  $("#request").classList.toggle("stop", q.running);
  now("#req-legend", q.legend);
  const answered = [];
  if (q.ok) answered.push(count(q.ok, "resposta", "respostas"));
  if (q.errors) answered.push(`<span class="warn">${count(q.errors, "erro", "erros")}</span>`);
  if (q.timeouts) answered.push(`<span class="bad">${n(q.timeouts)} sem resposta</span>`);
  set($("#answered"), answered.join(", "));
  renderApp("lotes", "");
  set($("#req-results"), !q.last.length ? "" : `<table><thead><tr><th>Lote</th><th>Resposta</th><th>De</th><th class="num">Tempo</th></tr></thead><tbody>${q.last.map(result).join("")}</tbody></table>`);
  set($("#log-body"), s.log.map((e) => `<div class="${e.tone}"><span>${e.time}</span><b>${esc(e.who)}</b><span>${esc(e.text)}</span></div>`).join(""));
}

/* ---------- ações ---------- */

function action(b) {
  const d = b.dataset;
  if (d.env) {
    const busy = state.instances.length > 0 || state.publish.running;
    if (d.env === state.env || (busy && !confirm(`Mudar para ${ENV[d.env] || d.env}? O que está a correr é parado.`))) return null;
    return post(`/api/env/${d.env}`);
  }
  if (d.mode) return d.mode === state.mode ? null : post(`/api/mode/${d.mode}`);
  if (d.commit) return d.commit === state.commit ? null : post(`/api/commit/${d.commit}`);
  if (d.ms) return post(`/api/rate/${d.ms}`);
  if (d.send) return post(`/api/send/${d.send}`);
  if (d.add) return post(`/api/add/${d.add}`);
  if (d.instance) return post(`/api/instance/${d.instance}/${d.action}?n=${d.n || 0}`);
  if (d.v) { mark("#req-timeout button", (x) => x === b); return null; }
  switch (b.id) {
    case "publish": return post(`/api/publish/${state.publish.running ? 0 : state.publish.intervalMs}`);
    case "rewind": return post("/api/rewind");
    case "reset": return post("/api/reset");
    case "request": return post(state.requests.running ? "/api/requests?count=0&timeout=0&invalid=false"
      : `/api/requests?count=${Number($("#req-count").value) || 10}&timeout=${$("#req-timeout .on").dataset.v}&invalid=${$("#req-invalid").checked}`);
    default: return null;
  }
}

document.addEventListener("click", async (ev) => {
  const b = ev.target.closest("button");
  if (!b || !state) return;
  const work = action(b);
  if (!work) return;
  b.classList.add("busy"); // vê-se logo que o clique contou
  b.disabled = true;
  try { await work; } finally { b.disabled = false; b.classList.remove("busy"); }
});
document.addEventListener("change", (ev) => {
  const name = ev.target.dataset.fail;
  if (name) post(`/api/instance/${name}/erro?n=${ev.target.checked ? 1 : 0}`);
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
