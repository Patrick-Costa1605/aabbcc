"use strict";

const ENV = { Teste: "Teste", Producao: "Produção" };
const APP = {
  monitorizacao: ["Monitorização da Fábrica", "recebida", "recebidas", "Mostra o que cada máquina está a fazer"],
  avarias: ["Alertas de Avaria", "recebida", "recebidas", "Avisa a equipa quando uma máquina pára"],
  lotes: ["Configuração de Lotes", "tratado", "tratados", "Responde com o programa, a temperatura e a força de cada lote"],
};
const KEY_COLOR = { "WB-07": "#C8553D", "DA-01": "#2A7F8E", "TST-02": "#6B5CA5", "WB-08": "#C08A1E", "WB-09": "#3F7D3A", "DA-03": "#B0487F" };
const STATE = { "a ligar": "a ligar", ativo: "ativa", "em espera": "em espera", recusada: "recusada", desligada: "desligada", bloqueada: "bloqueada" };
let state = null;

const n = (v) => Number(v).toLocaleString("pt-PT");
const count = (v, one, many) => `${n(v)} ${v === 1 ? one : many}`;
const alive = (i) => !["desligada", "bloqueada"].includes(i.status);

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

const act = (i, action, text, cls = "", value = "", title = "") =>
  `<button class="${cls}" data-instance="${esc(i.name)}" data-action="${action}" data-n="${value}" title="${esc(title)}">${text}</button>`;

function buttons(i) {
  if (!alive(i)) return act(i, "retirar", "Tirar da lista", "small");
  return act(i, "sair", "Sair", "small", "", "Sai de forma ordenada: avisa e passa o trabalho às outras")
    + act(i, "desligar", "Desligar de repente", "small danger", "", "O processo morre sem avisar ninguém")
    + act(i, "bloquear", "Bloquear", "small danger", "", "O processo fica ligado mas deixa de responder");
}

function numbers(i) {
  const [, one, many] = APP[i.group];
  const parts = [`<span><b>${n(i.count)}</b> ${i.count === 1 ? one : many}</span>`];
  if (i.partitions !== null) parts.unshift(i.partitions === "nenhuma" ? "<span>sem partições</span>" : `<span>${i.partitions.includes(",") ? "partições" : "partição"} <b>${esc(i.partitions)}</b></span>`);
  if (i.repeated) parts.push(`<span class="warn">${count(i.repeated, "repetida", "repetidas")}</span>`);
  if (i.errors) parts.push(`<span class="warn">${i.group === "lotes" ? `${n(i.errors)} com erro` : count(i.errors, "falha", "falhas")}</span>`);
  return parts.join("");
}

function detail(i) {
  if (i.group === "lotes") {
    if (!alive(i)) return "";
    const speed = [[0, "normal"], [1000, "1 s"], [4000, "4 s"]].map(([ms, t]) => act(i, "atraso", t, i.delayMs === ms ? "on" : "", ms)).join("");
    return `<span class="opt">Demora <span class="seg">${speed}</span></span>
      <label class="opt"><input type="checkbox" data-fail="${esc(i.name)}" ${i.failing ? "checked" : ""}> responde com erro</label>`;
  }
  if (!i.last.length) return `<span class="soft">${i.status === "em espera" ? "assume se a ativa falhar" : i.status === "recusada" ? "continua a tentar entrar" : alive(i) ? "à espera de mensagens" : ""}</span>`;
  return i.last.map((l) => {
    // "WB-07 #44 A produzir · p1@15": máquina, número, conteúdo e, no Kafka, partição e posição.
    const [, key, number, content, where] = l.text.match(/^(\S+) (\S+) (.*?)(?: · (\S+))?$/) || [null, l.text, "", "", ""];
    const tip = `Máquina: ${key}\nMensagem: ${number}\nConteúdo: ${content}${where ? `\nPartição e posição: ${where}` : ""}${l.repeated ? "\nJá tinha sido recebida" : ""}`;
    return `<span class="msg ${l.repeated ? "again" : ""}" title="${esc(tip)}"><i style="background:${KEY_COLOR[key] || "#8a919c"}"></i>${esc(key)} ${esc(number)} <em>${esc(content)}</em></span>`;
  }).join("");
}

// Cada zona da linha é atualizada à parte: os botões ficam quietos e nenhum clique se perde.
function renderApp(group, summary, list) {
  const box = $(`[data-group="${group}"]`);
  if (!box.firstChild) {
    box.innerHTML = `<div class="app-h"><h3 title="${APP[group][3]}">${APP[group][0]}</h3><span class="sum"></span><button class="btn" data-add="${group}">Juntar instância</button></div><div class="rows"></div><p class="none">${APP[group][3]}. Ainda sem instâncias.</p>`;
  }
  set(box.querySelector(".sum"), summary);
  box.querySelector(".none").hidden = list.length > 0;
  const rows = box.querySelector(".rows");
  const names = new Set(list.map((i) => i.name));
  [...rows.children].forEach((r) => names.has(r.dataset.name) || r.remove());
  for (const i of list) {
    let row = [...rows.children].find((r) => r.dataset.name === i.name);
    if (!row) {
      row = document.createElement("div");
      row.dataset.name = i.name;
      row.innerHTML = `<b class="name">${esc(i.name)}</b><span class="state"></span><span class="nums"></span><span class="acts"></span><div class="detail ${i.group === "lotes" ? "" : "msgs"}"></div>`;
      rows.appendChild(row);
    }
    const cls = `inst ${i.status.replace(" ", "-")}`;
    if (row.className !== cls) row.className = cls;
    set(row.querySelector(".state"), STATE[i.status] || esc(i.status));
    set(row.querySelector(".nums"), numbers(i));
    set(row.querySelector(".acts"), buttons(i));
    set(row.querySelector(".detail"), detail(i));
  }
}

function groupSummary(g, broker) {
  if (!g) return "";
  const parts = [`<b>${n(g.received)}</b> ${g.received === 1 ? "recebida" : "recebidas"}`,
    g.pending ? `<span class="${g.pending > 12 ? "bad" : ""}">${n(g.pending)} por tratar</span>` : "nada por tratar"];
  if (g.repeated) parts.push(`<span class="warn">${count(g.repeated, "repetida", "repetidas")}</span>`);
  if (g.outOfOrder) parts.push(`<span class="warn">${n(g.outOfOrder)} fora de ordem</span>`);
  if (g.failure) parts.push(`<span class="wait">${esc(g.failure.who)} falhou há ${n(g.failure.seconds)} s, o ${broker} ainda não passou o trabalho</span>`);
  return parts.join(", ");
}

/* ---------- página ---------- */

const figure = (label, value, note = "", cls = "") =>
  `<div class="${cls}"><span>${esc(label)}</span><b>${esc(value)}</b>${note ? `<small>${esc(note)}</small>` : ""}</div>`;

function now(sel, l) {
  const el = $(sel);
  el.className = `now ${l.tone}`;
  if (el.textContent !== l.text) el.textContent = l.text;
}

const mark = (sel, on) => document.querySelectorAll(sel).forEach((b) => {
  b.classList.toggle("on", on(b));
  b.setAttribute("aria-pressed", on(b));
});

function render(s) {
  state = s;
  const kafka = s.broker === "Kafka";
  document.body.dataset.platform = s.broker;
  document.title = `${s.broker} · Laboratório de mensagens`;
  document.querySelectorAll("[data-app]").forEach((a) => a.classList.toggle("on", a.dataset.app === s.broker));
  set($("#envs"), s.environments.slice().sort((a) => (a === "Teste" ? -1 : 1)).map((e) => `<button data-env="${esc(e)}">${esc(ENV[e] || e)}</button>`).join(""));
  mark("[data-env]", (b) => b.dataset.env === s.env);
  $("#conn").className = `conn ${s.connected === true ? "ok" : s.connected === false ? "bad" : ""}`;
  $("#conn span").textContent = s.connected === true ? `Ligado a ${s.address}` : s.connected === false ? `Sem ligação a ${s.address}` : "A verificar...";

  $("#mode-label").textContent = kafka ? "Repartição" : "Subscrição";
  set($("#modes"), s.modes.map((m) => `<button data-mode="${m.id}">${esc(m.name)}</button>`).join(""));
  mark("[data-mode]", (b) => b.dataset.mode === s.mode);
  mark("[data-commit]", (b) => b.dataset.commit === s.commit);
  const mode = s.modes.find((m) => m.id === s.mode);
  $("#mode-text").textContent = mode.summary;
  $("#commit-box").hidden = !kafka;
  $("#delayed").hidden = !mode.allowsDelay;

  const p = s.publish, q = s.requests;
  const of = (g) => s.instances.filter((i) => i.group === g);
  $("#publish").textContent = p.running ? "Parar" : "Publicar";
  $("#publish").classList.toggle("stop", p.running);
  mark("#rate button", (b) => Number(b.dataset.ms) === p.intervalMs);
  now("#pub-legend", p.legend);
  set($("#pub-stats"), figure("Enviadas", n(p.sent), kafka ? `partições 0, 1 e 2: ${p.lanes.map(n).join(", ")}` : "")
    + figure("Na fila de erros", n(p.deadLetters), "", p.deadLetters ? "bad" : "")
    + figure("Do envio até ficar tratada", p.delay === null ? "–" : `${n(p.delay)} ms`, "inclui 0,2 s de trabalho simulado"));
  // No arranque há um só passo óbvio: montar o exemplo.
  const empty = s.instances.length === 0 && !p.sent && !mounting;
  $("#pub-start").hidden = !empty;
  $("#pub-stats").hidden = empty;
  $("#publish").classList.toggle("primary", !empty);
  $("#request").classList.toggle("primary", !empty);
  for (const g of ["monitorizacao", "avarias"]) renderApp(g, groupSummary(p.groups.find((x) => x.name === g), s.broker), of(g));

  $("#request").textContent = q.running ? "Parar" : "Enviar pedidos";
  $("#request").classList.toggle("stop", q.running);
  now("#req-legend", q.legend);
  set($("#req-stats"), figure("Com resposta", n(q.ok)) + figure("Com erro", n(q.errors), "", q.errors ? "warn" : "")
    + figure("Sem resposta", n(q.timeouts), "", q.timeouts ? "bad" : "")
    + figure("Tempo típico", q.p50 === null ? "–" : `${n(q.p50)} ms`, q.p95 === null ? "" : `95% até ${n(q.p95)} ms`));
  renderApp("lotes", "", of("lotes"));
  const label = { ok: "resposta", erro: "erro", "sem-resposta": "sem resposta" };
  set($("#req-results"), !q.last.length ? "" : `<table><thead><tr><th>Hora</th><th>Lote</th><th>Resultado</th><th class="num">Tempo</th><th>Resposta</th></tr></thead><tbody>${
    q.last.map((r) => `<tr class="${r.status}"><td>${r.time}</td><td>${esc(r.body)}</td><td>${label[r.status]}</td><td class="num">${n(r.ms)} ms</td><td title="${esc(r.detail)}">${esc(r.detail)}</td></tr>`).join("")}</tbody></table>`);

  $("#log-last").textContent = s.log.length ? `${s.log[0].time} ${s.log[0].who} ${s.log[0].text}` : "";
  set($("#log-body"), s.log.map((e) => `<div class="${e.tone}"><span>${e.time}</span><b>${esc(e.who)}</b><span>${esc(e.text)}</span></div>`).join(""));
}

/* ---------- ações ---------- */

let mounting = false;
async function example() {
  mounting = true;
  $("#pub-start").hidden = true;
  let ok = true;
  for (const url of ["add/monitorizacao", "add/monitorizacao", "add/avarias", "add/lotes", "add/lotes", `publish/${state.publish.intervalMs}`]) ok = ok && await post(`/api/${url}`);
  mounting = false;
  refresh();
}

function requests() {
  if (state.requests.running) return post("/api/requests?count=0&timeout=0&invalid=false");
  return post(`/api/requests?count=${Number($("#req-count").value) || 10}&timeout=${$("#req-timeout .on").dataset.v}&invalid=${$("#req-invalid").checked}`);
}

function action(b) {
  const d = b.dataset;
  if (d.env) {
    const busy = state.instances.length > 0 || state.publish.running;
    if (d.env === state.env || (busy && !confirm(`Mudar para ${ENV[d.env] || d.env}? As instâncias e os envios em curso são parados.`))) return null;
    return post(`/api/env/${d.env}`);
  }
  if (d.mode) return d.mode === state.mode ? null : post(`/api/mode/${d.mode}`);
  if (d.commit) return d.commit === state.commit ? null : post(`/api/commit/${d.commit}`);
  if (d.ms) return post(`/api/rate/${d.ms}`);
  if (d.send) return post(`/api/send/${d.send}`);
  if (d.add) return post(`/api/add/${d.add}`);
  if (d.instance) return post(`/api/instance/${d.instance}/${d.action}?n=${d.n || 0}`);
  if (d.v) { mark("#req-timeout button", (x) => x === b); return null; }
  if (b.id === "example") return example();
  if (b.id === "publish") return post(`/api/publish/${state.publish.running ? 0 : state.publish.intervalMs}`);
  if (b.id === "rewind") return post("/api/rewind");
  if (b.id === "reset") return post("/api/reset");
  if (b.id === "request") return requests();
  return null;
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
