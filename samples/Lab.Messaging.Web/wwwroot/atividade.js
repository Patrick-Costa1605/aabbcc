"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const ENV_LABEL = { Teste: "Teste", Producao: "Produção" };
const GROUP_LABEL = { painel: "Painel de estado", qualidade: "Qualidade", receitas: "Serviço de receitas" };
const KIND_LABEL = {
  lab: "Laboratório", envio: "Envio", grupo: "Grupo", falha: "Falha", medida: "Tempo",
  repetida: "Repetida", erro: "Erro", instancia: "Instância",
};
const COMMIT_LABEL = { auto: "confirma a cada 5 s", mensagem: "confirma cada mensagem" };
const MAX_EVENTS = 5000;

let events = [];      // do mais antigo para o mais recente
let lastId = 0;
let data = null;      // última resposta do servidor
let filter = "";
let dirty = true;

const envName = (e) => ENV_LABEL[e] || e;
const secs = (n) => `${n.toFixed(1).replace(".", ",")} s`;

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 3500);
}

// ------------------------------------------------------------------ dados

async function poll() {
  try {
    const r = await fetch(`/api/activity?after=${lastId}`);
    if (!r.ok) throw new Error();
    const d = await r.json();
    if (d.lastId < lastId) {
      // A interface foi reiniciada: recomeça o histórico.
      events = [];
      lastId = 0;
      return poll();
    }
    data = d;
    if (d.events.length) {
      events.push(...d.events);
      if (events.length > MAX_EVENTS) events = events.slice(-MAX_EVENTS);
      lastId = events[events.length - 1].id;
      dirty = true;
    }
    $("#conn").className = "conn ok";
    $("#conn span").textContent = `Interface ligada · ${d.bootstrap}`;
    render();
  } catch {
    $("#conn").className = "conn bad";
    $("#conn span").textContent = "A aplicação não está a responder";
  }
}

// ------------------------------------------------------------------ desenho

function visible() {
  const kinds = filter ? filter.split(",") : null;
  const q = $("#search").value.trim().toLowerCase();
  return events.filter((e) =>
    (!kinds || kinds.includes(e.kind)) &&
    (!q || `${e.who} ${e.text}`.toLowerCase().includes(q)));
}

function render() {
  if (!data) return;
  const prod = data.env.toLowerCase() === "producao";
  $("#top").classList.toggle("prod", prod);
  const env = $("#env-label");
  env.textContent = `Ambiente: ${envName(data.env)}`;
  env.classList.toggle("prod", prod);

  if (dirty) {
    renderRows();
    dirty = false;
  }
  renderMeasures();
  renderSummary();
}

function renderRows() {
  const list = visible();
  $("#count").textContent = `${list.length} de ${events.length} eventos`;
  const body = $("#rows");
  body.innerHTML = list.length === 0
    ? `<div class="empty">${events.length ? "Nenhum evento com este filtro." : "Ainda sem atividade."}</div>`
    : list.map((e) => `
      <div class="ev ${esc(e.kind)}">
        <span class="t">${esc(e.time)}</span>
        <span class="env ${e.env.toLowerCase() === "producao" ? "prod" : ""}">${esc(envName(e.env))}</span>
        <span class="who">${esc(e.who)}</span>
        <span class="txt"><i class="k ${esc(e.kind)}" title="${esc(KIND_LABEL[e.kind] || e.kind)}"></i>${esc(e.text)}</span>
      </div>`).join("");
  if ($("#follow").checked) body.scrollTop = body.scrollHeight;
}

function renderMeasures() {
  const m = data.measures;
  if (!m.length) {
    $("#measures").innerHTML = `<div class="empty">Ainda sem medições. Use Sair ou Desligar de repente com outra instância no mesmo grupo.</div>`;
    return;
  }
  const avg = (reason) => {
    const l = m.filter((x) => x.reason === reason);
    return l.length ? `${secs(l.reduce((n, x) => n + x.seconds, 0) / l.length)} (${l.length})` : "–";
  };
  $("#measures").innerHTML = `
    <div class="m-avg"><span>Média depois de <b>Sair</b>: ${avg("saída")}</span><span>Média depois de <b>falha súbita</b>: ${avg("falha")}</span></div>
    <div class="m-row m-h"><span>Hora</span><span>Grupo</span><span>Quem saiu</span><span>Quem assumiu</span><span>Tempo</span></div>
    ${m.slice().reverse().map((x) => `
      <div class="m-row ${x.reason === "falha" ? "bad" : "ok"}">
        <span class="t">${esc(x.time)}</span>
        <span>${esc(GROUP_LABEL[x.group] || x.group)}</span>
        <span>${esc(x.from)} · ${x.reason === "falha" ? "falha súbita" : "saída"}</span>
        <span>${esc(x.to)} · p${esc(x.partitions)}</span>
        <b>${secs(x.seconds)}</b>
      </div>`).join("")}`;
}

function renderSummary() {
  const p = data.publisher;
  const q = data.requests;
  const groups = Object.entries(p.groups);
  $("#summary").innerHTML = `
    <div class="kv"><span>Ambiente</span><b>${esc(envName(data.env))} (${esc(data.bootstrap)})</b></div>
    <div class="kv"><span>Novas instâncias de leitura</span><b>${esc(COMMIT_LABEL[data.commitMode] || data.commitMode)}</b></div>
    <div class="kv"><span>Plataforma</span><b>${esc(data.broker)}</b></div>
    <div class="kv"><span>Mensagens enviadas</span><b>${p.sent}</b></div>
    <div class="kv"><span>Latência (mediana / 95%)</span><b>${p.latencyP50 ?? "–"} / ${p.latencyP95 ?? "–"} ms</b></div>
    <div class="kv"><span>Fila de erros</span><b>${p.deadLettered}</b></div>
    ${groups.map(([g, x]) => `
      <div class="kv"><span>${esc(GROUP_LABEL[g] || g)}</span>
        <b>${x.received} recebidas · <em class="${x.duplicates ? "warn" : ""}">${x.duplicates} repetidas</em>${x.failed ? ` · <em class="bad">${x.failed} na fila de erros</em>` : ""}${x.received + x.failed < p.sent ? ` · <em class="bad">faltam ${p.sent - x.received - x.failed}</em>` : ""}</b></div>`).join("")}
    <div class="kv"><span>Pedidos</span><b>${q.ok} com resposta · ${q.errors} com erro · ${q.timeouts} sem resposta</b></div>
    <p class="hint">Os contadores voltam a zero com Repor; o histórico de atividade mantém-se.</p>`;
}

// ------------------------------------------------------------------ guardar

function pad(n) { return String(n).padStart(2, "0"); }

function save() {
  if (!data) return;
  const now = new Date();
  const stamp = `${now.getFullYear()}${pad(now.getMonth() + 1)}${pad(now.getDate())}_${pad(now.getHours())}${pad(now.getMinutes())}${pad(now.getSeconds())}`;
  const p = data.publisher;
  const q = data.requests;
  const lines = [
    `Laboratório de mensagens (${data.broker}) · registo de atividade`,
    `Guardado em: ${now.toLocaleString("pt-PT")}`,
    `Ambiente atual: ${envName(data.env)} (${data.bootstrap})`,
    `Novas instâncias de leitura: ${COMMIT_LABEL[data.commitMode] || data.commitMode}`,
    "",
    "== Resumo (desde o último Repor) ==",
    `Mensagens enviadas: ${p.sent}${p.errors ? ` (${p.errors} falharam)` : ""}`,
    ...Object.entries(p.groups).map(([g, x]) =>
      `${GROUP_LABEL[g] || g}: ${x.received} recebidas, ${x.duplicates} repetidas${x.failed ? `, ${x.failed} na fila de erros` : ""}${x.received + x.failed < p.sent ? `, faltam ${p.sent - x.received - x.failed}` : ""}`),
    `Pedidos: ${q.ok} com resposta, ${q.errors} com erro, ${q.timeouts} sem resposta`,
    `Latência publicação (mediana / 95%): ${p.latencyP50 ?? "–"} / ${p.latencyP95 ?? "–"} ms`,
    `Latência pedido-resposta (mediana / 95%): ${q.p50 ?? "–"} / ${q.p95 ?? "–"} ms`,
    `Fila de erros: ${p.deadLettered}`,
    "",
    "== Tempo até outra instância assumir ==",
    ...(data.measures.length
      ? data.measures.map((x) => `${x.time}  ${envName(x.env)}  ${GROUP_LABEL[x.group] || x.group}: ${x.from} (${x.reason === "falha" ? "falha súbita" : "saída"}) -> ${x.to}, partições ${x.partitions}, ${secs(x.seconds)}`)
      : ["(sem medições)"]),
    "",
    `== Eventos (${events.length}) ==`,
    ...events.map((e) => `${e.time}  ${envName(e.env).padEnd(8)}  ${(KIND_LABEL[e.kind] || e.kind).padEnd(10)}  ${e.who.padEnd(12)}  ${e.text}`),
  ];
  const blob = new Blob(["\uFEFF" + lines.join("\r\n")], { type: "text/plain;charset=utf-8" });
  const a = document.createElement("a");
  a.href = URL.createObjectURL(blob);
  a.download = `atividade_${data.broker}_${data.env}_${stamp}.txt`;
  document.body.appendChild(a);
  a.click();
  a.remove();
  setTimeout(() => URL.revokeObjectURL(a.href), 1000);
  toast(`Guardado: ${a.download}`);
}

// ------------------------------------------------------------------ ações

$("#filters").addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  $("#filters").querySelectorAll("button").forEach((x) => x.classList.toggle("on", x === b));
  filter = b.dataset.f;
  dirty = true;
  render();
});
$("#search").addEventListener("input", () => { dirty = true; render(); });
$("#follow").addEventListener("change", () => { dirty = true; render(); });
$("#save").onclick = save;

// Deixa de seguir quando o utilizador sobe na lista para ler.
$("#rows").addEventListener("wheel", (ev) => {
  if (ev.deltaY < 0 && $("#follow").checked) $("#follow").checked = false;
});

poll();
setInterval(poll, 1000);
