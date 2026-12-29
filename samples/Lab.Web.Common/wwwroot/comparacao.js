"use strict";

const NAMES = ["Kafka", "Pulsar"];
const date = (v) => new Date(v).toLocaleString("pt-PT", { day: "numeric", month: "long", hour: "2-digit", minute: "2-digit" });
const num = (v, digits = 1) => Number(v).toLocaleString("pt-PT", { maximumFractionDigits: digits });
const round = (v) => num(v >= 10000 ? Math.round(v / 1000) * 1000 : v, 0);
const secs = (v) => `${num(v, v < 10 ? 1 : 0)} s`;
const ms = (v) => `${num(v, v < 10 ? 1 : 0)} ms`;
let data = null;
let queue = [];
let starting = false;

const value = (name, key) => data[name.toLowerCase()].results[key]?.value;
const both = (key) => NAMES.map((name) => value(name, key));
const known = (key) => both(key).every((v) => v !== undefined);

function bar(name, share, label, tip = "") {
  if (label === undefined) return `<div class="bar"><span>${name}</span><div class="track"><small>por medir</small></div></div>`;
  return `<div class="bar ${name.toLowerCase()}" title="${esc(tip)}"><span>${name}</span><div class="track"><i style="width:${Math.min(share, 1) * 78}%"></i><b>${label}</b></div></div>`;
}

function group(title, key, max, format) {
  return `<div class="set"><h3>${title}</h3><div>${NAMES.map((name) => {
    const v = value(name, key);
    return bar(name, v / max, v === undefined ? undefined : format(v), data[name.toLowerCase()].results[key]?.conditions);
  }).join("")}</div></div>`;
}

/* ---------- resultados medidos ---------- */

function volume() {
  const need = Math.max(Number($("#machines").value) || 0, 0) * Math.max(Number($("#per").value) || 0, 0);
  if (!known("debito")) $("#volume-answer").textContent = "Carregue em Medir para saber.";
  else {
    const short = NAMES.filter((name) => value(name, "debito") < need);
    $("#volume-answer").textContent = `${num(need, 0)} mensagens por segundo: ` + (short.length === 0 ? "dentro do máximo que ambos atingiram neste teste."
      : short.length === 2 ? "acima do máximo que ambos atingiram neste teste." : `acima do máximo do ${short[0]} neste teste.`);
  }
  set($("#volume"), `<div class="set"><h3>Capacidade usada</h3><div>${NAMES.map((name) => {
    const max = value(name, "debito");
    if (!max) return bar(name);
    const used = need / max;
    const text = used > 1 ? "não chega" : used < 0.01 ? "menos de 1%" : `${num(used * 100, 0)}%`;
    return `<div class="bar gauge ${name.toLowerCase()} ${used > 1 ? "over" : ""}"><span>${name}</span><div class="track"><u><i style="width:${Math.min(used, 1) * 100}%"></i></u><b>${text}</b><small>máximo ${round(max)}/s</small></div></div>`;
  }).join("")}</div></div>`);
}

function time() {
  const rows = [["Metade chega em menos de", "atraso_p50"], ["Pedido e resposta, metade", "pedido_p50"], ["Em carga máxima, 99% chegam em menos de", "carga_p99"]];
  const all = rows.flatMap(([, key]) => both(key)).filter((v) => v !== undefined);
  const lower = (name, other) => rows.every(([, key]) => value(name, key) < value(other, key));
  $("#time-answer").textContent = !rows.every(([, key]) => known(key)) ? "Carregue em Medir para saber."
    : lower("Kafka", "Pulsar") ? "Nestes testes, o Kafka teve os atrasos mais baixos."
    : lower("Pulsar", "Kafka") ? "Nestes testes, o Pulsar teve os atrasos mais baixos."
    : "Nestes testes, depende da situação.";
  const max = Math.max(1, ...all);
  set($("#time"), rows.map(([title, key]) => group(title, key, max, ms)).join(""));
}

function failure() {
  const off = "recuperacao_desligada";
  $("#off-answer").textContent = known(off) ? "Tempo até outra instância assumir o trabalho." : "Carregue em Medir para saber.";
  set($("#off"), group("", off, Math.max(1, ...both(off).filter((v) => v !== undefined)), secs));
  document.querySelectorAll(".val").forEach((e) => {
    const v = value(e.dataset.of, e.dataset.key);
    e.textContent = v === undefined ? "por medir" : secs(v);
  });
}

function numbers() {
  const rows = [["Mensagens por segundo, no máximo", "debito", (v) => num(v, 0)], ["Mensagem, metade chega em menos de", "atraso_p50", ms], ["Mensagem, 99% chegam em menos de", "atraso_p99", ms],
    ["Em carga máxima, metade chega em menos de", "carga_p50", ms], ["Em carga máxima, 99% chegam em menos de", "carga_p99", ms],
    ["Pedido e resposta, metade em menos de", "pedido_p50", ms], ["Pedido e resposta, 95% em menos de", "pedido_p95", ms],
    ["Programa desligado", "recuperacao_desligada", secs], ["Programa bloqueado (prazos diferentes)", "recuperacao_bloqueada", secs]];
  const cell = (name, key, f) => {
    const r = data[name.toLowerCase()].results[key];
    return r ? `<td>${f(r.value)}${r.min === null ? "" : ` <small>(${f(r.min)} a ${f(r.max)})</small>`}</td>` : "<td>por medir</td>";
  };
  const how = (key) => esc(NAMES.map((x) => data[x.toLowerCase()].results[key]).find(Boolean)?.conditions ?? "");
  set($("#numbers"), `<table class="diff"><tr><th></th><th>Kafka</th><th>Pulsar</th><th>Teste</th></tr>${rows.map(([t, key, f]) => `<tr><td>${t}</td>${NAMES.map((x) => cell(x, key, f)).join("")}<td class="soft">${key.startsWith("recup") ? "1 medição" : how(key)}</td></tr>`).join("")}</table>`);
}

/* ---------- medir ---------- */

function status() {
  const s = NAMES.map((name) => [name, data[name.toLowerCase()].status]);
  const running = s.filter(([, x]) => x?.running);
  if (!running.length && queue.length && !starting) start(queue.shift());
  const busy = running.length > 0 || queue.length > 0 || starting;
  const closed = s.filter(([, x]) => !x).map(([name]) => name);
  const failed = s.filter(([, x]) => x?.error).map(([name, x]) => `${name}: ${x.error}`);
  const envs = new Set(NAMES.flatMap((x) => Object.values(data[x.toLowerCase()].results).map((r) => r.env)));
  const when = Math.max(0, ...NAMES.flatMap((x) => Object.values(data[x.toLowerCase()].results).map((r) => +new Date(r.when))));
  $("#measure").disabled = busy || !data;
  $("#measure").textContent = busy ? "A medir..." : "Medir";
  $("#status").className = failed.length || closed.length || envs.size > 1 ? "warn" : "soft";
  $("#status").textContent = running.length ? running.map(([name, x]) => `${name}: ${x.step}`).join(" · ")
    : busy ? "A preparar..."
    : failed.length ? `Não terminou. ${failed.join(" ")}`
    : closed.length ? `A aplicação ${closed.join(" e ")} está fechada: abra-a para medir.`
    : envs.size > 1 ? "Há valores de ambientes diferentes. Meça de novo."
    : when ? `Medido a ${date(when)}` : "Demora cerca de 3 minutos";
  $("#when").textContent = when ? `Medido a ${date(when)}, neste computador.` : "Ainda não há medições neste computador. Carregue em Medir.";
}

async function start(step) {
  starting = true;
  for (const url of step) {
    const r = await fetch(url, { method: "POST" }).catch(() => null);
    if (!r?.ok) { queue = []; toast((await r?.json().catch(() => null))?.error || "Não foi possível começar."); }
  }
  starting = false;
}

$("#measure").addEventListener("click", () => {
  if (NAMES.some((name) => !data?.[name.toLowerCase()].status)) { toast("Abra as duas aplicações, Kafka e Pulsar, para as comparar."); return; }
  // Desempenho: um de cada vez, para não disputarem a máquina. Falhas: ao mesmo tempo, é quase só esperar.
  queue = [["/api/compare/Kafka"], ["/api/compare/Pulsar"], NAMES.map((name) => `/api/compare/${name}?falhas=true`)];
  status();
});
for (const id of ["#machines", "#per"]) $(id).addEventListener("input", () => data && volume());

/* ---------- um bloco de cada vez, para apresentar ---------- */
const TABS = [...document.querySelectorAll("[data-go]")].map((b) => b.dataset.go);
let tab = TABS.includes(location.hash.slice(1)) ? location.hash.slice(1) : TABS[0];
function show(next) {
  tab = next;
  history.replaceState(null, "", `#${tab}`);
  document.querySelectorAll("[data-tab]").forEach((s) => { s.hidden = s.dataset.tab !== tab; });
  document.querySelectorAll("[data-go]").forEach((b) => { b.classList.toggle("on", b.dataset.go === tab); b.setAttribute("aria-pressed", b.dataset.go === tab); });
}
document.addEventListener("click", (ev) => { const b = ev.target.closest("[data-go]"); if (b) show(b.dataset.go); });
document.addEventListener("keydown", (ev) => {
  if (ev.altKey || ev.ctrlKey || ev.metaKey || ev.target.closest("input, summary")) return;
  const step = { ArrowRight: 1, PageDown: 1, ArrowLeft: -1, PageUp: -1 }[ev.key];
  const next = step && TABS[TABS.indexOf(tab) + step];
  if (next) { ev.preventDefault(); show(next); }
});
show(tab);

(async function loop() {
  if (!starting) {
    try {
      data = await (await fetch("/api/compare")).json();
      document.body.dataset.platform = data.here;
      volume(); time(); failure(); numbers(); status();
    } catch { $("#status").className = "bad"; $("#status").textContent = "A aplicação não está a responder."; }
  }
  setTimeout(loop, 1000);
})();
