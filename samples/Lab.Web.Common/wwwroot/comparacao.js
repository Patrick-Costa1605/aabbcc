"use strict";

const NAMES = ["Kafka", "Pulsar"];
const NOTICE_MS = 100; // abaixo disto, uma pessoa não dá pela espera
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

/** Quem ganha e por quanto. Diferenças pequenas mudam de uma medição para outra: contam como empate. */
function compare(key, moreIsBetter) {
  const [k, p] = both(key);
  const [a, b] = NAMES.map((name) => data[name.toLowerCase()].results[key]);
  const overlap = a.min !== null && b.min !== null && a.min <= b.max && b.min <= a.max;
  const ratio = Math.max(k, p) / Math.max(Math.min(k, p), 0.001);
  const winner = (k > p) === moreIsBetter ? 0 : 1;
  return { tie: ratio < 1.25 || overlap, winner: NAMES[winner] };
}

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

/* ---------- as três perguntas ---------- */

// O cursor anda de 10 a 10 000 máquinas em passos cada vez maiores.
function machines() {
  const v = 10 ** (1 + ($("#machines").value / 100) * 3);
  const step = 10 ** Math.floor(Math.log10(v));
  return Math.round(v / (step / 10)) * (step / 10);
}

function volume() {
  const count = machines();
  const need = count * Math.max(Number($("#per").value) || 0, 0);
  $("#machines-out").textContent = num(count, 0);
  if (!known("debito")) { $("#volume-answer").textContent = "Carregue em Medir para saber."; }
  else {
    const short = NAMES.filter((name) => value(name, "debito") < need);
    $("#volume-answer").innerHTML = `São ${num(need, 0)} mensagens por segundo. ` + (short.length === 0
      ? (Math.max(...both("debito").map((v) => need / v)) > 0.7 ? "Os dois aguentam, mas com pouca folga." : "Os dois aguentam com folga.")
      : short.length === 2 ? "Neste ambiente, nenhum dos dois aguenta." : `Neste ambiente, só o ${NAMES.find((x) => !short.includes(x))} aguenta.`);
  }
  set($("#volume"), `<div class="set"><h3>Capacidade usada</h3><div>${NAMES.map((name) => {
    const max = value(name, "debito");
    if (!max) return bar(name);
    const used = need / max;
    const text = used > 1 ? "não chega" : used < 0.01 ? "menos de 1%" : `${num(used * 100, 0)}%`;
    return `<div class="bar gauge ${name.toLowerCase()} ${used > 1 ? "over" : ""}"><span>${name}</span><div class="track"><u><i style="width:${Math.min(used, 1) * 100}%"></i></u><b>${text}</b><small>máximo ${round(max)} por segundo</small></div></div>`;
  }).join("")}</div></div>`);
}

function time() {
  const rows = [["Mensagem, num dia normal", "atraso_p50"], ["Pergunta e resposta", "pedido_p50"], ["As mais lentas, com tudo no máximo", "carga_p99"]];
  const all = rows.flatMap(([, key]) => both(key)).filter((v) => v !== undefined);
  if (!all.length) $("#time-answer").textContent = "Carregue em Medir para saber.";
  else if (known("atraso_p50")) {
    const c = compare("atraso_p50", false);
    const worst = Math.max(...all);
    $("#time-answer").textContent = `${c.tie ? "Demoram praticamente o mesmo" : `O ${c.winner} é mais rápido`}${worst < NOTICE_MS ? (c.tie ? ", e nenhuma pessoa daria pela espera." : ", mas nenhuma pessoa daria pela diferença.") : ". Nos piores casos, a espera já se nota."}`;
  }
  const max = Math.max(NOTICE_MS, ...all);
  set($("#time"), rows.map(([title, key]) => group(title, key, max, ms)).join("")
    + `<div class="set axis"><span></span><div class="bar"><span></span><div class="track"><em style="left:${(NOTICE_MS / max) * 78}%">${NOTICE_MS} ms: uma pessoa começa a notar</em></div></div></div>`);
}

function failure() {
  const off = "recuperacao_desligada", stuck = "recuperacao_bloqueada";
  const text = [];
  if (known(off)) { const c = compare(off, false); text.push(c.tie ? "Se o programa se desliga, demoram o mesmo." : `Se o programa se desliga, o ${c.winner} é mais rápido.`); }
  if (known(stuck)) { const c = compare(stuck, false); text.push(c.tie ? "Se bloqueia, demoram o mesmo." : `Se bloqueia, o ${c.winner} é mais rápido.`); }
  $("#fail-answer").textContent = text.length ? `${text.join(" ")} Entretanto as mensagens esperam, mas não se perdem.` : "Carregue em Medir para saber.";
  const max = Math.max(1, ...[...both(off), ...both(stuck)].filter((v) => v !== undefined));
  set($("#fail"), group("Desligou-se", off, max, secs) + group("Bloqueou", stuck, max, secs));
}

function headline() {
  if (!known("debito")) return "Kafka e Pulsar, lado a lado";
  const need = machines() * Math.max(Number($("#per").value) || 0, 0);
  const enough = NAMES.filter((name) => value(name, "debito") >= need);
  const first = enough.length === 2 ? "Os dois aguentam este volume." : enough.length ? `Só o ${enough[0]} aguenta este volume.` : "Nenhum aguenta este volume.";
  if (enough.length < 2 || !known("recuperacao_desligada") || !known("recuperacao_bloqueada")) return first;
  const a = compare("recuperacao_desligada", false), b = compare("recuperacao_bloqueada", false);
  if (a.tie && b.tie) return first;
  return !a.tie && !b.tie && a.winner === b.winner ? `${first} O ${a.winner} recupera melhor das falhas.` : `${first} A diferença está nas falhas.`;
}

function numbers() {
  const rows = [["Mensagens por segundo, no máximo", "debito", (v) => num(v, 0)], ["Mensagem, metade chega em menos de", "atraso_p50", ms], ["Mensagem, 99% chegam em menos de", "atraso_p99", ms],
    ["Em carga máxima, metade chega em menos de", "carga_p50", ms], ["Em carga máxima, 99% chegam em menos de", "carga_p99", ms],
    ["Pedido e resposta, metade em menos de", "pedido_p50", ms], ["Pedido e resposta, 95% em menos de", "pedido_p95", ms],
    ["Programa desligado", "recuperacao_desligada", secs], ["Programa bloqueado", "recuperacao_bloqueada", secs]];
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
    : when ? `Medido a ${new Date(when).toLocaleString("pt-PT", { day: "numeric", month: "long", hour: "2-digit", minute: "2-digit" })}` : "Demora cerca de 3 minutos";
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
for (const id of ["#machines", "#per"]) $(id).addEventListener("input", () => { if (data) { volume(); $("#headline").textContent = headline(); } });

(async function loop() {
  if (!starting) {
    try {
      data = await (await fetch("/api/compare")).json();
      document.body.dataset.platform = data.here;
      $("#headline").textContent = headline();
      volume(); time(); failure(); numbers(); status();
    } catch { $("#status").className = "bad"; $("#status").textContent = "A aplicação não está a responder."; }
  }
  setTimeout(loop, 1000);
})();
