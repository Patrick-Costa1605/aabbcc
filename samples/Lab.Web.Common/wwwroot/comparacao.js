"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const n = (v) => Number(v).toLocaleString("pt-PT", { maximumFractionDigits: v >= 100 ? 0 : 1 });
const CHARTS = [
  ["debito", "Mensagens por segundo", "msg/s", "Mais é melhor. O mais depressa possível."],
  ["atraso_p50", "Atraso típico, pouca carga", "ms", "Menos é melhor. Metade chegou em menos do que isto."],
  ["atraso_p99", "Piores atrasos, pouca carga", "ms", "Menos é melhor. 99 em cada 100 chegaram em menos do que isto."],
  ["carga_p50", "Atraso típico, carga máxima", "ms", "Menos é melhor. Metade chegou em menos do que isto."],
  ["carga_p99", "Piores atrasos, carga máxima", "ms", "Menos é melhor. 99 em cada 100 chegaram em menos do que isto."],
  ["pedido_p50", "Pedido-resposta, tempo típico", "ms", "Menos é melhor. Do pedido até à resposta."],
  ["recuperacao_desligada", "Recuperar de instância desligada", "s", "Menos é melhor. Medido no Laboratório, em «Desligar de repente»."],
  ["recuperacao_bloqueada", "Recuperar de instância bloqueada", "s", "Menos é melhor. Medido no Laboratório, em «Bloquear»."],
];
let data = null;
let queue = [];
let starting = false;

function toast(text) {
  $("#toast").textContent = text;
  $("#toast").classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => $("#toast").classList.remove("show"), 5000);
}

function bar(name, r, max, unit) {
  const cls = name.toLowerCase();
  if (!r) return `<div class="bar ${cls}"><span>${name}</span><div class="track"><small>por medir</small></div></div>`;
  const tip = `${name}: ${n(r.value)} ${unit}\n${r.conditions}\nambiente ${r.env}, ${new Date(r.when).toLocaleString("pt-PT")}`;
  // A barra ocupa no máximo 50% para o valor caber sempre ao lado.
  return `<div class="bar ${cls}" title="${esc(tip)}"><span>${name}</span><div class="track"><i style="width:${(r.value / max) * 50}%"></i><span><b>${n(r.value)} ${unit}</b>${r.min === null ? "" : `<small>${n(r.min)} a ${n(r.max)}</small>`}</span></div></div>`;
}

function render(d) {
  data = d;
  const k = d.kafka, p = d.pulsar;
  const html = CHARTS.map(([key, title, unit, note]) => {
    const a = k.results[key], b = p.results[key];
    const max = Math.max(a?.value ?? 0, b?.value ?? 0) || 1;
    return `<section class="panel chart"><div><h3>${title}</h3><p>${note}</p></div><div>${bar("Kafka", a, max, unit)}${bar("Pulsar", b, max, unit)}</div></section>`;
  }).join("");
  if ($("#charts").dataset.html !== html) { $("#charts").dataset.html = html; $("#charts").innerHTML = html; }

  const running = k.status?.running ? ["Kafka", k.status] : p.status?.running ? ["Pulsar", p.status] : null;
  const failed = [["Kafka", k.status], ["Pulsar", p.status]].filter(([, s]) => s?.error).map(([name, s]) => `${name}: ${s.error}`);
  const envs = new Set([...Object.values(k.results), ...Object.values(p.results)].map((r) => r.env));
  const closed = [["Kafka", k.status], ["Pulsar", p.status]].filter(([, s]) => !s).map(([name]) => name);
  if (!running && (queue.length || starting)) { if (!starting) start(queue.shift()); return; }
  const [text, tone] = running ? [`A medir o ${running[0]}: ${running[1].step}. Demora cerca de 40 segundos por plataforma, e o Laboratório fica parado.`, "warn"]
    : failed.length ? [`Não correu até ao fim. ${failed.join(" ")}`, "bad"]
    : closed.length ? [`A aplicação ${closed.join(" e ")} não está aberta: só dá para medir a outra.`, "warn"]
    : envs.size > 1 ? ["Atenção: há resultados de ambientes diferentes. Volte a medir os dois no mesmo ambiente antes de comparar.", "warn"]
    : ["O mesmo teste nas duas plataformas, uma de cada vez. Medir repõe o Laboratório e usa o ambiente que lá estiver escolhido.", ""];
  $("#status").className = `legend ${tone}`;
  $("#status").textContent = text;
  document.querySelectorAll("button").forEach((b) => { b.disabled = !!running; });
}

async function start(platform) {
  starting = true;
  const r = await fetch(`/api/compare/${platform}`, { method: "POST" }).catch(() => null);
  if (!r?.ok) { queue = []; toast((await r?.json().catch(() => null))?.error || "Não foi possível começar."); }
  starting = false;
}

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  queue = b.id === "both" ? ["Kafka", "Pulsar"] : [b.dataset.measure];
  render(data);
});

(async function loop() {
  if (!starting) {
    try { render(await (await fetch("/api/compare")).json()); }
    catch { $("#status").className = "legend bad"; $("#status").textContent = "A aplicação não está a responder."; }
  }
  setTimeout(loop, 1000);
})();
