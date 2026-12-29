"use strict";

const n = (v) => Number(v).toLocaleString("pt-PT", { maximumFractionDigits: v >= 100 ? 0 : 1 });
const METRICS = [
  ["Velocidade", "mais é melhor", [
    ["debito", "Mensagens por segundo", "msg/s", "A enviar o mais depressa possível"]]],
  ["Atraso", "menos é melhor", [
    ["atraso_p50", "Com pouca carga, típico", "ms", "Metade das mensagens chegou em menos do que isto"],
    ["atraso_p99", "Com pouca carga, os piores", "ms", "99 em cada 100 chegaram em menos do que isto"],
    ["carga_p50", "Na carga máxima, típico", "ms", "Metade das mensagens chegou em menos do que isto"],
    ["carga_p99", "Na carga máxima, os piores", "ms", "99 em cada 100 chegaram em menos do que isto"],
    ["pedido_p50", "Pedido-resposta, típico", "ms", "Do pedido até à resposta"]]],
  ["Recuperar de uma falha", "menos é melhor", [
    ["recuperacao_desligada", "Instância desligada de repente", "s", "Medido quando carrega em «Desligar de repente»"],
    ["recuperacao_bloqueada", "Instância bloqueada", "s", "Medido quando carrega em «Bloquear»"]]],
];
let data = null;
let queue = [];
let starting = false;

function bar(name, r, max, unit) {
  const cls = name.toLowerCase();
  if (!r) return `<div class="bar ${cls}"><span>${name}</span><div class="track"><small>por medir</small></div></div>`;
  const tip = `${name}: ${n(r.value)} ${unit}\n${r.conditions}\nambiente ${r.env}, ${new Date(r.when).toLocaleString("pt-PT")}`;
  // A barra ocupa no máximo 65% para o valor caber sempre ao lado.
  return `<div class="bar ${cls}" title="${esc(tip)}"><span>${name}</span><div class="track"><i style="width:${(r.value / max) * 65}%"></i><span><b>${n(r.value)} ${unit}</b>${r.min === null ? "" : `<small>${n(r.min)} a ${n(r.max)}</small>`}</span></div></div>`;
}

function render(d) {
  data = d;
  document.body.dataset.platform = d.here;
  const k = d.kafka, p = d.pulsar;
  set($("#charts"), METRICS.map(([title, better, rows]) => `<h3>${title} <span class="soft" style="font-weight:400">${better}</span></h3>` + rows.map(([key, name, unit, note]) => {
    const a = k.results[key], b = p.results[key];
    const max = Math.max(a?.value ?? 0, b?.value ?? 0) || 1;
    return `<div class="metric"><div><b>${name}</b><p>${note}</p></div><div>${bar("Kafka", a, max, unit)}${bar("Pulsar", b, max, unit)}</div></div>`;
  }).join("")).join(""));

  const running = k.status?.running ? ["Kafka", k.status] : p.status?.running ? ["Pulsar", p.status] : null;
  const failed = [["Kafka", k.status], ["Pulsar", p.status]].filter(([, s]) => s?.error).map(([name, s]) => `${name}: ${s.error}`);
  const envs = new Set([...Object.values(k.results), ...Object.values(p.results)].map((r) => r.env));
  const closed = [["Kafka", k.status], ["Pulsar", p.status]].filter(([, s]) => !s).map(([name]) => name);
  if (!running && (queue.length || starting)) { if (!starting) start(queue.shift()); return; }
  const [text, tone] = running ? [`A medir o ${running[0]}: ${running[1].step}. Demora cerca de 40 segundos por plataforma, e o Laboratório fica parado.`, "warn"]
    : failed.length ? [`Não correu até ao fim. ${failed.join(" ")}`, "bad"]
    : closed.length ? [`A aplicação ${closed.join(" e ")} não está aberta: só dá para medir a outra.`, "warn"]
    : envs.size > 1 ? ["Atenção: há resultados de ambientes diferentes. Volte a medir os dois no mesmo ambiente antes de comparar.", "warn"]
    : ["Medir demora cerca de 40 segundos por plataforma, pára o que estiver a correr nos laboratórios e usa o ambiente que lá estiver escolhido.", ""];
  $("#status").className = `now ${tone}`;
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
  if (!b || !data) return;
  queue = b.id === "both" ? ["Kafka", "Pulsar"] : [b.dataset.measure];
  render(data);
});

(async function loop() {
  if (!starting) {
    try { render(await (await fetch("/api/compare")).json()); }
    catch { $("#status").className = "now bad"; $("#status").textContent = "A aplicação não está a responder."; }
  }
  setTimeout(loop, 1000);
})();
