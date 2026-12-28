"use strict";

const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = (n) => Number(n).toLocaleString("pt-PT", { maximumFractionDigits: 1 });
const TITLES = { 1: "Publish/subscribe", 2: "Pedido-resposta", 3: "Uma cópia da aplicação cai", 4: "Erro a processar", 5: "Mais cópias a ler", 6: "Desempenho" };

async function load() {
  const data = await (await fetch("/api/results")).json();
  const envs = new Set();
  document.querySelector("#tables").innerHTML = Object.entries(TITLES).map(([id, title]) => {
    const k = data.kafka[id];
    const p = data.pulsar[id];
    [k, p].forEach((r) => r && envs.add(r.conditions.split(" · ")[1]));
    const keys = new Map();
    [...(k?.metrics ?? []), ...(p?.metrics ?? [])].forEach((m) => keys.set(m.key, m));
    const cell = (r, key) => {
      const m = r?.metrics.find((x) => x.key === key);
      return `<td class="value">${m ? `${fmt(m.value)} ${esc(m.unit)}` : "–"}</td>`;
    };
    const note = (r) => (r ? `${esc(r.headline)}<br><small class="mute">${esc(r.conditions)} · ${new Date(r.when).toLocaleString("pt-PT")}</small>` : "<span class='mute'>por executar</span>");
    return `<section class="card"><h2>${id}. ${title}</h2>
      <table><tr><th>Medida</th><th>Kafka</th><th>Pulsar</th></tr>
        ${[...keys.values()].map((m) => `<tr><td>${esc(m.label)}<br><small class="mute">${esc(m.explain)}</small></td>${cell(k, m.key)}${cell(p, m.key)}</tr>`).join("")}
        <tr><td>Resumo</td><td>${note(k)}</td><td>${note(p)}</td></tr>
      </table></section>`;
  }).join("");
  const warning = document.querySelector("#warning");
  warning.hidden = envs.size <= 1;
  warning.textContent = "Atenção: há resultados de ambientes diferentes nesta página. Volte a executar no mesmo ambiente antes de comparar.";
}

load();
setInterval(load, 5000);
