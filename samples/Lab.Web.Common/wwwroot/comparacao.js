"use strict";

const NAMES = ["Kafka", "Pulsar"];
const num = (v, digits = 1) => Number(v).toLocaleString("pt-PT", { maximumFractionDigits: digits });
const date = (v) => new Date(v).toLocaleString("pt-PT", { day: "numeric", month: "long", hour: "2-digit", minute: "2-digit" });
const FORMAT = {
  s: (v) => `${num(v, v < 10 ? 1 : 0)} s`,
  ms: (v) => `${num(v, v < 10 ? 1 : 0)} ms`,
  n: (v) => num(v >= 10000 ? Math.round(v / 1000) * 1000 : v, 0),
};
let data = null;
let queue = [];
let starting = false;

const result = (name, key) => data[name.toLowerCase()].results[key];

function render() {
  document.querySelectorAll(".val").forEach((e) => {
    const r = result(e.dataset.of, e.dataset.key);
    e.textContent = r ? FORMAT[e.dataset.kind](r.value) : "—";
    e.title = r?.conditions ?? "";
  });
  const max = Math.max(1, ...NAMES.map((name) => result(name, "debito")?.value ?? 0));
  document.querySelectorAll("[data-bar]").forEach((e) => { e.style.width = `${((result(e.dataset.bar, "debito")?.value ?? 0) / max) * 100}%`; });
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
(async function loop() {
  if (!starting) {
    try {
      data = await (await fetch("/api/compare")).json();
      document.body.dataset.platform = data.here;
      render(); status();
    } catch { $("#status").className = "bad"; $("#status").textContent = "A aplicação não está a responder."; }
  }
  setTimeout(loop, 1000);
})();
