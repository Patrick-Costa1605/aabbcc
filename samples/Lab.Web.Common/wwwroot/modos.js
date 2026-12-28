"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
let chosen = "";
let state = null;

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 3500);
}

function stat(label, value, cls = "") {
  return `<div class="stat ${cls}"><span>${esc(label)}</span><b>${esc(value)}</b></div>`;
}

function render(s) {
  state = s;
  chosen ||= s.info.modes[0].id;
  const mode = s.info.modes.find((m) => m.id === chosen);
  document.title = `Modos de leitura · ${s.info.platform}`;
  $("#brand").textContent = `Modos de leitura · ${s.info.platform}`;
  $("#env-label").textContent = `Ambiente: ${s.env === "Producao" ? "Produção" : s.env}`;
  $("#modes").innerHTML = s.info.modes.map((m) => `<button data-mode="${esc(m.id)}" class="${m.id === chosen ? "on" : ""}">${esc(m.label)}</button>`).join("");
  $("#explain").textContent = mode.explain + (s.running && s.mode !== chosen ? " (Carregue em Começar para aplicar.)" : "");
  $("#notes").textContent = `${s.info.reject} ${s.info.rewind} ${s.info.missing}`;
  $("#delayed").hidden = !s.info.modes.some((m) => m.allowsDelay);
  $("#stats").innerHTML = stat("Enviadas", s.sent) + stat("Processadas", s.received) + stat("Diferentes", s.distinct) +
    stat("Repetidas", s.repeated, s.repeated ? "warn" : "") + stat("Fora de ordem", s.outOfOrder, s.outOfOrder ? "bad" : "") +
    stat("Rejeitadas", s.rejected);
  $("#consumers").innerHTML = !s.running ? `<div class="empty">Escolha um modo e carregue em Começar.</div>`
    : s.consumers.map((c) => `
      <div class="card">
        <div class="card-h"><b>${esc(c.name)}</b><span class="tag">${esc(c.status)}</span></div>
        <div class="role">${esc(c.assignment)}</div>
        <div class="meta"><span>Processadas <b>${c.count}</b></span><span>Máquinas <b>${c.keys.length}</b></span></div>
        <div class="role">${esc(c.keys.join(" "))}</div>
        <div class="last">${c.last.map((l) => `<div>${esc(l)}</div>`).join("") || "<div>à espera de mensagens</div>"}</div>
      </div>`).join("");
  $("#log").textContent = s.log.join("\n");
}

async function refresh() {
  try {
    const r = await fetch("/api/native/state");
    if (r.ok) render(await r.json());
  } catch {
    $("#env-label").textContent = "A aplicação não está a responder";
  }
}

document.addEventListener("click", async (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  if (b.dataset.mode) {
    chosen = b.dataset.mode;
    return render(state);
  }
  if (!b.dataset.do) return;
  const path = b.dataset.do === "start" ? `start/${chosen}` : b.dataset.do;
  const r = await fetch(`/api/native/${path}`, { method: "POST" });
  if (!r.ok) toast((await r.json().catch(() => ({}))).error || `Erro ${r.status}`);
  refresh();
});

refresh();
setInterval(refresh, 1000);
