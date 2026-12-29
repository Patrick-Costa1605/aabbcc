"use strict";

// O que as duas páginas usam: menu entre aplicações, avisos e formatação.
const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 5000);
}

// Só mexe no que mudou.
function set(el, html) {
  if (el.dataset.html === html) return;
  el.dataset.html = html;
  el.innerHTML = html;
}

// Kafka e Pulsar são duas aplicações: antes de sair desta página, confirma que a outra está aberta.
document.addEventListener("click", async (ev) => {
  const link = ev.target.closest("[data-app]");
  if (!link) return;
  ev.preventDefault();
  const here = document.body.dataset.platform;
  if (!here) return;
  if (link.dataset.app === here) { location.href = "/"; return; }
  const other = await fetch("/api/other").then((r) => r.json()).catch(() => null);
  if (other?.open) location.href = other.url;
  else toast(`A aplicação ${link.dataset.app} não está aberta. Abra-a com: dotnet run --project samples/Lab.${link.dataset.app}.Web`);
});
