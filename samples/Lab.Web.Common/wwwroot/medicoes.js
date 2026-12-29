"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = (n) => Number(n).toLocaleString("pt-PT", { maximumFractionDigits: 1 });

// Textos de cada cenário. "k" = só Kafka, "p" = só Pulsar.
const SCENARIOS = [
  { id: "1", icon: "📣", title: "1 · Publish/subscribe", question: "Como chega uma mensagem a várias aplicações?",
    what: "As máquinas anunciam o seu estado. O Painel tem duas cópias a dividir o trabalho; a Qualidade tem uma. Cada aplicação deve receber tudo.",
    why: "Cópias da mesma aplicação formam um grupo e dividem as mensagens. Grupos diferentes recebem cada um a sua cópia.",
    k: "Kafka: o topic está dividido em 3 partições; cada partição é lida por uma só cópia do grupo.",
    p: "Pulsar: o grupo é uma subscrição Key_Shared; cada máquina (chave) vai sempre para a mesma cópia." },
  { id: "2", icon: "↔️", title: "2 · Pedido-resposta", question: "Como pergunto e recebo a resposta?",
    what: "Um equipamento pede a receita de um lote e fica à espera. Há dois serviços de receitas. Alguns lotes são inválidos de propósito.",
    why: "O pedido leva um número e o endereço de resposta. Quem responde devolve o mesmo número.",
    k: "Nem Kafka nem Pulsar têm isto de origem: é a aplicação que o constrói. No Kafka há um topic de respostas lido por todas as instâncias.",
    p: "Nem Kafka nem Pulsar têm isto de origem: é a aplicação que o constrói. No Pulsar há um topic de respostas temporário por instância." },
  { id: "3", icon: "💥", title: "3 · Um programa falha", question: "Perde-se alguma coisa? Quanto demora a recuperar?",
    what: "Duas provas. Primeiro um programa rebenta (o processo é morto). Depois outro bloqueia: continua ligado, mas não faz nada.",
    why: "Uma mensagem só está tratada quando o programa o confirma. O que não foi confirmado é entregue a outro: não se perde, mas pode repetir.",
    k: "Kafka: o grupo só dá pela falha quando o programa deixa de dar sinal durante session.timeout.ms. Aqui são 10 s; por omissão são 45 s. Matar ou bloquear é igual.",
    p: "Pulsar: se o processo morre, a ligação fecha e o broker sabe logo. Se bloqueia, só dá por isso quando falha o sinal de vida (keep-alive), o que demora bastante mais." },
  { id: "4", icon: "⚠️", title: "4 · Erro a processar", question: "O que acontece à mensagem que não se consegue tratar?",
    what: "Chega uma mensagem que falha sempre, seguida de seis boas.",
    why: "Depois de três tentativas guarda-se numa fila de erros, para não ficar a bloquear para sempre. Nas duas plataformas esta fila é feita pela aplicação .NET.",
    k: "Kafka: a partição é lida por ordem, por isso enquanto se repete a mensagem má, as seguintes dessa partição esperam.",
    p: "Pulsar: o programa pede ao broker que a volte a entregar e, entretanto, continua a tratar as seguintes." },
  { id: "5", icon: "👥", title: "5 · Mais cópias a ler", question: "É mais rápido? A ordem mantém-se?",
    what: "300 mensagens de 24 máquinas, primeiro com 2 cópias e depois com 6. Cada mensagem dá um pouco de trabalho (simulado).",
    why: "Mais cópias só ajudam se houver como dividir o trabalho.",
    k: "Kafka: com 3 partições, só 3 cópias trabalham. As máquinas não se repartem por igual, e a partição mais carregada marca o tempo.",
    p: "Pulsar: Shared reparte livremente, mas pode trocar a ordem. Key_Shared mantém cada máquina na mesma cópia." },
  { id: "6", icon: "⏱️", title: "6 · Desempenho", question: "Quantas mensagens por segundo, e com que atraso?",
    what: "Um aquecimento e três repetições de 50 000 mensagens, o mais depressa possível.",
    why: "Cada plataforma usa a sua confirmação habitual. Os números dependem desta máquina e deste servidor: servem para comparar entre si, não para dimensionar.",
    k: "Kafka: confirmação em lote a cada 5 s (padrão).",
    p: "Pulsar: confirmação mensagem a mensagem, sem esperar pela resposta." },
];
const EXTRAS = [
  { id: "rewind", title: "Voltar a ler o histórico", question: "Posso reprocessar o que já passou?",
    what: "Depois de 60 mensagens tratadas, volta-se atrás no tempo.", why: "As mensagens ficam guardadas algum tempo mesmo depois de lidas.",
    k: "Kafka: cada cópia muda a sua posição nas partições.", p: "Pulsar: a subscrição é reposicionada (seek)." },
  { id: "delayed", only: "Pulsar", title: "Entrega adiada", question: "Posso mandar agora para ser entregue depois?",
    what: "Uma mensagem é enviada para só ser entregue 10 segundos depois.", why: "Útil para lembretes.", k: "", p: "Pulsar: só em subscrições Shared." },
];
const ALL = [...SCENARIOS, ...EXTRAS];
const STATUS = { "a ligar": "a ligar", ativo: "ativo", morto: "morto", congelado: "bloqueado", saiu: "saiu", parado: "parado", "em espera": "em espera", recusado: "recusado" };

let platform = "";
let state = null;
let open = null;        // cenário aberto no popup
let lastEvent = null;   // último acontecimento já animado

function toast(text) {
  const t = $("#toast");
  (($("#popup").open) ? $("#popup") : document.body).appendChild(t);
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 5000);
}

async function post(path) {
  const r = await fetch(path, { method: "POST" });
  if (!r.ok) toast((await r.json().catch(() => ({}))).error || `Erro ${r.status}`);
  refresh();
}

function set(el, html) {
  if (el.dataset.html === html) return; // não redesenha sem mudanças
  el.dataset.html = html;
  el.innerHTML = html;
}

function build() {
  document.title = `Laboratório ${platform}`;
  $("#brand").textContent = `Laboratório de mensagens · ${platform}`;
  $("#platform").textContent = platform;
  $("#tiles").innerHTML = SCENARIOS.map((s) => `<button class="tile" data-open="${s.id}">
    <b>${s.icon} ${esc(s.title)}</b><span>${esc(s.question)}</span><span class="state" data-tile="${s.id}">Abrir</span></button>`).join("");
  $("#extras").innerHTML = EXTRAS.filter((s) => !s.only || s.only === platform)
    .map((s) => `<button data-open="${s.id}">${esc(s.title)}</button>`).join(" ");
}

function openPopup(id) {
  open = ALL.find((s) => s.id === id);
  $("#p-title").textContent = open.title;
  $("#p-question").textContent = open.question;
  $("#p-what").textContent = open.what;
  $("#p-why").textContent = open.why;
  $("#p-why2").textContent = platform === "Kafka" ? open.k : open.p;
  $("#dots").innerHTML = "";
  lastEvent = null;
  $("#popup").showModal();
  render(state);
}

function animate(e) {
  const stage = $("#stage").getBoundingClientRect();
  const find = (name) => document.querySelector(`[data-node="${CSS.escape(name)}"]`) || $(`#n-${CSS.escape(name)}`);
  const from = find(e.from);
  const to = find(e.to);
  if (!from || !to || document.hidden || $("#dots").childElementCount > 80) return;
  const point = (el, side) => {
    const r = el.getBoundingClientRect();
    return [r.left - stage.left + r.width * side, r.top - stage.top + r.height / 2];
  };
  const forward = e.type !== "reply" && e.type !== "dlq";
  const [x1, y1] = point(from, from === to ? 0.5 : forward ? 1 : 0);
  const [x2, y2] = point(to, from === to ? 0.5 : forward ? 0 : 1);
  const dot = document.createElement("div");
  dot.className = `dot ${e.type}`;
  dot.title = e.text;
  $("#dots").appendChild(dot);
  const frames = from === to
    ? [{ transform: "scale(1)", opacity: 1 }, { transform: "scale(5)", opacity: 0 }]
    : [{ transform: `translate(0px,0px)` }, { transform: `translate(${x2 - x1}px,${y2 - y1}px)` }];
  dot.style.left = `${x1}px`;
  dot.style.top = `${y1}px`;
  dot.animate(frames, { duration: 700, easing: "ease-in-out" }).onfinish = () => dot.remove();
}

function renderStage(scene) {
  set($("#n-src"), `${esc(scene.source)}<strong>${scene.sent}</strong>enviadas`);
  set($("#broker-title"), `<b>${esc(scene.brokerTitle)}</b>`);
  set($("#lanes"), scene.lanes.map((l, i) => `<div class="lane" data-node="lane-${i}"><span>${esc(l)}</span><b>${scene.laneCounts[i] ?? 0}</b></div>`).join(""));
  $("#n-dlq").hidden = !scene.dlq;
  set($("#n-dlq"), `Fila de erros<strong>${scene.dlq}</strong>`);

  // Atualiza cada caixa no sítio, para as animações terem sempre destino.
  const box = $("#consumers");
  const names = new Set(scene.actors.map((a) => a.name));
  box.querySelectorAll(".actor").forEach((el) => { if (!names.has(el.dataset.node)) el.remove(); });
  for (const a of scene.actors) {
    let el = box.querySelector(`[data-node="${CSS.escape(a.name)}"]`);
    if (!el) {
      el = document.createElement("div");
      el.dataset.node = a.name;
      box.appendChild(el);
    }
    el.className = `actor ${a.status.split(" ")[0]}`;
    set(el, `<span class="status">${esc(STATUS[a.status] || a.status)}</span><b>${esc(a.name)}</b><br>${esc(a.info)}<strong>${a.count}</strong>
      <div class="lines">${a.last.map((l) => `<div>${esc(l)}</div>`).join("")}</div>`);
  }
}

function manualHtml(run) {
  if (run.running || !["1", "2", "3", "4"].includes(run.id) || !run.scene.actors.length) return "";
  const alive = run.scene.actors.filter((a) => a.status === "ativo");
  return `<b>Experimentar à mão:</b>
    ${run.id === "2" ? "" : `<button data-post="/api/manual/send">Enviar 10</button>`}
    <button data-post="/api/manual/add">+ Programa</button>
    ${alive.map((a) => `<button data-post="/api/manual/kill?name=${encodeURIComponent(a.name)}">Matar ${esc(a.name)}</button>
      <button data-post="/api/manual/leave?name=${encodeURIComponent(a.name)}">${esc(a.name)} sai bem</button>`).join("")}`;
}

function render(s) {
  if (!s) return;
  state = s;
  if (platform !== s.broker) {
    platform = s.broker;
    build();
  }
  const run = s.run;
  $("#top").classList.toggle("prod", run.env === "Producao");
  set($("#envs"), s.environments.map((e) => `<button data-env="${esc(e)}" class="${e === run.env ? "on" : ""}">${e === "Producao" ? "Produção (simulada)" : esc(e)}</button>`).join(""));
  document.querySelectorAll("[data-tile]").forEach((el) => {
    const mine = el.dataset.tile === run.id;
    el.textContent = mine && run.running ? "A correr…" : mine && run.result ? "✓ Executado" : "Abrir";
    el.classList.toggle("done", mine && !run.running && !!run.result);
  });
  if (!open || !$("#popup").open) return;

  const mine = run.id === open.id;
  $("#p-run").disabled = run.running;
  $("#p-stop").hidden = !(mine && run.running);
  $("#p-step").hidden = !(mine && run.running);
  set($("#p-step"), mine ? `Passo ${run.stepNumber} de ${run.steps}: <b>${esc(run.step)}</b>…` : "");

  const result = mine ? run.result : null;
  const error = mine ? run.error : null;
  $("#p-result").hidden = !result && !error;
  $("#p-result").className = `result ${result?.good ? "" : "bad"}`;
  $("#p-result").textContent = error ? `Não correu: ${error}` : result?.headline ?? "";
  set($("#p-metrics"), (result?.metrics ?? []).map((m) => `<div class="metric">${esc(m.label)}<b>${fmt(m.value)} ${esc(m.unit)}</b><small>${esc(m.explain)}</small></div>`).join(""));
  $("#p-conditions").textContent = result ? `Medido em: ${result.conditions} · ${new Date(result.when).toLocaleString("pt-PT")}` : "";

  const scene = mine ? run.scene : { source: "Máquinas", sent: 0, brokerTitle: platform, lanes: platform === "Kafka" ? ["partição 0", "partição 1", "partição 2"] : [], laneCounts: [], actors: [], dlq: 0, events: [], story: [] };
  renderStage(scene);
  set($("#p-manual"), mine ? manualHtml(run) : "");
  const story = scene.story.join("\n");
  if ($("#p-story").textContent !== story) {
    $("#p-story").textContent = story;
    $("#p-story").scrollTop = $("#p-story").scrollHeight;
  }

  const newest = scene.events.at(-1)?.id ?? 0;
  if (lastEvent !== null && newest > lastEvent) {
    // Espalha os acontecimentos pelo intervalo entre atualizações, para se verem um a um.
    const fresh = scene.events.filter((e) => e.id > lastEvent).slice(-60);
    fresh.forEach((e, i) => setTimeout(() => animate(e), (i * 300) / fresh.length));
  }
  lastEvent = newest;
}

async function refresh() {
  try {
    const r = await fetch("/api/state");
    if (r.ok) render(await r.json());
  } catch {
    toast("A aplicação não está a responder.");
  }
}

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  if (b.dataset.open) return openPopup(b.dataset.open);
  if (b.id === "p-close") return $("#popup").close();
  if (b.id === "p-run") { lastEvent = 0; return post(`/api/run/${open.id}`); }
  if (b.id === "p-stop") return post("/api/stop");
  if (b.dataset.post) return post(b.dataset.post);
  if (b.dataset.env && b.dataset.env !== state.run.env) return post(`/api/env/${encodeURIComponent(b.dataset.env)}`);
});

async function loop() {
  await refresh();
  setTimeout(loop, 350);
}
loop();
