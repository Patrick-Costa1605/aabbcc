"use strict";

const $ = (s, root = document) => root.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const fmt = (n) => Number(n).toLocaleString("pt-PT", { maximumFractionDigits: 1 });

// Textos de cada cenário. "k" = só Kafka, "p" = só Pulsar, "why" = os dois.
const SCENARIOS = [
  { id: "1", title: "Publish/subscribe", question: "Como chega uma mensagem a várias aplicações?",
    what: "As máquinas anunciam o seu estado. Há duas aplicações interessadas: o Painel (com duas cópias a dividir o trabalho) e a Qualidade. Cada aplicação deve receber tudo.",
    why: "Cópias da mesma aplicação formam um grupo e dividem as mensagens. Grupos diferentes recebem cada um a sua cópia. Quem envia não precisa de saber quem está a ouvir.",
    k: "No Kafka o topic está dividido em 3 partições e cada partição é lida por uma só cópia do grupo.",
    p: "No Pulsar o grupo chama-se subscrição. Aqui é Key_Shared: cada máquina (chave) vai sempre para a mesma cópia." },
  { id: "2", title: "Pedido-resposta", question: "Como é que pergunto e recebo a resposta?",
    what: "Um equipamento pede a receita para um lote e fica à espera. Dois serviços de receitas respondem. Alguns pedidos são inválidos de propósito.",
    why: "O pedido leva um número e o endereço de resposta. Quem responde devolve o mesmo número, e assim a resposta chega a quem perguntou. Se o pedido for inválido, quem pediu recebe um erro em vez de ficar à espera.",
    k: "O Kafka não tem pedido-resposta de origem: é construído por esta aplicação com um topic de respostas, lido por todas as instâncias.",
    p: "Também no Pulsar é construído pela aplicação, com um topic de respostas temporário por instância." },
  { id: "3", title: "Uma cópia da aplicação cai", question: "Perde-se alguma coisa? Quanto demora a recuperar?",
    what: "Duas cópias do Painel estão a trabalhar. Uma delas pára sem avisar, como se o programa tivesse rebentado.",
    why: "A mensagem só se dá por tratada quando a cópia o confirma. O que não foi confirmado é entregue a outra, o que evita perdas mas pode repetir.",
    k: "O Kafka só conclui que a cópia morreu quando ela deixa de dar sinal durante 10 segundos (configurável).",
    p: "O Pulsar percebe quando a ligação se fecha. Se fosse o computador a ficar sem corrente, demoraria mais; isso não é testado aqui." },
  { id: "4", title: "Erro a processar", question: "O que acontece à mensagem que não se consegue tratar?",
    what: "A base de dados 'vai abaixo' no momento em que chega uma mensagem. Depois volta e chegam mais.",
    why: "A aplicação tenta três vezes. Se continuar a falhar, guarda a mensagem numa fila de erros e segue, para não bloquear as outras.",
    k: "Esta fila de erros foi programada por nós: o consumidor Kafka não a tem de origem.",
    p: "Foi programada por nós, para ser igual nas duas. A biblioteca .NET usada não a oferece." },
  { id: "5", title: "Mais cópias a ler", question: "É mais rápido? A ordem mantém-se?",
    what: "O mesmo trabalho (300 mensagens) é feito por 2 cópias e depois por 6.",
    why: "Mais cópias só ajudam se houver como dividir o trabalho. Dividir livremente é mais rápido, mas mensagens da mesma máquina podem ser tratadas fora de ordem.",
    k: "Com 3 partições, só 3 cópias trabalham. Para mais paralelismo criam-se mais partições, o que tem de ser planeado. Aqui as máquinas foram escolhidas para calharem por igual nas 3; na realidade uma partição pode ficar mais carregada e limitar o ganho.",
    p: "Shared reparte livremente; Key_Shared mantém cada máquina sempre na mesma cópia. Aqui não há partições." },
  { id: "6", title: "Desempenho", question: "Quantas mensagens por segundo, e com que atraso?",
    what: "5000 mensagens enviadas o mais depressa possível, três vezes em cada forma de confirmar. Fica o valor do meio. Demora um a dois minutos.",
    why: "Confirmar em lote é mais rápido; confirmar uma a uma repete menos quando há falhas. Os números dependem da máquina: comparam-se entre si, não servem para dimensionar a fábrica.",
    k: "No Kafka, confirmar uma a uma espera pela resposta do servidor em cada mensagem.",
    p: "No Pulsar, a confirmação individual não espera pela resposta, e o 'lote' é imitado por esta aplicação. As duas formas não são exatamente equivalentes." },
];
const EXTRAS = [
  { id: "rewind", title: "Voltar a ler o histórico", question: "Posso reprocessar o que já passou?",
    what: "Depois de 60 mensagens tratadas, volta-se atrás no tempo.", why: "As mensagens ficam guardadas durante algum tempo mesmo depois de lidas.",
    k: "Cada cópia muda a sua posição nas partições.", p: "A subscrição é reposicionada (seek). Depende da retenção configurada." },
  { id: "delayed", only: "Pulsar", title: "Entrega adiada", question: "Posso mandar agora para ser entregue depois?",
    what: "Uma mensagem é enviada para só ser entregue 10 segundos depois.", why: "Útil para lembretes e novas tentativas mais tarde.",
    k: "", p: "Só funciona em subscrições Shared." },
];

let platform = "";
let state = null;

function toast(text) {
  const t = $("#toast");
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

function cardHtml(s, i) {
  return `<section class="card" data-id="${s.id}">
    <h2>${i == null ? "" : `<span class="num">${i + 1}</span>`}${esc(s.title)}</h2>
    <p class="question">${esc(s.question)}</p>
    <p>${esc(s.what)}</p>
    <div class="row">
      <button class="primary" data-run="${s.id}">▶ Executar</button>
      <button data-post="/api/stop" class="stop" hidden>Parar</button>
    </div>
    <div class="live"></div>
    <details><summary>Porquê? (para quando perguntarem)</summary><p>${esc(s.why)}</p><p>${esc(platform === "Kafka" ? s.k : s.p)}</p></details>
  </section>`;
}

function build() {
  document.title = `Laboratório ${platform}`;
  $("#brand").textContent = `Laboratório de mensagens · ${platform}`;
  $("#platform").textContent = platform;
  $("#scenarios").innerHTML = SCENARIOS.map(cardHtml).join("");
  $("#extras").innerHTML = EXTRAS.filter((s) => !s.only || s.only === platform).map((s) => cardHtml(s, null)).join("");
}

function diagramHtml(d) {
  return `<div class="diagram">
    <div class="sender">${esc(d.sender)}<strong>${d.sent}</strong>enviadas</div>
    <div class="arrow">→</div>
    <div>${d.groups.map((g) => `<div class="group"><h4>${esc(g.title)}</h4><div class="boxes">
      ${g.boxes.map((b) => `<div class="box ${esc(b.status)}"><b>${esc(b.name)}</b> · ${esc(b.label)}<strong class="count">${b.count}</strong>
        <div class="lines">${b.lines.map((l) => `<div>${esc(l)}</div>`).join("")}</div></div>`).join("")}
    </div></div>`).join("")}</div>
  </div>`;
}

function resultHtml(r) {
  return `<div class="result ${r.good ? "" : "bad"}">${esc(r.headline)}</div>
    <div class="metrics">${r.metrics.map((m) => `<div class="metric">${esc(m.label)}<b>${fmt(m.value)} ${esc(m.unit)}</b><small>${esc(m.explain)}</small></div>`).join("")}</div>
    <p class="mute">Medido em: ${esc(r.conditions)} · ${new Date(r.when).toLocaleString("pt-PT")}</p>`;
}

function manualHtml(run, open) {
  if (run.running || !run.diagram) return "";
  const boxes = run.diagram.groups.flatMap((g) => g.boxes);
  const native = run.id === "5" || run.id === "rewind" || run.id === "delayed";
  let buttons;
  if (native) {
    buttons = `<button data-post="/api/manual/publish">Enviar 60</button><button data-post="/api/manual/add/x">+ Cópia</button>
      <button data-post="/api/manual/remove">Retirar a mais antiga</button>`;
  } else if (run.id === "2") {
    buttons = `<button data-post="/api/manual/requests">Fazer 10 pedidos</button><button data-post="/api/manual/add/receitas">+ Serviço</button>`;
  } else {
    buttons = `<button data-post="/api/manual/publish">Enviar 10</button><button data-post="/api/manual/add/painel">+ Painel</button>`;
  }
  const each = native ? "" : boxes.map((b) => `<div class="row"><b>${esc(b.name)}</b>
    <button data-post="/api/manual/crash/${encodeURIComponent(b.name)}">Desligar de repente</button>
    <button data-post="/api/manual/fail/${encodeURIComponent(b.name)}/${b.status !== "error"}">${b.status === "error" ? "Voltar ao normal" : "Falhar a processar"}</button></div>`).join("");
  return `<details class="manual" ${open ? "open" : ""}><summary>Experimentar à mão</summary><p class="row">${buttons}</p>${each}</details>`;
}

function render(s) {
  state = s;
  if (platform !== s.broker) {
    platform = s.broker;
    build();
  }
  $("#top").classList.toggle("prod", s.env === "Producao");
  $("#conn").textContent = s.connected === true ? "● Ligado" : s.connected === false ? "○ Sem ligação" : "A verificar...";
  $("#conn").style.color = s.connected === false ? "var(--bad)" : "var(--ok)";
  $("#conn").title = s.bootstrap;
  const envs = s.environments.map((e) => `<button data-env="${esc(e)}" class="${e === s.env ? "on" : ""}">${e === "Producao" ? "Produção (simulada)" : esc(e)}</button>`).join("");
  if ($("#envs").dataset.html !== envs) {
    $("#envs").dataset.html = envs;
    $("#envs").innerHTML = envs;
  }

  for (const card of document.querySelectorAll("section[data-id]")) {
    const mine = card.dataset.id === s.run.id;
    $("[data-run]", card).disabled = s.run.running;
    $(".stop", card).hidden = !(mine && s.run.running);
    const live = $(".live", card);
    let html = "";
    if (mine) {
      const run = s.run;
      if (run.running) html += `<div class="step">Passo ${run.stepNumber} de ${run.steps}: <b>${esc(run.step)}</b>…</div>`;
      if (run.error) html += `<div class="result bad">Não correu: ${esc(run.error)}</div>`;
      if (run.result) html += resultHtml(run.result);
      if (run.diagram) html += diagramHtml(run.diagram);
      html += manualHtml(run, $(".manual", live)?.open);
    }
    // Só redesenha quando muda, para os botões não fugirem debaixo do rato.
    if (live.dataset.html !== html) {
      live.dataset.html = html;
      live.innerHTML = html;
    }
  }
  $("#log").textContent = s.events.map((e) => `${e.time}  ${e.who}  ${e.text}`).join("\n");
}

async function refresh() {
  try {
    const r = await fetch("/api/state");
    if (r.ok) render(await r.json());
  } catch {
    $("#conn").textContent = "A aplicação não está a responder";
  }
}

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  if (b.dataset.run) return post(`/api/run/${b.dataset.run}`);
  if (b.dataset.post) return post(b.dataset.post);
  if (b.dataset.env && b.dataset.env !== state.env) return post(`/api/env/${encodeURIComponent(b.dataset.env)}`);
});

async function loop() {
  await refresh();
  setTimeout(loop, 700);
}
loop();
