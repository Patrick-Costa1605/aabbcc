"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// Cada máquina tem a sua cor em todo o ecrã.
const COLORS = { "WB-07": "#2563eb", "DA-01": "#dc2626", "TST-02": "#16a34a", "WB-08": "#9333ea", "DA-02": "#ea580c", "TST-03": "#0891b2" };
const color = (text) => COLORS[String(text).split(" ")[0]] || "#475569";
const STATUS = { "a ligar": "a ligar…", ativo: "✔ ativo", "em espera": "⏸ em espera", recusado: "⛔ recusado", morto: "✖ morto", congelado: "❄ bloqueado", saiu: "↩ saiu" };

// ------------------------------------------------------------------ lições
// Cada passo: o que vai acontecer (say), o que observar (look), as ações reais e o código a destacar.
const A = (action, extra = {}) => ({ action, ...extra });
// Recomeçar do zero fixa sempre o trabalho por mensagem, para uma lição não herdar o da anterior.
const reset = (mode, name = "pubsub", work = 100) => A("reset", { mode, name, work });
const add = (name = "A") => A("add", { name });
const send = (n) => A("send", { n });
const flow = (n) => A("flow", { n });
const onActor = (action, pick) => A(action, { pick });   // pick escolhe o programa na altura
const busiest = (actors) => actors.filter((a) => a.status === "ativo").sort((x, y) => y.count - x.count)[0];

const COMMON_END = (mode) => [
  { title: "Um programa falha", steps: [
    { say: "Ligamos dois programas do Painel e começamos a enviar sem parar.", look: "Os dois recebem mensagens.", do: [reset(mode), add(), add(), flow(1)], code: "ligar" },
    { say: "Matamos um deles. É como um computador que rebenta: não avisa ninguém.", look: "Veja em baixo «Recuperação após falha». Aparecem mensagens repetidas (anel amarelo)?", do: [onActor("kill", busiest)], code: "receber" },
    { say: "Ligamos um novo programa para voltar a ter dois.", look: "O trabalho volta a ser repartido.", do: [add()], code: "ligar" },
    { say: "Agora bloqueamos um: o processo pára, mas a ligação continua aberta.", look: "Compare o tempo com o do programa morto. Atenção: isto é o processo inteiro parado, não apenas uma consulta lenta.", do: [onActor("freeze", busiest)], code: "receber" },
    { say: "Paramos o envio.", look: "Em baixo: «Por tratar» deve chegar a 0. Nada se perdeu.", do: [flow(0)] },
  ] },
  { title: "Uma mensagem que dá erro", steps: [
    { say: "Um só programa a ler.", look: "Envia 6 mensagens normais.", do: [reset(mode), add(), send(6)], code: "receber" },
    { say: "Enviamos uma mensagem que falha sempre, e logo a seguir 11 boas.", look: "Ela é tentada 3 vezes. As outras esperam por ela, ou passam à frente?", do: [A("error"), send(11)], code: "erro" },
    { say: "Ao fim da terceira tentativa vai para a fila de erros.", look: "A caixa roxa conta 1. A fila de erros é outro topic, criado pela aplicação.", do: [], code: "erro" },
  ] },
  { title: "Pedido-resposta", steps: [
    { say: "Um equipamento pergunta a receita de um lote e espera. Ligamos um serviço que responde.", look: "Nenhuma das duas plataformas tem isto de origem: é a aplicação que o constrói.", do: [reset(mode, "rpc"), add()], code: "responder" },
    { say: "Fazemos um pedido.", look: "Sai o pedido, volta a resposta (azul-claro). Veja o tempo no registo.", do: [A("ask")], code: "pedir" },
    { say: "Um pedido inválido.", look: "Volta uma resposta de erro: quem pediu fica a saber.", do: [A("ask", { n: 1 })], code: "responder" },
    { say: "Matamos o serviço e pedimos outra vez.", look: "Sem ninguém para responder, o pedido expira ao fim de 5 s.", do: [onActor("kill", busiest)], code: "pedir" },
  ] },
  { title: "Voltar a ler o passado", steps: [
    { say: "Um programa lê 12 mensagens.", look: "Todas tratadas.", do: [reset(mode), add(), send(12)], code: "receber" },
    { say: "Voltamos atrás 60 segundos.", look: "As mesmas mensagens chegam outra vez (anel amarelo): o broker guarda-as mesmo depois de lidas.", do: [A("rewind")], code: "voltar" },
  ] },
];

const LESSONS = {
  Kafka: [
    { title: "Como funciona o Kafka", steps: [
      { say: "O Kafka guarda as mensagens num topic dividido em 3 partições. Ligamos um programa do Painel.", look: "Sozinho, fica com as 3 partições.", do: [reset("range"), add()], code: "ligar" },
      { say: "As máquinas enviam 12 mensagens. Cada cor é uma máquina.", look: "Cada máquina vai sempre para a mesma partição, porque a partição é escolhida pela chave.", do: [send(12)], code: "enviar" },
      { say: "Ligamos um segundo programa do Painel (mesmo grupo).", look: "As partições são repartidas: cada uma passa a ter um só dono.", do: [add()], code: "ligar" },
      { say: "Enviamos mais 12.", look: "Cada máquina fica sempre no mesmo programa. A divisão é por partições, não por mensagens: pode ficar muito desigual.", do: [send(12)], code: "receber" },
      { say: "Ligamos outra aplicação: a Qualidade (outro grupo).", look: "A Qualidade recebe TUDO o que for enviado a partir de agora, sem tirar nada ao Painel.", do: [add("B"), send(12)], code: "ligar" },
    ] },
    { title: "Os dois modos de repartição", steps: [
      { say: "Modo Range com dois programas.", look: "Repare quantas partições tem cada um.", do: [reset("range"), add(), add()], code: "ligar" },
      { say: "Entra um terceiro.", look: "No registo: TODOS largam as partições e voltam a recebê-las.", do: [add()], code: "ligar" },
      { say: "Entra um quarto.", look: "Fica sem partições, parado: há 3 partições, por isso só 3 trabalham.", do: [add(), send(12)] },
      { say: "Repetimos com CooperativeSticky.", look: "Dois programas.", do: [reset("cooperative"), add(), add()], code: "ligar" },
      { say: "Entra um terceiro.", look: "No registo: só UMA partição muda de dono; as outras nunca param.", do: [add()], code: "ligar" },
    ] },
    ...COMMON_END("range"),
  ],
  Pulsar: [
    { title: "Como funciona o Pulsar", steps: [
      { say: "No Pulsar o programa liga-se a uma SUBSCRIÇÃO do topic e escolhe o modo. Ligamos um Painel em Key_Shared.", look: "Não há partições à vista.", do: [reset("keyshared"), add()], code: "ligar" },
      { say: "As máquinas enviam 12 mensagens. Cada cor é uma máquina.", look: "Chegam todas ao único programa.", do: [send(12)], code: "enviar" },
      { say: "Ligamos um segundo Painel e enviamos.", look: "As máquinas são repartidas entre os dois; cada cor fica num só.", do: [add(), send(12)], code: "receber" },
      { say: "Ligamos outra aplicação: a Qualidade (outra subscrição).", look: "A Qualidade recebe TUDO a partir de agora, sem tirar nada ao Painel.", do: [add("B"), send(12)], code: "ligar" },
    ] },
    { title: "Modo 1 · Exclusive", steps: [
      { say: "Exclusive: um só programa. Ligamos o primeiro.", look: "Fica ativo.", do: [reset("exclusive"), add()], code: "ligar" },
      { say: "Tentamos ligar um segundo.", look: "O broker recusa-o. O programa não desiste: fica a tentar.", do: [add(), send(6)], code: "ligar" },
      { say: "Matamos o primeiro e enviamos.", look: "O que estava recusado consegue entrar e passa a trabalhar.", do: [onActor("kill", busiest), A("wait", { n: 4000 }), send(6)] },
    ] },
    { title: "Modo 2 · Failover", steps: [
      { say: "Failover: um trabalha e os outros esperam. Ligamos três.", look: "Um ativo, dois «em espera».", do: [reset("failover"), add(), add(), add()], code: "ligar" },
      { say: "Enviamos 12.", look: "Só o ativo recebe. A ordem é a do envio.", do: [send(12)], code: "receber" },
      { say: "Matamos o ativo, com o envio a decorrer.", look: "Um dos que esperavam assume logo.", do: [flow(1), A("wait", { n: 2000 }), onActor("kill", busiest)] },
      { say: "Paramos o envio.", look: "«Por tratar» chega a 0.", do: [flow(0)] },
    ] },
    { title: "Modo 3 · Shared", steps: [
      { say: "Shared: todos trabalham, sem partições. Ligamos quatro, com trabalho demorado.", look: "Os quatro ficam ativos (o Kafka com 3 partições deixaria um parado).", do: [reset("shared", "pubsub", 600), add(), add(), add(), add()], code: "ligar" },
      { say: "Enviamos 8 mensagens seguidas da MESMA máquina.", look: "A mesma cor espalha-se pelos quatro e umas acabam antes das que vinham à frente: veja «Fora de ordem».", do: [A("burst", { n: 8 }), A("wait", { n: 4000 })], code: "receber" },
      { say: "Só em Shared: entrega adiada.", look: "A mensagem sai já, mas só é entregue daqui a 10 segundos.", do: [A("delayed", { n: 10 })], code: "enviar" },
    ] },
    { title: "Modo 4 · Key_Shared", steps: [
      { say: "Key_Shared: todos trabalham, mas cada máquina (chave) vai sempre para o mesmo.", look: "Ligamos três.", do: [reset("keyshared", "pubsub", 600), add(), add(), add()], code: "ligar" },
      { say: "Enviamos 12 de várias máquinas.", look: "Cada cor fica sempre no mesmo programa.", do: [send(12)], code: "enviar" },
      { say: "Agora 8 seguidas da mesma máquina, como fizemos no Shared.", look: "Vão todas para um só programa, uma a uma: é mais lento, mas «Fora de ordem» não sobe.", do: [A("burst", { n: 8 }), A("wait", { n: 6000 })], code: "receber" },
    ] },
    ...COMMON_END("keyshared"),
  ],
};

// ------------------------------------------------------------------ estado
let state = null;
let platform = "";
let lesson = 0;
let step = -1;
let busy = false;
let lastEvent = null;
let snippets = [];
let codeId = "ligar";

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 6000);
}

function set(el, html) {
  if (el.dataset.html === html) return;
  el.dataset.html = html;
  el.innerHTML = html;
}

async function act(action, params = {}) {
  const query = new URLSearchParams();
  for (const [k, v] of Object.entries(params)) if (v !== undefined && v !== null) query.set(k, v);
  const r = await fetch(`/api/lab/${action}?${query}`, { method: "POST" });
  if (!r.ok) {
    const message = (await r.json().catch(() => ({}))).error || `Erro ${r.status}`;
    toast(message);
    throw new Error(message);
  }
  await refresh();
}

function paintCode(text) {
  const words = /\b(new|var|await|async|return|if|else|for|while|continue|try|catch|private|public|static|int|string|bool|true|false|switch|foreach|in|using|is|not|null)\b/g;
  return esc(text).split("\n").map((line) => {
    const at = line.indexOf("//");
    const code = at < 0 || line.slice(0, at).split("&quot;").length % 2 === 0 ? line : line.slice(0, at);
    const comment = line.slice(code.length);
    const painted = code.split(/(&quot;.*?&quot;)/).map((part) =>
      part.startsWith("&quot;") ? `<span class="s">${part}</span>` : part.replace(words, '<span class="k">$1</span>')).join("");
    return painted + (comment ? `<span class="c">${comment}</span>` : "");
  }).join("\n");
}

function showCode(id) {
  codeId = id;
  const s = snippets.find((x) => x.id === id);
  set($("#code-tabs"), snippets.map((x) => `<button data-code="${x.id}" class="${x.id === id ? "on" : ""}">${esc(x.title)}</button>`).join(""));
  $("#code-file").textContent = s ? `Ficheiro: ${s.file}` : "";
  set($("#code"), s ? paintCode(s.code) : "");
  $("#code").scrollTop = 0;
}

function buildLessons() {
  set($("#lessons"), LESSONS[platform].map((l, i) => `<option value="${i}">${i + 1}. ${esc(l.title)}</option>`).join(""));
  set($("#legend"), "Máquinas: " + Object.entries(COLORS).map(([m, c]) => `<span class="chip" style="background:${c}">${m}</span>`).join("")
    + " &nbsp; anel: <b style='color:#b7791f'>amarelo</b> repetida · <b style='color:#c23b34'>vermelho</b> falhou · <b style='color:#7b2d8b'>roxo</b> fila de erros");
  showLesson();
}

function showLesson(extra = "") {
  const l = LESSONS[platform][lesson];
  const s = l.steps[step];
  $("#next").textContent = step < 0 ? "Começar ▶" : step >= l.steps.length - 1 ? "Fim ✔" : "Seguinte ▶";
  $("#next").disabled = busy || step >= l.steps.length - 1;
  $("#progress").textContent = step < 0 ? `${l.steps.length} passos. Avança só quando carregar.` : `Passo ${step + 1} de ${l.steps.length}${busy ? " · a executar…" : ""}`;
  set($("#now"), s
    ? `<h4>${esc(l.title)} · passo ${step + 1}</h4><p>${esc(s.say)}</p><p class="look">👀 ${esc(s.look)}</p>`
    : `<h4>${esc(l.title)}</h4><p>Carregue em <b>Começar</b> para seguir a lição, ou use os botões à esquerda para experimentar à mão.</p>${extra}`);
}

async function nextStep() {
  const l = LESSONS[platform][lesson];
  if (busy || step >= l.steps.length - 1) return;
  busy = true;
  step++;
  const current = l.steps[step];
  showLesson();
  if (current.code) showCode(current.code);
  try {
    for (const a of current.do) {
      if (a.action === "wait") { await sleep(a.n); continue; }
      if (a.pick) {
        const target = a.pick(state.scene.actors);
        if (target) await act(a.action, { name: target.name });
        continue;
      }
      if (a.action === "reset") await act("work", { n: a.work });
      await act(a.action, { name: a.name, mode: a.mode, n: a.n });
      // Deixa as mensagens acabarem de sair antes da ação seguinte.
      if (a.action === "send") await sleep(a.n * 260 + 600);
      if (a.action === "error") await sleep(500);
    }
  } catch (e) {
    toast(`O passo não correu até ao fim: ${e.message}`);
  }
  busy = false;
  showLesson();
}

function animate(e) {
  const stage = $("#stage").getBoundingClientRect();
  const find = (name) => document.querySelector(`[data-node="${CSS.escape(name)}"]`) || $(`#n-${CSS.escape(name)}`);
  const from = find(e.from);
  const to = find(e.to);
  if (!from || !to || document.hidden || $("#dots").childElementCount > 80) return;
  const back = e.type === "reply" || e.type === "dlq";
  const point = (el, side) => {
    const r = el.getBoundingClientRect();
    return [r.left - stage.left + r.width * side, r.top - stage.top + Math.min(r.height / 2, 60)];
  };
  const self = from === to;
  const [x1, y1] = point(from, self ? 0.5 : back ? 0 : 1);
  const [x2, y2] = point(to, self ? 0.5 : back ? 1 : 0);
  const dot = document.createElement("div");
  dot.className = `dot t-${e.type}`;
  dot.style.cssText = `left:${x1}px; top:${y1}px; background:${e.type === "reply" ? "#0aa" : color(e.text)}`;
  $("#dots").appendChild(dot);
  const frames = self
    ? [{ transform: "scale(1)", opacity: 1 }, { transform: "scale(5)", opacity: 0 }]
    : [{ transform: "translate(0px,0px)" }, { transform: `translate(${x2 - x1}px,${y2 - y1}px)` }];
  dot.animate(frames, { duration: 850, easing: "ease-in-out" }).onfinish = () => dot.remove();
}

function actorHtml(a) {
  const alive = !["morto", "saiu", "congelado"].includes(a.status);
  const chips = a.last.map((l) => {
    const repeated = l.includes("(repetida)");
    return `<span class="chip ${repeated ? "rep" : ""}" style="background:${color(l)}">${esc(l.replace("  (repetida)", ""))}</span>`;
  }).join("");
  const info = a.status === "ativo" && platform === "Kafka" && a.name.startsWith("Receitas") === false ? a.info : "";
  return `<span class="status">${esc(STATUS[a.status] || a.status)}</span><b>${esc(a.name)}</b><br>${esc(info)}
    <strong>${a.count}</strong><div class="chips">${chips}</div>
    <div class="row">${alive ? `<button data-act="kill" data-name="${esc(a.name)}">✖ Matar</button>
      <button data-act="freeze" data-name="${esc(a.name)}">❄ Bloquear</button>
      <button data-act="leave" data-name="${esc(a.name)}">↩ Sair bem</button>` : ""}</div>`;
}

const GROUPS = [
  { prefix: "Painel-", title: "Painel", c: "#0f766e" },
  { prefix: "Qualidade-", title: "Qualidade", c: "#b45309" },
  { prefix: "Receitas-", title: "Serviço de receitas", c: "#7c3aed" },
];

function renderStage(s) {
  const scene = s.scene;
  const kafka = platform === "Kafka";
  set($("#n-src"), `${esc(scene.source)}<strong>${scene.sent}</strong>${s.pattern === "rpc" ? "pedidos" : "enviadas"}`);
  const mode = s.modes.find((m) => m.id === s.mode);
  set($("#broker-title"), `<b>${platform}</b><br><span class="mute">${kafka ? "topic com 3 partições" : `topic · subscrição ${esc(s.pattern === "rpc" ? "" : mode.name)}`}</span>`);
  set($("#lanes"), scene.lanes.map((l, i) => `<div class="lane" data-node="lane-${i}"><span>${esc(l)}</span><b>${scene.laneCounts[i] ?? 0}</b></div>`).join(""));
  set($("#n-dlq"), `🗄 Fila de erros<strong>${scene.dlq}</strong>`);

  const box = $("#consumers");
  if (!scene.actors.length) {
    set(box, `<p class="mute">Ainda não há programas ligados.</p>`);
    return;
  }
  if (box.firstElementChild?.tagName === "P") { box.innerHTML = ""; box.dataset.html = ""; }
  for (const g of GROUPS) {
    const members = scene.actors.filter((a) => a.name.startsWith(g.prefix));
    let group = box.querySelector(`[data-group="${g.prefix}"]`);
    if (!members.length) { group?.remove(); continue; }
    if (!group) {
      group = document.createElement("div");
      group.className = "group";
      group.dataset.group = g.prefix;
      group.style.setProperty("--c", g.c);
      group.innerHTML = `<h4>${g.title} · ${kafka ? "um grupo" : "uma subscrição"}</h4><div class="cards"></div>`;
      box.appendChild(group);
    }
    const cards = group.querySelector(".cards");
    const names = new Set(members.map((a) => a.name));
    cards.querySelectorAll(".actor").forEach((el) => { if (!names.has(el.dataset.node)) el.remove(); });
    for (const a of members) {
      let el = cards.querySelector(`[data-node="${CSS.escape(a.name)}"]`);
      if (!el) {
        el = document.createElement("div");
        el.dataset.node = a.name;
        cards.appendChild(el);
      }
      el.className = `actor ${a.status.split(" ")[0]}`;
      set(el, actorHtml(a));
    }
  }
}

function renderStats(s) {
  const t = s.stats;
  const ms = (v) => (v === null ? "–" : `${Number(v).toLocaleString("pt-PT")} ms`);
  const items = s.pattern === "rpc"
    ? [["Pedidos", s.scene.sent, "#1f3a5f"], ["Respostas", t.delivered, "#0aa"], ["Com erro", t.errors, "#c23b34"], ["Tempo típico de resposta", ms(t.delayTypical), "#16a34a"], ["Tempo máximo", ms(t.delayMax), "#ea580c"]]
    : [["Enviadas", t.sent, "#1f3a5f"], ["Tratadas (os dois grupos)", t.delivered, "#16a34a"], ["Por tratar no Painel", t.pending, "#475569"], ["Repetidas", t.repeated, "#e0a100"], ["Fora de ordem", t.outOfOrder, "#9333ea"], ["Tentativas falhadas", t.errors, "#c23b34"], ["Na fila de erros", t.deadLettered, "#7b2d8b"], ["Atraso típico (com o trabalho)", ms(t.delayTypical), "#0891b2"], ["Atraso máximo", ms(t.delayMax), "#ea580c"], ["Recuperação após falha", t.recovery === null ? "–" : `${Number(t.recovery).toLocaleString("pt-PT")} s`, "#c23b34"]];
  set($("#stats"), items.map(([label, value, c]) => `<div class="stat" style="--c:${c}">${label}<b>${value}</b></div>`).join(""));
}

function render(s) {
  state = s;
  if (platform !== s.broker) {
    platform = s.broker;
    document.title = `Laboratório ${platform}`;
    $("#brand").textContent = `Laboratório de mensagens · ${platform}`;
    buildLessons();
    showCode(codeId);
  }
  $("#top").classList.toggle("prod", s.env === "Producao");
  set($("#envs"), s.environments.map((e) => `<button data-env="${esc(e)}" class="${e === s.env ? "on" : ""}">${e === "Producao" ? "Produção (simulada)" : esc(e)}</button>`).join(""));
  set($("#modes"), s.modes.map((m) => `<button data-mode="${m.id}" class="${m.id === s.mode ? "on" : ""}">${esc(m.name)}</button>`).join(""));
  const mode = s.modes.find((m) => m.id === s.mode);
  $("#mode-help").textContent = s.pattern === "rpc" ? "No pedido-resposta o modo é fixo: os serviços dividem os pedidos." : mode.summary;
  $("#pubsub-controls").hidden = s.pattern !== "pubsub";
  $("#rpc-controls").hidden = s.pattern !== "rpc";
  $("#delayed").hidden = !mode.allowsDelay;
  $("#flow").textContent = s.flowing ? "⏹ Parar envio" : "▶ Envio contínuo";
  $("#flow").classList.toggle("on", s.flowing);
  document.querySelectorAll("[data-pattern]").forEach((b) => b.classList.toggle("on", b.dataset.pattern === s.pattern));
  if (document.activeElement !== $("#work")) $("#work").value = s.workMs;
  $("#work-value").textContent = `${$("#work").value} ms`;

  renderStage(s);
  renderStats(s);
  const story = s.scene.story.join("\n");
  if ($("#story").textContent !== story) {
    $("#story").textContent = story;
    $("#story").scrollTop = $("#story").scrollHeight;
  }

  const newest = s.scene.events.at(-1)?.id ?? 0;
  if (lastEvent !== null && newest > lastEvent) {
    const fresh = s.scene.events.filter((e) => e.id > lastEvent).slice(-60);
    fresh.forEach((e, i) => setTimeout(() => animate(e), (i * 300) / fresh.length));
  }
  lastEvent = newest;
}

async function refresh() {
  try {
    const r = await fetch("/api/lab");
    if (r.ok) render(await r.json());
  } catch {
    toast("A aplicação não está a responder.");
  }
}

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;
  const d = b.dataset;
  const quiet = () => {};
  if (b.id === "next") return nextStep();
  if (b.id === "restart") { step = -1; return showLesson(); }
  if (d.code) return showCode(d.code);
  if (busy) return toast("A lição está a executar um passo. Aguarde um momento.");
  if (d.env) return act("env", { name: d.env }).catch(quiet);
  if (d.mode) return act("reset", { mode: d.mode, name: state.pattern }).catch(quiet);
  if (d.pattern) return act("reset", { name: d.pattern }).catch(quiet);
  if (d.act === "flow") return act("flow", { n: state.flowing ? 0 : 1 }).catch(quiet);
  if (d.act === "reset") return act("reset", { name: state.pattern }).catch(quiet);
  if (d.act) return act(d.act, { name: d.name, n: d.n }).catch(quiet);
});

$("#lessons").addEventListener("change", (ev) => { lesson = Number(ev.target.value); step = -1; showLesson(); });
$("#work").addEventListener("input", () => { $("#work-value").textContent = `${$("#work").value} ms`; });
$("#work").addEventListener("change", () => act("work", { n: $("#work").value }).catch(() => {}));

async function loop() {
  await refresh();
  setTimeout(loop, 300);
}
(async () => {
  try { snippets = await (await fetch("/api/lab/code")).json(); } catch { snippets = []; }
  const order = ["ligar", "enviar", "receber", "erro", "voltar", "pedir", "responder"];
  snippets.sort((a, b) => order.indexOf(a.id) - order.indexOf(b.id));
  loop();
})();
