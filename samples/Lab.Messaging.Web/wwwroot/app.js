"use strict";

const $ = (s) => document.querySelector(s);
const esc = (v) => String(v ?? "").replace(/[&<>"']/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;", "'": "&#39;" }[c]));
const ENV_LABEL = { Teste: "Teste", Producao: "Produção" };
let state = null;

async function call(method, url, body) {
  try {
    const r = await fetch(url, {
      method,
      headers: body ? { "Content-Type": "application/json" } : undefined,
      body: body ? JSON.stringify(body) : undefined,
    });
    if (!r.ok) {
      const e = await r.json().catch(() => ({}));
      toast(e.error || `Erro ${r.status}`);
    }
  } catch (e) {
    toast("A aplicação não está a responder.");
  }
  refresh();
}

function toast(text) {
  const t = $("#toast");
  t.textContent = text;
  t.classList.add("show");
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => t.classList.remove("show"), 3500);
}

function segValue(id) {
  return Number($(`${id} button.on`).dataset.v);
}

// Cor de cada máquina (igual à demonstração anterior)
const KEY_COLOR = { "WB-07": "#C8553D", "DA-01": "#2A7F8E", "TST-02": "#6B5CA5" };
const GROUP_LABEL = { painel: "Painel de estado", qualidade: "Qualidade", receitas: "Serviço de receitas" };

function keyDot(line) {
  const color = KEY_COLOR[String(line).split(" ")[0]];
  return color ? `<span class="dot" style="background:${color}"></span>` : "";
}

function names(list) {
  const n = list.map((i) => i.name);
  return n.length <= 1 ? n.join("") : `${n.slice(0, -1).join(", ")} e ${n[n.length - 1]}`;
}

// Eventos recentes (o servidor envia a hora em milissegundos).
function recent(events, pred, seconds) {
  return events.find((e) => pred(e) && (Date.now() - e.ms) / 1000 <= seconds);
}

function partitionsInfo(s, i) {
  return s.broker === "Pulsar" ? "<span>Reparte por chave</span>" : `<span>Partições <b>${esc(i.partitions || "nenhuma")}</b></span>`;
}

const COMMIT_LABEL = { auto: "confirma a cada 5 s", mensagem: "confirma cada mensagem" };

function legend(id, text, cls = "") {
  const el = $(id);
  el.className = "legend " + cls;
  el.textContent = text;
}

function stat(label, value, cls = "", extra = "") {
  return `<div class="stat ${cls}"><span>${esc(label)}</span><b>${esc(value)}</b>${extra ? `<small>${esc(extra)}</small>` : ""}</div>`;
}

// ------------------------------------------------------------------ desenho

function render(s) {
  state = s;
  document.title = `Laboratório de mensagens · ${s.broker}`;
  $(".brand b").textContent = `Laboratório de mensagens · ${s.broker}`;
  const prod = s.env.toLowerCase() === "producao";
  $("#top").classList.toggle("prod", prod);

  $("#envs").innerHTML = s.environments.map((e) =>
    `<button data-env="${esc(e)}" class="${e === s.env ? "on" : ""} ${e.toLowerCase() === "producao" ? "prod" : ""}">${esc(ENV_LABEL[e] || e)}</button>`).join("");

  const conn = $("#conn");
  conn.className = "conn " + (s.connected === true ? "ok" : s.connected === false ? "bad" : "");
  conn.querySelector("span").textContent =
    s.connected === true ? `Ligado a ${s.bootstrap}` : s.connected === false ? `Sem ligação a ${s.bootstrap}` : "A verificar...";
  const missing = s.connected === true && Object.values(s.topics).some((n) => n === 0);
  $("#setup").classList.toggle("hidden", !missing);

  $("#commit-mode").querySelectorAll("button").forEach((b) => b.classList.toggle("on", b.dataset.commit === s.publisher.commitMode));

  // Indicador no menu: repetidas na sessão atual
  const dups = Object.values(s.publisher.groups).reduce((n, g) => n + g.duplicates, 0);
  const badge = $("#nav-badge");
  badge.textContent = dups;
  badge.classList.toggle("hidden", dups === 0);

  renderPublisher(s);
  renderRequests(s);
}

function renderPublisher(s) {
  const p = s.publisher;
  const t = $("#pub-toggle");
  t.textContent = p.running ? "Parar" : "Publicar";
  t.classList.toggle("stop", p.running);

  let html = stat("Enviadas", p.sent, "", p.errors ? `${p.errors} falharam` : "") +
    stat("Latência", p.latencyP50 == null ? "–" : `${p.latencyP50} ms`, "", p.latencyP95 == null ? "" : `95% até ${p.latencyP95} ms`) +
    stat("Fila de erros", p.deadLettered, p.deadLettered ? "bad" : "");
  for (const [group, g] of Object.entries(p.groups)) {
    const all = g.received === p.sent && p.sent > 0;
    const failed = g.failed ? ` · ${g.failed} na fila de erros` : "";
    const cls = g.duplicates > 0 ? "warn" : all ? "ok" : "";
    const extra = `${all ? "todas · " : ""}${g.duplicates} repetida${g.duplicates === 1 ? "" : "s"}${failed}`;
    html += stat(GROUP_LABEL[group] || group, g.received, cls, extra);
  }
  $("#pub-stats").innerHTML = html;

  const subs = s.instances.filter((i) => i.kind === "subscritor");
  $("#subs").innerHTML = subs.length === 0
    ? `<div class="empty">Sem aplicações a ler. Junte instâncias ao Painel de estado ou à Qualidade.</div>`
    : subs.map((i) => `
      <div class="card">
        <div class="card-h"><b>${esc(i.name)}</b><span class="tag">${esc(GROUP_LABEL[i.group] || i.group)}</span>
          <button class="link" data-remove="${esc(i.name)}" title="Sai do grupo e avisa">Sair</button></div>
        <div class="role">instância da aplicação ${esc(GROUP_LABEL[i.group] || i.group)} · ${esc(COMMIT_LABEL[i.commitMode] || "")}</div>
        <div class="meta">${partitionsInfo(s, i)}<span>Recebidas <b>${i.count}</b></span>${i.duplicates ? `<span class="dup">Repetidas <b>${i.duplicates}</b></span>` : ""}</div>
        <div class="last">${i.last.map((l) => `<div class="${l.endsWith("repetida") ? "dup" : ""}">${keyDot(l)}${esc(l)}</div>`).join("") || "<div>à espera de mensagens</div>"}</div>
        <div class="controls">
          <button class="chip ${i.failing ? "on" : ""}" data-fail="${esc(i.name)}" data-on="${!i.failing}">Falha a processar</button>
          <button class="chip danger" data-crash="${esc(i.name)}">Desligar de repente</button>
        </div>
      </div>`).join("");

  explainPublisher(s, subs);
}

function explainPublisher(s, subs) {
  const p = s.publisher;
  const isSub = (who) => !who.startsWith("R") && who !== "Equipamento" && who !== "Máquinas" && who !== "Lab";
  const measure = recent(s.events, (e) => e.kind === "medida" && isSub(e.who), 10);
  const crash = recent(s.events, (e) => e.text.startsWith("falha súbita") && isSub(e.who), 15);
  const redeliver = recent(s.events, (e) => e.who === "Lab" && e.kind === "falha" && e.text.includes("entregues de novo"), 15);
  if (measure && (!crash || measure.ms > crash.ms)) {
    const dupNote = redeliver
      ? " Quem assumiu recebe de novo o que a instância que falhou tratou desde a última confirmação: são as repetidas."
      : "";
    return legend("#pub-legend", `${measure.who} ${measure.text}.${dupNote}`, redeliver ? "warn" : "ok");
  }
  if (crash) {
    if (s.broker === "Pulsar") {
      return legend("#pub-legend", `${crash.who} falhou. O Pulsar dá pela ligação caída e volta a entregar a outra instância o que não estava confirmado.`, "bad");
    }
    return legend("#pub-legend", `${crash.who} falhou sem avisar. Durante cerca de 10 segundos o grupo não sabe e as partições dele ficam paradas; depois passam para outra instância.${redeliver ? " Como só confirmava a cada 5 s, o que tratou desde a última confirmação vai ser entregue de novo." : ""}`, "bad");
  }
  const left = recent(s.events, (e) => e.text === "saiu" && isSub(e.who), 8);
  if (left) {
    return legend("#pub-legend", `${left.who} saiu e avisou o grupo: confirmou o que já tinha tratado e as partições passaram de imediato para as outras instâncias, sem perder nem repetir mensagens.`, "ok");
  }
  if (subs.length === 0) {
    return legend("#pub-legend", "As máquinas publicam o seu estado. Instâncias da mesma aplicação repartem as mensagens; aplicações diferentes recebem cada uma a sua cópia.");
  }

  const byGroup = {};
  subs.forEach((i) => (byGroup[i.group] = byGroup[i.group] || []).push(i));
  const parts = Object.entries(byGroup).map(([g, list]) => list.length > 1
    ? `${names(list)} repartem as mensagens da aplicação ${GROUP_LABEL[g] || g}`
    : `${list[0].name} recebe todas as mensagens da aplicação ${GROUP_LABEL[g] || g}`);
  let text = parts.join("; ") + ".";
  if (Object.keys(byGroup).length > 1) text += " Cada aplicação recebe a sua cópia.";

  if (!p.running && p.sent > 0) {
    const groups = Object.entries(p.groups);
    const missing = groups.filter(([, g]) => g.received + g.failed < p.sent);
    const dup = groups.filter(([, g]) => g.duplicates > 0);
    const label = ([name]) => GROUP_LABEL[name] || name;
    if (groups.length === 0) {
      return legend("#pub-legend", `Envio parado. ${p.sent} enviadas, mas nenhuma aplicação estava a ler.`);
    }
    if (missing.length) {
      return legend("#pub-legend", `Envio parado. ${p.sent} enviadas. Ainda faltam mensagens em ${missing.map((m) => `${label(m)} (${p.sent - m[1].received - m[1].failed})`).join(", ")}: espere alguns segundos ou veja se há partições sem instância.`, "bad");
    }
    if (dup.length) {
      return legend("#pub-legend", `Envio parado. ${p.sent} enviadas e todas recebidas por cada aplicação: nenhuma perdida. ${dup.map((d) => `${label(d)} recebeu ${d[1].duplicates} repetida${d[1].duplicates === 1 ? "" : "s"}`).join("; ")}: mensagens já tratadas mas ainda não confirmadas quando a instância falhou. O ${s.broker} garante entrega "pelo menos uma vez"; a aplicação reconhece-as pelo identificador da mensagem.`, "warn");
    }
    return legend("#pub-legend", `Envio parado. ${p.sent} enviadas e todas recebidas ou na fila de erros: nenhuma perdida e nenhuma repetida neste teste.`, "ok");
  }
  legend("#pub-legend", p.running ? text : `${text} Carregue em Publicar.`);
}

function renderRequests(s) {
  const q = s.requests;
  const t = $("#req-toggle");
  t.textContent = q.running ? "Parar" : "Enviar pedidos";
  t.classList.toggle("stop", q.running);

  $("#req-stats").innerHTML =
    stat("Com resposta", q.ok, q.ok ? "ok" : "") +
    stat("Com erro", q.errors, q.errors ? "warn" : "") +
    stat("Sem resposta", q.timeouts, q.timeouts ? "bad" : "") +
    stat("Tempo de resposta", q.p50 == null ? "–" : `${q.p50} ms`, "", q.p95 == null ? "" : `95% até ${q.p95} ms`);

  const resps = s.instances.filter((i) => i.kind === "respondedor");
  $("#resps").innerHTML = resps.length === 0
    ? `<div class="empty">Sem serviços de receitas. Sem ninguém a responder, os pedidos ficam sem resposta.</div>`
    : resps.map((i) => `
      <div class="card ${i.failing ? "failing" : ""}">
        <div class="card-h"><b>${esc(i.name)}</b><span class="tag">${esc(GROUP_LABEL[i.group] || i.group)}</span>
          <button class="link" data-remove="${esc(i.name)}" title="Sai do grupo e avisa">Sair</button></div>
        <div class="role">instância que responde a pedidos de receita</div>
        <div class="meta">${partitionsInfo(s, i)}<span>Tratados <b>${i.count}</b></span>${i.errors ? `<span>Erros <b>${i.errors}</b></span>` : ""}</div>
        <div class="controls">
          ${[0, 1000, 4000].map((ms) => `<button class="chip ${i.delayMs === ms ? "on" : ""}" data-delay="${esc(i.name)}" data-ms="${ms}">${ms === 0 ? "Normal" : ms === 1000 ? "Lento 1 s" : "Muito lento 4 s"}</button>`).join("")}
          <button class="chip ${i.failing ? "on" : ""}" data-fail="${esc(i.name)}" data-on="${!i.failing}">Responde com erro</button>
          <button class="chip danger" data-crash="${esc(i.name)}">Desligar de repente</button>
        </div>
      </div>`).join("");

  explainRequests(s, resps);

  $("#req-results").innerHTML = q.last.length === 0
    ? `<div class="empty">Os resultados dos pedidos aparecem aqui.</div>`
    : q.last.map((r) => `
      <div class="row"><span class="t">${esc(r.time)}</span><span>${esc(r.body)}</span>
        <span class="s ${esc(r.status)}">${r.status === "ok" ? "Resposta" : r.status === "erro" ? "Erro" : "Sem resposta"}</span>
        <span class="t">${r.ms} ms</span><span class="d">${esc(r.detail)}</span></div>`).join("");
}

function explainRequests(s, resps) {
  const timeout = segValue("#req-timeout");
  const crash = recent(s.events, (e) => e.text.startsWith("falha súbita") && e.who.startsWith("R"), 15);
  if (crash) {
    if (state.broker === "Pulsar") {
      return legend("#req-legend", `${crash.who} falhou. O Pulsar volta a entregar a outro serviço os pedidos que ainda não estavam confirmados.`, "bad");
    }
    return legend("#req-legend", `${crash.who} falhou sem avisar. Até o grupo dar por isso (cerca de 10 segundos), os pedidos que lhe calham ficam sem resposta; depois outro serviço assume.`, "bad");
  }
  const left = recent(s.events, (e) => e.text === "saiu" && e.who.startsWith("R"), 8);
  if (left) {
    return legend("#req-legend", `${left.who} saiu e avisou o grupo: os outros serviços ficaram logo com os pedidos dele.`, "ok");
  }
  if (resps.length === 0) {
    return legend("#req-legend", "Ninguém a responder: quem pede recebe \"sem resposta\" ao fim do tempo limite. Os pedidos não se perdem, mas um serviço que chegue depois ignora os que já expiraram.", "warn");
  }

  const notes = [];
  const failing = resps.filter((i) => i.failing);
  if (failing.length) {
    notes.push(`${names(failing)} ${failing.length > 1 ? "estão" : "está"} a responder com erro: os pedidos que lhe calham voltam como erro, e quem pediu sabe logo que falhou.`);
  }
  const tooSlow = resps.filter((i) => i.delayMs >= timeout);
  const others = resps.filter((i) => i.delayMs < timeout && !i.failing);
  if (tooSlow.length) {
    notes.push(`${names(tooSlow)} demora mais do que o tempo limite: os pedidos que lhe calham ficam sem resposta${others.length ? `, mesmo com ${names(others)} livre` : ""}. Cada ${state.broker === "Pulsar" ? "chave" : "partição"} pertence a uma só instância.`);
  }
  const slow = resps.filter((i) => i.delayMs > 0 && i.delayMs < timeout);
  if (slow.length) {
    notes.push(`${names(slow)} está mais lento, mas responde dentro do tempo limite.`);
  }
  if ($("#req-invalid").checked) {
    notes.push("Cada 4.º pedido é inválido e volta como erro.");
  }
  if (notes.length) {
    return legend("#req-legend", notes.join(" "), tooSlow.length || failing.length ? "warn" : "");
  }
  legend("#req-legend", resps.length > 1
    ? `Cada pedido leva para onde responder e um número. ${names(resps)} repartem os pedidos e a resposta volta a quem pediu com o mesmo número.`
    : `Cada pedido leva para onde responder e um número. ${resps[0].name} trata todos os pedidos e a resposta volta a quem pediu com o mesmo número.`);
}

// ------------------------------------------------------------------ ações

document.addEventListener("click", (ev) => {
  const b = ev.target.closest("button");
  if (!b) return;

  if (b.dataset.env) {
    if (b.dataset.env !== state?.env &&
        confirm(`Mudar para o ambiente ${ENV_LABEL[b.dataset.env] || b.dataset.env}?\n\nTodas as instâncias e envios em curso são parados.`)) {
      call("POST", `/api/env/${encodeURIComponent(b.dataset.env)}`);
    }
    return;
  }
  if (b.dataset.commit) {
    if (b.dataset.commit !== state?.publisher.commitMode) {
      const subs = state?.instances.some((i) => i.kind === "subscritor");
      if (subs) toast("Aplica-se às instâncias que entrarem a partir de agora. Carregue em Repor para recomeçar com todas no mesmo modo.");
      call("POST", `/api/commit-mode/${b.dataset.commit}`);
    }
    return;
  }
  if (b.parentElement?.classList.contains("seg") && b.dataset.v) {
    b.parentElement.querySelectorAll("button").forEach((x) => x.classList.toggle("on", x === b));
    if (b.parentElement.id === "pub-rate" && state?.publisher.running) call("POST", `/api/publisher/start/${b.dataset.v}`);
    return;
  }
  if (b.dataset.addSub) return call("POST", `/api/subscribers/${b.dataset.addSub}`);
  if (b.dataset.addResp) return call("POST", `/api/responders/${b.dataset.addResp}`);
  if (b.dataset.remove) return call("DELETE", `/api/instances/${encodeURIComponent(b.dataset.remove)}`);
  if (b.dataset.crash) return call("POST", `/api/instances/${encodeURIComponent(b.dataset.crash)}/crash`);
  if (b.dataset.delay) return call("POST", `/api/instances/${encodeURIComponent(b.dataset.delay)}/delay/${b.dataset.ms}`);
  if (b.dataset.fail) return call("POST", `/api/instances/${encodeURIComponent(b.dataset.fail)}/fail/${b.dataset.on}`);
});

$("#pub-toggle").onclick = () =>
  state?.publisher.running ? call("POST", "/api/publisher/stop") : call("POST", `/api/publisher/start/${segValue("#pub-rate")}`);
$("#pub-once").onclick = () => call("POST", "/api/publisher/once");

$("#req-toggle").onclick = () => {
  if (state?.requests.running) return call("POST", "/api/requests/stop");
  call("POST", "/api/requests", {
    count: Number($("#req-count").value) || 10,
    intervalMs: 500,
    timeoutMs: segValue("#req-timeout"),
    invalidEvery: $("#req-invalid").checked ? 4 : 0,
  });
};

$("#setup").onclick = () => call("POST", "/api/setup");
$("#reset").onclick = () => {
  if (confirm("Repor o laboratório?\n\nPara os envios, retira todas as instâncias e limpa os contadores. Os topics não são apagados.")) {
    call("POST", "/api/reset");
  }
};

// ------------------------------------------------------------------ atualização

async function refresh() {
  try {
    const r = await fetch("/api/state");
    if (r.ok) render(await r.json());
  } catch {
    $("#conn").className = "conn bad";
    $("#conn span").textContent = "A aplicação não está a responder";
  }
}

refresh();
setInterval(refresh, 1000);
