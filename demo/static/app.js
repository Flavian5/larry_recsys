const state = {
  bootstrap: null,
  selectedUser: null,
  itemsById: new Map(),
  busy: false,
};

const $ = (selector) => document.querySelector(selector);

function escapeHtml(value) {
  return String(value ?? "")
    .replaceAll("&", "&amp;")
    .replaceAll("<", "&lt;")
    .replaceAll(">", "&gt;")
    .replaceAll('"', "&quot;")
    .replaceAll("'", "&#039;");
}

function initials(name) {
  return name
    .split(/\s+/)
    .slice(0, 2)
    .map((part) => part[0])
    .join("")
    .toUpperCase();
}

function setStatus(kind, label, detail) {
  const dot = $("#status-dot");
  dot.className = `status-dot ${kind || ""}`.trim();
  $("#status-label").textContent = label;
  $("#status-detail").textContent = detail;
}

function setBanner(message, kind = "warning") {
  const banner = $("#banner");
  if (!message) {
    banner.className = "banner hidden";
    banner.textContent = "";
    return;
  }
  banner.className = "banner";
  banner.textContent = message;
  banner.dataset.kind = kind;
}

async function init() {
  try {
    const response = await fetch("/api/bootstrap");
    if (!response.ok) throw new Error(`Bootstrap failed (${response.status})`);
    const data = await response.json();
    state.bootstrap = data;
    state.itemsById = new Map(data.items.map((item) => [item.id, item]));

    $("#item-count").textContent = data.counts.items;
    $("#user-count").textContent = data.counts.users;
    $("#interaction-count").textContent = data.counts.interactions;
    $("#llm-model").textContent = data.models.llm;
    $("#rerank-model").textContent = data.models.reranker;
    $("#llm-model").title = `${data.models.llm} (DeepSeek direct)`;
    $("#rerank-model").title = `${data.models.reranker} (OpenRouter)`;

    renderUsers();
    selectUser(data.users[0]);
    const hasLlm = Boolean(data.has_keys?.llm);
    const hasRerank = Boolean(data.has_keys?.rerank);
    if (hasLlm && hasRerank) {
      setStatus("live", "Live mode", "DeepSeek direct + OpenRouter reranker");
    } else if (hasLlm || hasRerank) {
      setStatus("live", "Partial live mode", "One provider key is missing; see warnings");
    } else {
      setStatus("cached", "Cached examples", "Set DEEPSEEK_API_KEY and OPENROUTER_API_KEY for live calls");
    }

    const params = new URLSearchParams(window.location.search);
    const requestedUser = params.get("user");
    const requestedQuery = params.get("q");
    if (requestedUser) {
      const user = data.users.find((candidate) => candidate.id === requestedUser);
      if (user) selectUser(user);
    }
    if (requestedQuery) {
      $("#query-input").value = requestedQuery;
      runRecommendation();
    }
  } catch (error) {
    setStatus("", "Server unavailable", "Could not load the demo data");
    setBanner(`Could not load the demo: ${error.message}`, "error");
  }
}

function renderUsers() {
  const list = $("#user-list");
  list.innerHTML = "";
  for (const user of state.bootstrap.users) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "user-card";
    button.dataset.userId = user.id;
    button.innerHTML = `
      <div class="user-card-top">
        <span class="avatar">${escapeHtml(initials(user.name))}</span>
        <span>
          <strong>${escapeHtml(user.name)}</strong>
          <small>${escapeHtml(user.home)} · ${user.history.length} saved</small>
        </span>
      </div>
    `;
    button.addEventListener("click", () => selectUser(user));
    list.appendChild(button);
  }
}

function selectUser(user) {
  state.selectedUser = user;
  for (const card of document.querySelectorAll(".user-card")) {
    card.classList.toggle("selected", card.dataset.userId === user.id);
  }
  $("#query-input").value = user.queries[0] || "";
  renderProfile(user);
  renderExamples(user);
  renderConstraints(null);
  $("#results").classList.add("hidden");
  setBanner("");
}

function renderProfile(user) {
  const history = user.history
    .map((id) => state.itemsById.get(id))
    .filter(Boolean)
    .map((item) => `<span class="pill history">${escapeHtml(item.name)}</span>`)
    .join("");
  $("#profile-card").classList.remove("empty-state");
  $("#profile-card").innerHTML = `
    <h2>${escapeHtml(user.name)}</h2>
    <p>${escapeHtml(user.description)}</p>
    <div class="profile-meta">
      <span class="pill">${escapeHtml(user.home)}</span>
      ${history || '<span class="pill">No history (cold start)</span>'}
    </div>
  `;
}

function renderExamples(user) {
  const container = $("#example-queries");
  container.innerHTML = "";
  for (const query of user.queries) {
    const button = document.createElement("button");
    button.type = "button";
    button.className = "example";
    button.textContent = query;
    button.addEventListener("click", () => {
      $("#query-input").value = query;
      runRecommendation();
    });
    container.appendChild(button);
  }
}

async function runRecommendation() {
  if (state.busy || !state.selectedUser) return;
  const query = $("#query-input").value.trim();
  if (!query) {
    setBanner("Type a query or pick one of the examples.", "error");
    return;
  }

  state.busy = true;
  const button = $("#recommend-button");
  button.disabled = true;
  button.textContent = "Working…";
  setBanner("");
  setStatus("", "Working", "querying BM25, dense, LLM, and reranker");

  try {
    const response = await fetch("/api/recommend", {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ user_id: state.selectedUser.id, query }),
    });
    const payload = await response.json();
    if (!response.ok) {
      throw new Error(payload.error || `Request failed (${response.status})`);
    }
    renderResults(payload);
    if (payload.mode === "cached") {
      setStatus("cached", "Cached example", "Set DEEPSEEK_API_KEY and OPENROUTER_API_KEY for live generation");
    } else {
      setStatus("live", "Live result", "DeepSeek V4.1 Flash + Voyage reranker");
    }
  } catch (error) {
    setStatus("", "Request failed", "See the message below");
    setBanner(error.message, "error");
  } finally {
    state.busy = false;
    button.disabled = false;
    button.textContent = "Recommend";
  }
}

function sourceBadges(sources) {
  return (sources || [])
    .map((source) => `<span class="source ${escapeHtml(source)}">${escapeHtml(source)}</span>`)
    .join("");
}

function renderConstraints(result) {
  const container = $("#applied-filters");
  if (!result || !result.constraints) {
    container.innerHTML = "";
    return;
  }
  const c = result.constraints;
  const labels = [];
  for (const category of c.categories || []) labels.push(`category: ${category}`);
  for (const neighborhood of c.neighborhoods || []) labels.push(`area: ${neighborhood}`);
  if (c.quiet) labels.push("quiet");
  if (c.loud) labels.push("loud");
  if (c.late) labels.push("late");
  if (c.early) labels.push("early");
  if (c.stroller) labels.push("stroller");
  if (c.vegetarian) labels.push("vegetarian");
  if (c.cheap) labels.push("cheap");
  labels.push(`pool: ${result.retrieval_pool}/${result.items_count}`);
  container.innerHTML = labels
    .map((label) => `<span class="filter-chip">${escapeHtml(label)}</span>`)
    .join("");
  if (result.constraint_fallback) {
    container.insertAdjacentHTML(
      "beforeend",
      '<span class="filter-chip warn">no exact match; full catalog used</span>',
    );
  }
}

function renderResults(result) {
  const view = $("#results");
  view.classList.remove("hidden");
  renderConstraints(result);

  const warnings = [...(result.warnings || [])];
  if (result.rerank_error) warnings.push(`Reranker error: ${result.rerank_error}`);
  setBanner(warnings.join(" "), warnings.length ? "warning" : "");

  const timings = result.timings_ms || {};
  const total = timings.total ? `${timings.total} ms internal` : "";
  const wall = timings.wall ? ` · ${timings.wall} ms wall` : "";
  $("#timing").textContent = `${result.mode === "cached" ? "cached result" : "live result"}${total ? ` · ${total}${wall}` : ""}`;

  const list = $("#reranked-list");
  list.innerHTML = "";
  for (const [index, row] of (result.reranked || []).entries()) {
    const item = row.item;
    const score = typeof row.score === "number" ? row.score.toFixed(3) : "—";
    const card = document.createElement("article");
    card.className = "result-card";
    card.innerHTML = `
      <div class="result-rank">${index + 1}</div>
      <div>
        <div class="result-title">
          <strong>${escapeHtml(item.name)}</strong>
          <span class="result-sub">${escapeHtml(item.category)} · ${escapeHtml(item.neighborhood)} · ${escapeHtml(item.price)}</span>
        </div>
        <p class="result-desc">${escapeHtml(item.description)}</p>
        <div class="source-badges">${sourceBadges(row.sources)}</div>
      </div>
      <div class="result-score">rerank<br />${escapeHtml(score)}</div>
    `;
    list.appendChild(card);
  }

  renderArm("#llm-arm", result.arms.llm.items || []);
  renderArm("#bm25-arm", (result.arms.bm25 || []).map((row) => ({ ...row.item, _score: row.score })));
  renderArm("#dense-arm", (result.arms.dense || []).map((row) => ({ ...row.item, _score: row.score })));

  const llm = result.arms.llm || {};
  $("#llm-latency").textContent = llm.latency_ms ? `${llm.latency_ms} ms` : "disabled";
  $("#bm25-count").textContent = `${(result.arms.bm25 || []).length} results`;
  $("#dense-count").textContent = `${(result.arms.dense || []).length} results`;

  const why = $("#llm-why");
  const invalid = llm.invalid_ids || [];
  why.innerHTML = "";
  if (llm.why) why.innerHTML = `<strong>Why:</strong> ${escapeHtml(llm.why)}`;
  if (invalid.length) {
    const warning = document.createElement("div");
    warning.className = "arm-item invalid";
    warning.textContent = `Ignored ${invalid.length} unknown ID(s): ${invalid.join(", ")}`;
    why.appendChild(warning);
  }
}

function renderArm(selector, items) {
  const container = $(selector);
  container.innerHTML = "";
  if (!items.length) {
    container.innerHTML = '<p class="arm-note">No candidates.</p>';
    return;
  }
  for (const item of items) {
    const row = document.createElement("div");
    row.className = "arm-item";
    const score = typeof item._score === "number" ? item._score.toFixed(3) : "";
    row.innerHTML = `
      <div class="arm-item-top">
        <strong>${escapeHtml(item.name)}</strong>
        <span>${escapeHtml(score)}</span>
      </div>
      <small>${escapeHtml(item.id)} · ${escapeHtml(item.category)} · ${escapeHtml(item.neighborhood)}</small>
    `;
    container.appendChild(row);
  }
}

$("#recommend-button").addEventListener("click", runRecommendation);
$("#query-input").addEventListener("keydown", (event) => {
  if (event.key === "Enter") runRecommendation();
});

init();
