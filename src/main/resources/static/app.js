"use strict";

const STATUS = {
  QUEUED: "Queued", RUNNING: "Running", SUCCEEDED: "Succeeded", FAILED: "Failed", CANCELLED: "Cancelled",
};
const OUTCOME = {
  SUCCEEDED: "Succeeded", FAILED: "Failed", LOST: "Lost, its copy stopped responding",
  RELEASED: "Handed back, its copy was shut down",
};
const PAGE = 25;
const REFRESH_MS = 700;
const $ = (id) => document.getElementById(id);
let filter = null; // a status, or null for all
let shown = PAGE;

function element(tag, text, className) {
  const node = document.createElement(tag);
  if (text !== undefined) node.textContent = text;
  if (className) node.className = className;
  return node;
}

async function api(path, options) {
  const response = await fetch(path, options);
  const body = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(body.detail || `The server answered with error ${response.status}`);
  return body;
}

const post = (path, body) => api(path, {
  method: "POST", headers: { "Content-Type": "application/json" }, body: body && JSON.stringify(body),
});

// ---------- Copies ----------

function drawCopies({ workers, running, leaseSeconds, answeredBy }) {
  $("copies").replaceChildren(...workers.map((worker) => {
    // A healthy copy reports three times per lease.
    const silent = worker.silentSeconds > leaseSeconds * 0.7;
    const jobs = running.filter((job) => job.claimedBy === worker.id);
    const copy = element("div", undefined, silent ? "copy silent" : "copy");
    const title = element("div");
    title.append(element("b", worker.id), element("span", silent
      ? `No sign of life for ${Math.round(worker.silentSeconds)} s`
      : `Running ${jobs.length} of ${worker.slots}${worker.id === answeredBy ? ", serving this page" : ""}`, "state"));
    const threads = element("div", undefined, "threads");
    for (let i = 0; i < worker.slots; i++) {
      threads.append(jobs[i] ? element("div", jobs[i].id, "thread busy") : element("div", "", "thread"));
    }
    copy.append(title, threads);
    return copy;
  }));
}

// ---------- Jobs ----------

function drawFilters(counts) {
  const all = Object.values(counts).reduce((a, b) => a + b, 0);
  const entries = [[null, "All", all], ...Object.entries(STATUS).map(([key, name]) => [key, name, counts[key]])];
  entries.forEach(([key, name, count], i) => {
    let button = $("filters").children[i];
    if (!button) { // made once, so that keyboard focus survives a refresh
      button = element("button");
      button.type = "button";
      button.addEventListener("click", () => {
        filter = key;
        shown = PAGE;
        refresh();
      });
      $("filters").append(button);
    }
    button.textContent = `${name} ${count.toLocaleString("en")}`;
    button.setAttribute("aria-pressed", filter === key);
  });
}

const rows = new Map(); // job id to its table row, reused so that buttons do not vanish mid-click

function drawJobs(jobs) {
  for (const id of rows.keys()) if (!jobs.some((job) => job.id === id)) rows.delete(id);
  const wanted = jobs.map((job) => {
    const version = [job.status, job.attempts, job.maxAttempts, job.lastError].join("|");
    let row = rows.get(job.id);
    if (!row || row.dataset.version !== version) {
      row = jobRow(job);
      row.dataset.version = version;
      rows.set(job.id, row);
    }
    return row;
  });
  const body = $("jobs");
  if (wanted.length !== body.children.length || wanted.some((row, i) => body.children[i] !== row)) {
    body.replaceChildren(...wanted);
  }
  $("empty").hidden = jobs.length > 0;
  $("more").hidden = jobs.length < shown || shown >= 200;
}

function jobRow(job) {
  const row = element("tr");
  const open = element("button", `#${job.id}`, "link");
  open.type = "button";
  open.setAttribute("aria-label", `Details of job ${job.id}`);
  open.addEventListener("click", () => act(() => showDetails(job.id)));
  const action = { QUEUED: ["Cancel", "cancel"], FAILED: ["Try again", "retry"] }[job.status];
  let button = "";
  if (action) {
    button = element("button", action[0]);
    button.type = "button";
    button.addEventListener("click", () => act(() => post(`api/jobs/${job.id}/${action[1]}`)));
  }
  const cells = [open, job.type, element("span", STATUS[job.status], `status ${job.status}`), job.priority,
    `${job.attempts} of ${job.maxAttempts}`, job.lastError ?? "", button];
  for (const content of cells) {
    const cell = element("td");
    cell.append(content);
    row.append(cell);
  }
  if (job.lastError) row.children[5].title = job.lastError;
  return row;
}

async function showDetails(id) {
  const job = await api(`api/jobs/${id}`);
  $("details-title").textContent = `Job ${job.id}: ${STATUS[job.status].toLowerCase()}`;
  $("details-payload").textContent = `${job.type} ${JSON.stringify(job.payload, null, 2)}`;
  const time = (value) => new Date(value).toLocaleTimeString();
  $("history").replaceChildren(...job.history.map((h) => {
    const item = element("li", h.outcome ? OUTCOME[h.outcome] : "Running now");
    const took = h.finishedAt ? `, took ${((new Date(h.finishedAt) - new Date(h.startedAt)) / 1000).toFixed(1)} s` : "";
    item.append(element("small", `${h.worker}, started ${time(h.startedAt)}${took}`));
    if (h.error && h.outcome === "FAILED") item.append(element("small", h.error));
    return item;
  }));
  if (!job.history.length) $("history").replaceChildren(element("p", `Not tried yet. Due at ${time(job.runAt)}.`, "hint"));
  $("details").showModal();
}

// ---------- Demo jobs ----------

const payment = (extra = {}, workMillis = 4000) => ({
  type: "demo.payment", payload: { amount: 100 + Math.floor(Math.random() * 900), workMillis }, ...extra,
});
const DEMOS = {
  payments: () => Array.from({ length: 50 }, () => payment({}, 2000 + Math.floor(Math.random() * 4000))),
  urgent: () => [payment({ priority: 9 })],
  flaky: () => [{ type: "demo.email", payload: { to: "someone@example.com", failTimes: 2 } }],
  broken: () => [{ type: "demo.payment", payload: { amount: -5 } }],
  later: () => [payment({ runAt: new Date(Date.now() + 30000).toISOString() })],
};

/** Runs something the person asked for, and shows the error if it fails. */
async function act(task) {
  $("message").className = "";
  $("message").textContent = "";
  try {
    const text = await task();
    if (typeof text === "string") $("message").textContent = text;
  } catch (error) {
    $("message").className = "error";
    $("message").textContent = error.message;
  }
  refresh();
}

document.querySelectorAll("[data-demo]").forEach((button) => button.addEventListener("click", async () => {
  button.disabled = true;
  await act(async () => {
    const jobs = await Promise.all(DEMOS[button.dataset.demo]().map((job) => post("api/jobs", job)));
    return jobs.length === 1 ? `Added job ${jobs[0].id}` : `Added ${jobs.length} jobs`;
  });
  button.disabled = false;
}));
$("more").addEventListener("click", () => {
  shown = Math.min(200, shown + PAGE);
  refresh();
});

// ---------- Refreshing ----------

let latest = 0;

async function refresh() {
  const mine = ++latest;
  try {
    const status = filter ? `&status=${filter}` : "";
    const [overview, jobs] = await Promise.all([api("api/overview"), api(`api/jobs?limit=${shown}${status}`)]);
    if (mine !== latest) return; // a newer refresh has started
    drawCopies(overview);
    drawFilters(overview.counts);
    drawJobs(jobs);
    $("connection").className = "";
    $("connection").textContent = "Live";
  } catch {
    if (mine !== latest) return;
    $("connection").className = "lost";
    $("connection").textContent = "Can't reach this copy. Trying again.";
  }
}

async function keepRefreshing() {
  if (!document.hidden) await refresh();
  setTimeout(keepRefreshing, REFRESH_MS);
}
keepRefreshing();
