"use strict";

const state = {
  queues: [], selected: null, messages: [], nextCursor: null, delivery: null,
  consumerRunning: false, activities: [], refreshTimer: null,
};

const $ = (selector) => document.querySelector(selector);
const $$ = (selector) => [...document.querySelectorAll(selector)];
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function api(path, options = {}) {
  const headers = { ...(options.headers || {}) };
  if (options.body !== undefined) headers["Content-Type"] = "application/json";
  const response = await fetch(path, { ...options, headers });
  if (response.status === 204) return null;
  const data = await response.json().catch(() => ({}));
  if (!response.ok) throw new Error(data.error?.message || `Request failed (${response.status})`);
  return data;
}

function activity(message) {
  state.activities.unshift({ time: new Date(), message });
  state.activities = state.activities.slice(0, 80);
  $("#activityCount").textContent = `${state.activities.length} events`;
  $("#activityLog").innerHTML = state.activities.map((item) =>
    `<li><time>${item.time.toLocaleTimeString([], { hour12: false })}</time>${escapeHtml(item.message)}</li>`
  ).join("");
}

function notify(message, error = false) {
  const toast = $("#toast");
  toast.textContent = message;
  toast.className = `toast show${error ? " error" : ""}`;
  clearTimeout(toast.timer);
  toast.timer = setTimeout(() => { toast.className = "toast"; }, 2600);
  activity(`${error ? "Error: " : ""}${message}`);
}

function escapeHtml(value) {
  return String(value).replace(/[&<>'"]/g, (char) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "'": "&#39;", '"': "&quot;" }[char]));
}

async function loadQueues() {
  try {
    state.queues = await api("/v1/queues");
    renderQueues();
    if (!state.selected && state.queues.length) await selectQueue(state.queues[0].config.name);
    $("#lastUpdated").textContent = `Last updated: ${new Date().toLocaleTimeString([], { hour12: false })}`;
  } catch (error) { notify(error.message, true); }
}

function renderQueues() {
  const query = $("#queueFilter").value.toLowerCase();
  const visible = state.queues.filter((item) => item.config.name.toLowerCase().includes(query));
  $("#queueList").innerHTML = visible.length ? visible.map((item) => `
    <button class="queue-item ${item.config.name === state.selected ? "active" : ""}" data-queue="${escapeHtml(item.config.name)}">
      <strong>${escapeHtml(item.config.name)}</strong><em>${item.counts.available}</em>
      <small>${item.config.order.toUpperCase()} queue</small><small>${item.config.priority_enabled ? "Priority" : "Standard"}</small>
    </button>`).join("") : `<p class="helper" style="padding:18px">No queues found.</p>`;
}

async function selectQueue(name) {
  state.selected = name;
  state.delivery = null;
  renderDelivery(); renderQueues();
  await refreshSelected();
}

async function refreshSelected(append = false) {
  if (!state.selected) return;
  try {
    const filter = $("#stateFilter").value;
    const cursor = append ? state.nextCursor : 0;
    const [details, listing] = await Promise.all([
      api(`/v1/queues/${encodeURIComponent(state.selected)}`),
      api(`/v1/queues/${encodeURIComponent(state.selected)}/messages?limit=100&after_offset=${cursor}${filter ? `&state=${filter}` : ""}`),
    ]);
    state.messages = append ? [...state.messages, ...listing.messages] : listing.messages;
    state.nextCursor = listing.next_after_offset;
    renderSelected(details);
  } catch (error) { notify(error.message, true); }
}

function renderSelected(details) {
  const { config, counts } = details;
  $("#queueHint").textContent = "Durable queue · at-least-once delivery";
  $("#queueName").textContent = config.name;
  $("#queueFlags").innerHTML = `<span>Mode: <b>${config.order.toUpperCase()}</b></span><span>Priority: <b>${config.priority_enabled ? "ENABLED" : "DISABLED"}</b></span>`;
  const bindings = {
    Available: counts.available, Delayed: counts.delayed, InFlight: counts.in_flight,
    Completed: counts.completed, Dead: counts.dead,
  };
  Object.entries(bindings).forEach(([key, value]) => {
    $(`#count${key}`).textContent = value.toLocaleString();
    $(`#flow${key}`).textContent = value.toLocaleString();
  });
  renderMessages(); renderQueues();
}

function renderMessages() {
  $("#messageRange").textContent = `${state.messages.length} message${state.messages.length === 1 ? "" : "s"} loaded`;
  $("#loadMore").hidden = state.nextCursor === null;
  if (!state.messages.length) {
    $("#messageRows").innerHTML = `<tr><td colspan="7" class="empty-cell">No messages match this view.</td></tr>`;
    return;
  }
  $("#messageRows").innerHTML = state.messages.map((message) => {
    const available = relativeTime(message.available_at);
    const action = message.state === "dead" ? `<button class="button button-outline button-small" data-redrive="${message.id}">Redrive</button>` : "";
    return `<tr><td>${message.offset}</td><td><span class="state-badge state-${message.state}">${message.state.replace("_", " ")}</span></td><td>${message.priority}</td><td>${message.delivery_count}</td><td>${available}</td><td title="${escapeHtml(JSON.stringify(message.payload))}">${escapeHtml(JSON.stringify(message.payload))}</td><td>${action}</td></tr>`;
  }).join("");
}

function relativeTime(timestamp) {
  const difference = new Date(timestamp).getTime() - Date.now();
  if (difference <= 0) return "now";
  if (difference < 60000) return `in ${Math.ceil(difference / 1000)}s`;
  return `in ${Math.ceil(difference / 60000)}m`;
}

async function createQueue(event) {
  event.preventDefault();
  if (event.submitter?.value === "cancel") { $("#createQueueDialog").close(); return; }
  try {
    const body = {
      name: $("#newQueueName").value,
      order: $("#newQueueOrder").value,
      priority_enabled: $("#newQueuePriority").checked,
      default_delay_seconds: Number($("#newQueueDelay").value),
      default_visibility_timeout_seconds: Number($("#newQueueVisibility").value),
      max_delivery_attempts: Number($("#newQueueAttempts").value),
      message_retention_seconds: Number($("#newQueueRetention").value),
    };
    await api("/v1/queues", { method: "POST", body: JSON.stringify(body) });
    $("#createQueueDialog").close();
    notify(`Created queue ${body.name}`);
    await loadQueues(); await selectQueue(body.name);
  } catch (error) { notify(error.message, true); }
}

async function publish(event) {
  event?.preventDefault();
  if (!state.selected) return notify("Select a queue first", true);
  try {
    const payload = JSON.parse($("#payloadInput").value);
    const headers = {};
    const key = $("#idempotencyInput").value.trim();
    if (key) headers["Idempotency-Key"] = key;
    const message = await api(`/v1/queues/${encodeURIComponent(state.selected)}/messages`, {
      method: "POST", headers, body: JSON.stringify({ payload, priority: Number($("#priorityInput").value), delay_seconds: Number($("#delayInput").value) }),
    });
    notify(`Published offset ${message.offset}`); await refreshSelected();
  } catch (error) { notify(error.message, true); }
}

async function consumeOne() {
  if (!state.selected) return notify("Select a queue first", true);
  try {
    state.delivery = await api(`/v1/queues/${encodeURIComponent(state.selected)}/messages/receive`, {
      method: "POST", body: JSON.stringify({ wait_timeout_seconds: Number($("#waitInput").value), visibility_timeout_seconds: Number($("#visibilityInput").value) }),
    });
    renderDelivery();
    notify(state.delivery ? `Leased offset ${state.delivery.message.offset}` : "No eligible message");
    await refreshSelected();
  } catch (error) { notify(error.message, true); }
}

function renderDelivery() {
  const delivery = state.delivery;
  ["#ackDelivery", "#nackDelivery", "#extendDelivery"].forEach((selector) => { $(selector).disabled = !delivery; });
  $("#deliveryBox").innerHTML = delivery ? `<p><strong>LEASED</strong> · offset ${delivery.message.offset}\nAttempts: ${delivery.message.delivery_count}\nExpires: ${escapeHtml(delivery.lease_expires_at)}\nPayload: ${escapeHtml(JSON.stringify(delivery.message.payload))}</p>` : `<p>No active browser delivery.</p>`;
}

async function deliveryAction(action) {
  if (!state.delivery || !state.selected) return;
  const { message, receipt_handle: receipt } = state.delivery;
  const bodies = {
    ack: { receipt_handle: receipt },
    nack: { receipt_handle: receipt, retry_delay_seconds: 0 },
    lease: { receipt_handle: receipt, visibility_timeout_seconds: Number($("#visibilityInput").value) },
  };
  try {
    await api(`/v1/queues/${encodeURIComponent(state.selected)}/messages/${message.id}/${action}`, { method: "POST", body: JSON.stringify(bodies[action]) });
    notify(`${action === "ack" ? "Acknowledged" : action === "nack" ? "Rejected" : "Extended"} offset ${message.offset}`);
    if (action !== "lease") state.delivery = null;
    else state.delivery.lease_expires_at = new Date(Date.now() + Number($("#visibilityInput").value) * 1000).toISOString();
    renderDelivery(); await refreshSelected();
  } catch (error) { notify(error.message, true); }
}

async function replay(event) {
  event.preventDefault();
  if (!state.selected) return notify("Select a queue first", true);
  try {
    const result = await api(`/v1/queues/${encodeURIComponent(state.selected)}/replays`, { method: "POST", body: JSON.stringify({ from_offset: Number($("#fromOffset").value), to_offset: Number($("#toOffset").value) }) });
    notify(`Replayed ${result.replayed_count} messages`); await refreshSelected();
  } catch (error) { notify(error.message, true); }
}

async function redrive(messageId) {
  try {
    const message = await api(`/v1/queues/${encodeURIComponent(state.selected)}/messages/${messageId}/redrive`, { method: "POST" });
    notify(`Redrove dead message as offset ${message.offset}`); await refreshSelected();
  } catch (error) { notify(error.message, true); }
}

async function runProducerBurst() {
  if (!state.selected) return notify("Select a queue first", true);
  const producers = Number($("#producerCount").value);
  const total = Number($("#producerMessages").value);
  notify(`Starting ${producers} producers for ${total} messages`);
  let cursor = 0;
  const worker = async (producer) => {
    while (cursor < total) {
      const index = cursor++;
      await api(`/v1/queues/${encodeURIComponent(state.selected)}/messages`, { method: "POST", body: JSON.stringify({ payload: { simulation: true, producer, sequence: index }, priority: index % 5, delay_seconds: index % 7 === 0 ? 2 : 0 }) });
    }
  };
  try { await Promise.all(Array.from({ length: producers }, (_, index) => worker(index + 1))); notify(`Producer burst published ${total} messages`); await refreshSelected(); }
  catch (error) { notify(error.message, true); }
}

async function startConsumers() {
  if (!state.selected || state.consumerRunning) return;
  state.consumerRunning = true; $("#startConsumers").disabled = true; $("#stopConsumers").disabled = false;
  const count = Number($("#consumerCount").value); const work = Number($("#consumerWork").value); const queue = state.selected;
  activity(`Started ${count} simulated consumers`);
  const consumeLoop = async (consumer) => {
    while (state.consumerRunning && state.selected === queue) {
      try {
        const delivery = await api(`/v1/queues/${encodeURIComponent(queue)}/messages/receive`, { method: "POST", body: JSON.stringify({ wait_timeout_seconds: 1, visibility_timeout_seconds: 30 }) });
        if (!delivery) continue;
        activity(`Consumer ${consumer} leased offset ${delivery.message.offset}`);
        await sleep(work);
        await api(`/v1/queues/${encodeURIComponent(queue)}/messages/${delivery.message.id}/ack`, { method: "POST", body: JSON.stringify({ receipt_handle: delivery.receipt_handle }) });
        activity(`Consumer ${consumer} ACKed offset ${delivery.message.offset}`);
      } catch (error) { activity(`Consumer ${consumer}: ${error.message}`); await sleep(250); }
    }
  };
  Promise.all(Array.from({ length: count }, (_, index) => consumeLoop(index + 1))).finally(() => { $("#startConsumers").disabled = false; $("#stopConsumers").disabled = true; });
}

function stopConsumers() { state.consumerRunning = false; activity("Stopping consumer pool"); }

function wireEvents() {
  $("#openCreateQueue").addEventListener("click", () => $("#createQueueDialog").showModal());
  $("#createQueueForm").addEventListener("submit", createQueue);
  $("#publishForm").addEventListener("submit", publish);
  $("#consumeOne").addEventListener("click", consumeOne);
  $("#ackDelivery").addEventListener("click", () => deliveryAction("ack"));
  $("#nackDelivery").addEventListener("click", () => deliveryAction("nack"));
  $("#extendDelivery").addEventListener("click", () => deliveryAction("lease"));
  $("#replayForm").addEventListener("submit", replay);
  $("#startProducers").addEventListener("click", runProducerBurst);
  $("#startConsumers").addEventListener("click", startConsumers);
  $("#stopConsumers").addEventListener("click", stopConsumers);
  $("#refreshQueues").addEventListener("click", loadQueues);
  $("#manualRefresh").addEventListener("click", () => refreshSelected());
  $("#loadMore").addEventListener("click", () => refreshSelected(true));
  $("#stateFilter").addEventListener("change", () => refreshSelected());
  $("#queueFilter").addEventListener("input", renderQueues);
  $("#queueList").addEventListener("click", (event) => { const button = event.target.closest("[data-queue]"); if (button) selectQueue(button.dataset.queue); });
  $("#messageRows").addEventListener("click", (event) => { const button = event.target.closest("[data-redrive]"); if (button) redrive(button.dataset.redrive); });
  $("#clearActivity").addEventListener("click", () => { state.activities = []; $("#activityLog").innerHTML = ""; $("#activityCount").textContent = "0 events"; });
  $$(".tab").forEach((tab) => tab.addEventListener("click", () => { $$(".tab").forEach((item) => item.classList.toggle("active", item === tab)); $$(".tab-panel").forEach((panel) => panel.classList.toggle("active", panel.dataset.panel === tab.dataset.tab)); }));
  window.addEventListener("keydown", (event) => { if (event.key === "/" && !/INPUT|TEXTAREA/.test(document.activeElement.tagName)) { event.preventDefault(); $("#queueFilter").focus(); } });
}

function tickClock() { $("#utcClock").textContent = `UTC ${new Date().toISOString().replace("T", " ").slice(0, 19)}Z`; }

async function init() {
  $("#serverUrl").textContent = window.location.origin;
  wireEvents(); tickClock(); setInterval(tickClock, 1000);
  await loadQueues();
  state.refreshTimer = setInterval(() => { if (state.selected) refreshSelected(); }, 2000);
}

init();
