/**
 * Mariam Telegram bot: polling service (skeleton, not yet deployed).
 *
 * What this does:
 *   1. Long-polls Telegram getUpdates for the Mariam bot and appends every
 *      new update to queue.jsonl (one JSON object per line).
 *   2. Serves a tiny HTTP API so the Muse agent can read the queue and
 *      acknowledge what it has handled:
 *        GET  /health  - liveness plus queue depth, last offset, last poll time
 *        GET  /queue   - unacknowledged queued messages (newest last)
 *        POST /ack     - {"update_ids": [...]} marks updates consumed
 *        POST /send    - {"chat_id", "text", "reply_to"?} sends one message
 *          through the Bot API with the token from the environment.
 *
 * What this does NOT do:
 *   - It never decides a reply. Replies are composed by the Muse agent
 *     after it has read the queue, and sent through POST /send.
 *
 * Why /send lives here (2026-12-08 pivot):
 *   The Muse-side credential swap for Telegram's url_path_segment
 *   placement does not work: the surrogate reaches Telegram literally
 *   and getMe answers 404, twice, even after a careful re-paste of the
 *   token. So the agent never holds the token and never calls the Bot
 *   API directly. The token lives only in this service's environment
 *   (TELEGRAM_BOT_TOKEN in the Render dashboard), and /send is the only
 *   way a reply leaves. bin/telegram_bot.py send stays unusable until
 *   the swap is fixed; do not use it.
 *
 * Token:
 *   Set TELEGRAM_BOT_TOKEN as an environment variable in the Render
 *   dashboard. Never put the token in this repo, in code, or in a file.
 *   The placeholder value TELEGRAM_BOT_TOKEN_PLACEHOLDER is rejected at
 *   startup on purpose.
 *
 * Free-tier reality (Render free plan, same pattern as the TalkTalk
 * signaling server):
 *   - The service sleeps after about 15 minutes without inbound HTTP
 *     traffic. Outbound polling alone does not keep it awake.
 *   - A sleeping service wakes on the next inbound request (the agent's
 *     /health check) and takes roughly 30-60 seconds to answer.
 *   - Telegram keeps unconfirmed updates for 24 hours, so nothing is lost
 *     while the service sleeps, as long as the poller confirms each batch
 *     with offset only after it has written it to the queue file.
 *   - The free filesystem is ephemeral: a redeploy wipes queue.jsonl and
 *     state.json. On restart the poller calls getUpdates without an offset,
 *     Telegram re-delivers every unconfirmed update, and duplicates are
 *     dropped by update_id. Updates already acknowledged are gone for good,
 *     so the agent must acknowledge only after it has read them.
 *
 * Run locally (no token needed for the HTTP endpoints):
 *   TELEGRAM_BOT_TOKEN=TELEGRAM_BOT_TOKEN_PLACEHOLDER node server.js
 *   curl http://localhost:3000/health
 *
 * Environment:
 *   TELEGRAM_BOT_TOKEN  required, the bot token from @BotFather
 *   PORT                set by Render; defaults to 3000 locally
 *   POLL_TIMEOUT        long-poll timeout in seconds (default 30)
 *   QUEUE_FILE          default ./queue.jsonl
 *   STATE_FILE          default ./state.json
 */

"use strict";

const http = require("http");
const fs = require("fs");
const path = require("path");

const PORT = Number(process.env.PORT || 3000);
const POLL_TIMEOUT = Number(process.env.POLL_TIMEOUT || 30);
const TOKEN = process.env.TELEGRAM_BOT_TOKEN || "";
const QUEUE_FILE = process.env.QUEUE_FILE || path.join(__dirname, "queue.jsonl");
const STATE_FILE = process.env.STATE_FILE || path.join(__dirname, "state.json");

const API_BASE = "https://api.telegram.org";

const state = { offset: 0, acked: [], lastPollAt: null, lastError: null };
let queueDepth = 0;

function log(message) {
  console.log(`[${new Date().toISOString()}] ${message}`);
}

function loadState() {
  try {
    const saved = JSON.parse(fs.readFileSync(STATE_FILE, "utf8"));
    if (typeof saved.offset === "number") state.offset = saved.offset;
    if (Array.isArray(saved.acked)) state.acked = saved.acked;
  } catch {
    // No state file yet (first run, or a redeploy wiped the disk). The
    // poller starts with offset 0 and Telegram re-delivers unconfirmed
    // updates; duplicates are dropped by update_id below.
  }
  try {
    const lines = fs.readFileSync(QUEUE_FILE, "utf8").split("\n").filter(Boolean);
    queueDepth = lines.length;
  } catch {
    queueDepth = 0;
  }
}

function saveState() {
  // Keep the acked list bounded so state.json cannot grow without limit.
  state.acked = state.acked.slice(-5000);
  fs.writeFileSync(STATE_FILE, JSON.stringify(state));
}

function appendToQueue(update) {
  const line = JSON.stringify({
    update_id: update.update_id,
    received_at: new Date().toISOString(),
    update,
  });
  fs.appendFileSync(QUEUE_FILE, line + "\n");
  queueDepth += 1;
}

function readQueue() {
  try {
    return fs
      .readFileSync(QUEUE_FILE, "utf8")
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line))
      .filter((entry) => !state.acked.includes(entry.update_id));
  } catch {
    return [];
  }
}

const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

async function pollOnce() {
  const params = new URLSearchParams({
    limit: "100",
    timeout: String(POLL_TIMEOUT),
  });
  if (state.offset > 0) params.set("offset", String(state.offset));
  const url = `${API_BASE}/bot${TOKEN}/getUpdates?${params}`;
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), (POLL_TIMEOUT + 15) * 1000);
  try {
    const response = await fetch(url, { signal: controller.signal });
    const body = await response.json();
    if (!response.ok || !body.ok) {
      const description = body.description || `HTTP ${response.status}`;
      if (response.status === 401) {
        log(`FATAL: Telegram rejected the token (401 ${description}). Polling stopped. Fix TELEGRAM_BOT_TOKEN.`);
        return "fatal";
      }
      if (response.status === 429 && body.parameters && body.parameters.retry_after) {
        log(`Rate limited (429). Waiting ${body.parameters.retry_after}s.`);
        await sleep(body.parameters.retry_after * 1000);
        return "retry";
      }
      throw new Error(description);
    }
    state.lastPollAt = new Date().toISOString();
    state.lastError = null;
    const seen = new Set(readQueue().map((entry) => entry.update_id));
    let newest = state.offset;
    for (const update of body.result || []) {
      if (update.update_id >= newest) newest = update.update_id + 1;
      if (seen.has(update.update_id)) continue;
      seen.add(update.update_id);
      appendToQueue(update);
    }
    if (newest !== state.offset) {
      state.offset = newest;
      saveState();
    }
    return "ok";
  } catch (error) {
    state.lastError = String(error && error.message ? error.message : error);
    log(`Poll error: ${state.lastError}`);
    return "retry";
  } finally {
    clearTimeout(timer);
  }
}

async function pollLoop() {
  let backoffMs = 5000;
  for (;;) {
    const result = await pollOnce();
    if (result === "fatal") return;
    if (result === "ok") {
      backoffMs = 5000;
    } else {
      await sleep(backoffMs);
      backoffMs = Math.min(backoffMs * 2, 60000);
    }
  }
}

function countQueueLines() {
  try {
    return fs.readFileSync(QUEUE_FILE, "utf8").split("\n").filter(Boolean).length;
  } catch {
    return 0;
  }
}

// One reply every 5 seconds at most, matching the loop guard in
// REPLY-LOOP.md. The agent spaces its own sends; this is the backstop.
let lastSendAt = 0;

async function sendMessage(chatId, text, replyTo) {
  const now = Date.now();
  const waitMs = 5000 - (now - lastSendAt);
  if (waitMs > 0) {
    return { throttled: true, retry_after: Math.ceil(waitMs / 1000) };
  }
  const payload = { chat_id: chatId, text };
  if (replyTo) payload.reply_parameters = { message_id: replyTo };
  const response = await fetch(`${API_BASE}/bot${TOKEN}/sendMessage`, {
    method: "POST",
    headers: { "Content-Type": "application/json" },
    body: JSON.stringify(payload),
  });
  const body = await response.json().catch(() => ({}));
  if (!response.ok || !body.ok) {
    const error = new Error(body.description || `HTTP ${response.status}`);
    error.status = response.status;
    error.retryAfter =
      body.parameters && body.parameters.retry_after
        ? body.parameters.retry_after
        : undefined;
    throw error;
  }
  lastSendAt = Date.now();
  return body.result;
}

function handleRequest(request, response) {
  const url = new URL(request.url, "http://localhost");
  response.setHeader("Content-Type", "application/json");

  if (request.method === "GET" && url.pathname === "/health") {
    response.writeHead(200);
    response.end(
      JSON.stringify({
        ok: true,
        service: "telegram-mariam-bot-poller",
        queue_depth: countQueueLines(),
        unacked: readQueue().length,
        last_offset: state.offset,
        last_poll_at: state.lastPollAt,
        last_error: state.lastError,
      })
    );
    return;
  }

  if (request.method === "GET" && url.pathname === "/queue") {
    response.writeHead(200);
    response.end(JSON.stringify({ messages: readQueue() }));
    return;
  }

  if (request.method === "POST" && url.pathname === "/ack") {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", () => {
      try {
        const parsed = JSON.parse(body || "{}");
        const ids = Array.isArray(parsed.update_ids) ? parsed.update_ids : [];
        for (const id of ids) {
          if (!state.acked.includes(id)) state.acked.push(id);
        }
        saveState();
        response.writeHead(200);
        response.end(JSON.stringify({ acked: ids.length, unacked: readQueue().length }));
      } catch {
        response.writeHead(400);
        response.end(JSON.stringify({ ok: false, error: "invalid JSON body" }));
      }
    });
    return;
  }

  if (request.method === "POST" && url.pathname === "/send") {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", async () => {
      try {
        const parsed = JSON.parse(body || "{}");
        const chatId = parsed.chat_id;
        const text = parsed.text;
        if (chatId === undefined || typeof text !== "string" || text.length === 0) {
          response.writeHead(400);
          response.end(
            JSON.stringify({ ok: false, error: "chat_id and non-empty text are required" })
          );
          return;
        }
        if (text.length > 4096) {
          response.writeHead(400);
          response.end(JSON.stringify({ ok: false, error: "text over 4096 characters" }));
          return;
        }
        const result = await sendMessage(chatId, text, parsed.reply_to);
        if (result.throttled) {
          response.writeHead(429);
          response.end(
            JSON.stringify({ ok: false, error: "slow down", retry_after: result.retry_after })
          );
          return;
        }
        response.writeHead(200);
        response.end(
          JSON.stringify({
            ok: true,
            message_id: result.message_id,
            chat_id: result.chat && result.chat.id,
          })
        );
      } catch (error) {
        const status = error.status === 429 ? 429 : 502;
        response.writeHead(status);
        response.end(
          JSON.stringify({
            ok: false,
            error: String((error && error.message) || error),
            retry_after: (error && error.retryAfter) || undefined,
          })
        );
      }
    });
    return;
  }

  response.writeHead(404);
  response.end(JSON.stringify({ ok: false, error: "not found" }));
}

if (TOKEN === "" || TOKEN === "TELEGRAM_BOT_TOKEN_PLACEHOLDER") {
  console.error(
    "TELEGRAM_BOT_TOKEN is not set (or is still the placeholder). " +
      "Set it in the Render dashboard as an environment variable; " +
      "never put the token in this repo."
  );
  process.exit(1);
}

loadState();
const server = http.createServer(handleRequest);
server.listen(PORT, () => {
  log(`Poller listening on port ${PORT}. Queue depth on disk: ${queueDepth}.`);
  pollLoop();
});
