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
 *        POST /sendVoice - {"chat_id", "voice_base64", "reply_to"?} sends a
 *          voice message (base64 OGG Opus audio) through the Bot API.
 *        POST /sendVideo - multipart/form-data with "video" (mp4, up to
 *          50 MB), optional "chat_id" (default -5164795516, Mohamed Work
 *          Space) and optional "caption" (max 1024 chars); forwards the
 *          video to the Bot API sendVideo. Same 5-second throttle as /send.
 *
 * What this does NOT do:
 *   - It never decides a reply. Replies are composed by the Muse agent
 *     after it has read the queue, and sent through POST /send.
 *
 * Why /send (and /voice) live here (2026-12-08 pivot):
 *   The token lives only in this service's environment (TELEGRAM_BOT_TOKEN
 *   in the Render dashboard), so the agent never holds the token and never
 *   calls the Bot API directly. /send is how a reply leaves; /voice is how
 *   the agent fetches a voice file to transcribe it. (An earlier note blamed
 *   the Muse-side credential swap for the 404s; that was wrong — the stored
 *   token contained spaces copied from BotFather's wrapped display, and a
 *   clean token works. The swap was never proven broken.)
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

// Minimal multipart/form-data parser (no dependencies).
// Returns { fields: {name: string}, files: {name: {filename, contentType, data: Buffer}} }.
function parseMultipart(body, boundary) {
  const boundaryBuf = Buffer.from(`--${boundary}`);
  const fields = {};
  const files = {};
  let idx = body.indexOf(boundaryBuf, 0);
  if (idx === -1) throw new Error("multipart boundary not found");
  let start = idx + boundaryBuf.length;
  for (;;) {
    if (body[start] === 45 && body[start + 1] === 45) break; // "--" = end
    if (body[start] === 13 && body[start + 1] === 10) start += 2;
    const headerEnd = body.indexOf("\r\n\r\n", start);
    if (headerEnd === -1) throw new Error("malformed multipart headers");
    const headers = body.subarray(start, headerEnd).toString("utf8");
    const dataStart = headerEnd + 4;
    const next = body.indexOf(Buffer.concat([Buffer.from("\r\n"), boundaryBuf]), dataStart);
    if (next === -1) throw new Error("malformed multipart body");
    const data = body.subarray(dataStart, next);
    const nameMatch = headers.match(/name="([^"]+)"/);
    const fileMatch = headers.match(/filename="([^"]*)"/);
    const typeMatch = headers.match(/Content-Type:\s*([^\r\n]+)/i);
    if (nameMatch) {
      const name = nameMatch[1];
      if (fileMatch && fileMatch[1] !== "") {
        files[name] = {
          filename: fileMatch[1],
          contentType: (typeMatch && typeMatch[1].trim()) || "application/octet-stream",
          data: Buffer.from(data),
        };
      } else {
        fields[name] = data.toString("utf8");
      }
    }
    start = next + 2 + boundaryBuf.length;
  }
  return { fields, files };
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

  // POST /sendVoice - {"chat_id", "voice_base64", "reply_to"?} sends a
  // voice message through the Bot API. The agent generates the audio
  // (TTS, OGG Opus) and sends it as base64; the poller forwards it as
  // multipart form data. Same 5-second throttle as /send (shared).
  if (request.method === "POST" && url.pathname === "/sendVoice") {
    let body = "";
    request.on("data", (chunk) => (body += chunk));
    request.on("end", async () => {
      try {
        const parsed = JSON.parse(body || "{}");
        const chatId = parsed.chat_id;
        const voiceBase64 = parsed.voice_base64;
        if (chatId === undefined || typeof voiceBase64 !== "string" || voiceBase64.length === 0) {
          response.writeHead(400);
          response.end(
            JSON.stringify({ ok: false, error: "chat_id and non-empty voice_base64 are required" })
          );
          return;
        }
        const audio = Buffer.from(voiceBase64, "base64");
        if (audio.length === 0 || audio.length > 5 * 1024 * 1024) {
          response.writeHead(400);
          response.end(JSON.stringify({ ok: false, error: "voice audio must be 1 byte to 5 MB" }));
          return;
        }
        const now = Date.now();
        const waitMs = 5000 - (now - lastSendAt);
        if (waitMs > 0) {
          response.writeHead(429);
          response.end(
            JSON.stringify({ ok: false, error: "slow down", retry_after: Math.ceil(waitMs / 1000) })
          );
          return;
        }
        const form = new FormData();
        form.append("chat_id", String(chatId));
        form.append("voice", new Blob([audio], { type: "audio/ogg" }), "voice.oga");
        if (parsed.reply_to) form.append("reply_to_message_id", String(parsed.reply_to));
        const tgResponse = await fetch(`${API_BASE}/bot${TOKEN}/sendVoice`, {
          method: "POST",
          body: form,
        });
        const tgBody = await tgResponse.json().catch(() => ({}));
        if (!tgResponse.ok || !tgBody.ok) {
          const error = new Error(tgBody.description || `HTTP ${tgResponse.status}`);
          error.status = tgResponse.status;
          throw error;
        }
        lastSendAt = Date.now();
        response.writeHead(200);
        response.end(
          JSON.stringify({
            ok: true,
            message_id: tgBody.result.message_id,
            chat_id: tgBody.result.chat && tgBody.result.chat.id,
          })
        );
      } catch (error) {
        const status = error.status === 429 ? 429 : 502;
        response.writeHead(status);
        response.end(JSON.stringify({ ok: false, error: String((error && error.message) || error) }));
      }
    });
    return;
  }

  // POST /sendVideo - multipart/form-data with "video" (mp4, up to 50 MB),
  // optional "chat_id" (default -5164795516, Mohamed Work Space) and
  // optional "caption" (max 1024 chars). Forwards to the Bot API sendVideo.
  // Same 5-second throttle as /send and /sendVoice (shared).
  if (request.method === "POST" && url.pathname === "/sendVideo") {
    const contentType = request.headers["content-type"] || "";
    const boundaryMatch = contentType.match(/multipart\/form-data;\s*boundary=(.+)/i);
    if (!boundaryMatch) {
      response.writeHead(400);
      response.end(JSON.stringify({ ok: false, error: "multipart/form-data with a video file is required" }));
      return;
    }
    const boundary = boundaryMatch[1].replace(/^"|"$/g, "");
    const chunks = [];
    let total = 0;
    let tooLarge = false;
    request.on("data", (chunk) => {
      total += chunk.length;
      if (total > 55 * 1024 * 1024) { tooLarge = true; return; }
      chunks.push(chunk);
    });
    request.on("end", async () => {
      try {
        if (tooLarge) {
          response.writeHead(413);
          response.end(JSON.stringify({ ok: false, error: "upload over 55 MB" }));
          return;
        }
        const body = Buffer.concat(chunks);
        const { fields, files } = parseMultipart(body, boundary);
        const video = files.video;
        if (!video || video.data.length === 0) {
          response.writeHead(400);
          response.end(JSON.stringify({ ok: false, error: "video file (field \"video\") is required" }));
          return;
        }
        if (video.data.length > 50 * 1024 * 1024) {
          response.writeHead(413);
          response.end(JSON.stringify({ ok: false, error: "video over 50 MB" }));
          return;
        }
        const chatId = fields.chat_id !== undefined && fields.chat_id !== ""
          ? fields.chat_id
          : "-5164795516";
        const caption = fields.caption || "";
        if (caption.length > 1024) {
          response.writeHead(400);
          response.end(JSON.stringify({ ok: false, error: "caption over 1024 characters" }));
          return;
        }
        const now = Date.now();
        const waitMs = 5000 - (now - lastSendAt);
        if (waitMs > 0) {
          response.writeHead(429);
          response.end(JSON.stringify({ ok: false, error: "slow down", retry_after: Math.ceil(waitMs / 1000) }));
          return;
        }
        const form = new FormData();
        form.append("chat_id", String(chatId));
        form.append("video", new Blob([video.data], { type: video.contentType || "video/mp4" }), video.filename || "video.mp4");
        if (caption) form.append("caption", caption);
        const tgResponse = await fetch(`${API_BASE}/bot${TOKEN}/sendVideo`, {
          method: "POST",
          body: form,
        });
        const tgBody = await tgResponse.json().catch(() => ({}));
        if (!tgResponse.ok || !tgBody.ok) {
          const error = new Error(tgBody.description || `HTTP ${tgResponse.status}`);
          error.status = tgResponse.status;
          throw error;
        }
        lastSendAt = Date.now();
        response.writeHead(200);
        response.end(JSON.stringify({
          ok: true,
          message_id: tgBody.result.message_id,
          chat_id: tgBody.result.chat && tgBody.result.chat.id,
        }));
      } catch (error) {
        const status = error.status === 429 ? 429 : 502;
        if (!response.headersSent) {
          response.writeHead(status);
          response.end(JSON.stringify({ ok: false, error: String((error && error.message) || error) }));
        }
      }
    });
    return;
  }

  // GET /voice?file_id=... - downloads a Telegram voice/audio file (by
  // file_id) through the Bot API and streams it back. The agent uses this
  // to transcribe voice messages: the poller holds the token, so only it
  // can call getFile and download the file. Voice files are small; the
  // download is capped at 10 MB.
  if (request.method === "GET" && url.pathname === "/voice") {
    const fileId = url.searchParams.get("file_id");
    if (!fileId) {
      response.writeHead(400);
      response.end(JSON.stringify({ ok: false, error: "file_id is required" }));
      return;
    }
    (async () => {
      try {
        const fileResponse = await fetch(
          `${API_BASE}/bot${TOKEN}/getFile?file_id=${encodeURIComponent(fileId)}`
        );
        const fileBody = await fileResponse.json().catch(() => ({}));
        if (!fileResponse.ok || !fileBody.ok || !fileBody.result || !fileBody.result.file_path) {
          throw new Error(fileBody.description || `getFile HTTP ${fileResponse.status}`);
        }
        const download = await fetch(`${API_BASE}/file/bot${TOKEN}/${fileBody.result.file_path}`);
        if (!download.ok || !download.body) {
          throw new Error(`file download HTTP ${download.status}`);
        }
        const chunks = [];
        let total = 0;
        for await (const chunk of download.body) {
          total += chunk.length;
          if (total > 10 * 1024 * 1024) {
            throw new Error("voice file over 10 MB");
          }
          chunks.push(chunk);
        }
        const buffer = Buffer.concat(chunks);
        response.writeHead(200, {
          "Content-Type": "audio/ogg",
          "Content-Length": buffer.length,
        });
        response.end(buffer);
      } catch (error) {
        if (!response.headersSent) {
          response.writeHead(502);
          response.end(
            JSON.stringify({ ok: false, error: String((error && error.message) || error) })
          );
        }
      }
    })();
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
