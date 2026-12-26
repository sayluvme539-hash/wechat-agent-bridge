// Bridge daemon: iLink long-poll <-> local JSONL queues.
//
//   inbound : queue/inbound.jsonl   (one JSON object per user message)
//   outbound: queue/outbound.jsonl  (agent side appends {to_user_id, text}
//             or {to_user_id, image_path|file_path|video_path[, text]})
//
// Typing: on each inbound user message the daemon shows a "typing"
// indicator until the reply goes out (getconfig/sendtyping). Replies are
// capped at 8 outbound lines per user message (iLink hard limit is 10 bot
// messages; the 11th fails with ret=-2).
//
// Your agent runtime (cron, hook, webhook, or a plain file watcher) is expected to (a) read new inbound lines, wake an agent
// turn, and (b) append the agent's reply to outbound.jsonl. This daemon then
// sends it with the latest stored context_token for that user.
//
// Media: inbound voice -> voice_item.text transcription fills text/voice_text;
// inbound image -> CDN download + AES-128-ECB decrypt to queue/media/;
// outbound image/file/video -> getuploadurl + encrypted CDN upload + sendmessage.
// Outbound voice is NOT supported (no SILK encoder; official plugin package has no
// voice-send path either). 
//
// Two concurrent loops in one process:
//   - sendLoop()    : every 1s, drains outbound.jsonl and sends (sole owner
//                     of outbound.offset).
//   - receiveLoop() : getUpdates long-poll, appends inbound.jsonl (sole owner
//                     of the sync cursor).
// Exits immediately when no account token is configured.

import fs from "node:fs";
import path from "node:path";

import {
  DEFAULT_BASE_URL,
  downloadImageBuffer,
  downloadFileBuffer,
  getConfig,
  getUpdates,
  loadAccount,
  loadContextToken,
  loadSyncBuf,
  notifyStart,
  notifyStop,
  resolveStateDir,
  saveContextToken,
  saveSyncBuf,
  sendImageMessage,
  sendTextMessage,
  uploadImageToCdn,
  uploadFileToCdn,
  sendFileMessage,
  sendTyping,
  sendVideoMessage,
  uploadVideoToCdn,
} from "./ilink-client.mjs";

const STALE_TOKEN_ERRCODE = -14; // server: bot token stale/expired
const stateDir = resolveStateDir();
const queueDir = path.join(stateDir, "..", "queue");
const inboundPath = path.join(queueDir, "inbound.jsonl");
const outboundPath = path.join(queueDir, "outbound.jsonl");
const outboundOffsetPath = path.join(queueDir, "outbound.offset");
const mediaDir = path.join(queueDir, "media");

const accountId = process.env.WECHAT_BRIDGE_ACCOUNT_ID;
const account = accountId ? loadAccount(stateDir, accountId) : null;
if (!account?.token) {
  console.error("No account token configured. Run the QR login first (user must scan).");
  process.exit(2);
}
const baseUrl = account.baseUrl || DEFAULT_BASE_URL;
const token = account.token;

fs.mkdirSync(queueDir, { recursive: true });
fs.mkdirSync(mediaDir, { recursive: true });

/** Sniff an image container from magic bytes (decrypted CDN payload). */
function sniffImageExt(buf) {
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return "jpg";
  if (buf.length >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return "png";
  if (buf.length >= 6 && buf.toString("ascii", 0, 3) === "GIF") return "gif";
  if (buf.length >= 12 && buf.toString("ascii", 0, 4) === "RIFF" && buf.toString("ascii", 8, 12) === "WEBP") return "webp";
  return "jpg"; // WeChat images are JPEG in practice; keep a viewable extension
}

function appendInbound(record) {
  fs.appendFileSync(inboundPath, JSON.stringify(record) + "\n", "utf-8");
}

// The outbound offset advances only after a line has actually been sent
// (or deliberately dropped). The old drain-then-send order committed the
// offset for the whole batch up front, so a kill mid-batch (and every
// watchdog restart used to end in a SIGKILL) silently lost queued replies.
function readOutboundLines() {
  if (!fs.existsSync(outboundPath)) return [];
  return fs.readFileSync(outboundPath, "utf-8").split("\n").filter(Boolean);
}

function outboundOffset() {
  return fs.existsSync(outboundOffsetPath)
    ? parseInt(fs.readFileSync(outboundOffsetPath, "utf-8"), 10) || 0
    : 0;
}

function commitOutbound(n) {
  fs.writeFileSync(outboundOffsetPath, String(n), "utf-8");
}

let buf = loadSyncBuf(stateDir, accountId);
let stopping = false;
// SIGTERM must not wait for the in-flight long-poll (up to 35s): systemd's
// TimeoutStopSec is 15s, so a flag-only shutdown gets SIGKILLed every time
// (seen 2026-12-07 16:11). Give the loops 3s to wind down, then exit.
function shutdown() {
  if (stopping) return;
  stopping = true;
  setTimeout(() => process.exit(0), 3000).unref();
}
process.on("SIGINT", shutdown);
process.on("SIGTERM", shutdown);

function logErr(msg) {
  console.error(`[${new Date().toISOString()}] ${msg}`);
}

// ---------------------------------------------------------------------------
// Typing indicator + per-message reply cap (added 2026-11-29, mirroring the
// official plugin package's behaviour):
// - When a user message arrives, show "typing" (getconfig -> typing_ticket,
//   sendtyping status=1) and keep it alive while the reply is pending
//   (refresh every 8s, give up after 120s). Sending a reply cancels it.
// - iLink allows at most 10 bot messages per user message; the 11th fails
//   with ret=-2. A captioned media reply costs 2 messages, so outbound queue
//   lines are capped at 8 per user message; extra lines are dropped + logged.
// ---------------------------------------------------------------------------
const REPLY_CAP_LINES = 8;
const replyCountByUser = new Map();
const sendAttempts = new Map(); // outbound line index -> consecutive send failures
const capWarnedFor = new Set();
const typingByUser = new Map(); // userId -> { ticket, since, lastSent }

async function startTyping(userId, contextToken) {
  try {
    const cfg = await getConfig({ baseUrl, token, ilinkUserId: userId, contextToken });
    const ticket = cfg?.typing_ticket;
    if (!ticket) return;
    await sendTyping({ baseUrl, token, ilinkUserId: userId, typingTicket: ticket, status: 1 });
    typingByUser.set(userId, { ticket, since: Date.now(), lastSent: Date.now() });
  } catch (err) {
    console.error(`typing start failed: ${String(err).slice(0, 120)}`);
  }
}

async function stopTyping(userId) {
  const st = typingByUser.get(userId);
  if (!st) return;
  typingByUser.delete(userId);
  try {
    await sendTyping({ baseUrl, token, ilinkUserId: userId, typingTicket: st.ticket, status: 2 });
  } catch {
    /* the indicator also expires server-side; never break sending over it */
  }
}

function refreshTyping() {
  const now = Date.now();
  for (const [userId, st] of typingByUser) {
    if (now - st.since > 120_000) {
      void stopTyping(userId);
    } else if (now - st.lastSent > 8_000) {
      st.lastSent = now;
      void sendTyping({ baseUrl, token, ilinkUserId: userId, typingTicket: st.ticket, status: 1 }).catch(() => {});
    }
  }
}

await notifyStart({ baseUrl, token }).catch(() => {});

// Outbound sender loop: independent of the inbound long-poll, so a queued
// reply goes out within ~1s instead of waiting for the current getUpdates
// call (up to ~35s) to finish. This loop is the ONLY reader/writer of
// outbound.offset, so there is no race on that file.
async function sendLoop() {
  while (!stopping) {
    refreshTyping();
    const lines = readOutboundLines();
    let offset = outboundOffset();
    for (; offset < lines.length; offset++) {
      let out;
      try {
        out = JSON.parse(lines[offset]);
      } catch {
        logErr(`outbound line ${offset + 1} is not valid JSON; skipping`);
        commitOutbound(offset + 1);
        continue;
      }
      // Reply cap: at most REPLY_CAP_LINES outbound lines per user message.
      const sentLines = replyCountByUser.get(out.to_user_id) ?? 0;
      if (sentLines >= REPLY_CAP_LINES) {
        if (!capWarnedFor.has(out.to_user_id)) {
          capWarnedFor.add(out.to_user_id);
          logErr(`reply cap reached for ${out.to_user_id}; dropping extra outbound lines until their next message`);
        }
        commitOutbound(offset + 1);
        continue;
      }
      replyCountByUser.set(out.to_user_id, sentLines + 1);
      await stopTyping(out.to_user_id);
      const contextToken = loadContextToken(stateDir, accountId, out.to_user_id);
      try {
        if (out.image_path) {
          // Outbound image: {to_user_id, image_path[, text caption]}.
          // image_path is resolved relative to the project dir.
          const filePath = path.isAbsolute(out.image_path)
            ? out.image_path
            : path.join(process.cwd(), out.image_path);
          const uploaded = await uploadImageToCdn({ baseUrl, token, toUserId: out.to_user_id, filePath });
          await sendImageMessage({
            baseUrl,
            token,
            toUserId: out.to_user_id,
            text: out.text ?? "",
            uploaded,
            contextToken,
          });
        } else if (out.file_path) {
          // Outbound file: {to_user_id, file_path[, text caption]}.
          const filePath = path.isAbsolute(out.file_path)
            ? out.file_path
            : path.join(process.cwd(), out.file_path);
          const uploaded = await uploadFileToCdn({ baseUrl, token, toUserId: out.to_user_id, filePath });
          await sendFileMessage({
            baseUrl,
            token,
            toUserId: out.to_user_id,
            text: out.text ?? "",
            fileName: path.basename(filePath),
            uploaded,
            contextToken,
          });
        } else if (out.video_path) {
          // Outbound video: {to_user_id, video_path[, text caption]}.
          const filePath = path.isAbsolute(out.video_path)
            ? out.video_path
            : path.join(process.cwd(), out.video_path);
          const uploaded = await uploadVideoToCdn({ baseUrl, token, toUserId: out.to_user_id, filePath });
          await sendVideoMessage({
            baseUrl,
            token,
            toUserId: out.to_user_id,
            text: out.text ?? "",
            uploaded,
            contextToken,
          });
        } else if (out.text) {
          await sendTextMessage({
            baseUrl,
            token,
            toUserId: out.to_user_id,
            text: out.text,
            contextToken,
          });
        } else {
          logErr(`send skipped: outbound line has neither text nor image_path`);
        }
      } catch (err) {
        // Transient send failure: leave the offset uncommitted so this line
        // is retried next round; after 3 attempts treat it as a dead letter
        // so one poison line cannot block the queue forever.
        const attempts = (sendAttempts.get(offset) ?? 0) + 1;
        sendAttempts.set(offset, attempts);
        if (attempts >= 3) {
          logErr(`send failed 3x, dropping outbound line ${offset + 1}: ${String(err)}`);
        } else {
          logErr(`send failed (attempt ${attempts}), will retry outbound line ${offset + 1}: ${String(err)}`);
          break;
        }
      }
      sendAttempts.delete(offset);
      commitOutbound(offset + 1);
      if (stopping) break;
    }
    await new Promise((r) => setTimeout(r, 250));
  }
}

// Inbound receiver loop: sole owner of the getUpdates sync cursor.
let pollFailures = 0;
async function receiveLoop() {
  while (!stopping) {
    let resp;
    try {
      resp = await getUpdates({ baseUrl, token, getUpdatesBuf: buf });
    } catch (err) {
      // Back off exponentially (3s -> 30s cap) and log only the first
      // failure plus a recovery line: a long network outage previously
      // produced one identical log line every ~3s (207 in a row on
      // 2026-12-07) with no timestamps, which hid when things happened.
      pollFailures += 1;
      const backoff = Math.min(3000 * 2 ** Math.min(pollFailures - 1, 4), 30_000);
      if (pollFailures === 1) {
        logErr(`getUpdates failed: ${String(err)}; backing off up to 30s`);
      }
      await new Promise((r) => setTimeout(r, backoff));
      continue;
    }
    if (pollFailures > 0) {
      logErr(`getUpdates recovered after ${pollFailures} failure(s)`);
      pollFailures = 0;
    }
    if ((resp.ret && resp.ret !== 0) || resp.errcode === STALE_TOKEN_ERRCODE) {
      // The official plugin pauses the session for 1h on -14; re-login may be needed.
      logErr(`getUpdates ret=${resp.ret} errcode=${resp.errcode} errmsg=${resp.errmsg ?? ""}`);
      if (resp.errcode === STALE_TOKEN_ERRCODE || resp.ret === STALE_TOKEN_ERRCODE) {
        stopping = true; // also stops sendLoop so the process can exit
        break;
      }
      await new Promise((r) => setTimeout(r, 3000));
      continue;
    }
    if (resp.get_updates_buf) {
      buf = resp.get_updates_buf;
      saveSyncBuf(stateDir, accountId, buf);
    }
    for (const msg of resp.msgs ?? []) {
      if (msg.message_type !== 1) continue; // USER messages only
      if (msg.context_token) {
        saveContextToken(stateDir, accountId, msg.from_user_id, msg.context_token);
      }
      const items = msg.item_list ?? [];
      const text = items
        .filter((i) => i.type === 1)
        .map((i) => i.text_item?.text ?? "")
        .join("");
      // Inbound voice (type 3): server-side transcription in voice_item.text.
      // Record it verbatim and use it as the text body when there is no text,
      // so the agent side can handle voice exactly like a text message.
      const voiceItem = items.find((i) => i.type === 3);
      const voiceText = voiceItem?.voice_item?.text ?? null;
      const voicePlaytime = voiceItem?.voice_item?.playtime ?? null;
      // Inbound image (type 2): download from CDN + AES-128-ECB decrypt to
      // queue/media/<message_id>.<ext>. Only the local path + metadata go
      // into the queue record; the aes key never leaves this process.
      let imagePath = null;
      let imageMeta = null;
      let imageError = null;
      const imageItem = items.find((i) => i.type === 2);
      if (imageItem) {
        try {
          const buf = await downloadImageBuffer({ imageItem: imageItem.image_item });
          const ext = sniffImageExt(buf);
          const fileName = `${msg.message_id}.${ext}`;
          const filePath = path.join(mediaDir, fileName);
          fs.writeFileSync(filePath, buf);
          imagePath = path.relative(process.cwd(), filePath);
          imageMeta = {
            size_bytes: buf.length,
            ...(imageItem.image_item?.thumb_width ? { thumb_width: imageItem.image_item.thumb_width } : {}),
            ...(imageItem.image_item?.thumb_height ? { thumb_height: imageItem.image_item.thumb_height } : {}),
            ...(imageItem.image_item?.mid_size ? { mid_size: imageItem.image_item.mid_size } : {}),
          };
        } catch (err) {
          imageError = String(err).slice(0, 200);
          console.error(`image download failed msg=${msg.message_id}: ${imageError}`);
        }
      }
      // Inbound file (type 4): same CDN download + decrypt as images, saved
      // under its original (sanitized) file name so document templates and
      // other attachments survive the bridge.
      let filePath = null;
      let fileName = null;
      let fileError = null;
      const fileItem = items.find((i) => i.type === 4);
      if (fileItem) {
        try {
          const buf = await downloadFileBuffer({ fileItem: fileItem.file_item });
          const rawName = String(fileItem.file_item?.file_name ?? "file.bin");
          const safeName = path.basename(rawName).replace(/[^\w.\-\u4e00-\u9fff ]/g, "_") || "file.bin";
          fileName = safeName;
          const target = path.join(mediaDir, `${msg.message_id}-${safeName}`);
          fs.writeFileSync(target, buf);
          filePath = path.relative(process.cwd(), target);
        } catch (err) {
          fileError = String(err).slice(0, 200);
          console.error(`file download failed msg=${msg.message_id}: ${fileError}`);
        }
      }
      appendInbound({
        received_at: new Date().toISOString(),
        message_id: msg.message_id,
        from_user_id: msg.from_user_id,
        group_id: msg.group_id ?? null,
        text: text || voiceText || "",
        voice_text: voiceText,
        ...(voicePlaytime != null ? { voice_playtime_ms: voicePlaytime } : {}),
        image_path: imagePath,
        ...(imageMeta ? { image_meta: imageMeta } : {}),
        ...(imageError ? { image_error: imageError } : {}),
        ...(filePath ? { file_path: filePath, file_name: fileName } : {}),
        ...(fileError ? { file_error: fileError } : {}),
        raw_item_types: items.map((i) => i.type),
      });
      // Fresh user message: reset the reply allowance and show "typing"
      // while the agent side prepares a reply.
      replyCountByUser.set(msg.from_user_id, 0);
      capWarnedFor.delete(msg.from_user_id);
      void startTyping(msg.from_user_id, msg.context_token);
    }
  }
}

await Promise.all([sendLoop(), receiveLoop()]);

await notifyStop({ baseUrl, token }).catch(() => {});
