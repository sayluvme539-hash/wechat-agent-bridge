// Bridge daemon: iLink long-poll <-> local JSONL queues.
//
//   inbound : queue/inbound.jsonl   (one JSON object per user message)
//   outbound: queue/outbound.jsonl  (agent side appends {to_user_id, text}
//             or {to_user_id, image_path|file_path|video_path[, text]})
//
// Typing: on each inbound user message the daemon shows a "typing"
// indicator until the reply goes out (getconfig/sendtyping). Replies are
// capped at 8 successfully sent API sub-requests per user message window
// (2026-12-29, fix B; iLink hard limit is 10 bot messages, the 11th fails
// with ret=-2; a captioned media reply costs 2 sub-requests).
//
// Your agent runtime (cron, hook, webhook, or a plain file watcher) is expected to (a) read new inbound lines, wake an agent
// turn, and (b) append the agent's reply to outbound.jsonl. This daemon then
// sends it with the latest stored context_token for that user.
//
// Media: inbound voice -> voice_item.text transcription fills text/voice_text;
// inbound image -> CDN download + AES-128-ECB decrypt to queue/media/;
// outbound image/file/video -> getuploadurl + encrypted CDN upload + sendmessage.
// With WECHAT_BRIDGE_MEDIA_RELAY=1 (2026-12-29, fix C) the CDN upload step is
// delegated to a local uploader (media-uploader.mjs) because the sandbox
// daemon cannot reach the WeChat CDN; this daemon stays the sole sender.
// Outbound voice is NOT supported (no SILK encoder; official package has no
// voice-send path either).
//
// Two concurrent loops in one process:
//   - sendLoop()    : every 1s, drains outbound.jsonl and sends (sole owner
//                     of outbound.offset).
//   - receiveLoop() : getUpdates long-poll, appends inbound.jsonl (sole owner
//                     of the sync cursor).
// Exits immediately when no account token is configured.

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";

import {
  DEFAULT_BASE_URL,
  aesEcbPaddedSize,
  downloadImageBuffer,
  downloadFileBuffer,
  getConfig,
  getUpdates,
  getUploadUrl,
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
  writeFileAtomic0600,
} from "./ilink-client.mjs";

const STALE_TOKEN_ERRCODE = -14; // server: bot token stale/expired
const stateDir = resolveStateDir();
const queueDir = path.join(stateDir, "..", "queue");
const inboundPath = path.join(queueDir, "inbound.jsonl");
const outboundPath = path.join(queueDir, "outbound.jsonl");
const outboundOffsetPath = path.join(queueDir, "outbound.offset");
const deadLetterPath = path.join(queueDir, "dead-letter.jsonl");
const progressPath = path.join(queueDir, "outbound-progress.json");
const replyCapPath = path.join(queueDir, "reply-cap.json");
const mediaDir = path.join(queueDir, "media");
const mediaTasksDir = path.join(queueDir, "media-tasks");
const mediaResultsDir = path.join(queueDir, "media-results");
const mediaPendingPath = path.join(queueDir, "media-pending.json");
const downloadTasksDir = path.join(queueDir, "download-tasks");
const downloadAcksDir = path.join(queueDir, "download-acks");
// Media upload relay (2026-12-29, fix C), opt-in: some hosts cannot
// reach novac2c.cdn.weixin.qq.com (DNS resolves to mainland IPs, connect
// times out), so direct outbound media upload always fails there while the
// text API works. In relay mode this daemon still owns getUploadUrl and
// sendmessage; only the CDN PUT is delegated to a local uploader via task /
// result files mirrored by sync-loop. Default off keeps direct upload for
// deployments whose host can reach the CDN.
const MEDIA_RELAY = process.env.WECHAT_BRIDGE_MEDIA_RELAY === "1";
const MEDIA_RELAY_TTL_MS = (() => {
  const hours = Number(process.env.WECHAT_BRIDGE_MEDIA_RELAY_TTL_HOURS);
  return (Number.isFinite(hours) && hours > 0 ? hours : 24) * 60 * 60 * 1000;
})();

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
if (MEDIA_RELAY) {
  fs.mkdirSync(mediaTasksDir, { recursive: true });
  fs.mkdirSync(mediaResultsDir, { recursive: true });
  fs.mkdirSync(downloadTasksDir, { recursive: true });
  fs.mkdirSync(downloadAcksDir, { recursive: true });
}

/** Sniff an image container from magic bytes (decrypted CDN payload). */
function sniffImageExt(buf) {
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return "jpg";
  if (buf.length >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return "png";
  if (buf.length >= 6 && buf.toString("ascii", 0, 3) === "GIF") return "gif";
  if (buf.length >= 12 && buf.toString("ascii", 0, 4) === "RIFF" && buf.toString("ascii", 8, 12) === "WEBP") return "webp";
  return "jpg"; // WeChat images are JPEG in practice; keep a viewable extension
}

// Inbound download relay (2026-12-29, fix D): in relay mode the sandbox
// daemon cannot reach the CDN, so inbound image/file items are NOT
// downloaded inline (that also stalled the poll loop and every message
// behind the image). Instead the download task is persisted atomically
// BEFORE the inbound record is appended and before the cursor advances;
// sync-loop mirrors tasks to the local VM, media-downloader.mjs fetches
// and decrypts there, and the hook resolves readiness from
// queue/download-results/<message_id>.json. Task files carry the aes key
// and signed CDN params: 0600, deleted by the downloader on completion.
function writeDownloadTask(kind, item, taskId, msg) {
  const inner = kind === "image" ? item.image_item : item.file_item;
  const mediaSrc = inner?.media ?? {};
  const media = {};
  for (const field of ["full_url", "encrypt_query_param", "aes_key"]) {
    if (mediaSrc[field] != null) media[field] = mediaSrc[field];
  }
  const now = Date.now();
  const task = {
    task_id: taskId,
    message_id: msg.message_id,
    kind,
    media,
    ...(inner?.aeskey ? { aeskey: inner.aeskey } : {}),
    ...(kind === "file" ? { file_name: String(inner?.file_name ?? "file.bin") } : {}),
    ...(inner?.thumb_width ? { thumb_width: inner.thumb_width } : {}),
    ...(inner?.thumb_height ? { thumb_height: inner.thumb_height } : {}),
    ...(inner?.mid_size ? { mid_size: inner.mid_size } : {}),
    ...(inner?.file_size ? { file_size: inner.file_size } : {}),
    created_at: new Date(now).toISOString(),
    expires_at: new Date(now + MEDIA_RELAY_TTL_MS).toISOString(),
  };
  // Idempotent on replay: same task id overwrites the same task file.
  // Fix E: ids are per-attachment (<safeMsgId>-image / -file) so a message
  // carrying both kinds no longer overwrites one task with the other, and
  // the record carries the id verbatim so hook/downloader/ack never
  // re-derive it (JS and Python \w disagree on non-ASCII ids).
  writeFileAtomic0600(path.join(downloadTasksDir, `${taskId}.json`), JSON.stringify(task, null, 2));
  return `queue/download-tasks/${taskId}.json`;
}

function appendInbound(record) {
  fs.appendFileSync(inboundPath, JSON.stringify(record) + "\n", "utf-8");
}

// Inbound dedup (2026-12-29, fix A): the sync cursor is now committed only
// after the whole batch is appended, so a crash mid-batch replays the
// batch on restart. This set of already-landed message_ids (rebuilt from
// inbound.jsonl at startup) makes that replay idempotent instead of
// duplicating records. Messages without a message_id cannot be deduped
// and are always appended.
const seenInboundIds = new Set();

function initInboundDedup() {
  if (!fs.existsSync(inboundPath)) return;
  let content = fs.readFileSync(inboundPath, "utf-8");
  if (content && !content.endsWith("\n")) {
    // A previous append was cut short (kill mid-write). If the tail is a
    // complete JSON record, keep it and terminate the line; otherwise
    // truncate it -- the cursor was never advanced past it, so the server
    // will replay that message and it will land whole.
    const cut = content.lastIndexOf("\n") + 1;
    const tail = content.slice(cut);
    try {
      JSON.parse(tail);
      fs.appendFileSync(inboundPath, "\n", "utf-8");
      content += "\n";
      logErr("inbound.jsonl: completed unterminated final record at startup");
    } catch {
      fs.truncateSync(inboundPath, Buffer.byteLength(content.slice(0, cut), "utf-8"));
      content = content.slice(0, cut);
      logErr("inbound.jsonl: truncated incomplete final record at startup; it will be replayed");
    }
  }
  for (const line of content.split("\n")) {
    if (!line) continue;
    try {
      const rec = JSON.parse(line);
      if (rec?.message_id != null) seenInboundIds.add(String(rec.message_id));
    } catch {
      // A corrupt historical line stays in the file for inspection; it
      // just contributes no id to the dedup set.
    }
  }
}

// Dead letters (2026-12-29, fix A): outbound lines that can never be sent
// (bad JSON, invalid fields, send failed 3x) are preserved here with the
// reason before the offset advances past them, instead of vanishing into
// a log line. If even this append fails we still advance -- blocking the
// queue forever behind one poison line is worse -- but we log it.
function appendDeadLetter(lineIndex, rawLine, reason) {
  try {
    fs.appendFileSync(
      deadLetterPath,
      JSON.stringify({ at: new Date().toISOString(), line_index: lineIndex, reason, raw: rawLine }) + "\n",
      "utf-8",
    );
  } catch (err) {
    logErr(`dead-letter append failed for outbound line ${lineIndex + 1} (${reason}): ${String(err)}`);
  }
}

// The outbound offset advances only after a line has actually been sent
// (or deliberately dropped). The old drain-then-send order committed the
// offset for the whole batch up front, so a kill mid-batch (and every
// watchdog restart used to end in a SIGKILL) silently lost queued replies.
//
// Only newline-terminated lines are complete records (2026-12-29, fix A):
// a producer (or the rsync mirror) caught mid-append leaves a partial
// final line, which the old split-and-filter read as a bad line, skipped,
// and committed past -- the completed record was then never read. The
// partial tail now waits for its newline. Offset stays a line number;
// blank lines count as lines so numbering never shifts.
function readOutboundLines() {
  if (!fs.existsSync(outboundPath)) return [];
  const content = fs.readFileSync(outboundPath, "utf-8");
  const cut = content.lastIndexOf("\n");
  if (cut < 0) return [];
  return content.slice(0, cut).split("\n");
}

// A corrupt offset must fail-stop, never fall back to 0 (2026-12-29):
// 0 would resend the entire outbound history. Missing file = first run.
function outboundOffset() {
  let raw;
  try {
    raw = fs.readFileSync(outboundOffsetPath, "utf-8");
  } catch (err) {
    if (err?.code === "ENOENT") return 0;
    throw err;
  }
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) {
    throw new Error(`outbound.offset is corrupt (${JSON.stringify(raw.slice(0, 40))}); refusing to send`);
  }
  return parseInt(trimmed, 10);
}

function commitOutbound(n) {
  writeFileAtomic0600(outboundOffsetPath, String(n));
}

// Validate one parsed outbound record before touching the reply cap, the
// filesystem, or the API (2026-12-29, fix A). Previously a JSON `null`
// line crashed the whole daemon on out.to_user_id and crash-looped on
// restart. Returns a reason string, or null when the record is sendable.
function validateOutbound(out) {
  if (out === null || typeof out !== "object" || Array.isArray(out)) return "not an object";
  if (typeof out.to_user_id !== "string" || !out.to_user_id) return "to_user_id missing or not a non-empty string";
  if (out.text !== undefined && typeof out.text !== "string") return "text is not a string";
  const mediaFields = ["image_path", "file_path", "video_path"].filter((f) => out[f] !== undefined);
  for (const f of mediaFields) {
    if (typeof out[f] !== "string" || !out[f]) return `${f} is not a non-empty string`;
  }
  if (mediaFields.length > 1) return `multiple media fields: ${mediaFields.join(", ")}`;
  if (mediaFields.length === 0 && !out.text) return "no text and no media (empty record)";
  return null;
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
// official package's behaviour):
// - When a user message arrives, show "typing" (getconfig -> typing_ticket,
//   sendtyping status=1) and keep it alive while the reply is pending
//   (refresh every 8s, give up after 120s). Sending a reply cancels it.
// - iLink allows at most 10 bot messages per user message; the 11th fails
//   with ret=-2.
// ---------------------------------------------------------------------------
// Reply-cap accounting + sub-request progress (2026-12-29, fix B): the cap
// counts successfully sent API sub-requests (caption and media count
// separately), not queue lines, and failures/empty/invalid lines never
// consume quota -- the old pre-send line counter let failures eat the
// allowance and then dropped the retry itself. Counts persist in
// queue/reply-cap.json so a daemon restart does not reset the window; a
// fresh inbound message resets that user, and entries older than 24h
// expire so proactive reminders are not blocked forever by a stale count.
// Sub-request progress for the current outbound line persists in
// queue/outbound-progress.json: if a caption was accepted but the media
// send failed, the retry skips the caption instead of duplicating it, and
// the consecutive-failure count survives restarts. Both files are written
// atomically; inbound and outbound loops share this process and write
// synchronously, so there is no cross-process race on them.
const REPLY_CAP_SUBREQUESTS = 8;
const REPLY_CAP_TTL_MS = 24 * 60 * 60 * 1000;
const typingByUser = new Map(); // userId -> { ticket, since, lastSent }

function loadJsonState(file, label) {
  let raw;
  try {
    raw = fs.readFileSync(file, "utf-8");
  } catch (err) {
    if (err?.code !== "ENOENT") logErr(`${label}: cannot read ${file}: ${String(err)}`);
    return null;
  }
  try {
    return JSON.parse(raw);
  } catch (err) {
    const quarantine = `${file}.corrupt-${new Date().toISOString().replace(/[:.]/g, "-")}`;
    try { fs.renameSync(file, quarantine); } catch { /* log below still fires */ }
    logErr(`${label}: corrupt JSON in ${file} (${String(err)}); quarantined, starting empty`);
    return null;
  }
}

const capState = (() => {
  const loaded = loadJsonState(replyCapPath, "reply-cap");
  const state = {};
  if (loaded && typeof loaded === "object" && !Array.isArray(loaded)) {
    for (const [userId, entry] of Object.entries(loaded)) {
      if (entry && Number.isFinite(entry.count) && Number.isFinite(entry.updatedAt)) {
        state[userId] = { count: entry.count, updatedAt: entry.updatedAt };
      }
    }
  }
  return state;
})();

function persistCapState() {
  writeFileAtomic0600(replyCapPath, JSON.stringify(capState, null, 2));
}

function capCount(userId) {
  const entry = capState[userId];
  if (!entry) return 0;
  if (Date.now() - entry.updatedAt > REPLY_CAP_TTL_MS) {
    delete capState[userId];
    persistCapState();
    return 0;
  }
  return entry.count;
}

function resetCap(userId) {
  capState[userId] = { count: 0, updatedAt: Date.now() };
  persistCapState();
}

function incrementCap(userId) {
  capState[userId] = { count: capCount(userId) + 1, updatedAt: Date.now() };
  persistCapState();
}

// Progress for the one outbound line currently being sent. A progress file
// naming any other line is stale (crash between commit and clear) and is
// ignored; the offset is the source of truth for what remains to send.
function loadProgress(lineIndex) {
  const loaded = loadJsonState(progressPath, "outbound-progress");
  if (loaded && loaded.line_index === lineIndex) {
    return {
      line_index: lineIndex,
      caption_sent: loaded.caption_sent === true,
      attempts: Number.isFinite(loaded.attempts) ? loaded.attempts : 0,
    };
  }
  return { line_index: lineIndex, caption_sent: false, attempts: 0 };
}

function saveProgress(progress) {
  writeFileAtomic0600(progressPath, JSON.stringify({ ...progress, updated_at: new Date().toISOString() }, null, 2));
}

function clearProgress(lineIndex) {
  const loaded = loadJsonState(progressPath, "outbound-progress");
  if (loaded && loaded.line_index === lineIndex) {
    try { fs.rmSync(progressPath, { force: true }); } catch { /* stale file is ignored on load */ }
  }
}

// Stable client_id per sub-request (2026-12-29, fix B): derived from the
// line index, the raw line, and the sub-request kind, so retries of the
// same sub-request carry the same id and caption/media differ. This is
// for request correlation only -- whether the server dedupes on
// client_id is unverified, so retry policy does not rely on it.
function stableClientId(lineIndex, rawLine, kind) {
  const hash = crypto.createHash("sha256").update(`${lineIndex}\n${rawLine}\n${kind}`).digest("hex");
  return `wechat-agent-bridge-${hash}`;
}

// Deterministic relay task identity (2026-12-29, fix E): the task_id is a
// hash of line index + raw line, and filekey/aeskey derive from it. A
// crash between persisting the pending entry and committing the offset
// therefore re-parks (if it ever re-parks) with identical keys, so an
// upload result from the first attempt stays decryptable and pairable;
// task, pending entry, and result all carry the same task_id and are only
// matched on it, never on line number alone.
function rawLineHash(rawLine) {
  return crypto.createHash("sha256").update(String(rawLine)).digest("hex");
}
function outboundTaskId(lineIndex, rawLine) {
  return crypto.createHash("sha256").update(`${lineIndex}\n${rawLine}`).digest("hex").slice(0, 32);
}
function deriveTaskHex(taskId, label) {
  return crypto.createHash("sha256").update(`${taskId}:${label}`).digest("hex").slice(0, 32);
}

// Outbound media path restriction (2026-12-29, fix B): the queue producer
// is trusted, but a manipulated queue record must not be able to exfiltrate
// arbitrary local files. The realpath of the file actually opened must sit
// under an allowed root (symlink escapes are caught by realpath), must not
// be a credential/state file, and must be a regular file <=100MB. A stored
// context token for the recipient is NOT treated as authorization; this
// only constrains which files can leave. Violations dead-letter without
// retry; a not-yet-mirrored file inside the roots is a retryable error.
const OUTBOUND_MEDIA_MAX_BYTES = 100 * 1024 * 1024;
const FORBIDDEN_BASENAME = /^(\.env.*|.*credential.*|.*secret.*|.*\.pem|.*\.key|id_ed25519.*)$/i;

function mediaRoots() {
  const configured = process.env.WECHAT_BRIDGE_MEDIA_ROOTS
    ? process.env.WECHAT_BRIDGE_MEDIA_ROOTS.split(":").filter(Boolean)
    : [process.cwd(), path.join(process.cwd(), "queue", "media")];
  const roots = [];
  for (const root of configured) {
    try {
      const real = fs.realpathSync(root);
      if (fs.statSync(real).isDirectory()) roots.push(real);
    } catch { /* root does not exist on this host; skip */ }
  }
  return roots;
}

function forbiddenPathReason(p) {
  const segments = p.split(path.sep);
  if (segments.includes(".ssh")) return "path contains .ssh segment";
  for (let i = 0; i + 1 < segments.length; i++) {
    if (segments[i] === "state" && segments[i + 1] === "accounts") return "path contains state/accounts";
  }
  if (FORBIDDEN_BASENAME.test(path.basename(p))) return `forbidden file name: ${path.basename(p)}`;
  return null;
}

function checkMediaPath(rawPath) {
  const resolved = path.isAbsolute(rawPath) ? path.normalize(rawPath) : path.join(process.cwd(), rawPath);
  const lexicalForbidden = forbiddenPathReason(resolved);
  if (lexicalForbidden) return { deadReason: `media path rejected: ${lexicalForbidden}` };
  let real;
  try {
    real = fs.realpathSync(resolved);
  } catch (err) {
    if (err?.code === "ENOENT") {
      // Not there (yet): if the lexical path is outside the roots it will
      // never become sendable; inside, the mirror may still be catching
      // up, so let the normal retry path handle it.
      const inside = mediaRoots().some((r) => resolved === r || resolved.startsWith(r + path.sep));
      return inside
        ? { retryError: new Error(`media file not found (yet): ${resolved}`) }
        : { deadReason: "media path rejected: outside allowed roots" };
    }
    return { retryError: err };
  }
  const realForbidden = forbiddenPathReason(real);
  if (realForbidden) return { deadReason: `media path rejected: ${realForbidden}` };
  if (!mediaRoots().some((r) => real === r || real.startsWith(r + path.sep))) {
    return { deadReason: "media path rejected: outside allowed roots" };
  }
  const stat = fs.statSync(real);
  if (!stat.isFile()) return { deadReason: "media path rejected: not a regular file" };
  if (stat.size > OUTBOUND_MEDIA_MAX_BYTES) {
    return { deadReason: `media path rejected: ${stat.size} bytes exceeds ${OUTBOUND_MEDIA_MAX_BYTES}` };
  }
  return { filePath: real };
}


// ---------------------------------------------------------------------------
// Media upload relay (2026-12-29, fix C). A parked media line has already
// advanced the outbound offset, so later text lines are never blocked behind
// a local uploader that may be frozen/asleep. Caption and media are held
// together and sent only once the upload result lands; the reply cap is
// checked for the whole line at park time but counted only on actual
// successful sub-request sends. Parked entries expire (default 24h): an
// expired entry with no upload result is dead-lettered unsent instead of
// bulk-resending stale media when the local side wakes up. Task files carry
// the per-file aeskey and signed upload params, so they are 0600 and are
// deleted together with the result on completion/expiry/dead-letter.
// ---------------------------------------------------------------------------
const MEDIA_KIND_BY_FIELD = { image_path: "image", file_path: "file", video_path: "video" };
const MEDIA_TYPE_BY_KIND = { image: 1, video: 2, file: 3 };

const pendingMedia = (() => {
  const loaded = loadJsonState(mediaPendingPath, "media-pending");
  const state = {};
  if (loaded && typeof loaded === "object" && !Array.isArray(loaded)) {
    for (const [key, entry] of Object.entries(loaded)) {
      if (entry && typeof entry === "object" && Number.isFinite(entry.line_index)) {
        state[key] = entry;
      }
    }
  }
  return state;
})();

function persistPendingMedia() {
  writeFileAtomic0600(mediaPendingPath, JSON.stringify(pendingMedia, null, 2));
}

function mediaTaskPath(lineIndex) {
  return path.join(mediaTasksDir, `${lineIndex}.json`);
}
function mediaResultPath(lineIndex) {
  return path.join(mediaResultsDir, `${lineIndex}.json`);
}

function cleanupParkedMedia(lineIndex) {
  delete pendingMedia[String(lineIndex)];
  persistPendingMedia();
  try { fs.rmSync(mediaTaskPath(lineIndex), { force: true }); } catch { /* sync mirror cleans up */ }
  try { fs.rmSync(mediaResultPath(lineIndex), { force: true }); } catch { /* sync mirror cleans up */ }
}

function deadLetterParkedMedia(entry, reason) {
  logErr(`parked media line ${entry.line_index + 1} dead-lettered: ${reason}`);
  appendDeadLetter(entry.line_index, entry.raw_line, reason);
  cleanupParkedMedia(entry.line_index);
}

// Park one media line: ask the API for upload params here (the bot token
// never leaves this daemon), hand the CDN upload to the local uploader via
// a task file, and record the pending entry. Throws on getUploadUrl failure
// so the caller uses the normal progress/3-strike retry path and the line
// is not parked half-way.
async function parkMediaLine(offset, rawLine, out, mediaField, filePath) {
  const kind = MEDIA_KIND_BY_FIELD[mediaField];
  const plaintext = fs.readFileSync(filePath);
  const rawsize = plaintext.length;
  const rawfilemd5 = crypto.createHash("md5").update(plaintext).digest("hex");
  const filesize = aesEcbPaddedSize(rawsize);
  const taskId = outboundTaskId(offset, rawLine);
  const filekey = deriveTaskHex(taskId, "filekey");
  const aeskeyHex = deriveTaskHex(taskId, "aeskey");
  const resp = await getUploadUrl({
    baseUrl,
    token,
    filekey,
    mediaType: MEDIA_TYPE_BY_KIND[kind],
    toUserId: out.to_user_id,
    rawsize,
    rawfilemd5,
    filesize,
    noNeedThumb: true,
    aeskeyHex,
  });
  if (!resp?.upload_full_url && !resp?.upload_param) {
    throw new Error(
      `getuploadurl returned no upload URL (ret=${resp?.ret ?? "none"} errcode=${resp?.errcode ?? "none"})`,
    );
  }
  const now = Date.now();
  const createdAt = new Date(now).toISOString();
  const expiresAt = new Date(now + MEDIA_RELAY_TTL_MS).toISOString();
  const task = {
    task_id: taskId,
    line_index: offset,
    kind,
    media_type: MEDIA_TYPE_BY_KIND[kind],
    file_path: filePath,
    filekey,
    aeskeyHex,
    rawsize,
    rawfilemd5,
    filesize,
    upload_full_url: resp.upload_full_url ?? null,
    upload_param: resp.upload_param ?? null,
    to_user_id: out.to_user_id,
    caption: out.text ?? null,
    created_at: createdAt,
    expires_at: expiresAt,
  };
  writeFileAtomic0600(mediaTaskPath(offset), JSON.stringify(task, null, 2));
  pendingMedia[String(offset)] = {
    task_id: taskId,
    raw_line_hash: rawLineHash(rawLine),
    line_index: offset,
    to_user_id: out.to_user_id,
    kind,
    file_path: filePath,
    caption: out.text ?? null,
    raw_line: rawLine,
    created_at: createdAt,
    expires_at: expiresAt,
    send_attempts: 0,
    caption_sent: false,
    caption_state: out.text ? "pending" : "accepted",
    media_state: "pending",
  };
  persistPendingMedia();
  logErr(`outbound line ${offset + 1} parked for media relay (${kind}, expires ${expiresAt})`);
}

// Send one parked entry whose upload result has landed (fix C, hardened
// fix E). Sub-request state is persisted per sub-request:
// pending -> in_flight (before the API call) -> accepted (after it). A
// restart that finds in_flight cannot know whether the API accepted the
// request, so it treats it as uncertain: never resent, counted against
// the cap conservatively, and the remaining sub-request proceeds. A
// definite API rejection (sendmessage ret!=0) resets to pending for the
// normal retry path. This narrows, but cannot fully close, the
// accepted-but-not-recorded window -- stable client_id is correlation
// only until server-side dedup is verified.
function subState(entry, which) {
  const v = entry[`${which}_state`];
  if (v === "pending" || v === "in_flight" || v === "accepted") return v;
  // Legacy entries (pre-fix-E) only had caption_sent.
  if (which === "caption") return entry.caption_sent || !entry.caption ? "accepted" : "pending";
  return "pending";
}
function setSubState(entry, which, state) {
  entry[`${which}_state`] = state;
  if (which === "caption") entry.caption_sent = state === "accepted";
  persistPendingMedia();
}
function parkedExpired(entry) {
  return Date.now() > Date.parse(entry.expires_at);
}
function deadLetterExpiredParked(entry) {
  const partial = subState(entry, "caption") === "accepted" && entry.caption
    ? " (caption already sent; media remainder dropped)"
    : "";
  deadLetterParkedMedia(entry, `media relay expired unsent${partial}`);
}

async function sendParkedMedia(entry, result) {
  const lineIndex = entry.line_index;
  const userId = entry.to_user_id;
  // TTL is a send deadline (fix E): a result that lands after expiry is
  // not sent, instead of the old "expiry only while no result" behaviour.
  if (parkedExpired(entry)) {
    deadLetterExpiredParked(entry);
    return;
  }
  let task;
  try {
    task = JSON.parse(fs.readFileSync(mediaTaskPath(lineIndex), "utf-8"));
  } catch {
    deadLetterParkedMedia(entry, "media relay task file missing; uploaded media unusable");
    return;
  }
  if (entry.task_id && task.task_id && task.task_id !== entry.task_id) {
    deadLetterParkedMedia(entry, "media relay task_id mismatch between pending entry and task file");
    return;
  }
  // Resolve uncertain sub-requests from a previous crash before sending.
  for (const which of ["caption", "media"]) {
    if (subState(entry, which) === "in_flight") {
      logErr(
        `parked media line ${lineIndex + 1}: ${which} was in_flight at restart; ` +
        `outcome uncertain, not resending, counting against cap`,
      );
      setSubState(entry, which, "accepted");
      incrementCap(userId);
    }
  }
  if (subState(entry, "media") === "accepted") {
    cleanupParkedMedia(lineIndex);
    return;
  }
  // Cap recheck for the whole remainder (fix E): if caption+media no
  // longer fit, drop the line BEFORE sending the caption, instead of
  // sending the caption and then dead-lettering the image.
  const needed =
    (entry.caption && subState(entry, "caption") === "pending" ? 1 : 0) +
    (subState(entry, "media") === "pending" ? 1 : 0);
  if (capCount(userId) + needed > REPLY_CAP_SUBREQUESTS) {
    deadLetterParkedMedia(
      entry,
      `reply cap insufficient for parked media remainder (${needed} sub-requests needed); dropping line unsent`,
    );
    return;
  }
  const contextToken = loadContextToken(stateDir, accountId, userId);
  let inFlightWhich = null;
  try {
    if (entry.caption && subState(entry, "caption") === "pending") {
      if (stopping) return;
      if (parkedExpired(entry)) { deadLetterExpiredParked(entry); return; }
      setSubState(entry, "caption", "in_flight");
      inFlightWhich = "caption";
      await sendTextMessage({
        baseUrl,
        token,
        toUserId: userId,
        text: entry.caption,
        contextToken,
        clientId: stableClientId(lineIndex, entry.raw_line, "caption"),
      });
      setSubState(entry, "caption", "accepted");
      inFlightWhich = null;
      incrementCap(userId);
    }
    if (stopping) return;
    if (parkedExpired(entry)) { deadLetterExpiredParked(entry); return; }
    const uploaded = {
      downloadEncryptedQueryParam: result.downloadParam,
      aeskeyHex: task.aeskeyHex,
      fileSize: task.rawsize,
      fileSizeCiphertext: task.filesize,
    };
    const mediaClientId = stableClientId(lineIndex, entry.raw_line, "media");
    setSubState(entry, "media", "in_flight");
    inFlightWhich = "media";
    if (entry.kind === "image") {
      await sendImageMessage({ baseUrl, token, toUserId: userId, text: "", uploaded, contextToken, clientId: mediaClientId });
    } else if (entry.kind === "file") {
      await sendFileMessage({
        baseUrl, token, toUserId: userId, text: "",
        fileName: path.basename(entry.file_path), uploaded, contextToken, clientId: mediaClientId,
      });
    } else {
      await sendVideoMessage({ baseUrl, token, toUserId: userId, text: "", uploaded, contextToken, clientId: mediaClientId });
    }
    setSubState(entry, "media", "accepted");
    inFlightWhich = null;
    incrementCap(userId);
    logErr(`parked media line ${lineIndex + 1} sent via relay (${entry.kind})`);
    cleanupParkedMedia(lineIndex);
  } catch (err) {
    const definite = /sendmessage ret=/.test(String(err));
    if (inFlightWhich && definite) {
      setSubState(entry, inFlightWhich, "pending");
    } else if (inFlightWhich) {
      // Transport failure: the request may have been accepted. Treat as
      // uncertain (accepted, counted, never resent) rather than risk a
      // duplicate; remaining sub-requests proceed next round.
      logErr(
        `parked media line ${lineIndex + 1}: ${inFlightWhich} send outcome uncertain (${String(err).slice(0, 120)}); not resending`,
      );
      setSubState(entry, inFlightWhich, "accepted");
      incrementCap(userId);
      if (inFlightWhich === "media") {
        cleanupParkedMedia(lineIndex);
        return;
      }
      return;
    }
    entry.send_attempts = (entry.send_attempts ?? 0) + 1;
    persistPendingMedia();
    if (entry.send_attempts >= 3) {
      deadLetterParkedMedia(entry, `send failed 3x: ${String(err).slice(0, 200)}`);
    } else {
      logErr(
        `parked media send failed (attempt ${entry.send_attempts}), will retry line ${lineIndex + 1}: ${String(err)}`,
      );
    }
  }
}

// Startup reconcile (fix E): a crash between persistPendingMedia() and
// commitOutbound(offset + 1) leaves a pending entry whose line the offset
// has not passed. Before any parked send, verify such entries against
// the queue: same raw-line hash means the line is already parked, so
// commit the offset past it instead of re-parking (which previously
// reissued keys and could pair an old upload result with a new aeskey).
// A hash mismatch means the queue was replaced under the same line
// number; dead-letter the stale entry rather than sending it.
function reconcilePendingMedia() {
  if (!MEDIA_RELAY) return;
  let offset;
  try {
    offset = outboundOffset();
  } catch {
    return; // sendLoop fail-stops on a corrupt offset; do not guess here
  }
  const lines = readOutboundLines();
  const entries = Object.values(pendingMedia).sort((a, b) => a.line_index - b.line_index);
  for (const entry of entries) {
    if (!entry.task_id && entry.raw_line) {
      entry.task_id = outboundTaskId(entry.line_index, entry.raw_line);
    }
    if (!entry.raw_line_hash && entry.raw_line) {
      entry.raw_line_hash = rawLineHash(entry.raw_line);
    }
    if (entry.line_index < offset) continue;
    const raw = lines[entry.line_index];
    if (raw !== undefined && entry.raw_line_hash && rawLineHash(raw) === entry.raw_line_hash) {
      commitOutbound(entry.line_index + 1);
      offset = entry.line_index + 1;
      logErr(
        `parked media line ${entry.line_index + 1} recovered at startup; offset committed without re-parking`,
      );
    } else {
      deadLetterParkedMedia(entry, "parked media raw-line hash mismatch at startup; queue replaced under line");
    }
  }
  persistPendingMedia();
}

// Inbound task回收 (fix E): the local downloader writes an ACK per
// terminal download; sync-loop mirrors ACKs here and this scan deletes
// the matching download task (which carries the aes key and signed CDN
// params) plus the ACK itself. Tasks never ACKed are swept once past
// expires_at + 24h grace, so key material has a bounded lifetime here
// even if the local side never comes back.
function processDownloadAcks() {
  if (!MEDIA_RELAY) return;
  let ackFiles = [];
  try {
    ackFiles = fs.readdirSync(downloadAcksDir).filter((f) => f.endsWith(".json"));
  } catch { /* created at startup */ }
  for (const name of ackFiles) {
    const ackPath = path.join(downloadAcksDir, name);
    let ack = null;
    try { ack = JSON.parse(fs.readFileSync(ackPath, "utf-8")); } catch { /* delete below */ }
    const taskId = typeof ack?.task_id === "string" && /^[\w.-]+$/.test(ack.task_id)
      ? ack.task_id
      : name.slice(0, -5);
    try { fs.rmSync(path.join(downloadTasksDir, `${taskId}.json`), { force: true }); } catch { /* best effort */ }
    try { fs.rmSync(ackPath, { force: true }); } catch { /* best effort */ }
    logErr(`download task ${taskId} acked (${ack?.status ?? "unknown"}); remote task deleted`);
  }
  let taskFiles = [];
  try {
    taskFiles = fs.readdirSync(downloadTasksDir).filter((f) => f.endsWith(".json"));
  } catch { /* created at startup */ }
  const graceMs = 24 * 60 * 60 * 1000;
  for (const name of taskFiles) {
    const taskPath = path.join(downloadTasksDir, name);
    let expiresAt = NaN;
    try {
      expiresAt = Date.parse(JSON.parse(fs.readFileSync(taskPath, "utf-8"))?.expires_at);
    } catch { /* unparseable: fall back to mtime below */ }
    let deadline = Number.isFinite(expiresAt) ? expiresAt + graceMs : NaN;
    if (!Number.isFinite(deadline)) {
      try { deadline = fs.statSync(taskPath).mtimeMs + MEDIA_RELAY_TTL_MS + graceMs; } catch { continue; }
    }
    if (Date.now() > deadline) {
      try { fs.rmSync(taskPath, { force: true }); } catch { /* best effort */ }
      logErr(`download task ${name.slice(0, -5)} swept after expiry+grace; remote task deleted`);
    }
  }
}

// One pass over parked entries, called every sendLoop iteration. Results
// for lines with no pending entry are stale and are deleted so they
// cannot resurrect a send; a result whose task_id does not match the
// pending entry belongs to another generation of the line and is deleted
// while the entry keeps waiting (fix E). At most 2 parked sends per
// iteration so a batch of ready results cannot starve new text lines.
async function processPendingMedia() {
  if (!MEDIA_RELAY) return;
  processDownloadAcks();
  let resultFiles = [];
  try {
    resultFiles = fs.readdirSync(mediaResultsDir).filter((f) => /^\d+\.json$/.test(f));
  } catch { /* dir created at startup; a missing dir just means no results */ }
  for (const name of resultFiles) {
    const lineIndex = parseInt(name, 10);
    if (!pendingMedia[String(lineIndex)]) {
      logErr(`media relay result for unknown line ${lineIndex + 1}; deleting`);
      try { fs.rmSync(path.join(mediaResultsDir, name), { force: true }); } catch { /* best effort */ }
    }
  }
  const entries = Object.values(pendingMedia).sort((a, b) => a.line_index - b.line_index);
  let sends = 0;
  for (const entry of entries) {
    if (stopping) break;
    if (!pendingMedia[String(entry.line_index)]) continue; // cleaned up above
    let result = null;
    try {
      result = JSON.parse(fs.readFileSync(mediaResultPath(entry.line_index), "utf-8"));
    } catch { /* no result yet, or a half-mirrored file: wait for next round */ }
    if (result && typeof result.downloadParam === "string" && result.downloadParam) {
      if (result.task_id && entry.task_id && result.task_id !== entry.task_id) {
        logErr(
          `media relay result task_id mismatch for line ${entry.line_index + 1}; deleting result, still waiting`,
        );
        try { fs.rmSync(mediaResultPath(entry.line_index), { force: true }); } catch { /* best effort */ }
        continue;
      }
      if (sends >= 2) break; // budget: main queue gets a turn next
      sends += 1;
      await sendParkedMedia(entry, result);
    } else if (parkedExpired(entry)) {
      deadLetterExpiredParked(entry);
    }
  }
}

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

initInboundDedup();

await notifyStart({ baseUrl, token }).catch(() => {});

// Outbound sender loop: independent of the inbound long-poll, so a queued
// reply goes out within ~1s instead of waiting for the current getUpdates
// call (up to ~35s) to finish. This loop is the ONLY reader/writer of
// outbound.offset, so there is no race on that file.
//
// Sub-request accounting (2026-12-29, fix B): each API send (text,
// caption, media item) is checked against the reply cap before it is
// issued and counted only after the API accepts it. Progress for the
// current line (caption accepted, consecutive failures) is persisted so
// retries and restarts neither duplicate a caption nor reset the failure
// count. Returns "advance" when the offset may move past the line,
// "retry" to stop this round and try the same line again, or "stopped"
// when shutdown/-14 forbids initiating new sends.
async function processOutboundLine(offset, rawLine, out) {
  const userId = out.to_user_id;
  const mediaField = ["image_path", "file_path", "video_path"].find((f) => out[f] !== undefined);
  const progress = loadProgress(offset);

  const deadLetterAndAdvance = (reason) => {
    logErr(`outbound line ${offset + 1} dead-lettered: ${reason}`);
    appendDeadLetter(offset, rawLine, reason);
    clearProgress(offset);
    commitOutbound(offset + 1);
    return "advance";
  };

  if (capCount(userId) >= REPLY_CAP_SUBREQUESTS) {
    return deadLetterAndAdvance(
      `reply cap reached (${REPLY_CAP_SUBREQUESTS} sub-requests this window); dropping line`,
    );
  }

  let filePath = null;
  if (mediaField) {
    const checked = checkMediaPath(out[mediaField]);
    if (checked.deadReason) return deadLetterAndAdvance(checked.deadReason);
    if (checked.retryError) throw checked.retryError;
    filePath = checked.filePath;
  }

  await stopTyping(userId);
  const contextToken = loadContextToken(stateDir, accountId, userId);

  try {
    if (!mediaField) {
      if (stopping) return "stopped";
      await sendTextMessage({
        baseUrl,
        token,
        toUserId: userId,
        text: out.text,
        contextToken,
        clientId: stableClientId(offset, rawLine, "text"),
      });
      incrementCap(userId);
    } else if (MEDIA_RELAY) {
      // Relay mode (fix C): hold caption+media together and park the line.
      // The whole line must fit the remaining reply cap before parking --
      // counting happens later, on actual sends -- otherwise it would sit
      // parked only to be dropped after the upload. getUploadUrl failure
      // throws into the shared progress/3-strike path below, unparked.
      const needed = (out.text && !progress.caption_sent ? 1 : 0) + 1;
      if (capCount(userId) + needed > REPLY_CAP_SUBREQUESTS) {
        return deadLetterAndAdvance(
          `reply cap would be exceeded by parked media (${needed} sub-requests needed); dropping line`,
        );
      }
      if (stopping) return "stopped";
      await parkMediaLine(offset, rawLine, out, mediaField, filePath);
      clearProgress(offset);
      commitOutbound(offset + 1);
      return "advance";
    } else {
      // Caption first, as its own sub-request, so its acceptance can be
      // persisted before the media send is attempted.
      if (out.text && !progress.caption_sent) {
        if (stopping) return "stopped";
        if (capCount(userId) >= REPLY_CAP_SUBREQUESTS) {
          return deadLetterAndAdvance("reply cap reached before caption; dropping line");
        }
        await sendTextMessage({
          baseUrl,
          token,
          toUserId: userId,
          text: out.text,
          contextToken,
          clientId: stableClientId(offset, rawLine, "caption"),
        });
        incrementCap(userId);
        progress.caption_sent = true;
        saveProgress(progress);
      }
      if (stopping) return "stopped";
      if (capCount(userId) >= REPLY_CAP_SUBREQUESTS) {
        // Caption (if any) already went out; the media would exceed the
        // window. Dead-letter the remainder instead of retrying forever.
        return deadLetterAndAdvance(
          progress.caption_sent
            ? "reply cap reached after caption sent; media remainder dropped"
            : "reply cap reached before media; dropping line",
        );
      }
      const upload = { image_path: uploadImageToCdn, file_path: uploadFileToCdn, video_path: uploadVideoToCdn }[mediaField];
      const uploaded = await upload({ baseUrl, token, toUserId: userId, filePath });
      if (stopping) return "stopped";
      const mediaClientId = stableClientId(offset, rawLine, "media");
      if (mediaField === "image_path") {
        await sendImageMessage({ baseUrl, token, toUserId: userId, text: "", uploaded, contextToken, clientId: mediaClientId });
      } else if (mediaField === "file_path") {
        await sendFileMessage({
          baseUrl, token, toUserId: userId, text: "", fileName: path.basename(filePath), uploaded, contextToken, clientId: mediaClientId,
        });
      } else {
        await sendVideoMessage({ baseUrl, token, toUserId: userId, text: "", uploaded, contextToken, clientId: mediaClientId });
      }
      incrementCap(userId);
    }
  } catch (err) {
    // Failure counts toward the 3-strike dead-letter but never toward the
    // reply cap; already-accepted sub-requests stay accepted in progress.
    progress.attempts += 1;
    saveProgress(progress);
    if (progress.attempts >= 3) {
      return deadLetterAndAdvance(`send failed 3x: ${String(err).slice(0, 200)}`);
    }
    logErr(`send failed (attempt ${progress.attempts}), will retry outbound line ${offset + 1}: ${String(err)}`);
    return "retry";
  }

  clearProgress(offset);
  commitOutbound(offset + 1);
  return "advance";
}

async function sendLoop() {
  let offsetErrorLogged = "";
  while (!stopping) {
    refreshTyping();
    await processPendingMedia();
    const lines = readOutboundLines();
    let offset;
    try {
      offset = outboundOffset();
      if (offset > lines.length) {
        // The queue shrank under a committed offset (truncated/rotated
        // file, or a mirror rollback). Sending from here would skip or
        // resend unpredictably; fail-stop until a human reconciles.
        throw new Error(
          `outbound.offset=${offset} exceeds complete outbound lines=${lines.length}; refusing to send`,
        );
      }
      offsetErrorLogged = "";
    } catch (err) {
      // Fail-stop (2026-12-29): never guess an offset. Keep polling so
      // fixing the file resumes sending without a daemon restart; log
      // once per distinct error instead of every round.
      const msg = String(err);
      if (msg !== offsetErrorLogged) {
        offsetErrorLogged = msg;
        logErr(`outbound halted: ${msg}`);
      }
      await new Promise((r) => setTimeout(r, 5000));
      continue;
    }
    for (; offset < lines.length; offset++) {
      if (stopping) break;
      let out;
      try {
        out = JSON.parse(lines[offset]);
      } catch {
        logErr(`outbound line ${offset + 1} is not valid JSON; dead-lettering`);
        appendDeadLetter(offset, lines[offset], "invalid JSON");
        clearProgress(offset);
        commitOutbound(offset + 1);
        continue;
      }
      const invalid = validateOutbound(out);
      if (invalid) {
        logErr(`outbound line ${offset + 1} invalid (${invalid}); dead-lettering`);
        appendDeadLetter(offset, lines[offset], `invalid record: ${invalid}`);
        clearProgress(offset);
        commitOutbound(offset + 1);
        continue;
      }
      if (MEDIA_RELAY && pendingMedia[String(offset)]) {
        // Already parked (crash window or reconcile race): the offset
        // simply had not been committed. Never re-park/reissue keys.
        commitOutbound(offset + 1);
        continue;
      }
      let result;
      try {
        result = await processOutboundLine(offset, lines[offset], out);
      } catch (err) {
        // checkMediaPath retryable errors land here (file not mirrored
        // yet). The mirror push can lag the outbound line by seconds, so
        // a missing media file waits ~5s x 12 instead of burning the
        // 3-strike budget in under a second (2026-12-29 acceptance race).
        const progress = loadProgress(offset);
        progress.attempts += 1;
        saveProgress(progress);
        const fileMissing = String(err).includes("media file not found");
        const maxAttempts = fileMissing ? 12 : 3;
        if (progress.attempts >= maxAttempts) {
          logErr(`outbound line ${offset + 1} dead-lettered after ${maxAttempts} attempts: ${String(err)}`);
          appendDeadLetter(offset, lines[offset], `send failed ${maxAttempts}x: ${String(err).slice(0, 200)}`);
          clearProgress(offset);
          commitOutbound(offset + 1);
          continue;
        }
        logErr(`send failed (attempt ${progress.attempts}), will retry outbound line ${offset + 1}: ${String(err)}`);
        if (fileMissing) await new Promise((r) => setTimeout(r, 5000));
        break;
      }
      if (result === "retry" || result === "stopped") break;
    }
    await new Promise((r) => setTimeout(r, 250));
  }
}

// Inbound receiver loop: sole owner of the getUpdates sync cursor.
// Transport and business errors share one exponential backoff (2026-12-29,
// fix B): previously a business error used a fixed 3s wait and reset the
// transport failure counter first, logging a false "recovered". Per the
// official monitor contract, getUpdates ret!=0 OR errcode!=0 is an API
// error and must not advance the cursor. Only a valid response resets the
// counter. Error logs carry codes only, never the raw errmsg.
let pollFailures = 0;
async function receiveLoop() {
  const backoffMs = () => Math.min(3000 * 2 ** Math.min(pollFailures - 1, 4), 30_000);
  while (!stopping) {
    let resp;
    const pollStartedAt = Date.now();
    try {
      resp = await getUpdates({ baseUrl, token, getUpdatesBuf: buf });
    } catch (err) {
      // Log only the first failure plus a recovery line: a long network
      // outage previously produced one identical log line every ~3s (207
      // in a row on 2026-12-07), which hid when things happened.
      pollFailures += 1;
      if (pollFailures === 1) {
        logErr(`getUpdates failed: ${String(err)}; backing off up to 30s`);
      }
      await new Promise((r) => setTimeout(r, backoffMs()));
      continue;
    }
    const isBusinessError =
      !resp || typeof resp !== "object" ||
      (resp.ret && resp.ret !== 0) ||
      (resp.errcode && resp.errcode !== 0);
    if (isBusinessError) {
      const ret = resp?.ret ?? "none";
      const errcode = resp?.errcode ?? "none";
      if (resp?.errcode === STALE_TOKEN_ERRCODE || resp?.ret === STALE_TOKEN_ERRCODE) {
        // Official plugin pauses the session for 1h on -14; re-login may
        // be needed. stopping also halts sendLoop before its next
        // sub-request; an in-flight send is not cancelled.
        logErr(`getUpdates stale token ret=${ret} errcode=${errcode}; stopping`);
        stopping = true;
        break;
      }
      pollFailures += 1;
      if (pollFailures === 1) {
        logErr(`getUpdates business error ret=${ret} errcode=${errcode}; backing off up to 30s`);
      }
      await new Promise((r) => setTimeout(r, backoffMs()));
      continue;
    }
    if (pollFailures > 0) {
      logErr(`getUpdates recovered after ${pollFailures} failure(s)`);
      pollFailures = 0;
    }
    // Commit boundary (2026-12-29, fix A): the sync cursor is persisted
    // only AFTER every message in this batch has been appended to
    // inbound.jsonl. The old order saved the cursor first, so a kill
    // during media download or append silently skipped the rest of the
    // batch forever. Now a crash replays the batch and seenInboundIds
    // dedupes what already landed. If appendInbound throws, this loop
    // dies with the cursor unadvanced -- deliberate fail-stop, the
    // watchdog restart replays instead of losing messages.
    for (const msg of resp.msgs ?? []) {
      if (msg.message_type !== 1) continue; // USER messages only
      if (msg.context_token) {
        // Re-saving the same token on replay is harmless and keeps the
        // freshest token even when the record itself is deduped below.
        saveContextToken(stateDir, accountId, msg.from_user_id, msg.context_token);
      }
      if (msg.message_id != null && seenInboundIds.has(String(msg.message_id))) {
        continue; // replay of an already-landed record: no dup, no typing
      }
      // message_id comes from the server and lands in a local filename;
      // strip anything path-like before it touches the filesystem.
      const safeMsgId = msg.message_id != null
        ? String(msg.message_id).replace(/[^\w.-]/g, "_").replace(/^\.+/, "_") || "unknown"
        : `unknown-${Date.now()}-${crypto.randomBytes(4).toString("hex")}`;
      const items = msg.item_list ?? [];
      const text = items
        .filter((i) => i.type === 1)
        .map((i) => i.text_item?.text ?? "")
        .join("");
      // Inbound voice (type 3): server-side transcription in voice_item.text.
      // Record it verbatim and use it as the text body when there is no text,
      // so the hook worker can handle voice exactly like a text message.
      const voiceItem = items.find((i) => i.type === 3);
      const voiceText = voiceItem?.voice_item?.text ?? null;
      const voicePlaytime = voiceItem?.voice_item?.playtime ?? null;
      // Inbound image (type 2): download from CDN + AES-128-ECB decrypt to
      // queue/media/<message_id>.<ext>. Only the local path + metadata go
      // into the queue record; the aes key never leaves this process.
      let imagePath = null;
      let imageMeta = null;
      let imageError = null;
      let imageStatus = null;
      let imageTask = null;
      const imageItem = items.find((i) => i.type === 2);
      if (imageItem && MEDIA_RELAY) {
        // Task first, record second, cursor last (batch commit below):
        // a crash anywhere replays and dedupe + idempotent task rewrite
        // absorb it. No CDN wait in the poll loop.
        imageTask = writeDownloadTask("image", imageItem, `${safeMsgId}-image`, msg);
        imageStatus = "pending_download";
        imageMeta = {
          ...(imageItem.image_item?.thumb_width ? { thumb_width: imageItem.image_item.thumb_width } : {}),
          ...(imageItem.image_item?.thumb_height ? { thumb_height: imageItem.image_item.thumb_height } : {}),
          ...(imageItem.image_item?.mid_size ? { mid_size: imageItem.image_item.mid_size } : {}),
        };
        if (!Object.keys(imageMeta).length) imageMeta = null;
      } else if (imageItem) {
        try {
          const buf = await downloadImageBuffer({ imageItem: imageItem.image_item });
          const ext = sniffImageExt(buf);
          const fileName = `${safeMsgId}.${ext}`;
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
      let fileStatus = null;
      let fileTask = null;
      const fileItem = items.find((i) => i.type === 4);
      if (fileItem && MEDIA_RELAY) {
        fileTask = writeDownloadTask("file", fileItem, `${safeMsgId}-file`, msg);
        fileStatus = "pending_download";
        fileName = String(fileItem.file_item?.file_name ?? "file.bin");
      } else if (fileItem) {
        try {
          const buf = await downloadFileBuffer({ fileItem: fileItem.file_item });
          const rawName = String(fileItem.file_item?.file_name ?? "file.bin");
          const safeName = path.basename(rawName).replace(/[^\w.\-\u4e00-\u9fff ]/g, "_") || "file.bin";
          fileName = safeName;
          const target = path.join(mediaDir, `${safeMsgId}-${safeName}`);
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
        ...(imageStatus ? { image_status: imageStatus, image_task: imageTask, image_task_id: `${safeMsgId}-image` } : {}),
        ...(imageMeta ? { image_meta: imageMeta } : {}),
        ...(imageError ? { image_error: imageError } : {}),
        ...(filePath ? { file_path: filePath, file_name: fileName } : {}),
        ...(fileStatus ? { file_status: fileStatus, file_task: fileTask, file_task_id: `${safeMsgId}-file`, file_name: fileName } : {}),
        ...(fileError ? { file_error: fileError } : {}),
        raw_item_types: items.map((i) => i.type),
      });
      if (msg.message_id != null) seenInboundIds.add(String(msg.message_id));
      // Fresh user message: reset the reply allowance and show "typing"
      // while the agent side prepares a reply.
      resetCap(msg.from_user_id);
      void startTyping(msg.from_user_id, msg.context_token);
    }
    // Whole batch is on disk; only now advance the cursor. A crash
    // before this point replays the batch and dedup absorbs it.
    if (resp.get_updates_buf) {
      buf = resp.get_updates_buf;
      saveSyncBuf(stateDir, accountId, buf);
    }
    // A healthy long-poll holds ~35s; an immediate empty response would
    // busy-loop against the API, so pad fast empty polls to 1s.
    const elapsed = Date.now() - pollStartedAt;
    if (!(resp.msgs?.length) && elapsed < 1000) {
      await new Promise((r) => setTimeout(r, 1000 - elapsed));
    }
  }
}

reconcilePendingMedia();

await Promise.all([sendLoop(), receiveLoop()]);

await notifyStop({ baseUrl, token }).catch(() => {});
