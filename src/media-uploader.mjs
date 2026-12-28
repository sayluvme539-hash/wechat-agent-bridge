// Local media uploader for the WeChat bridge relay (2026-12-29, fix C;
// hardened fix E).
//
// The bridge daemon runs on a sandbox that cannot reach the WeChat CDN
// (novac2c.cdn.weixin.qq.com), so outbound media upload fails there while
// the text API works. In relay mode (WECHAT_BRIDGE_MEDIA_RELAY=1 on the
// daemon) the daemon parks media lines as task files in queue/media-tasks/
// (it still owns getUploadUrl and sendmessage; the bot token never leaves
// it), sync-loop mirrors the tasks here, this uploader performs only the
// encrypted CDN upload, and the result file in queue/media-results/ is
// mirrored back for the daemon to send.
//
// Fix E: task/result are bound by a deterministic task_id -- an existing
// result is only honoured when its task_id matches the task, otherwise it
// is deleted and the upload re-runs. Per-task attempt state in
// queue/media-upload-state/ gives bounded backoff (15/30/60/120s) with a
// failure class; invalid tasks (path violation, oversize) never retry.
// The local file path is re-validated here against allowed roots (the
// sandbox-side check does not substitute for a local one) and stat-ed for
// size before any full read.
//
// Usage: node media-uploader.mjs --once
// Queue dir: WECHAT_BRIDGE_QUEUE_DIR, default ./queue next to this script.
// Allowed roots: WECHAT_BRIDGE_MEDIA_ROOTS (colon-separated), default
// cwd, script dir, cwd/queue/media.
//
// Exit code is 0 even when there is nothing to do or individual uploads
// fail (the daemon's expiry/dead-letter path owns final failure); sync-loop
// must never be blocked by this script. Logs one line per upload/failure
// with a structured error class only, never the aeskey, signed upload
// URL, or downloadParam.

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { uploadBufferToCdn, writeFileAtomic0600 } from "./ilink-client.mjs";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const queueDir = process.env.WECHAT_BRIDGE_QUEUE_DIR
  ? path.resolve(process.env.WECHAT_BRIDGE_QUEUE_DIR)
  : path.join(scriptDir, "queue");
const tasksDir = path.join(queueDir, "media-tasks");
const resultsDir = path.join(queueDir, "media-results");
const stateDir = path.join(queueDir, "media-upload-state");
const MAX_BYTES = 100 * 1024 * 1024;
const BACKOFF_MS = (() => {
  const raw = process.env.WECHAT_BRIDGE_UPLOAD_BACKOFF_MS;
  if (raw) {
    const parts = raw.split(",").map((x) => Number(x.trim())).filter((n) => Number.isFinite(n) && n >= 0);
    if (parts.length) return parts;
  }
  return [15_000, 30_000, 60_000, 120_000];
})();
const FORBIDDEN_BASENAME = /^(\.env.*|.*credential.*|.*secret.*|.*\.pem|.*\.key|id_ed25519.*)$/i;

function log(msg) {
  console.log(`[media-uploader] ${msg}`);
}

function listJsonIndexes(dir) {
  try {
    return fs
      .readdirSync(dir)
      .filter((f) => /^\d+\.json$/.test(f))
      .map((f) => parseInt(f, 10))
      .sort((a, b) => a - b);
  } catch {
    return []; // missing dir = nothing mirrored yet
  }
}

function readJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, "utf-8"));
  } catch {
    return null;
  }
}

/** Structured error class for logs/state; never raw error text. */
function errorClass(err) {
  const msg = String(err?.message ?? err);
  const http = msg.match(/(?:HTTP|error|status)\s+(\d{3})/i);
  if (http) return `http_${http[1]}`;
  if (/abort|timeout/i.test(msg)) return "timeout";
  if (/fetch failed/i.test(msg)) return "fetch_failed";
  if (/too large/i.test(msg)) return "too_large";
  if (/URL|host|protocol/i.test(msg)) return "url_rejected";
  return "upload_failed";
}

function allowedRoots() {
  const configured = process.env.WECHAT_BRIDGE_MEDIA_ROOTS
    ? process.env.WECHAT_BRIDGE_MEDIA_ROOTS.split(":").filter(Boolean)
    : [process.cwd(), scriptDir, path.join(process.cwd(), "queue", "media")];
  const roots = [];
  for (const root of configured) {
    try {
      const real = fs.realpathSync(root);
      if (fs.statSync(real).isDirectory()) roots.push(real);
    } catch { /* root absent on this host */ }
  }
  return roots;
}

/** Local path validation (fix E). Returns {filePath} or {failureClass}. */
function checkLocalPath(rawPath) {
  if (typeof rawPath !== "string" || !rawPath) return { failureClass: "invalid" };
  const resolved = path.isAbsolute(rawPath) ? path.normalize(rawPath) : path.join(process.cwd(), rawPath);
  const segments = resolved.split(path.sep);
  if (segments.includes(".ssh") || FORBIDDEN_BASENAME.test(path.basename(resolved))) {
    return { failureClass: "invalid" };
  }
  let real;
  try {
    real = fs.realpathSync(resolved);
  } catch (err) {
    return { failureClass: err?.code === "ENOENT" ? "missing" : "invalid" };
  }
  const realSegments = real.split(path.sep);
  if (realSegments.includes(".ssh") || FORBIDDEN_BASENAME.test(path.basename(real))) {
    return { failureClass: "invalid" };
  }
  for (let i = 0; i + 1 < realSegments.length; i++) {
    if (realSegments[i] === "state" && realSegments[i + 1] === "accounts") {
      return { failureClass: "invalid" };
    }
  }
  if (!allowedRoots().some((r) => real === r || real.startsWith(r + path.sep))) {
    return { failureClass: "invalid" };
  }
  let stat;
  try {
    stat = fs.statSync(real);
  } catch {
    return { failureClass: "missing" };
  }
  if (!stat.isFile() || stat.size > MAX_BYTES) return { failureClass: "invalid" };
  return { filePath: real, size: stat.size };
}

function statePathFor(taskId, lineIndex) {
  const safe = typeof taskId === "string" && /^[\w.-]+$/.test(taskId) ? taskId : `line-${lineIndex}`;
  return path.join(stateDir, `${safe}.json`);
}

function recordFailure(taskId, lineIndex, failureClass) {
  fs.mkdirSync(stateDir, { recursive: true });
  const file = statePathFor(taskId, lineIndex);
  const prev = readJson(file);
  const attempts = (prev?.task_id === taskId ? prev.attempts ?? 0 : 0) + 1;
  const backoff = BACKOFF_MS[Math.min(attempts - 1, BACKOFF_MS.length - 1)];
  writeFileAtomic0600(file, JSON.stringify({
    task_id: taskId ?? null,
    line_index: lineIndex,
    attempts,
    failure_class: failureClass,
    // Invalid tasks never retry; others wait out the backoff.
    next_attempt_at: failureClass === "invalid"
      ? null
      : new Date(Date.now() + backoff).toISOString(),
    updated_at: new Date().toISOString(),
  }, null, 2));
  return attempts;
}

async function uploadTask(lineIndex) {
  const taskPath = path.join(tasksDir, `${lineIndex}.json`);
  const resultPath = path.join(resultsDir, `${lineIndex}.json`);
  const task = readJson(taskPath);
  if (!task) {
    log(`line ${lineIndex + 1}: unreadable task file, skipping (invalid_task)`);
    recordFailure(null, lineIndex, "invalid");
    return;
  }
  const taskId = task.task_id ?? null;
  const existing = readJson(resultPath);
  if (existing) {
    if (!existing.task_id || !taskId || existing.task_id === taskId) {
      return; // already uploaded for this generation; daemon owns cleanup
    }
    // Result from another generation of this line: delete and re-upload
    // so the daemon never pairs it with this task's keys (fix E).
    log(`line ${lineIndex + 1}: stale result task_id mismatch, deleting and re-uploading`);
    try { fs.rmSync(resultPath, { force: true }); } catch { /* daemon also rejects it */ }
  }
  if (task.expires_at && Date.now() > Date.parse(task.expires_at)) {
    log(`line ${lineIndex + 1}: task expired, skipping (daemon will dead-letter unsent)`);
    return;
  }
  const state = readJson(statePathFor(taskId, lineIndex));
  const inBackoff = state && state.task_id === taskId &&
    state.next_attempt_at && Date.now() < Date.parse(state.next_attempt_at);
  if (state && state.task_id === taskId && state.failure_class === "invalid") {
    return; // never retry invalid
  }
  // Missing/mismatch are re-validated every cycle (cheap stat/md5) so a
  // file that finishes mirroring uploads immediately; backoff only
  // suppresses repeat logging/state writes for the same failure class,
  // and gates re-attempts after network failures below.
  const checked = checkLocalPath(task.file_path);
  if (checked.failureClass) {
    if (inBackoff && state.failure_class === checked.failureClass) return;
    const attempts = recordFailure(taskId, lineIndex, checked.failureClass);
    log(`line ${lineIndex + 1}: local media ${checked.failureClass}, attempt ${attempts} recorded`);
    return;
  }
  // Size gate before reading: the daemon issued params for one exact file.
  if (checked.size !== task.rawsize) {
    if (inBackoff && state.failure_class === "mismatch") return;
    const attempts = recordFailure(taskId, lineIndex, "mismatch");
    log(`line ${lineIndex + 1}: local file size mismatch with task, attempt ${attempts} recorded`);
    return;
  }
  let buf;
  try {
    buf = fs.readFileSync(checked.filePath);
  } catch {
    const attempts = recordFailure(taskId, lineIndex, "missing");
    log(`line ${lineIndex + 1}: local media file unreadable, attempt ${attempts} recorded`);
    return;
  }
  const md5 = crypto.createHash("md5").update(buf).digest("hex");
  if (md5 !== task.rawfilemd5) {
    if (inBackoff && state.failure_class === "mismatch") return;
    const attempts = recordFailure(taskId, lineIndex, "mismatch");
    log(`line ${lineIndex + 1}: local file md5 mismatch with task, attempt ${attempts} recorded`);
    return;
  }
  if (inBackoff && state.failure_class === "network") return;
  try {
    const { downloadParam } = await uploadBufferToCdn({
      buf,
      uploadFullUrl: task.upload_full_url,
      uploadParam: task.upload_param,
      filekey: task.filekey,
      aeskey: Buffer.from(task.aeskeyHex, "hex"),
    });
    fs.mkdirSync(resultsDir, { recursive: true });
    writeFileAtomic0600(
      resultPath,
      JSON.stringify(
        { task_id: taskId, line_index: lineIndex, downloadParam, uploaded_at: new Date().toISOString() },
        null, 2,
      ),
    );
    try { fs.rmSync(statePathFor(taskId, lineIndex), { force: true }); } catch { /* stale state is inert */ }
    log(`line ${lineIndex + 1}: uploaded ${task.kind ?? "media"} (${buf.length} bytes), result written`);
  } catch (err) {
    const cls = errorClass(err);
    const attempts = recordFailure(taskId, lineIndex, "network");
    log(`line ${lineIndex + 1}: upload failed (${cls}), attempt ${attempts}, backoff recorded`);
  }
}

async function main() {
  const taskIndexes = listJsonIndexes(tasksDir);
  for (const lineIndex of taskIndexes) {
    await uploadTask(lineIndex);
  }
  // Local result cleanup: once the daemon completes/expires a line it
  // deletes the sandbox task, the task mirror (--delete) removes the local
  // task, and a result left behind here would be re-pushed forever.
  const taskSet = new Set(taskIndexes);
  for (const lineIndex of listJsonIndexes(resultsDir)) {
    if (!taskSet.has(lineIndex)) {
      try {
        fs.rmSync(path.join(resultsDir, `${lineIndex}.json`), { force: true });
        log(`line ${lineIndex + 1}: removed stale local result (task gone)`);
      } catch { /* next cycle retries */ }
    }
  }
  // Attempt-state cleanup for lines whose task is gone.
  try {
    for (const name of fs.readdirSync(stateDir).filter((f) => f.endsWith(".json"))) {
      const st = readJson(path.join(stateDir, name));
      if (st && Number.isFinite(st.line_index) && !taskSet.has(st.line_index)) {
        try { fs.rmSync(path.join(stateDir, name), { force: true }); } catch { /* next cycle */ }
      }
    }
  } catch { /* no state dir yet */ }
}

await main();
