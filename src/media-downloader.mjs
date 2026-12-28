// Local inbound media downloader for the WeChat bridge relay (2026-12-29,
// fix D). Counterpart of media-uploader.mjs (fix C, outbound).
//
// The bridge daemon runs on a sandbox that cannot reach the WeChat CDN
// (novac2c.cdn.weixin.qq.com), so in relay mode it persists inbound
// image/file download tasks in queue/download-tasks/ instead of
// downloading inline; sync-loop mirrors the tasks here, this downloader
// fetches + AES-decrypts locally, writes queue/media/<message_id>.<ext>,
// and records readiness in queue/download-results/<message_id>.json for
// the inbound hook. Results stay local; nothing is mirrored back.
//
// Usage: node media-downloader.mjs --once
// Queue dir: WECHAT_BRIDGE_QUEUE_DIR, default ./queue next to this script
// (live layout places this file in ~/workspace/wechat-bridge/).
//
// Bounded retries: max 5 attempts, backoff 15/30/60/120s between them
// (WECHAT_BRIDGE_DOWNLOAD_BACKOFF_MS comma list overrides, tests only).
// Expired tasks and exhausted attempts end as status:"failed" -- the
// hook then tells the worker the image was NOT obtained; a pending or
// failed image must never be treated as seen. Exit code is 0 even when
// individual downloads fail; sync-loop must never be blocked by this
// script. Logs/results carry structured error classes only, never the
// aes key, full_url, or encrypt_query_param. Terminal states write an
// ACK in queue/download-acks/ so the daemon deletes the remote task.

import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";

import {
  downloadFileBuffer,
  downloadImageBuffer,
  writeFileAtomic0600,
} from "./ilink-client.mjs";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const queueDir = process.env.WECHAT_BRIDGE_QUEUE_DIR
  ? path.resolve(process.env.WECHAT_BRIDGE_QUEUE_DIR)
  : path.join(scriptDir, "queue");
const tasksDir = path.join(queueDir, "download-tasks");
const resultsDir = path.join(queueDir, "download-results");
const mediaDir = path.join(queueDir, "media");
const acksDir = path.join(queueDir, "download-acks");

const MAX_ATTEMPTS = 5;
const BACKOFF_MS = (() => {
  const raw = process.env.WECHAT_BRIDGE_DOWNLOAD_BACKOFF_MS;
  if (raw) {
    const parts = raw.split(",").map((x) => Number(x.trim())).filter((n) => Number.isFinite(n) && n >= 0);
    if (parts.length) return parts;
  }
  return [15_000, 30_000, 60_000, 120_000];
})();

function log(msg) {
  console.log(`[media-downloader] ${msg}`);
}

/** Same magic-byte sniff as the daemon's inbound path. */
function sniffImageExt(buf) {
  if (buf.length >= 3 && buf[0] === 0xff && buf[1] === 0xd8 && buf[2] === 0xff) return "jpg";
  if (buf.length >= 8 && buf[0] === 0x89 && buf[1] === 0x50 && buf[2] === 0x4e && buf[3] === 0x47) return "png";
  if (buf.length >= 6 && buf.toString("ascii", 0, 3) === "GIF") return "gif";
  if (buf.length >= 12 && buf.toString("ascii", 0, 4) === "RIFF" && buf.toString("ascii", 8, 12) === "WEBP") return "webp";
  return "jpg";
}

function readJson(file) {
  try {
    return JSON.parse(fs.readFileSync(file, "utf-8"));
  } catch {
    return null;
  }
}

function writeResult(id, result) {
  writeFileAtomic0600(
    path.join(resultsDir, `${id}.json`),
    JSON.stringify(result, null, 2),
  );
}

/** Structured error class for logs/results (fix E): raw error text can
 * carry signed params in prefixes that truncation-redaction misses, so
 * only a class/code is ever persisted or printed. */
function errorClass(err) {
  const msg = String(err?.message ?? err);
  const http = msg.match(/(?:download|HTTP|error|status)\s+(\d{3})/i);
  if (http) return `http_${http[1]}`;
  if (/abort|timeout/i.test(msg)) return "timeout";
  if (/fetch failed/i.test(msg)) return "fetch_failed";
  if (/too large/i.test(msg)) return "too_large";
  if (/empty body/i.test(msg)) return "empty_body";
  if (/aes|decrypt|padding/i.test(msg)) return "decrypt_failed";
  if (/URL|host|protocol|redirect/i.test(msg)) return "url_rejected";
  return "download_failed";
}

/** Terminal ACK (fix E): sync-loop mirrors queue/download-acks/ back to
 * the daemon, which deletes the remote task (aes key + signed params)
 * and the ACK. Contains only the task id and terminal status. */
function writeAck(id, status) {
  fs.mkdirSync(acksDir, { recursive: true });
  writeFileAtomic0600(
    path.join(acksDir, `${id}.json`),
    JSON.stringify({ task_id: id, status, finished_at: new Date().toISOString() }, null, 2),
  );
}

async function downloadTask(id) {
  const taskPath = path.join(tasksDir, `${id}.json`);
  const resultPath = path.join(resultsDir, `${id}.json`);
  const prev = readJson(resultPath);
  if (prev?.status === "ready" || prev?.status === "failed") {
    // Final already; a leftover task (mirror race / remote not yet
    // acked) is removed and the ACK re-asserted so the remote copy of
    // the key-bearing task is回收 even if the first ACK was lost.
    writeAck(id, prev.status);
    fs.rmSync(taskPath, { force: true });
    return;
  }
  const task = readJson(taskPath);
  if (!task) {
    // Stable unparseable task (fix E): terminal, not an infinite skip.
    // Quarantine the file for inspection; result + ACK close the loop.
    writeResult(id, {
      task_id: id,
      status: "failed",
      reason: "invalid_task",
      attempts: 0,
      failed_at: new Date().toISOString(),
    });
    writeAck(id, "failed");
    try { fs.renameSync(taskPath, `${taskPath}.invalid`); } catch { /* mirror may restore it; final-result skip handles that */ }
    log(`${id}: invalid task file, marked failed (invalid_task), quarantined`);
    return;
  }
  const attempts = prev?.status === "retrying" ? prev.attempts ?? 0 : 0;
  if (prev?.next_attempt_at && Date.now() < Date.parse(prev.next_attempt_at)) {
    return; // backoff not elapsed
  }
  if (task.expires_at && Date.now() > Date.parse(task.expires_at)) {
    writeResult(id, {
      task_id: id,
      status: "failed",
      reason: "expired",
      attempts,
      failed_at: new Date().toISOString(),
    });
    writeAck(id, "failed");
    fs.rmSync(taskPath, { force: true });
    log(`${id}: task expired, marked failed (link likely dead; ask sender to resend)`);
    return;
  }
  const item = {
    media: task.media ?? {},
    ...(task.aeskey ? { aeskey: task.aeskey } : {}),
    ...(task.file_name ? { file_name: task.file_name } : {}),
  };
  try {
    const buf = task.kind === "file"
      ? await downloadFileBuffer({ fileItem: item })
      : await downloadImageBuffer({ imageItem: item });
    if (!buf?.length) throw new Error("CDN download returned empty body");
    let fileName;
    if (task.kind === "file") {
      const safeName = path.basename(String(task.file_name ?? "file.bin"))
        .replace(/[^\w.\-一-鿿 ]/g, "_") || "file.bin";
      fileName = `${id}-${safeName}`;
    } else {
      fileName = `${id}.${sniffImageExt(buf)}`;
    }
    const target = path.join(mediaDir, fileName);
    const tmp = `${target}.tmp-${process.pid}`;
    fs.writeFileSync(tmp, buf, { mode: 0o600 });
    fs.renameSync(tmp, target);
    writeResult(id, {
      task_id: id,
      status: "ready",
      path: `queue/media/${fileName}`,
      size_bytes: buf.length,
      downloaded_at: new Date().toISOString(),
    });
    writeAck(id, "ready");
    fs.rmSync(taskPath, { force: true });
    log(`${id}: downloaded ${task.kind} (${buf.length} bytes), result ready`);
  } catch (err) {
    const nextAttempts = attempts + 1;
    const lastError = errorClass(err);
    if (nextAttempts >= MAX_ATTEMPTS) {
      writeResult(id, {
        task_id: id,
        status: "failed",
        reason: "download_failed",
        attempts: nextAttempts,
        last_error: lastError,
        failed_at: new Date().toISOString(),
      });
      writeAck(id, "failed");
      fs.rmSync(taskPath, { force: true });
      log(`${id}: download failed ${nextAttempts}x, marked failed (${lastError})`);
    } else {
      const backoff = BACKOFF_MS[Math.min(nextAttempts - 1, BACKOFF_MS.length - 1)];
      writeResult(id, {
        task_id: id,
        status: "retrying",
        attempts: nextAttempts,
        last_error: lastError,
        updated_at: new Date().toISOString(),
        next_attempt_at: new Date(Date.now() + backoff).toISOString(),
      });
      log(`${id}: download failed (attempt ${nextAttempts}/${MAX_ATTEMPTS}), will retry (${lastError})`);
    }
  }
}

async function main() {
  if (!process.argv.includes("--once")) {
    console.error("usage: node media-downloader.mjs --once");
    process.exit(2);
  }
  fs.mkdirSync(tasksDir, { recursive: true });
  fs.mkdirSync(resultsDir, { recursive: true });
  fs.mkdirSync(mediaDir, { recursive: true });
  fs.mkdirSync(acksDir, { recursive: true });
  let ids = [];
  try {
    ids = fs.readdirSync(tasksDir)
      .filter((f) => f.endsWith(".json"))
      .map((f) => f.slice(0, -5))
      .sort();
  } catch { /* no tasks mirrored yet */ }
  for (const id of ids) {
    try {
      await downloadTask(id);
    } catch (err) {
      log(`${id}: unexpected error, skipping (${errorClass(err)})`);
    }
  }
}

await main();
