// Local media uploader for the WeChat bridge relay (2026-12-29, fix C).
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
// Usage: node media-uploader.mjs --once
// Queue dir: WECHAT_BRIDGE_QUEUE_DIR, default ./queue next to this script
// (live layout places this file in ~/workspace/wechat-bridge/).
//
// Exit code is 0 even when there is nothing to do or individual uploads
// fail (the daemon's expiry/dead-letter path owns final failure); sync-loop
// must never be blocked by this script. Logs one line per upload/failure
// and never prints the aeskey, signed upload URL, or downloadParam.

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

async function uploadTask(lineIndex) {
  const taskPath = path.join(tasksDir, `${lineIndex}.json`);
  const resultPath = path.join(resultsDir, `${lineIndex}.json`);
  if (fs.existsSync(resultPath)) return; // already uploaded; daemon owns cleanup
  let task;
  try {
    task = JSON.parse(fs.readFileSync(taskPath, "utf-8"));
  } catch (err) {
    log(`line ${lineIndex + 1}: unreadable task file, skipping (${String(err).slice(0, 120)})`);
    return;
  }
  if (task.expires_at && Date.now() > Date.parse(task.expires_at)) {
    log(`line ${lineIndex + 1}: task expired, skipping (daemon will dead-letter unsent)`);
    return;
  }
  let buf;
  try {
    buf = fs.readFileSync(task.file_path);
  } catch (err) {
    log(`line ${lineIndex + 1}: local media file unreadable, skipping (${String(err).slice(0, 120)})`);
    return;
  }
  // The daemon issued upload params for one exact file; uploading different
  // bytes under them would corrupt the recipient's decrypt. Mismatch means
  // the local file changed after parking -- skip, never improvise.
  const md5 = crypto.createHash("md5").update(buf).digest("hex");
  if (buf.length !== task.rawsize || md5 !== task.rawfilemd5) {
    log(`line ${lineIndex + 1}: local file size/md5 mismatch with task, skipping`);
    return;
  }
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
      JSON.stringify({ downloadParam, uploaded_at: new Date().toISOString() }, null, 2),
    );
    log(`line ${lineIndex + 1}: uploaded ${task.kind ?? "media"} (${buf.length} bytes), result written`);
  } catch (err) {
    // uploadBufferToCdn already retried internally; leave the task for the
    // next sync cycle until it expires. Error text carries no URL/params
    // (CDN URL rejection logs protocol+host only).
    log(`line ${lineIndex + 1}: upload failed, will retry next cycle (${String(err).slice(0, 160)})`);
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
}

await main();
