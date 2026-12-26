// Minimal agent loop: watch queue/inbound.jsonl, reply to queue/outbound.jsonl.
//
// Run the bridge daemon first (npm start), then:
//   node examples/echo-agent.mjs
//
// Replace the echo reply with a call to your own agent / LLM / workflow.
// The only contract is: read inbound lines, append outbound lines.

import fs from "node:fs";
import path from "node:path";

const queueDir = path.join(process.cwd(), "queue");
const inboundPath = path.join(queueDir, "inbound.jsonl");
const outboundPath = path.join(queueDir, "outbound.jsonl");
const offsetPath = path.join(queueDir, "echo-agent.offset");

fs.mkdirSync(queueDir, { recursive: true });
if (!fs.existsSync(inboundPath)) fs.writeFileSync(inboundPath, "");

let offset = fs.existsSync(offsetPath)
  ? parseInt(fs.readFileSync(offsetPath, "utf-8"), 10) || 0
  : 0;

async function handle(record) {
  // TODO: call your agent here. `record.text` is the user's message
  // (voice messages arrive pre-transcribed); record.image_path /
  // record.file_path point at decrypted attachments under queue/media/.
  const reply = record.text
    ? `echo: ${record.text}`
    : "got your message";
  fs.appendFileSync(
    outboundPath,
    JSON.stringify({ to_user_id: record.from_user_id, text: reply }) + "\n",
    "utf-8",
  );
}

console.log("echo-agent watching", inboundPath);
for (;;) {
  const lines = fs.readFileSync(inboundPath, "utf-8").split("\n").filter(Boolean);
  for (; offset < lines.length; offset++) {
    try {
      await handle(JSON.parse(lines[offset]));
    } catch (err) {
      console.error("handle failed:", String(err));
    }
    fs.writeFileSync(offsetPath, String(offset + 1), "utf-8");
  }
  await new Promise((r) => setTimeout(r, 500));
}
