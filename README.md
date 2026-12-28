# wechat-agent-bridge

Connect **any AI agent** to WeChat through the ClawBot **iLink** channel,
using nothing but local JSONL queue files. Zero dependencies, Node.js ≥ 22.

Most agent frameworks can read and append files, but cannot hold a WeChat
session. This bridge owns the session — QR login, long-polling, media
encryption, typing indicators, reply caps — and exposes it as two files your
agent already knows how to use:

```
WeChat user ──► iLink long-poll ──► queue/inbound.jsonl ──► your agent
WeChat user ◄── iLink send      ◄── queue/outbound.jsonl ◄── your agent
```

Your agent side can be a cron job, a file watcher, a webhook shim, or a
long-running process in any language. If it can append a JSON line, it can
talk on WeChat.

## Features

- **Text, voice, image and file inbound.** Voice messages arrive with the
  server-side transcription already filled in; images and files are
  downloaded from the WeChat CDN and AES-128-ECB decrypted to
  `queue/media/`.
- **Text, image, file and video outbound**, with optional captions, through
  the same encrypted CDN upload path the official plugin uses.
- **Typing indicator** shown while your agent is preparing a reply, refreshed
  automatically and cancelled on send.
- **Reply-cap guard.** iLink allows at most 10 bot messages per user message
  (the 11th fails server-side); the daemon caps outbound at 8 sent messages
  per inbound message (a captioned media reply counts as 2), persists the
  count across restarts, and dead-letters the rest instead of erroring.
- **Crash-safe queues.** The inbound sync cursor is committed only after the
  whole batch is on disk, with message-id dedupe on replay. The outbound
  offset is committed only after a line is actually sent, only complete
  lines are consumed, and sub-request progress (e.g. a caption already sent
  before its media) is persisted so retries do not repeat it. State files
  and the offset are written atomically; a corrupt offset stops sending
  instead of rewinding to zero. Bad lines and sends that fail 3 times go to
  `queue/dead-letter.jsonl` so one poison line cannot block the queue.
- **Media boundaries.** Outbound media paths must resolve inside an allowed
  root (default: the working directory; see `WECHAT_BRIDGE_MEDIA_ROOTS`) and
  must not be credential/state files. CDN download/upload URLs must be
  https on a `*.qq.com` host, with per-hop redirect validation, download
  deadlines and size caps.
- **Backoff with readable logs.** Poll failures back off exponentially
  (3s → 30s) and log once, plus a recovery line, instead of spamming.
- **Credentials stay local.** The bot token lives in `state/` with mode 0600,
  is never printed, and never enters the queue files.

## Quick start

Requires Node.js ≥ 22 and a WeChat account with the ClawBot plugin enabled
(WeChat → Settings → Plugins; availability is rolled out gradually).

```bash
git clone https://github.com/sayluvme539-hash/wechat-agent-bridge.git
cd wechat-agent-bridge

# 1. QR login — only while you are present to scan with WeChat
WECHAT_BRIDGE_CONFIRM_LOGIN=1 npm run login
# prints: Connected. accountId=<your-bot-id>@im.bot tokenSaved=true

# 2. Run the daemon
WECHAT_BRIDGE_ACCOUNT_ID=<your-bot-id>@im.bot npm start
```

Then send your bot a message in WeChat and watch it land:

```bash
tail -f queue/inbound.jsonl
# {"received_at":"...","message_id":123,"from_user_id":"...","text":"hello", ...}
```

Reply by appending one line — the daemon sends it within ~250 ms:

```bash
echo '{"to_user_id":"<from_user_id>","text":"hi from my agent"}' >> queue/outbound.jsonl
```

Media replies use `image_path`, `file_path` or `video_path` instead of (or
in addition to, as a caption) `text`. See `examples/echo-agent.mjs` for a
complete minimal agent loop.

## Queue formats

Inbound record (one JSON object per line):

| field | meaning |
|---|---|
| `received_at` | ISO timestamp |
| `message_id` | iLink message id |
| `from_user_id` | sender id — use as `to_user_id` when replying |
| `group_id` | group id or `null` |
| `text` | message text; voice transcription when the message is voice |
| `voice_text` / `voice_playtime_ms` | present for voice messages |
| `image_path` / `image_meta` | decrypted image under `queue/media/` |
| `file_path` / `file_name` | decrypted attachment under `queue/media/` |
| `raw_item_types` | item type codes as received |

Outbound line (append one JSON object per reply):

```json
{"to_user_id": "...", "text": "plain reply"}
{"to_user_id": "...", "image_path": "queue/media/cat.jpg", "text": "caption"}
{"to_user_id": "...", "file_path": "/abs/path/report.pdf"}
{"to_user_id": "...", "video_path": "/abs/path/clip.mp4"}
```

## Configuration

| env var | meaning |
|---|---|
| `WECHAT_BRIDGE_ACCOUNT_ID` | bot account id from the QR login (required) |
| `WECHAT_BRIDGE_STATE_DIR` | state directory, default `./state` |
| `WECHAT_BRIDGE_CONFIRM_LOGIN` | must be `1` to run the QR login |
| `WECHAT_BRIDGE_MEDIA_ROOTS` | colon-separated allowed roots for outbound media paths, default the working directory |
| `WECHAT_BRIDGE_MEDIA_RELAY` | `1` enables the media relay (below); default off = direct CDN transfer |
| `WECHAT_BRIDGE_MEDIA_RELAY_TTL_HOURS` | relay send deadline in hours, default 24 (results arriving after it are not sent) |
| `WECHAT_BRIDGE_QUEUE_DIR` | queue directory for the relay uploader/downloader, default `./queue` next to the script |

State layout: `state/accounts/<account-id>.json` (token, mode 0600),
`<account-id>.sync.json` (poll cursor), `<account-id>.context-tokens.json`
(latest per-user reply context). Queues live in `queue/` next to `state/`.
Both directories are git-ignored — never commit them.

## Media relay (hosts that cannot reach the WeChat CDN)

Some hosts (e.g. overseas sandboxes) can reach the text API but not
`novac2c.cdn.weixin.qq.com`, so direct media upload/download always fails
there while text works. With `WECHAT_BRIDGE_MEDIA_RELAY=1` the daemon
still owns receiving, the sync cursor, upload-url requests and sending —
only the CDN transfer is delegated to a second machine that can reach
the CDN, via task/result files you mirror between the two (rsync works):

- **Outbound:** a media line is parked instead of blocking the queue:
  the daemon writes `queue/media-tasks/<line>.json` (upload parameters)
  and `queue/media-pending.json`, advances the offset, and later text
  keeps flowing. Run `node src/media-uploader.mjs --once` on the relay
  machine; it uploads to the CDN and writes
  `queue/media-results/<line>.json`. Mirror results back and the daemon
  sends caption + media (a sent caption is never repeated). Task,
  pending entry and result are bound by a deterministic `task_id`
  (hash of line index + raw line, keys derived from it), so a crash
  between parking and offset commit re-parks with identical keys and a
  result from the first attempt stays pairable; startup reconciles
  pending entries against the offset before sending. The TTL
  (default 24h) is a send deadline: a result arriving after it is
  dead-lettered unsent rather than bulk-delivered late. Sub-requests
  carry a persisted pending/in-flight/accepted state; an in-flight
  sub-request found after a restart is treated as outcome-unknown and
  not resent.
- **Inbound:** image/file messages are recorded immediately with
  `image_status: "pending_download"` (or `file_status`), a per-attachment
  task id (`image_task_id` / `file_task_id`, so a message carrying both
  kinds gets two tasks) and a `queue/download-tasks/<task-id>.json`
  task, before the cursor advances — following text is never stuck
  behind a download. Run `node src/media-downloader.mjs --once` on the
  relay machine; it downloads/decrypts into `queue/media/` and writes
  `queue/download-results/<task-id>.json` (`ready` with the local
  path, `retrying` with bounded backoff, or `failed` when expired /
  attempts exhausted — ask the sender to resend). On a terminal state
  it also writes `queue/download-acks/<task-id>.json`; mirror acks back
  to the daemon host and the daemon deletes the remote task (which
  holds the aes key and signed download params) plus the ack, and
  sweeps un-acked tasks after TTL + 24h grace. Your agent side should
  treat `pending_download`/`failed` as "image not obtained", never as
  seen — and if it consumed a message while its attachment was still
  pending, it should keep polling `queue/download-results/` for that
  task id and notify the agent once it turns `ready`/`failed`, so a
  late download is not silently unseen.

The relay machine never needs the bot token and never runs a second
daemon. Default off keeps direct transfer for hosts that reach the CDN.

## Running it as a service

The daemon is a single Node process with two loops (inbound long-poll,
outbound sender) and handles SIGTERM gracefully. Any process supervisor
works; a minimal systemd user unit:

```ini
[Unit]
Description=wechat-agent-bridge
After=network-online.target

[Service]
WorkingDirectory=/path/to/wechat-agent-bridge
Environment=WECHAT_BRIDGE_ACCOUNT_ID=<your-bot-id>@im.bot
ExecStart=/usr/bin/node src/bridge-daemon.mjs
Restart=on-failure
RestartSec=5

[Install]
WantedBy=default.target
```

## Known limits (channel-imposed, not bugs)

- **Reply window.** Replies need a fresh `context_token` from a recent user
  message; after long silence the window expires and sends are silently
  dropped server-side until the user writes again. This bridge is for
  conversations, not cold push notifications.
- **10 bot messages per user message**, hard server limit (see reply-cap
  guard above). A captioned media reply costs 2.
- **No outbound voice.** The channel has no voice-send path and WeChat voice
  uses the SILK codec; there is no supported encoder to fake it with.
- **Stale token (`errcode -14`)** stops the daemon; re-run the QR login.
- High-frequency repeated sends may be rate-limited server-side with no
  error returned. Send like a person, not a loop.

## How it works

`src/ilink-client.mjs` is a dependency-free client for the iLink bot API
(`ilinkai.weixin.qq.com`): QR login, `getupdates` long-poll, `sendmessage`,
typing, and the AES-128-ECB CDN media path. The protocol behaviour follows
the published official plugin package (`@tencent-weixin/openclaw-weixin`).
`src/bridge-daemon.mjs` wraps it in the JSONL queues described above.
`src/login.mjs` is the guarded interactive QR login.

This project has been running a real personal-assistant deployment since
November 2026; the queue formats and guards above are the ones that survived
contact with production (crash-safe offsets, reply caps, backoff logging).

## Security

- The bot token is a credential. It is stored only in `state/` (0600),
  never logged, and never written to queue files.
- Anyone who can append to `queue/outbound.jsonl` can send as your bot.
  Treat the queue directory as trusted local IPC.
- Inbound file names are sanitized before being written to `queue/media/`.
- See `SECURITY.md` for reporting issues.

## Disclaimer

Unofficial community project, not affiliated with Tencent or WeChat. The
ClawBot/iLink channel is operated by Tencent and its availability, limits
and terms can change at any time. Use it with your own account, at your own
risk, and respect WeChat's terms of service.

## License

MIT — see `LICENSE`.

---

## 中文说明

把任意 AI Agent 接到微信 ClawBot 的 iLink 通道上，只用本地 JSONL 队列文件，
零依赖，Node.js ≥ 22。

- 入站：文本、语音（自带服务端转写）、图片、文件（CDN 下载 + AES 解密落盘）
- 出站：文本、图片、文件、视频，带可选配文；自动显示「正在输入」
- 内置回复条数上限保护、崩溃不丢队列、失败重试与死信、轮询退避
- 凭证只存本地 `state/`（0600），不进队列、不打印

快速开始：`WECHAT_BRIDGE_CONFIRM_LOGIN=1 npm run login` 扫码登录，拿到
`accountId` 后 `WECHAT_BRIDGE_ACCOUNT_ID=<id> npm start`。之后 Agent 读
`queue/inbound.jsonl`、往 `queue/outbound.jsonl` 追加一行 JSON 即可回复。

通道限制：回复窗口会过期（久不说话后主动推送会被静默丢弃）、每条用户消息
最多回 10 条、出站语音不支持。本项目为非官方社区项目，与腾讯/微信无关，
请用自己的账号、遵守微信服务条款。
