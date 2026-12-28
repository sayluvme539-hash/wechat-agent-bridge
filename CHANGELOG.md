# Changelog

## 0.3.1 — 2026-12-29

Media-relay hardening from a second external review of the relay
increment, covered by fake-iLink-service tests.

- Outbound park crash window closed: deterministic `task_id` (hash of
  line index + raw line) with filekey/aeskey derived from it; task,
  pending entry and result are matched on `task_id` only, and startup
  reconciles pending entries against the offset before sending, so a
  crash between parking and offset commit neither re-sends nor pairs an
  old upload result with new keys.
- Sub-request state machine (pending/in-flight/accepted) persisted per
  parked line; an in-flight sub-request after restart is
  outcome-unknown and not resent. Reply-cap is rechecked against all
  unaccepted sub-requests before the caption goes out.
- Relay TTL is now a send deadline: results arriving after it are
  dead-lettered unsent instead of bypassing expiry.
- Inbound per-attachment task ids (`<message-id>-image` / `-file`,
  recorded verbatim as `image_task_id` / `file_task_id`); terminal
  downloads write `queue/download-acks/` so the daemon deletes the
  remote key-bearing task, with a TTL + 24h grace sweep for un-acked
  tasks. Consumers should poll `queue/download-results/` for pending
  task ids and notify the agent on ready/failed (late-image second
  notification).
- Uploader: per-task backoff state with failure classes, local
  allowed-roots path re-validation and stat-before-read size cap.
  Downloader: unparseable tasks end terminally (`invalid_task`) instead
  of being skipped forever. Logs/results carry structured error
  classes only, never raw error text.

## 0.3.0 — 2026-12-29

Media relay for hosts that cannot reach the WeChat CDN, verified against
the live deployment (both directions, including a stopped-relay test).

- Outbound relay (`WECHAT_BRIDGE_MEDIA_RELAY=1`): media lines park as
  upload tasks instead of blocking the queue; a local
  `src/media-uploader.mjs` performs only the CDN upload, the daemon
  sends when the result returns. Caption never repeated, TTL expiry
  dead-letters instead of bulk-delivering stale media.
- Inbound relay: image/file messages record `pending_download` plus a
  download task before the cursor advances; a local
  `src/media-downloader.mjs` downloads/decrypts with bounded retries
  (15s/30s/60s/120s backoff, 5 attempts) and writes an explicit
  ready/retrying/failed result — pending or failed is never reported
  as seen.
- Media file not yet mirrored to the daemon host now waits ~60s
  instead of burning the 3-strike dead-letter budget in under a second.
- Default remains direct transfer; relay is opt-in and the relay
  machine needs no bot token and runs no second daemon.

## 0.2.0 — 2026-12-29

Reliability hardening from an external code review, verified against the
live deployment and covered by fake-iLink-service tests.

- Inbound: sync cursor committed only after the batch is appended, with
  message-id dedupe and incomplete-tail repair on replay.
- Outbound: only complete lines consumed; field validation with
  dead-letter quarantine; atomic state/offset writes; corrupt offset
  fail-stops instead of rewinding.
- Reply cap counts successfully sent sub-requests (captioned media = 2),
  persisted across restarts; sub-request progress persisted so a sent
  caption is not repeated when its media retries.
- Stable per-sub-request `client_id` for request correlation.
- `getUpdates` treats `ret`/`errcode` per the official package contract,
  with unified backoff; media downloads get deadlines and size caps.
- Outbound media path restriction, CDN URL host validation, log redaction
  (no raw response bodies or `errmsg`), QR-login redirect/expiry fixes.

## 0.1.0 — 2026-12-26

First public release. The code has been running a real personal-assistant
deployment since November 2026; this release packages that deployment's
bridge as a standalone, agent-agnostic project.

- Dependency-free iLink client: QR login, long-poll receive, text/media send,
  typing indicator, AES-128-ECB CDN media upload/download.
- JSONL queue daemon: inbound text/voice/image/file, outbound
  text/image/file/video.
- Production guards: per-message reply cap, crash-safe outbound offset,
  send retry with dead-lettering, exponential poll backoff, graceful SIGTERM.
- Example echo agent and smoke tests.
