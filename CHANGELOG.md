# Changelog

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
