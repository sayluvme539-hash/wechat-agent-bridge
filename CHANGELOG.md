# Changelog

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
