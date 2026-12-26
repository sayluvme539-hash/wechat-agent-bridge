# Security policy

## Handling credentials

The iLink bot token is a credential equivalent to a logged-in session for
the bot identity. This project stores it only in `state/accounts/*.json`
with mode 0600, never prints it, and never writes it to queue files or logs.

If you fork or deploy this project:

- Never commit `state/` or `queue/` (both are git-ignored by default).
- Treat anyone who can append to `queue/outbound.jsonl` as able to send
  messages as your bot.
- If a token leaks, re-run the QR login to rotate it and delete the old
  state files.

## Reporting a vulnerability

Please open a GitHub issue describing the problem **without** including real
tokens, account ids, or message contents. If the issue is sensitive, say so
in the issue and a private channel will be arranged.
