// QR login entry point — DO NOT RUN until the user is present to scan.
//
// Guard: refuses to do anything unless WECHAT_BRIDGE_CONFIRM_LOGIN=1 is set.
// On success it saves { token, baseUrl, userId } to state/accounts/<bot_id>.json
// (mode 0600) via ilink-client.mjs. The bot_token is never printed.

import {
  DEFAULT_BASE_URL,
  getBotQrCode,
  getQrCodeStatus,
  loadAccount,
  resolveStateDir,
  saveAccount,
} from "./ilink-client.mjs";

if (process.env.WECHAT_BRIDGE_CONFIRM_LOGIN !== "1") {
  console.error(
    "Refusing to start login: set WECHAT_BRIDGE_CONFIRM_LOGIN=1 only when the user is present to scan the QR code.",
  );
  process.exit(2);
}

const stateDir = resolveStateDir();
const MAX_QR_REFRESH = 3;
// Test doubles may point the default login host at a fake server; unset in
// real use, where the official default applies.
const LOGIN_DEFAULT_BASE_URL = process.env.WECHAT_BRIDGE_LOGIN_BASE_URL || DEFAULT_BASE_URL;

let baseUrl = LOGIN_DEFAULT_BASE_URL;
let qr = await getBotQrCode({ baseUrl });
let refreshCount = 1;
console.log("Scan this URL's QR code with WeChat (ClawBot plugin) to connect:");
console.log(qr.qrcode_img_content);

const deadline = Date.now() + 8 * 60_000;
let pendingVerifyCode;

while (Date.now() < deadline) {
  const st = await getQrCodeStatus({ baseUrl, qrcode: qr.qrcode, verifyCode: pendingVerifyCode });
  switch (st.status) {
    case "wait":
      break;
    case "scaned":
      pendingVerifyCode = undefined;
      console.log("Scanned, verifying...");
      break;
    case "need_verifycode": {
      // The WeChat app shows a number; the user tells the operator, who
      // writes it to state/verify_code.txt. Poll for that file.
      console.log("NEED_VERIFY_CODE");
      const fs = await import("node:fs");
      const path = await import("node:path");
      const codeFile = path.join(stateDir, "verify_code.txt");
      const codeDeadline = Date.now() + 180_000;
      let code = "";
      while (Date.now() < codeDeadline) {
        if (fs.existsSync(codeFile)) {
          code = fs.readFileSync(codeFile, "utf8").trim();
          if (code) { fs.rmSync(codeFile); break; }
        }
        await new Promise((r) => setTimeout(r, 2000));
      }
      if (!code) throw new Error("Verify code not provided in time.");
      pendingVerifyCode = code;
      console.log("Verify code received, continuing...");
      break;
    }
    case "scaned_but_redirect":
      // Officially a bare host; a scheme-qualified value is accepted as-is
      // so local test doubles can redirect to a fake server.
      if (st.redirect_host) {
        baseUrl = st.redirect_host.includes("://") ? st.redirect_host : `https://${st.redirect_host}`;
      }
      break;
    case "expired": {
      refreshCount += 1;
      if (refreshCount > MAX_QR_REFRESH) throw new Error("QR code expired too many times.");
      // The refreshed QR comes from the default host, so status polling
      // must reset there too (2026-12-29, fix B); previously it kept
      // querying the old redirect host for a code it never issued.
      baseUrl = LOGIN_DEFAULT_BASE_URL;
      qr = await getBotQrCode({ baseUrl });
      console.log("QR code refreshed, scan the new one:");
      console.log(qr.qrcode_img_content);
      break;
    }
    case "binded_redirect":
      console.log("This bot is already bound; existing local credentials remain valid.");
      process.exit(0);
    case "confirmed": {
      if (!st.ilink_bot_id) throw new Error("Confirmed but ilink_bot_id missing.");
      // A confirmed response without a fresh bot_token must not save
      // (saveAccount would silently keep any old token) nor report
      // success (2026-12-29, fix B).
      if (!st.bot_token) throw new Error("Confirmed but bot_token missing; not saving.");
      saveAccount(stateDir, st.ilink_bot_id, {
        token: st.bot_token,
        baseUrl: st.baseurl,
        userId: st.ilink_user_id,
      });
      const saved = loadAccount(stateDir, st.ilink_bot_id);
      console.log(`Connected. accountId=${st.ilink_bot_id} tokenSaved=${Boolean(saved?.token)}`);
      process.exit(0);
    }
    default:
      break;
  }
  await new Promise((r) => setTimeout(r, 1000));
}
console.error("Login timed out.");
process.exit(1);
