// Minimal standalone iLink Bot API client (WeChat ClawBot official channel).
//
// Protocol reverse-documented from the official Tencent package
// @tencent-weixin/openclaw-weixin@2.4.10 source (documented from the published package source).
// Zero dependencies: Node.js >= 22 built-in fetch only.
//
// QR login is interactive: only run it while the account owner is present to scan.
//
// Secrets: bot_token is a credential. It is only ever read from / written to
// the local state dir (mode 0600). Never log it, never put it in chat/files
// outside the state dir.

import crypto from "node:crypto";
import fs from "node:fs";
import path from "node:path";

export const DEFAULT_BASE_URL = "https://ilinkai.weixin.qq.com";
export const CDN_BASE_URL = "https://novac2c.cdn.weixin.qq.com/c2c";
export const DEFAULT_BOT_TYPE = "3"; // official default for this channel build

const CHANNEL_VERSION = "0.2.0";
const ILINK_APP_ID = "bot"; // package.json ilink_appid in the official plugin
const BOT_AGENT = "wechat-agent-bridge/0.2.0";

/** iLink-App-ClientVersion: uint32 0x00MMNNPP from semver. */
function buildClientVersion(version) {
  const [maj = 0, min = 0, pat = 0] = version.split(".").map((p) => parseInt(p, 10) || 0);
  return ((maj & 0xff) << 16) | ((min & 0xff) << 8) | (pat & 0xff);
}
const ILINK_APP_CLIENT_VERSION = buildClientVersion(CHANNEL_VERSION);

function buildBaseInfo() {
  return { channel_version: CHANNEL_VERSION, bot_agent: BOT_AGENT };
}

/** X-WECHAT-UIN: random uint32 -> decimal string -> base64 (official impl). */
function randomWechatUin() {
  const uint32 = crypto.randomBytes(4).readUInt32BE(0);
  return Buffer.from(String(uint32), "utf-8").toString("base64");
}

function commonHeaders() {
  return {
    "iLink-App-Id": ILINK_APP_ID,
    "iLink-App-ClientVersion": String(ILINK_APP_CLIENT_VERSION),
  };
}

function postHeaders(token) {
  const headers = {
    "Content-Type": "application/json",
    AuthorizationType: "ilink_bot_token",
    "X-WECHAT-UIN": randomWechatUin(),
    ...commonHeaders(),
  };
  if (token?.trim()) headers.Authorization = `Bearer ${token.trim()}`;
  return headers;
}

async function apiPost({ baseUrl, endpoint, body, token, timeoutMs }) {
  const url = new URL(endpoint, baseUrl.endsWith("/") ? baseUrl : baseUrl + "/");
  const controller = timeoutMs ? new AbortController() : undefined;
  const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : undefined;
  try {
    const res = await fetch(url, {
      method: "POST",
      headers: postHeaders(token),
      body: JSON.stringify({ ...body, base_info: buildBaseInfo() }),
      ...(controller ? { signal: controller.signal } : {}),
    });
    const text = await res.text();
    // Log redaction (2026-12-29, fix B): error bodies/errmsg are never
    // echoed into logs (they could carry echoed credentials/session data);
    // endpoint path only, no query string (login qrcode lives there).
    if (!res.ok) throw new Error(`POST ${endpoint.split("?")[0]} -> HTTP ${res.status}`);
    return JSON.parse(text);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

async function apiGet({ baseUrl, endpoint, timeoutMs }) {
  const url = new URL(endpoint, baseUrl.endsWith("/") ? baseUrl : baseUrl + "/");
  const controller = timeoutMs ? new AbortController() : undefined;
  const timer = controller ? setTimeout(() => controller.abort(), timeoutMs) : undefined;
  try {
    const res = await fetch(url, {
      method: "GET",
      headers: commonHeaders(),
      ...(controller ? { signal: controller.signal } : {}),
    });
    const text = await res.text();
    if (!res.ok) throw new Error(`GET ${endpoint.split("?")[0]} -> HTTP ${res.status}`);
    return JSON.parse(text);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

// ---------------------------------------------------------------------------
// Login (QR code)
// ---------------------------------------------------------------------------

/**
 * Request a login QR code. Official impl: POST ilink/bot/get_bot_qrcode
 * with { local_token_list } (tokens of already-bound accounts, may be []).
 * Returns { qrcode, qrcode_img_content } — qrcode_img_content is the URL to
 * render/show for scanning.
 */
export async function getBotQrCode({ baseUrl = DEFAULT_BASE_URL, botType = DEFAULT_BOT_TYPE, localTokenList = [] } = {}) {
  return apiPost({
    baseUrl,
    endpoint: `ilink/bot/get_bot_qrcode?bot_type=${encodeURIComponent(botType)}`,
    body: { local_token_list: localTokenList },
    timeoutMs: 15_000,
  });
}

/**
 * Long-poll QR status once (server holds ~35s). Statuses:
 * wait | scaned | confirmed | expired | scaned_but_redirect (use
 * redirect_host as new base) | need_verifycode (pass verifyCode next call) |
 * verify_code_blocked | binded_redirect (already bound, no new token).
 * On "confirmed": { bot_token, ilink_bot_id, baseurl, ilink_user_id }.
 */
export async function getQrCodeStatus({ baseUrl = DEFAULT_BASE_URL, qrcode, verifyCode } = {}) {
  let endpoint = `ilink/bot/get_qrcode_status?qrcode=${encodeURIComponent(qrcode)}`;
  if (verifyCode) endpoint += `&verify_code=${encodeURIComponent(verifyCode)}`;
  try {
    return await apiGet({ baseUrl, endpoint, timeoutMs: 35_000 });
  } catch (err) {
    if (err?.name === "AbortError") return { status: "wait" };
    throw err;
  }
}

// ---------------------------------------------------------------------------
// Messaging
// ---------------------------------------------------------------------------

/**
 * Long-poll for new messages. Pass the persisted get_updates_buf cursor
 * ("" on first call) and persist the returned one after every response.
 * Client-side timeout returns an empty ret=0 response (normal).
 * Server error errcode -14 = stale token: pause 1h, token may need re-login.
 */
export async function getUpdates({ baseUrl, token, getUpdatesBuf = "", timeoutMs = 35_000 } = {}) {
  try {
    return await apiPost({
      baseUrl,
      endpoint: "ilink/bot/getupdates",
      body: { get_updates_buf: getUpdatesBuf },
      token,
      timeoutMs,
    });
  } catch (err) {
    if (err?.name === "AbortError") return { ret: 0, msgs: [], get_updates_buf: getUpdatesBuf };
    throw err;
  }
}

/**
 * Send one text message. `contextToken` MUST be the context_token carried by
 * the inbound message being replied to (per-conversation, refreshed by every
 * inbound message; persist the latest one per user).
 */
export async function sendTextMessage({ baseUrl, token, toUserId, text, contextToken, runId, clientId } = {}) {
  const resp = await apiPost({
    baseUrl,
    endpoint: "ilink/bot/sendmessage",
    body: {
      msg: {
        from_user_id: "",
        to_user_id: toUserId,
        // Caller may pass a stable clientId for correlation across
        // retries (2026-12-29, fix B); server-side dedup on it is
        // unverified and not relied on. Default stays random.
        client_id: clientId || `wechat-agent-bridge-${crypto.randomUUID()}`,
        message_type: 2, // BOT
        message_state: 2, // FINISH
        item_list: [{ type: 1, text_item: { text } }], // 1 = TEXT
        ...(contextToken ? { context_token: contextToken } : {}),
        ...(runId ? { run_id: runId } : {}),
      },
    },
    token,
    timeoutMs: 15_000,
  });
  // Official send path checks ret only (not errcode); error carries
  // codes only, never the raw errmsg (2026-12-29, fix B).
  if (resp.ret && resp.ret !== 0) throw new Error(`sendmessage ret=${resp.ret} errcode=${resp.errcode ?? 0}`);
  return resp;
}

// ---------------------------------------------------------------------------
// Media (images): CDN upload/download with AES-128-ECB.
// Ported from the official package (src/cdn/{aes-ecb,cdn-url,cdn-upload,upload}.ts
// and src/messaging/send.ts). Keys are never logged; only file paths / sizes
// are returned to callers.
// ---------------------------------------------------------------------------

/** AES-128-ECB encrypt (PKCS7 padding, Node default). */
export function encryptAesEcb(plaintext, key) {
  const cipher = crypto.createCipheriv("aes-128-ecb", key, null);
  return Buffer.concat([cipher.update(plaintext), cipher.final()]);
}

/** AES-128-ECB decrypt (PKCS7 padding). */
export function decryptAesEcb(ciphertext, key) {
  const decipher = crypto.createDecipheriv("aes-128-ecb", key, null);
  return Buffer.concat([decipher.update(ciphertext), decipher.final()]);
}

/** AES-128-ECB ciphertext size (PKCS7 pads to a 16-byte boundary). */
export function aesEcbPaddedSize(plaintextSize) {
  return Math.ceil((plaintextSize + 1) / 16) * 16;
}

/**
 * Parse a CDNMedia.aes_key (base64) into raw 16 bytes. Two encodings occur:
 * base64(raw 16 bytes), or base64(32-char hex string) -> hex-decode.
 * Throws on any other shape. Mirrors official pic-decrypt.ts parseAesKey.
 */
export function parseAesKey(aesKeyBase64) {
  const decoded = Buffer.from(aesKeyBase64, "base64");
  if (decoded.length === 16) return decoded;
  if (decoded.length === 32 && /^[0-9a-fA-F]{32}$/.test(decoded.toString("ascii"))) {
    return Buffer.from(decoded.toString("ascii"), "hex");
  }
  throw new Error(`aes_key must decode to 16 raw bytes or 32-char hex string, got ${decoded.length} bytes`);
}

/** CDN download URL from encrypt_query_param (official fallback, enabled). */
export function buildCdnDownloadUrl(encryptQueryParam, cdnBaseUrl = CDN_BASE_URL) {
  return `${cdnBaseUrl}/download?encrypted_query_param=${encodeURIComponent(encryptQueryParam)}`;
}

/**
 * Download one inbound image and AES-128-ECB decrypt it.
 * item: the image_item object (media.{encrypt_query_param, aes_key, full_url},
 * image_item.aeskey hex preferred). Returns the plaintext Buffer.
 * With no aes key the CDN bytes are returned as-is (plain download path).
 */
// CDN URL restriction (2026-12-29, fix B): the official package fetches
// server-provided full_url/upload URLs as-is. We tighten moderately: https
// only, hostname under .qq.com (official CDN novac2c.cdn.weixin.qq.com
// included), no IP literals, redirects followed manually (max 3) with
// every hop re-validated. WECHAT_BRIDGE_CDN_ALLOW_ORIGINS (comma-separated
// exact origins) exists only so fake-server tests can use 127.0.0.1; it
// must stay unset in deployment.
function cdnAllowOrigins(allowOrigins) {
  if (allowOrigins) return allowOrigins;
  return (process.env.WECHAT_BRIDGE_CDN_ALLOW_ORIGINS || "").split(",").map((x) => x.trim()).filter(Boolean);
}

export function assertCdnUrl(urlString, { allowOrigins } = {}) {
  let url;
  try {
    url = new URL(urlString);
  } catch {
    const err = new Error("CDN URL rejected: unparseable");
    err.code = "CDN_URL_REJECTED";
    throw err;
  }
  if (cdnAllowOrigins(allowOrigins).includes(url.origin)) return url;
  const host = url.hostname.toLowerCase();
  const isIpLiteral = /^\d{1,3}(\.\d{1,3}){3}$/.test(host) || host.includes(":");
  if (url.protocol !== "https:" || isIpLiteral || !host.endsWith(".qq.com")) {
    const err = new Error(`CDN URL rejected: ${url.protocol}//${host}`);
    err.code = "CDN_URL_REJECTED";
    throw err;
  }
  return url;
}

async function fetchCdn(urlString, init = {}, { allowOrigins } = {}) {
  let url = assertCdnUrl(urlString, { allowOrigins });
  let method = init.method || "GET";
  let body = init.body;
  for (let hop = 0; hop <= 3; hop++) {
    const res = await fetch(url, { ...init, method, body, redirect: "manual" });
    if (![301, 302, 303, 307, 308].includes(res.status)) return res;
    const location = res.headers.get("location");
    if (!location || hop === 3) return res;
    url = assertCdnUrl(new URL(location, url).toString(), { allowOrigins });
    if (res.status === 303 || ((res.status === 301 || res.status === 302) && method === "POST")) {
      method = "GET";
      body = undefined;
    }
    try { await res.body?.cancel(); } catch { /* redirect body discarded */ }
  }
  throw new Error("CDN fetch: too many redirects");
}

// Inbound media limits (2026-12-29, fix A): the receive loop now commits
// the sync cursor only after the whole batch is on disk, so one stalled or
// unbounded download would hold up every message behind it. Cap both the
// wall-clock time and the streamed byte count (Content-Length alone is not
// trusted; the running total is what aborts).
export const INBOUND_IMAGE_MAX_BYTES = 32 * 1024 * 1024;
export const INBOUND_FILE_MAX_BYTES = 100 * 1024 * 1024;
export const INBOUND_DOWNLOAD_TIMEOUT_MS = 30_000;

export async function downloadImageBuffer({
  imageItem,
  cdnBaseUrl = CDN_BASE_URL,
  timeoutMs = INBOUND_DOWNLOAD_TIMEOUT_MS,
  maxBytes = INBOUND_IMAGE_MAX_BYTES,
  allowOrigins,
} = {}) {
  const media = imageItem?.media ?? {};
  const url = media.full_url || buildCdnDownloadUrl(media.encrypt_query_param ?? "", cdnBaseUrl);
  const controller = new AbortController();
  const timer = setTimeout(() => controller.abort(), timeoutMs);
  let encrypted;
  try {
    const res = await fetchCdn(url, { signal: controller.signal }, { allowOrigins });
    if (!res.ok) throw new Error(`CDN download ${res.status} ${res.statusText}`);
    const declared = Number(res.headers.get("content-length"));
    if (Number.isFinite(declared) && declared > maxBytes) {
      throw new Error(`CDN download too large: content-length ${declared} > ${maxBytes}`);
    }
    const chunks = [];
    let total = 0;
    for await (const chunk of res.body) {
      total += chunk.length;
      if (total > maxBytes) {
        controller.abort();
        throw new Error(`CDN download too large: exceeded ${maxBytes} bytes`);
      }
      chunks.push(chunk);
    }
    encrypted = Buffer.concat(chunks);
  } catch (err) {
    if (err?.name === "AbortError") {
      throw new Error(`CDN download aborted (timeout ${timeoutMs}ms or size limit ${maxBytes})`);
    }
    throw err;
  } finally {
    clearTimeout(timer);
  }
  const aesKeyBase64 = imageItem?.aeskey
    ? Buffer.from(imageItem.aeskey, "hex").toString("base64")
    : media.aes_key;
  if (!aesKeyBase64) return encrypted;
  return decryptAesEcb(encrypted, parseAesKey(aesKeyBase64));
}

/**
 * Download one inbound file attachment and AES-128-ECB decrypt it.
 * file_item carries the same media shape as image_item
 * (media.{encrypt_query_param, aes_key, full_url}) plus file_name.
 */
export async function downloadFileBuffer({
  fileItem,
  cdnBaseUrl = CDN_BASE_URL,
  timeoutMs = INBOUND_DOWNLOAD_TIMEOUT_MS,
  maxBytes = INBOUND_FILE_MAX_BYTES,
  allowOrigins,
} = {}) {
  return downloadImageBuffer({ imageItem: fileItem, cdnBaseUrl, timeoutMs, maxBytes, allowOrigins });
}

/** Get a pre-signed CDN upload URL for a file (ilink/bot/getuploadurl). */
export async function getUploadUrl({ baseUrl, token, filekey, mediaType, toUserId, rawsize, rawfilemd5, filesize, noNeedThumb = true, aeskeyHex } = {}) {
  return apiPost({
    baseUrl,
    endpoint: "ilink/bot/getuploadurl",
    body: {
      filekey,
      media_type: mediaType,
      to_user_id: toUserId,
      rawsize,
      rawfilemd5,
      filesize,
      no_need_thumb: noNeedThumb,
      aeskey: aeskeyHex,
    },
    token,
    timeoutMs: 15_000,
  });
}

/**
 * Upload one buffer to the Weixin CDN, AES-128-ECB encrypted.
 * Returns the download encrypted_query_param from the x-encrypted-param
 * response header. Retries up to 3 times on server (5xx) errors; 4xx aborts.
 * Mirrors official cdn-upload.ts uploadBufferToCdn.
 */
export async function uploadBufferToCdn({ buf, uploadFullUrl, uploadParam, filekey, aeskey, cdnBaseUrl = CDN_BASE_URL, allowOrigins } = {}) {
  const ciphertext = encryptAesEcb(buf, aeskey);
  let cdnUrl;
  if (uploadFullUrl?.trim()) {
    cdnUrl = uploadFullUrl.trim();
  } else if (uploadParam) {
    cdnUrl = `${cdnBaseUrl}/upload?encrypted_query_param=${encodeURIComponent(uploadParam)}&filekey=${encodeURIComponent(filekey)}`;
  } else {
    throw new Error("CDN upload URL missing (need upload_full_url or upload_param)");
  }
  let lastError;
  for (let attempt = 1; attempt <= 3; attempt++) {
    try {
      const res = await fetchCdn(cdnUrl, {
        method: "POST",
        headers: { "Content-Type": "application/octet-stream" },
        body: new Uint8Array(ciphertext),
      }, { allowOrigins });
      if (res.status >= 400 && res.status < 500) {
        throw new Error(`CDN upload client error ${res.status}`);
      }
      if (res.status !== 200) throw new Error(`CDN upload server error ${res.status}`);
      const downloadParam = res.headers.get("x-encrypted-param");
      if (!downloadParam) throw new Error("CDN upload response missing x-encrypted-param header");
      return { downloadParam };
    } catch (err) {
      lastError = err;
      if (err?.code === "CDN_URL_REJECTED") throw err; // a rejected URL will not become valid on retry
      if (err instanceof Error && err.message.includes("client error")) throw err;
      if (attempt === 3) throw lastError;
    }
  }
  throw lastError;
}

/**
 * Upload a local image file to the Weixin CDN (media_type IMAGE = 1).
 * Returns { filekey, downloadEncryptedQueryParam, aeskeyHex, fileSize,
 * fileSizeCiphertext }. Mirrors official cdn/upload.ts uploadFileToWeixin.
 */
export async function uploadImageToCdn({ baseUrl, token, toUserId, filePath, cdnBaseUrl = CDN_BASE_URL } = {}) {
  const plaintext = fs.readFileSync(filePath);
  const rawsize = plaintext.length;
  const rawfilemd5 = crypto.createHash("md5").update(plaintext).digest("hex");
  const filesize = aesEcbPaddedSize(rawsize);
  const filekey = crypto.randomBytes(16).toString("hex");
  const aeskey = crypto.randomBytes(16);
  const uploadUrlResp = await getUploadUrl({
    baseUrl,
    token,
    filekey,
    mediaType: 1, // IMAGE
    toUserId,
    rawsize,
    rawfilemd5,
    filesize,
    noNeedThumb: true,
    aeskeyHex: aeskey.toString("hex"),
  });
  const { downloadParam } = await uploadBufferToCdn({
    buf: plaintext,
    uploadFullUrl: uploadUrlResp.upload_full_url,
    uploadParam: uploadUrlResp.upload_param,
    filekey,
    aeskey,
    cdnBaseUrl,
  });
  return {
    filekey,
    downloadEncryptedQueryParam: downloadParam,
    aeskeyHex: aeskey.toString("hex"),
    fileSize: rawsize,
    fileSizeCiphertext: filesize,
  };
}

/** Send one MessageItem (text, image, ...) as its own sendmessage request. */
async function sendMessageItem({ baseUrl, token, toUserId, item, contextToken, runId, clientId } = {}) {
  const resp = await apiPost({
    baseUrl,
    endpoint: "ilink/bot/sendmessage",
    body: {
      msg: {
        from_user_id: "",
        to_user_id: toUserId,
        client_id: clientId || `wechat-agent-bridge-${crypto.randomUUID()}`,
        message_type: 2, // BOT
        message_state: 2, // FINISH
        item_list: [item],
        ...(contextToken ? { context_token: contextToken } : {}),
        ...(runId ? { run_id: runId } : {}),
      },
    },
    token,
    timeoutMs: 15_000,
  });
  // Official send path checks ret only (not errcode); error carries
  // codes only, never the raw errmsg (2026-12-29, fix B).
  if (resp.ret && resp.ret !== 0) throw new Error(`sendmessage ret=${resp.ret} errcode=${resp.errcode ?? 0}`);
  return resp;
}

/**
 * Send an image message using a previously uploaded file. If text is given it
 * is sent first as a separate TEXT item (official sendMediaItems behaviour).
 * aes_key is base64 of the hex-string form of the key (official send.ts does
 * Buffer.from(uploaded.aeskey).toString("base64") where aeskey is hex).
 */
export async function sendImageMessage({ baseUrl, token, toUserId, text, uploaded, contextToken, runId, clientId, captionClientId } = {}) {
  if (text) {
    await sendTextMessage({ baseUrl, token, toUserId, text, contextToken, runId, clientId: captionClientId });
  }
  const imageItem = {
    type: 2, // IMAGE
    image_item: {
      media: {
        encrypt_query_param: uploaded.downloadEncryptedQueryParam,
        aes_key: Buffer.from(uploaded.aeskeyHex).toString("base64"),
        encrypt_type: 1,
      },
      mid_size: uploaded.fileSizeCiphertext,
    },
  };
  return sendMessageItem({ baseUrl, token, toUserId, item: imageItem, contextToken, runId, clientId });
}

/**
 * Upload a local file attachment to the Weixin CDN (media_type FILE = 3).
 * Same flow as uploadImageToCdn, no thumbnail. Mirrors official
 * uploadFileAttachmentToWeixin.
 */
export async function uploadFileToCdn({ baseUrl, token, toUserId, filePath, cdnBaseUrl = CDN_BASE_URL } = {}) {
  const plaintext = fs.readFileSync(filePath);
  const rawsize = plaintext.length;
  const rawfilemd5 = crypto.createHash("md5").update(plaintext).digest("hex");
  const filesize = aesEcbPaddedSize(rawsize);
  const filekey = crypto.randomBytes(16).toString("hex");
  const aeskey = crypto.randomBytes(16);
  const uploadUrlResp = await getUploadUrl({
    baseUrl,
    token,
    filekey,
    mediaType: 3, // FILE
    toUserId,
    rawsize,
    rawfilemd5,
    filesize,
    noNeedThumb: true,
    aeskeyHex: aeskey.toString("hex"),
  });
  const { downloadParam } = await uploadBufferToCdn({
    buf: plaintext,
    uploadFullUrl: uploadUrlResp.upload_full_url,
    uploadParam: uploadUrlResp.upload_param,
    filekey,
    aeskey,
    cdnBaseUrl,
  });
  return {
    filekey,
    downloadEncryptedQueryParam: downloadParam,
    aeskeyHex: aeskey.toString("hex"),
    fileSize: rawsize,
    fileSizeCiphertext: filesize,
  };
}

/**
 * Send a file attachment using a previously uploaded file. Optional text
 * caption is sent first as a separate TEXT item (official behaviour).
 * FileItem: media ref + file_name + len (plaintext bytes as string).
 */
export async function sendFileMessage({ baseUrl, token, toUserId, text, fileName, uploaded, contextToken, runId, clientId, captionClientId } = {}) {
  if (text) {
    await sendTextMessage({ baseUrl, token, toUserId, text, contextToken, runId, clientId: captionClientId });
  }
  const fileItem = {
    type: 4, // FILE
    file_item: {
      media: {
        encrypt_query_param: uploaded.downloadEncryptedQueryParam,
        aes_key: Buffer.from(uploaded.aeskeyHex).toString("base64"),
        encrypt_type: 1,
      },
      file_name: fileName,
      len: String(uploaded.fileSize),
    },
  };
  return sendMessageItem({ baseUrl, token, toUserId, item: fileItem, contextToken, runId, clientId });
}

/**
 * Upload a local video file to the Weixin CDN (media_type VIDEO = 2).
 * Same flow as uploadImageToCdn / uploadFileToCdn, no thumbnail.
 * Mirrors official uploadVideoToWeixin.
 */
export async function uploadVideoToCdn({ baseUrl, token, toUserId, filePath, cdnBaseUrl = CDN_BASE_URL } = {}) {
  const plaintext = fs.readFileSync(filePath);
  const rawsize = plaintext.length;
  const rawfilemd5 = crypto.createHash("md5").update(plaintext).digest("hex");
  const filesize = aesEcbPaddedSize(rawsize);
  const filekey = crypto.randomBytes(16).toString("hex");
  const aeskey = crypto.randomBytes(16);
  const uploadUrlResp = await getUploadUrl({
    baseUrl,
    token,
    filekey,
    mediaType: 2, // VIDEO
    toUserId,
    rawsize,
    rawfilemd5,
    filesize,
    noNeedThumb: true,
    aeskeyHex: aeskey.toString("hex"),
  });
  const { downloadParam } = await uploadBufferToCdn({
    buf: plaintext,
    uploadFullUrl: uploadUrlResp.upload_full_url,
    uploadParam: uploadUrlResp.upload_param,
    filekey,
    aeskey,
    cdnBaseUrl,
  });
  return {
    filekey,
    downloadEncryptedQueryParam: downloadParam,
    aeskeyHex: aeskey.toString("hex"),
    fileSize: rawsize,
    fileSizeCiphertext: filesize,
  };
}

/**
 * Send a video message using a previously uploaded file. Optional text
 * caption is sent first as a separate TEXT item (official behaviour).
 * VideoItem: media ref + video_size (ciphertext bytes); no play_length or
 * thumbnail required. Mirrors official sendVideoMessageWeixin.
 */
export async function sendVideoMessage({ baseUrl, token, toUserId, text, uploaded, contextToken, runId, clientId, captionClientId } = {}) {
  if (text) {
    await sendTextMessage({ baseUrl, token, toUserId, text, contextToken, runId, clientId: captionClientId });
  }
  const videoItem = {
    type: 5, // VIDEO
    video_item: {
      media: {
        encrypt_query_param: uploaded.downloadEncryptedQueryParam,
        aes_key: Buffer.from(uploaded.aeskeyHex).toString("base64"),
        encrypt_type: 1,
      },
      video_size: uploaded.fileSizeCiphertext,
    },
  };
  return sendMessageItem({ baseUrl, token, toUserId, item: videoItem, contextToken, runId, clientId });
}

// NOTE (outbound voice): NOT implemented, deliberately. The official package
// has no voice-send path at all (no sendVoiceMessageWeixin, no SILK encoder;
// silk-wasm only decodes inbound SILK -> PCM). Sending a voice message would
// need a SILK encoder (native SILK SDK or equivalent), which is not available
// here and cannot be faked with ffmpeg (no SILK encoder). Outbound voice is
// therefore unsupported by design; see RESEARCH.md / MEDIA.md.

/** Fetch bot config for a user (returns typing_ticket for sendTyping). */
export async function getConfig({ baseUrl, token, ilinkUserId, contextToken } = {}) {
  return apiPost({
    baseUrl,
    endpoint: "ilink/bot/getconfig",
    body: { ilink_user_id: ilinkUserId, context_token: contextToken },
    token,
    timeoutMs: 10_000,
  });
}

/** Typing indicator. status: 1 = typing, 2 = cancel. */
export async function sendTyping({ baseUrl, token, ilinkUserId, typingTicket, status = 1 } = {}) {
  return apiPost({
    baseUrl,
    endpoint: "ilink/bot/sendtyping",
    body: { ilink_user_id: ilinkUserId, typing_ticket: typingTicket, status },
    token,
    timeoutMs: 10_000,
  });
}

export async function notifyStart({ baseUrl, token } = {}) {
  return apiPost({ baseUrl, endpoint: "ilink/bot/msg/notifystart", body: {}, token, timeoutMs: 10_000 });
}

export async function notifyStop({ baseUrl, token } = {}) {
  return apiPost({ baseUrl, endpoint: "ilink/bot/msg/notifystop", body: {}, token, timeoutMs: 10_000 });
}

// ---------------------------------------------------------------------------
// Local state persistence (mirrors the official plugin's layout, own dir)
// ---------------------------------------------------------------------------

export function resolveStateDir(base = process.env.WECHAT_BRIDGE_STATE_DIR) {
  return base ? path.resolve(base) : path.join(process.cwd(), "state");
}

// Atomic state writes (2026-12-29, fix A): the old direct writeFileSync
// truncated the target first, so a kill mid-write (or the rsync mirror
// reading mid-write) produced empty/half JSON that readJson then silently
// treated as "no state" -- cursor reset, token table emptied. Write a
// same-directory temp file created 0600, fsync, then rename over the
// target; readers only ever see the old or the new complete file.
export function writeFileAtomic0600(file, content) {
  const dir = path.dirname(file);
  fs.mkdirSync(dir, { recursive: true });
  const tmp = path.join(
    dir,
    `.${path.basename(file)}.tmp-${process.pid}-${crypto.randomBytes(6).toString("hex")}`,
  );
  let fd;
  try {
    fd = fs.openSync(tmp, "wx", 0o600);
    fs.writeFileSync(fd, content, "utf-8");
    fs.fsyncSync(fd);
    fs.closeSync(fd);
    fd = undefined;
    fs.renameSync(tmp, file);
  } catch (err) {
    if (fd !== undefined) {
      try { fs.closeSync(fd); } catch { /* already closed */ }
    }
    try { fs.rmSync(tmp, { force: true }); } catch { /* best effort */ }
    throw err;
  }
}

function readJson(file) {
  let raw;
  try {
    raw = fs.readFileSync(file, "utf-8");
  } catch (err) {
    if (err?.code === "ENOENT") return null; // first run: genuinely no state
    console.error(`[state] cannot read ${file}: ${String(err)}`);
    return null;
  }
  try {
    return JSON.parse(raw);
  } catch (err) {
    // Corrupt state must not masquerade as first-run state (2026-12-29):
    // quarantine the bad file for inspection, log loudly, then report no
    // state so the caller takes its explicit first-run path.
    const quarantine = `${file}.corrupt-${new Date().toISOString().replace(/[:.]/g, "-")}`;
    try {
      fs.renameSync(file, quarantine);
      console.error(`[state] corrupt JSON in ${file} (${String(err)}); quarantined to ${quarantine}`);
    } catch (renameErr) {
      console.error(`[state] corrupt JSON in ${file} (${String(err)}); quarantine failed: ${String(renameErr)}`);
    }
    return null;
  }
}

function writeJson0600(file, data) {
  writeFileAtomic0600(file, JSON.stringify(data, null, 2));
}

/** Account record: { token, baseUrl, userId, savedAt } in state/accounts/<id>.json */
export function saveAccount(stateDir, accountId, { token, baseUrl, userId }) {
  const file = path.join(stateDir, "accounts", `${accountId}.json`);
  const existing = readJson(file) ?? {};
  writeJson0600(file, {
    ...(token ? { token, savedAt: new Date().toISOString() } : { token: existing.token }),
    baseUrl: baseUrl || existing.baseUrl,
    userId: userId || existing.userId,
  });
}

export function loadAccount(stateDir, accountId) {
  return readJson(path.join(stateDir, "accounts", `${accountId}.json`));
}

export function saveSyncBuf(stateDir, accountId, buf) {
  writeJson0600(path.join(stateDir, "accounts", `${accountId}.sync.json`), { get_updates_buf: buf });
}

export function loadSyncBuf(stateDir, accountId) {
  return readJson(path.join(stateDir, "accounts", `${accountId}.sync.json`))?.get_updates_buf ?? "";
}

/** Latest context_token per (account, user); required for replies. */
export function saveContextToken(stateDir, accountId, userId, token) {
  const file = path.join(stateDir, "accounts", `${accountId}.context-tokens.json`);
  const all = readJson(file) ?? {};
  all[userId] = token;
  writeJson0600(file, all);
}

export function loadContextToken(stateDir, accountId, userId) {
  const all = readJson(path.join(stateDir, "accounts", `${accountId}.context-tokens.json`)) ?? {};
  return all[userId];
}
