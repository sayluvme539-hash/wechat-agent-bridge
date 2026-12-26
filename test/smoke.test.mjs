import assert from "node:assert/strict";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import test from "node:test";

import {
  aesEcbPaddedSize,
  buildCdnDownloadUrl,
  decryptAesEcb,
  encryptAesEcb,
  loadAccount,
  loadContextToken,
  loadSyncBuf,
  parseAesKey,
  saveAccount,
  saveContextToken,
  saveSyncBuf,
} from "../src/ilink-client.mjs";

test("AES-128-ECB round trip", () => {
  const key = Buffer.alloc(16, 7);
  const plain = Buffer.from("hello wechat bridge", "utf-8");
  const cipher = encryptAesEcb(plain, key);
  assert.equal(cipher.length, aesEcbPaddedSize(plain.length));
  assert.deepEqual(decryptAesEcb(cipher, key), plain);
});

test("parseAesKey accepts raw and hex-string encodings", () => {
  const raw = Buffer.alloc(16, 3);
  assert.deepEqual(parseAesKey(raw.toString("base64")), raw);
  const hexForm = Buffer.from(raw.toString("hex"), "ascii").toString("base64");
  assert.deepEqual(parseAesKey(hexForm), raw);
  assert.throws(() => parseAesKey(Buffer.alloc(5).toString("base64")));
});

test("CDN download URL encodes the query param", () => {
  const url = buildCdnDownloadUrl("a+b/c=");
  assert.ok(url.includes("encrypted_query_param=a%2Bb%2Fc%3D"));
});

test("state persistence round trip (account, cursor, context token)", () => {
  const dir = fs.mkdtempSync(path.join(os.tmpdir(), "wab-test-"));
  try {
    saveAccount(dir, "bot@im.bot", { token: "t", baseUrl: "https://example.invalid", userId: "u1" });
    const account = loadAccount(dir, "bot@im.bot");
    assert.equal(account.token, "t");
    assert.equal(account.userId, "u1");

    saveSyncBuf(dir, "bot@im.bot", "cursor-1");
    assert.equal(loadSyncBuf(dir, "bot@im.bot"), "cursor-1");

    saveContextToken(dir, "bot@im.bot", "user-a", "ctx-a");
    saveContextToken(dir, "bot@im.bot", "user-b", "ctx-b");
    assert.equal(loadContextToken(dir, "bot@im.bot", "user-a"), "ctx-a");
    assert.equal(loadContextToken(dir, "bot@im.bot", "user-b"), "ctx-b");
  } finally {
    fs.rmSync(dir, { recursive: true, force: true });
  }
});
