#!/usr/bin/env node
// Standalone Angel One SmartAPI LTP capture — raw-protocol port of flash's backend/src/broker/angel/
// (angel_low_level.ts loginByPassword/generateTotpCode + angel_socket_manager.ts socket/parseQuoteTick).
//
// Flow: login (PIN + TOTP) -> wss://smartapisocket.angelone.in/smart-stream -> subscribe NIFTY 50
// index (mode 1 = LTP) -> every tick appended to per-minute CSVs under data/. Ctrl+C = clean shutdown.
//
// No smartapi-javascript SDK — talks the REST + WebSocket wire protocol directly, like flash does.
//
// Wire notes (verified against flash source):
//   - LTP arrives at offset 43 as little-endian int64 PAISE (price × 100); /100 converts to rupees.
//     The CSV keeps BOTH: ltp_raw (exact wire integer) and ltp (rupees).
//   - LTP-mode packets are 51 bytes; flash's 75-byte floor is quote-mode (75 would drop every LTP tick).
//   - Socket Authorization header takes the jwtToken VERBATIM — Angel embeds "Bearer " in it already.
//   - Heartbeat is a text frame "ping" every 10s; 30s read-silence = half-open socket -> reconnect.
//
// Run during market hours (Mon–Fri 09:15–15:30 IST):  npm start
// Outside market hours the socket connects but sends no ticks — empty CSVs and stale-feed reconnects
// are expected then, not a bug.

import "dotenv/config";
import { appendFileSync, mkdirSync } from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import WebSocket from "ws";
import { TOTP } from "otpauth";

// ── protocol constants (ported from flash angel_constants.ts / angel_socket_manager.ts) ──
const ANGEL_API_BASE_URL = "https://apiconnect.angelone.in";
const ANGEL_LOGIN_PATH = "/rest/auth/angelbroking/user/v1/loginByPassword";
const ANGEL_COMMON_HEADERS = { "Content-Type": "application/json", Accept: "application/json", "X-UserType": "USER", "X-SourceID": "WEB", "X-ClientLocalIP": "127.0.0.1", "X-ClientPublicIP": "127.0.0.1", "X-MACAddress": "00:00:00:00:00:00" };
const SOCKET_URL = "wss://smartapisocket.angelone.in/smart-stream";
const SUBSCRIBE_ACTION = 1;
const LTP_MODE = 1;                 // 1 = LTP, 2 = quote (flash's socket uses 2), 3 = snap-quote
const NSE_EXCHANGE_TYPE = 1;
const NIFTY_TOKEN = "99926000";     // NIFTY 50 index on NSE (Bank Nifty is 99926009)
const TOKEN_BYTE_START = 2, TOKEN_BYTE_END = 27;
const MIN_LTP_PACKET_SIZE = 51;     // LTP packet ends at offset 43+8; volume @67 only exists in >=75-byte quote/snap packets
const QUOTE_PACKET_SIZE = 75;
const HEARTBEAT_INTERVAL_MS = 10_000, STALE_FEED_THRESHOLD_MS = 30_000, RECONNECT_DELAY_MS = 5_000;
const CSV_HEADER = "received_at,exchange_timestamp,instrument,ltp_raw,ltp,volume";

const here = path.dirname(fileURLToPath(import.meta.url));
const dataDir = path.join(here, "data");

// ── TOTP — port of flash AngelLowLevel.generateTotpCode (angel_low_level.ts:60-70) ──
function generateTotpCode(base32Secret) { return new TOTP({ issuer: "Angel", label: "flash", algorithm: "SHA1", digits: 6, period: 30, secret: base32Secret }).generate(); }

// ── login — port of flash AngelLowLevel.loginByPassword (angel_low_level.ts:72-124) ──
async function login(env) {
  const response = await fetch(ANGEL_API_BASE_URL + ANGEL_LOGIN_PATH, { method: "POST", headers: { ...ANGEL_COMMON_HEADERS, "X-PrivateKey": env.ANGEL_API_KEY }, body: JSON.stringify({ clientcode: env.ANGEL_CLIENT_CODE, password: env.ANGEL_PIN, totp: generateTotpCode(env.ANGEL_TOTP_SECRET) }) });
  const body = await response.json().catch(() => null);
  const jwtToken = body?.data?.jwtToken;
  if (!jwtToken) throw new Error(`login failed: ${body?.message ?? `http ${response.status}`} (errorcode ${body?.errorcode ?? "null"})`);
  const feedToken = body.data.feedToken;
  if (!feedToken) throw new Error(`login ok but no feedToken — cannot open the socket (message: ${body?.message ?? "?"})`);
  return { jwtToken, feedToken };
}

// ── IST minute key for file rotation (yyyyMMdd_HHmm, like flash's toIstMinuteText) ──
const istMinuteFormatter = new Intl.DateTimeFormat("en-CA", { timeZone: "Asia/Kolkata", year: "numeric", month: "2-digit", day: "2-digit", hour: "2-digit", minute: "2-digit", hourCycle: "h23" });
function istMinuteKey(date) { const parts = Object.fromEntries(istMinuteFormatter.formatToParts(date).map((part) => [part.type, part.value])); return `${parts.year}${parts.month}${parts.day}_${parts.hour}${parts.minute}`; }

// ── per-minute CSV writer — sync appends, so SIGINT can never lose an in-flight row ──
class MinuteCsvWriter {
  constructor() { this.minuteKey = null; this.filePath = null; this.rowCountByFile = new Map(); }
  append(exchangeTimestampIso, ltpRaw, ltp, volume) {
    const key = istMinuteKey(new Date());
    if (key !== this.minuteKey) {
      this.minuteKey = key;
      this.filePath = path.join(dataDir, `ltp_${key}.csv`);
      if (!this.rowCountByFile.has(this.filePath)) { appendFileSync(this.filePath, CSV_HEADER + "\n"); this.rowCountByFile.set(this.filePath, 0); }
      console.log(`rotated → ${this.filePath}`);
    }
    appendFileSync(this.filePath, `${new Date().toISOString()},${exchangeTimestampIso},NIFTY,${ltpRaw},${ltp},${volume}\n`);
    this.rowCountByFile.set(this.filePath, this.rowCountByFile.get(this.filePath) + 1);
  }
  summary() { let total = 0; const lines = []; for (const [file, count] of this.rowCountByFile) { total += count; lines.push(`${file}: ${count} rows`); } lines.push(`total: ${total} rows`); return lines.join("\n"); }
}

// ── binary tick parser — port of flash AngelSocketManager.parseQuoteTick (angel_socket_manager.ts:170-182) ──
// LTP kept as the RAW wire int64 (paise) alongside the /100 rupee conversion.
function parseLtpTick(buffer) {
  if (buffer.byteLength < MIN_LTP_PACKET_SIZE) return null;
  const view = new DataView(buffer), byteArray = new Uint8Array(buffer);
  let token = "";
  for (let byteIndex = TOKEN_BYTE_START; byteIndex < TOKEN_BYTE_END; byteIndex += 1) { const byteValue = byteArray[byteIndex]; if (byteValue === 0) break; token += String.fromCharCode(byteValue); }
  const exchangeType = view.getUint8(1);
  const exchangeTimestampMs = Number(view.getBigInt64(35, true));
  const ltpRaw = Number(view.getBigInt64(43, true));
  const ltp = ltpRaw / 100;
  const volume = buffer.byteLength >= QUOTE_PACKET_SIZE ? Number(view.getBigInt64(67, true)) : 0;
  if (!token || ltpRaw <= 0) return null; // flash drops zero-price packets (Angel sends them outside market hours)
  return { token, exchangeType, exchangeTimestamp: new Date(exchangeTimestampMs), ltpRaw, ltp, volume };
}

// ── runtime state ──
const env = { ANGEL_API_KEY: process.env.ANGEL_API_KEY, ANGEL_CLIENT_CODE: process.env.ANGEL_CLIENT_CODE, ANGEL_PIN: process.env.ANGEL_PIN, ANGEL_TOTP_SECRET: process.env.ANGEL_TOTP_SECRET };
const writer = new MinuteCsvWriter();
let ws = null, heartbeatTimer = null, reconnectTimer = null, lastMessageAt = 0, lastTickLogAt = 0, shuttingDown = false, tokens = null;

function sendSubscribe() { ws?.send(JSON.stringify({ correlationID: "angel-ltp-capture", action: SUBSCRIBE_ACTION, params: { mode: LTP_MODE, tokenList: [{ exchangeType: NSE_EXCHANGE_TYPE, tokens: [NIFTY_TOKEN] }] } })); }

function maybeLogTick(tick) { const now = Date.now(); if (now - lastTickLogAt < 1000) return; lastTickLogAt = now; console.log(`${tick.exchangeTimestamp.toISOString()}  ${tick.ltp}  (raw ${tick.ltpRaw})  vol ${tick.volume}`); }

function stopHeartbeat() { if (heartbeatTimer) { clearInterval(heartbeatTimer); heartbeatTimer = null; } }

// send("ping") only proves the write side; read-side silence (no pong, no tick) = half-open socket — same check as flash
function startHeartbeat() {
  stopHeartbeat();
  heartbeatTimer = setInterval(() => {
    if (ws?.readyState === WebSocket.OPEN) ws.send("ping");
    if (Date.now() - lastMessageAt > STALE_FEED_THRESHOLD_MS) { console.log(`stale feed (${Math.round((Date.now() - lastMessageAt) / 1000)}s silent) — reconnecting`); const stale = ws; ws = null; stale?.terminate(); stopHeartbeat(); scheduleReconnect(); }
  }, HEARTBEAT_INTERVAL_MS);
}

function scheduleReconnect() { if (shuttingDown || reconnectTimer) return; reconnectTimer = setTimeout(() => { reconnectTimer = null; openSocket(); }, RECONNECT_DELAY_MS); }

function openSocket() {
  console.log(`ws connecting → ${SOCKET_URL}`);
  const socket = new WebSocket(SOCKET_URL, { headers: { Authorization: tokens.jwtToken, "x-api-key": env.ANGEL_API_KEY, "x-client-code": env.ANGEL_CLIENT_CODE, "x-feed-token": tokens.feedToken } });
  socket.binaryType = "arraybuffer"; // ws default delivers pooled node Buffers — arraybuffer lets the flash parser port run verbatim
  ws = socket;
  socket.on("open", () => { console.log(`ws open → subscribe exchangeType ${NSE_EXCHANGE_TYPE} token ${NIFTY_TOKEN} mode ${LTP_MODE} (LTP)`); lastMessageAt = Date.now(); startHeartbeat(); sendSubscribe(); });
  socket.on("message", (data, isBinary) => {
    lastMessageAt = Date.now();
    if (!isBinary) return; // text frames (pongs/acks) ignored, like flash
    const tick = parseLtpTick(data);
    if (!tick) return;
    if (tick.token !== NIFTY_TOKEN) { console.log(`unexpected token ${tick.token} (exchangeType ${tick.exchangeType}) — ignoring`); return; }
    writer.append(tick.exchangeTimestamp.toISOString(), tick.ltpRaw, tick.ltp, tick.volume);
    maybeLogTick(tick);
  });
  socket.on("close", () => { if (socket !== ws) return; stopHeartbeat(); ws = null; if (!shuttingDown) { console.log("ws closed unexpectedly — reconnecting in 5s"); scheduleReconnect(); } });
  socket.on("error", (error) => console.error(`[ws] ${error.message}`));
}

// ── main ──
for (const [key, value] of Object.entries(env)) if (!value) { console.error(`Missing env: set ${key} in .env (see .env.example)`); process.exit(1); }
mkdirSync(dataDir, { recursive: true });
console.log(`logging in as ${env.ANGEL_CLIENT_CODE} …`);
try { tokens = await login(env); } catch (error) { console.error(error.message); process.exit(1); }
console.log("login ok");
openSocket();

let sigintCount = 0;
process.on("SIGINT", () => {
  sigintCount += 1;
  if (sigintCount > 1) { console.log("\nsecond SIGINT — hard exit"); process.exit(1); }
  shuttingDown = true; stopHeartbeat();
  if (reconnectTimer) { clearTimeout(reconnectTimer); reconnectTimer = null; }
  console.log("\nSIGINT — closing socket …");
  const socket = ws; ws = null; socket?.close();
  setTimeout(() => { console.log(writer.summary()); process.exit(0); }, 500);
});
