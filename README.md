# Angel One SmartAPI — LTP tick capture

Standalone script that logs into Angel One SmartAPI, opens the SmartAPI WebSocket,
subscribes to the **NIFTY 50 index** in LTP mode, and appends every tick to
per-minute-rotated CSVs under `data/`.

Raw-protocol port of flash's production Angel implementation
(`backend/src/broker/angel/` — `angel_low_level.ts` login/TOTP + `angel_socket_manager.ts`
socket/parser). **No `smartapi-javascript` SDK** — it talks the REST + WebSocket wire
protocol directly.

## Setup

```bash
npm install
cp .env.example .env   # then fill in real values
```

## Run

```bash
npm start              # or: node capture_angel_ltp.mjs
```

Run during market hours (Mon–Fri 09:15–15:30 IST). Outside hours the socket
connects and subscribes but Angel sends no ticks — empty CSVs and periodic
`stale feed … reconnecting` lines are expected then, not a bug.

`Ctrl+C` closes the socket cleanly and prints per-file row counts. A second
`Ctrl+C` hard-exits immediately.

## Output

One file per IST minute: `data/ltp_<yyyyMMdd>_<HHmm>.csv`

```csv
received_at,exchange_timestamp,instrument,ltp_raw,ltp,volume
2026-08-20T04:11:48.123Z,2026-08-20T04:11:48.000Z,NIFTY,2430565,24305.65,0
```

- `ltp_raw` — the **exact wire value**: little-endian int64 at packet offset 43,
  price in paise (price × 100). This is the actual wss data, untouched.
- `ltp` — `ltp_raw / 100`, rupees (same conversion flash's `parseQuoteTick` does).
- `volume` — `0` in LTP mode for an index (the volume field only exists in
  ≥75-byte quote/snap packets, and indices have no traded volume anyway).
- `received_at` — local receive time; `exchange_timestamp` — exchange time (both UTC ISO).

Console shows ~1 tick line/sec (every tick still hits the CSV), `rotated → <file>`
on each new minute, and a row summary on exit.

## Protocol notes

- Login: `POST /rest/auth/angelbroking/user/v1/loginByPassword` with
  `{clientcode, password: <PIN>, totp}`; TOTP generated via `otpauth`
  (SHA1 / 6 digits / 30s). The response's `jwtToken` + `feedToken` open the socket.
- Socket: `wss://smartapisocket.angelone.in/smart-stream` with headers
  `Authorization` (the jwtToken **verbatim** — Angel embeds the `Bearer ` prefix),
  `x-api-key`, `x-client-code`, `x-feed-token`. Uses the `ws` package because Node's
  global WebSocket can't send custom headers (flash runs on Bun, which can).
- Subscribe frame: `{"correlationID":"angel-ltp-capture","action":1,"params":{"mode":1,"tokenList":[{"exchangeType":1,"tokens":["99926000"]}]}}`
  — mode 1 = LTP (flash's socket uses mode 2 = quote).
- NIFTY 50 index token `99926000` / exchangeType 1 (NSE). Flash derives this from
  the instrument master; verify anytime against
  https://margincalculator.angelbroking.com/OpenAPI_File/files/OpenAPIScripMaster.json
  (row with `exch_seg: "NSE"`, `instrumenttype: "AMXIDX"`, `name: "Nifty 50"`).
- Heartbeat: text frame `"ping"` every 10s; 30s of read silence → reconnect after 5s
  (tokens reused; restart the script if the server rejects them).
- LTP packets are 51 bytes minimum — flash's 75-byte floor is quote-mode and would
  silently drop every LTP tick.

## Troubleshooting

- `Invalid totp` → the TOTP secret in `.env` is wrong (or system clock is off).
- `Invalid password` → wrong PIN.
- Immediate ws close / 401 / 403 → check the four socket headers and that the API
  key matches the account the tokens were issued for.
