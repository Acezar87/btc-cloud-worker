const http = require("http");
const fs = require("fs");
const path = require("path");
const WebSocket = require("ws");

const PORT = process.env.PORT || 8080;
const STATE_FILE = path.join(__dirname, "state.json");
const FEE_RATE = 0.0005;

const defaultState = () => ({
  balance: 1000.0,
  closed: 0,
  wins: 0,
  lastPrice: null,
  updatedAt: null,
  ema9: null,
  ema21: null,
  ema50: null,
  lastClosedCandleT: null,
  lastEntryAt: 0,
  lastLongSlAt: 0,
  lastShortSlAt: 0,
  candles: [],
  closedCloses: [],
  openPositions: [],
  history: [],
});

function loadState() {
  try {
    if (fs.existsSync(STATE_FILE)) {
      return { ...defaultState(), ...JSON.parse(fs.readFileSync(STATE_FILE, "utf8")) };
    }
  } catch (_) {}
  return defaultState();
}

let state = loadState();
let saveTimer = null;

function saveState() {
  clearTimeout(saveTimer);
  saveTimer = setTimeout(() => {
    state.updatedAt = new Date().toISOString();
    fs.writeFile(STATE_FILE, JSON.stringify(state, null, 2), () => {});
  }, 500);
}

function emaStep(prev, price, period) {
  if (prev == null) return price;
  const k = 2 / (period + 1);
  return price * k + prev * (1 - k);
}

function computeRsi(closes, period = 14) {
  if (closes.length <= period) return 50;
  let gains = 0;
  let losses = 0;
  for (let i = closes.length - period; i < closes.length; i++) {
    const diff = closes[i] - closes[i - 1];
    if (diff >= 0) gains += diff;
    else losses += Math.abs(diff);
  }
  if (losses === 0) return 100;
  const rs = gains / losses;
  return 100 - 100 / (1 + rs);
}

function swingRangeDistance(candles) {
  const slice = candles.slice(-14);
  if (!slice.length) return 100;
  const avgRange =
    slice.reduce((sum, c) => sum + Math.abs(c.h - c.l), 0) / slice.length;
  const lastClose = slice[slice.length - 1].c;
  return Math.max(lastClose * 0.0025, avgRange * 1.35);
}

function closePosition(pos, price, reason) {
  const idx = state.openPositions.findIndex((p) => p.id === pos.id);
  if (idx === -1) return;

  const gross =
    pos.side === "long"
      ? (price - pos.entry) * pos.size
      : (pos.entry - price) * pos.size;
  const net = gross - price * pos.size * FEE_RATE;
  const pct =
    pos.side === "long"
      ? ((price - pos.entry) / pos.entry) * 100
      : ((pos.entry - price) / pos.entry) * 100;

  state.balance += net;
  state.closed += 1;
  if (net > 0) state.wins += 1;

  if (reason === "SL") {
    if (pos.side === "long") state.lastLongSlAt = Date.now();
    else state.lastShortSlAt = Date.now();
  }

  state.history.unshift({
    id: `${pos.id}_${Date.now()}`,
    side: pos.side,
    entry: pos.entry,
    exit: price,
    pnl: net,
    pct,
    reason,
    closedAt: new Date().toISOString(),
  });
  state.history = state.history.slice(0, 250);
  state.openPositions.splice(idx, 1);
  saveState();
}

function onTick(price) {
  state.lastPrice = price;
  for (const pos of [...state.openPositions]) {
    const hitSl = pos.side === "long" ? price <= pos.sl : price >= pos.sl;
    const hitTp = pos.side === "long" ? price >= pos.tp : price <= pos.tp;
    if (hitSl || hitTp) {
      closePosition(pos, price, hitTp ? "TP" : "SL");
    }
  }
  saveState();
}

function onClosedCandle(c) {
  state.ema9 = emaStep(state.ema9, c.c, 9);
  state.ema21 = emaStep(state.ema21, c.c, 21);
  state.ema50 = emaStep(state.ema50, c.c, 50);
  state.closedCloses.push(c.c);
  state.closedCloses = state.closedCloses.slice(-120);

  if (state.ema9 == null || state.ema21 == null || state.ema50 == null) return;
  if (state.openPositions.length >= 3) return;

  const now = Date.now();
  if (now - state.lastEntryAt < 60_000) return;
  const farOk = state.openPositions.every(
    (p) => Math.abs(c.c - p.entry) / c.c >= 0.003
  );
  if (!farOk) return;

  const rsi = computeRsi(state.closedCloses, 14);
  const longCount = state.openPositions.filter((p) => p.side === "long").length;
  const shortCount = state.openPositions.filter((p) => p.side === "short").length;
  const longCoolOk = now - state.lastLongSlAt >= 3 * 60_000;
  const shortCoolOk = now - state.lastShortSlAt >= 3 * 60_000;

  let side = null;
  if (
    longCoolOk &&
    longCount < 2 &&
    c.c > state.ema50 &&
    state.ema9 > state.ema21 &&
    c.c >= c.o &&
    rsi >= 45 &&
    rsi <= 66
  ) {
    side = "long";
  } else if (
    shortCoolOk &&
    shortCount < 2 &&
    c.c < state.ema50 &&
    state.ema9 < state.ema21 &&
    c.c <= c.o &&
    rsi >= 34 &&
    rsi <= 55
  ) {
    side = "short";
  }

  if (!side) return;

  const dist = swingRangeDistance(state.candles);
  const risk = state.balance * 0.015;
  const size = Math.min(Math.max(risk / dist, 0.001), (state.balance * 0.25) / c.c);
  state.balance -= c.c * size * FEE_RATE;

  state.openPositions.push({
    id: `${Date.now()}`,
    side,
    entry: c.c,
    size,
    sl: side === "long" ? c.c - dist : c.c + dist,
    tp: side === "long" ? c.c + dist * 1.8 : c.c - dist * 1.8,
    entryCandleT: c.t,
    openedAt: new Date().toISOString(),
  });
  state.lastEntryAt = now;
  saveState();
}

function connectStreams() {
  const ws = new WebSocket(
    "wss://stream.binance.com:9443/stream?streams=btcusdt@trade/btcusdt@kline_1m"
  );

  ws.on("message", (raw) => {
    try {
      const msg = JSON.parse(raw.toString());
      const stream = msg.stream || "";
      const data = msg.data || {};

      if (stream.endsWith("@trade")) {
        const price = Number(data.p);
        if (Number.isFinite(price)) onTick(price);
      } else if (stream.endsWith("@kline_1m") && data.k) {
        const k = data.k;
        const candle = {
          t: k.t,
          o: Number(k.o),
          h: Number(k.h),
          l: Number(k.l),
          c: Number(k.c),
        };
        const last = state.candles[state.candles.length - 1];
        if (!last || last.t < candle.t) {
          state.candles.push(candle);
          state.candles = state.candles.slice(-160);
        } else if (last.t === candle.t) {
          state.candles[state.candles.length - 1] = candle;
        }
        if (k.x && state.lastClosedCandleT !== candle.t) {
          state.lastClosedCandleT = candle.t;
          onClosedCandle(candle);
        }
        saveState();
      }
    } catch (_) {}
  });

  ws.on("close", () => setTimeout(connectStreams, 3000));
  ws.on("error", () => ws.terminate());
}

const server = http.createServer((req, res) => {
  res.setHeader("Content-Type", "application/json; charset=utf-8");
  if (req.url === "/health") {
    res.end(JSON.stringify({ ok: true, updatedAt: state.updatedAt }));
    return;
  }
  if (req.url === "/state") {
    res.end(JSON.stringify(state));
    return;
  }
  res.statusCode = 404;
  res.end(JSON.stringify({ error: "Not found" }));
});

connectStreams();
server.listen(PORT, () => console.log(`Worker running on :${PORT}`));
