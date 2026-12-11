// Fresh offline simulator for the sharpest-dec11 build.
// Written from scratch. Loads the dev dataset, replays events in slot order,
// and evaluates parameterized strategy families with a simplified fill model:
//   - decision at slot s, fill at first trade of the coin at slot >= s+2
//   - fill price = that trade's post-trade price (virtual_sol/virtual_token)
//   - buy: tokens = quote * 0.9875 / price; tx fee 105,000 lamports per order
//   - sell: quote = tokens * price * 0.9875 - 105,000
//   - buy quote capped at 1% of real SOL reserve at decision time
//   - completion closes at last trade price; end of data flattens at last price
//   - max 5 open positions, max 16 orders per batch (batch = one slot here)
import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';

const KIT = process.env.HOME + '/workspace/makefun/kits/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3-kit/dataset/events';
const TX_FEE = 105000; // lamports per order
const FEE = 0.0125;    // curve fees 95 + 30 bps
const START_CASH = 10e9;

async function loadEvents() {
  const events = [];
  for (const part of ['part-00000.ndjson.gz', 'part-00001.ndjson.gz', 'part-00002.ndjson.gz']) {
    const rl = createInterface({ input: createReadStream(KIT + '/' + part).pipe(createGunzip()), crlfDelay: Infinity });
    for await (const line of rl) { if (line.trim()) events.push(JSON.parse(line)); }
  }
  return events;
}

// Group trade prices by coin: arrays of {slot, price, realSol} in order.
function buildSeries(events) {
  const coins = new Map();
  for (const e of events) {
    if (e.event === 'CreateEvent') {
      coins.set(e.mint, { createSlot: e.slot, createPrice: Number(e.virtual_sol_reserves) / Number(e.virtual_token_reserves), trades: [], completeSlot: 0 });
    } else if (e.event === 'TradeEvent') {
      const c = coins.get(e.mint);
      if (!c) continue;
      c.trades.push({ slot: e.slot, price: Number(e.virtual_sol_reserves) / Number(e.virtual_token_reserves), realSol: Number(e.real_sol_reserves) / 1e9, isBuy: e.is_buy, sol: Number(e.sol_amount) / 1e9, user: e.user });
    } else if (e.event === 'CompleteEvent') {
      const c = coins.get(e.mint);
      if (c) c.completeSlot = e.slot;
    }
  }
  return coins;
}

// Find first trade index with slot >= target (binary search).
function firstAtOrAfter(trades, slot) {
  let lo = 0, hi = trades.length;
  while (lo < hi) { const mid = (lo + hi) >> 1; if (trades[mid].slot < slot) lo = mid + 1; else hi = mid; }
  return lo;
}

// Strategy A: "Floor Option" — buy big, proven coins back at the floor, hold for graduation.
// Entry: age>=minAge, peak>=minPeak*create, realSol>=minReal, price<=maxEntryMult*create,
//   last trade within recentSlots. Accumulate up to stakeSol in chunks of chunkSol per batch.
// Exit: stop below stopMult*create, maxHold slots, completion/flatten (automatic).
function runFloorOption(coins, P) {
  let cash = START_CASH;
  const pos = new Map(); // mint -> {tokens, cost, entrySlot, peakSinceEntry, entryPrice}
  const decided = new Set(); // coins already entered once (no re-entry)
  const stats = { entries: 0, coins: new Set(), roundTrips: 0, fills: 0, rejected: 0, completed: 0, stopped: 0, timedOut: 0, flattened: 0 };
  let pnl = 0;
  const coinPnl = new Map();

  // Build a global slot-ordered list of "decision points": every trade index per coin.
  // We simulate decision at each trade's slot for that coin only (bot sees all coins each batch,
  // but entry decisions are per-coin and independent except for position slots + cash).
  // Process coins in creation order is wrong; process a merged event stream instead.
  // Simpler faithful approach: iterate all trades in global slot order; at each trade, run the
  // bot's per-coin decision for that coin using its history up to this trade.
  const all = [];
  for (const [mint, c] of coins) for (let i = 0; i < c.trades.length; i++) all.push({ mint, c, i });
  all.sort((a, b) => a.c.trades[a.i].slot - b.c.trades[b.i].slot);

  // Pending fills: {mint, side, quote|tokens, decideSlot, kind}
  const pending = [];
  const fillsByCoin = new Map(); // mint -> queue of pending fills (FIFO)

  function closePosition(mint, price, why, slot) {
    const p = pos.get(mint);
    if (!p) return;
    const gross = p.tokens * price * (1 - FEE);
    const net = gross - TX_FEE;
    cash += Math.max(0, net);
    const cp = net - p.cost;
    pnl += cp;
    coinPnl.set(mint, (coinPnl.get(mint) || 0) + cp);
    stats.roundTrips++;
    if (why === 'complete') stats.completed++;
    else if (why === 'stop') stats.stopped++;
    else if (why === 'timeout') stats.timedOut++;
    else if (why === 'flatten') stats.flattened++;
    pos.delete(mint);
  }

  for (const { mint, c, i } of all) {
    const t = c.trades[i];
    const slot = t.slot;
    // 1) Resolve pending fills whose fill slot <= this trade's slot for this coin.
    const q = fillsByCoin.get(mint);
    if (q) {
      while (q.length && q[0].fillSlot <= slot) {
        const f = q.shift();
        if (f.side === 'buy') {
          const tokens = f.quote * (1 - FEE) / t.price;
          let p = pos.get(mint);
          if (!p) { p = { tokens: 0, cost: 0, entrySlot: slot, entryPrice: t.price, peak: t.price }; pos.set(mint, p); }
          p.tokens += tokens; p.cost += f.quote + TX_FEE;
          if (t.price > p.peak) p.peak = t.price;
          stats.fills++;
        } else {
          // sell fill: sell all tokens held
          const p = pos.get(mint);
          if (p) {
            const gross = p.tokens * t.price * (1 - FEE);
            const net = gross - TX_FEE;
            cash += Math.max(0, net);
            const cp = net - p.cost;
            pnl += cp; coinPnl.set(mint, (coinPnl.get(mint) || 0) + cp);
            stats.roundTrips++; stats.fills++;
            if (f.why === 'stop') stats.stopped++;
            pos.delete(mint);
          }
        }
      }
    }
    // 2) Completion: close at this trade's price if completeSlot reached.
    if (c.completeSlot && slot >= c.completeSlot && pos.has(mint)) { closePosition(mint, t.price, 'complete', slot); continue; }
    const p = pos.get(mint);
    // 3) Exits for open position.
    if (p) {
      if (t.price > p.peak) p.peak = t.price;
      if (t.price <= P.stopMult * c.createPrice) {
        // schedule sell fill at next trade >= slot+2
        const fi = firstAtOrAfter(c.trades, slot + 2);
        if (fi < c.trades.length) { (fillsByCoin.get(mint) || fillsByCoin.set(mint, []).get(mint)).push({ side: 'sell', fillSlot: c.trades[fi].slot, why: 'stop' }); }
        else closePosition(mint, t.price, 'stop', slot);
        continue;
      }
      if (slot - p.entrySlot >= P.maxHold) {
        const fi = firstAtOrAfter(c.trades, slot + 2);
        if (fi < c.trades.length) { (fillsByCoin.get(mint) || fillsByCoin.set(mint, []).get(mint)).push({ side: 'sell', fillSlot: c.trades[fi].slot, why: 'timeout' }); }
        else closePosition(mint, t.price, 'timeout', slot);
        continue;
      }
      // Accumulate: if position cost < stake, add chunk (respect 1% reserve cap).
      if (p.cost < P.stakeSol * 1e9 && pos.size <= 5) {
        const cap = 0.01 * t.realSol * 1e9;
        const chunk = Math.min(P.chunkSol * 1e9, P.stakeSol * 1e9 - p.cost, cap);
        if (chunk >= 0.01e9 && cash >= chunk + TX_FEE) {
          const fi = firstAtOrAfter(c.trades, slot + 2);
          if (fi < c.trades.length) {
            (fillsByCoin.get(mint) || fillsByCoin.set(mint, []).get(mint)).push({ side: 'buy', quote: chunk, fillSlot: c.trades[fi].slot });
            cash -= chunk + TX_FEE; stats.entries++;
          }
        }
      }
      continue;
    }
    // 4) Entry decision for coins without a position.
    if (decided.has(mint) || pos.size >= 5) continue;
    const age = slot - c.createSlot;
    if (age < P.minAge) continue;
    // peak so far and recent activity from trades[0..i]
    let peak = 0;
    for (let j = 0; j <= i; j++) if (c.trades[j].price > peak) peak = c.trades[j].price;
    if (peak < P.minPeak * c.createPrice) continue;
    if (t.realSol < P.minReal) continue;
    if (t.price > P.maxEntryMult * c.createPrice) continue;
    // coin must still be trading: this trade IS recent by construction; require >= minTrades total so far
    if (i + 1 < P.minTrades) continue;
    // Buy chunk now (fill at slot+2).
    const cap = 0.01 * t.realSol * 1e9;
    const chunk = Math.min(P.chunkSol * 1e9, cap);
    if (chunk < 0.01e9 || cash < chunk + TX_FEE) continue;
    const fi = firstAtOrAfter(c.trades, slot + 2);
    if (fi >= c.trades.length) continue;
    (fillsByCoin.get(mint) || fillsByCoin.set(mint, []).get(mint)).push({ side: 'buy', quote: chunk, fillSlot: c.trades[fi].slot });
    cash -= chunk + TX_FEE;
    decided.add(mint); stats.entries++; stats.coins.add(mint);
  }
  // Flatten remaining positions at last trade price.
  for (const [mint, p] of [...pos.entries()]) {
    const c = coins.get(mint);
    closePosition(mint, c.trades[c.trades.length - 1].price, 'flatten', 1e18);
  }
  const endValue = cash + [...pos.values()].reduce((a, p) => a, 0);
  const perCoin = [...coinPnl.values()];
  const wins = perCoin.filter(x => x > 0).length;
  return { pnlSol: pnl / 1e9, cashSol: cash / 1e9, coins: stats.coins.size, roundTrips: stats.roundTrips, fills: stats.fills, completed: stats.completed, stopped: stats.stopped, timedOut: stats.timedOut, flattened: stats.flattened, winRate: perCoin.length ? wins / perCoin.length : 0, top3share: topShare(perCoin, pnl) };
}
function topShare(perCoin, pnl) {
  if (!perCoin.length || pnl === 0) return 0;
  const s = [...perCoin].sort((a, b) => b - a).slice(0, 3).reduce((a, b) => a + b, 0);
  return s / pnl;
}

const events = await loadEvents();
const coins = buildSeries(events);
console.log(`loaded ${events.length} events, ${coins.size} coins`);

const base = { minAge: 100, minPeak: 1.8, minReal: 15, maxEntryMult: 1.2, minTrades: 10, stakeSol: 1.0, chunkSol: 0.2, stopMult: 0.8, maxHold: 20000 };
const sweeps = [
  ['base', {}],
  ['minReal10', { minReal: 10 }],
  ['minReal25', { minReal: 25 }],
  ['entry1.1', { maxEntryMult: 1.1 }],
  ['entry1.35', { maxEntryMult: 1.35 }],
  ['peak1.5', { minPeak: 1.5 }],
  ['peak2.5', { minPeak: 2.5 }],
  ['hold6000', { maxHold: 6000 }],
  ['hold60000', { maxHold: 60000 }],
  ['stake0.5', { stakeSol: 0.5 }],
  ['stake2', { stakeSol: 2.0 }],
  ['stop0.7', { stopMult: 0.7 }],
  ['stop0.9', { stopMult: 0.9 }],
  ['age300', { minAge: 300 }],
  ['chunk0.1', { chunkSol: 0.1 }],
];
for (const [name, over] of sweeps) {
  const P = { ...base, ...over };
  const r = runFloorOption(coins, P);
  console.log(`${name.padEnd(12)} pnl=${r.pnlSol.toFixed(3)} coins=${r.coins} rt=${r.roundTrips} fills=${r.fills} done=${r.completed} stop=${r.stopped} timeout=${r.timedOut} flat=${r.flattened} win=${r.winRate.toFixed(2)} top3=${r.top3share.toFixed(2)}`);
}
