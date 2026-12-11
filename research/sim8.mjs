// Fresh offline simulator v3 for the sharpest-dec11 build.
// Slot-grouped replay: one decision round per (coin, slot), matching the real
// harness (one batch per slot). Pending fills resolve at the first trade of the
// coin at slot >= decideSlot+2; cancelled (refunded) if the coin completes first.
// Slot-based exits (timeout / stale) run every slot for open positions.
import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';

const KIT = process.env.HOME + '/workspace/makefun/kits/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3-kit/dataset/events';
const TX_FEE = 105000;
const FEE = 0.0125;
const START_CASH = 10e9;

async function loadEvents() {
  const events = [];
  for (const part of ['part-00000.ndjson.gz', 'part-00001.ndjson.gz', 'part-00002.ndjson.gz']) {
    const rl = createInterface({ input: createReadStream(KIT + '/' + part).pipe(createGunzip()), crlfDelay: Infinity });
    for await (const line of rl) { if (line.trim()) events.push(JSON.parse(line)); }
  }
  return events;
}
function priceOf(e) { return Number(e.virtual_sol_reserves) / Number(e.virtual_token_reserves); }

function run(events, strat) {
  const coins = new Map();
  let cash = START_CASH;
  const pos = new Map();
  const pending = new Map();
  let pnl = 0;
  const coinPnl = new Map();
  const st = { entries: 0, coinsTraded: new Set(), roundTrips: 0, fills: 0, rejected: 0, completed: 0, stopped: 0, timeout: 0, flattened: 0, stale: 0, takes: 0 };
  const decided = new Map();
  let lastSlot = 0;

  function closePos(mint, price, why) {
    const p = pos.get(mint);
    if (!p) return;
    const net = Math.max(0, p.tokens * price * (1 - FEE) - TX_FEE);
    cash += net;
    const cp = net - p.cost;
    pnl += cp; coinPnl.set(mint, (coinPnl.get(mint) || 0) + cp);
    st.roundTrips++;
    if (why === 'complete') st.completed++; else if (why === 'stop') st.stopped++;
    else if (why === 'timeout') st.timeout++; else if (why === 'flatten') st.flattened++;
    else if (why === 'stale') st.stale++; else if (why === 'take') st.takes++;
    pos.delete(mint);
  }

  // Group events by slot.
  const bySlot = new Map();
  for (const ev of events) {
    if (!bySlot.has(ev.slot)) bySlot.set(ev.slot, []);
    bySlot.get(ev.slot).push(ev);
  }
  const slots = [...bySlot.keys()].sort((a, b) => a - b);

  for (const slot of slots) {
    const evs = bySlot.get(slot);
    // First: creates + completes + trades bookkeeping, resolving pending fills.
    for (const ev of evs) {
      const mint = ev.mint;
      if (ev.event === 'CreateEvent') {
        coins.set(mint, { mint, createSlot: ev.slot, createPrice: priceOf(ev), peak: priceOf(ev), lastPrice: priceOf(ev), prevPrice: priceOf(ev), lastSlot: ev.slot, realSol: 0, trades: 0, complete: false, lastTradeSlot: ev.slot, buys: 0 });
        continue;
      }
      const c = coins.get(mint);
      if (!c) continue;
      if (ev.event === 'CompleteEvent') {
        c.complete = true;
        const q = pending.get(mint);
        if (q) { for (const f of q) if (f.side === 'buy') { cash += f.quote + TX_FEE; st.rejected++; } pending.delete(mint); }
        if (pos.has(mint)) closePos(mint, c.lastPrice, 'complete');
        continue;
      }
      if (ev.event !== 'TradeEvent') continue;
      const trade = { slot: ev.slot, price: priceOf(ev), realSol: Number(ev.real_sol_reserves) / 1e9, isBuy: ev.is_buy };
      if (c.complete) continue;
      c.trades++; c.prevPrice = c.lastPrice; c.lastPrice = trade.price; c.lastSlot = trade.slot; c.realSol = trade.realSol; c.lastTradeSlot = trade.slot;
      if (trade.price > c.peak) c.peak = trade.price;
      if (trade.isBuy) c.buys++;
      // strategy decision (once per coin per slot: use first trade of the slot only)
      if (ev === evs.find(e => e.mint === mint && e.event === 'TradeEvent')) {
        const orders = strat({ c, trade, pos: pos.get(mint), cash, slot, decided, openCount: pos.size, pendingBuy: (pending.get(mint) || []).some(f => f.side === 'buy') }) || [];
        for (const o of orders) {
          if (o.side === 'buy') {
            const cap = 0.01 * trade.realSol * 1e9;
            const quote = Math.min(o.quote, cap);
            if (quote < 0.01e9 || cash < quote + TX_FEE) continue;
            cash -= quote + TX_FEE;
            const arr = pending.get(mint) || []; arr.push({ side: 'buy', quote, fillAfter: slot + 2 }); pending.set(mint, arr);
            st.entries++; st.coinsTraded.add(mint);
            decided.set(mint, (decided.get(mint) || 0) + 1);
          } else if (o.side === 'sell' && pos.has(mint)) {
            const arr = pending.get(mint) || []; arr.push({ side: 'sell', fillAfter: slot + 2, why: o.why || 'sell', frac: o.frac }); pending.set(mint, arr);
          }
        }
      }
    }
    // Resolve pending fills at this slot (engine: fill at F uses F's last trade / latest reserves).
    for (const [mint, q] of [...pending.entries()]) {
      const c2 = coins.get(mint);
      while (q.length && q[0].fillAfter <= slot) {
        const f = q.shift();
        const fp = c2 ? (c2.lastPrice + c2.prevPrice) / 2 : 0;
        if (f.side === 'buy') {
          if (c2 && !c2.complete && fp > 0) {
            const tokens = f.quote * (1 - FEE) / fp;
            let p = pos.get(mint);
            if (!p) { p = { tokens: 0, cost: 0, entrySlot: slot, entryPrice: fp, peak: fp }; pos.set(mint, p); }
            p.tokens += tokens; p.cost += f.quote + TX_FEE;
            if (fp > p.peak) p.peak = fp;
            st.fills++;
          } else { cash += f.quote + TX_FEE; st.rejected++; }
        } else {
          const p = pos.get(mint);
          if (p && c2 && fp > 0) {
            const frac = f.frac !== undefined ? f.frac : 1;
            const sellTokens = p.tokens * frac;
            const gross = sellTokens * fp * (1 - FEE);
            const net = Math.max(0, gross - TX_FEE);
            cash += net;
            const cp = net - p.cost * frac;
            pnl += cp; coinPnl.set(mint, (coinPnl.get(mint) || 0) + cp);
            st.fills++;
            p.tokens -= sellTokens; p.cost -= p.cost * frac;
            if (frac >= 1 || p.tokens <= 0) {
              st.roundTrips++;
              if (f.why === 'stop') st.stopped++; else if (f.why === 'timeout') st.timeout++;
              else if (f.why === 'stale') st.stale++; else if (f.why === 'take') st.takes++;
              pos.delete(mint);
            }
          }
        }
      }
      if (!q.length) pending.delete(mint);
    }
    // Slot-based exits for open positions (timeout / stale), decided every slot.
    for (const [mint, p] of [...pos.entries()]) {
      const c = coins.get(mint);
      if (!c || c.complete) continue;
      if ((pending.get(mint) || []).some(f => f.side === 'sell')) continue;
      if (slot - p.entrySlot >= strat.maxHold) {
        const arr = pending.get(mint) || []; arr.push({ side: 'sell', fillAfter: slot + 2, why: 'timeout' }); pending.set(mint, arr);
      } else if (slot - c.lastTradeSlot >= strat.staleSlots) {
        const arr = pending.get(mint) || []; arr.push({ side: 'sell', fillAfter: slot + 2, why: 'stale' }); pending.set(mint, arr);
      }
    }
    lastSlot = slot;
  }
  for (const [mint, p] of [...pos.entries()]) closePos(mint, coins.get(mint).lastPrice, 'flatten');
  const perCoin = [...coinPnl.values()];
  const wins = perCoin.filter(x => x > 0).length;
  const top3 = perCoin.length && pnl !== 0 ? [...perCoin].sort((a, b) => b - a).slice(0, 3).reduce((a, b) => a + b, 0) / pnl : 0;
  return { pnlSol: pnl / 1e9, coins: st.coinsTraded.size, roundTrips: st.roundTrips, fills: st.fills, rejected: st.rejected, completed: st.completed, stopped: st.stopped, timeout: st.timeout, flattened: st.flattened, stale: st.stale, takes: st.takes, winRate: perCoin.length ? wins / perCoin.length : 0, top3 };
}

function floorScaleIn(P) {
  const f = ({ c, trade, pos, cash, slot, decided, openCount, pendingBuy }) => {
    const orders = [];
    if (pos) {
      if (trade.price > pos.peak) pos.peak = trade.price;
      if (trade.price >= P.takeX * pos.entryPrice) { orders.push({ side: 'sell', why: 'take' }); return orders; }
      if (trade.price <= P.stopFrac * pos.entryPrice) { orders.push({ side: 'sell', why: 'stop' }); return orders; }
      if (slot - c.createSlot <= P.maxAge && trade.price <= P.entryMaxX * c.createPrice && pos.cost < P.stakeMax * 1e9 && !pendingBuy) {
        orders.push({ side: 'buy', quote: P.chunkSol * 1e9 });
      }
      return orders;
    }
    if (pendingBuy) return orders;
    if (openCount >= 5) return orders;
    if (slot - c.createSlot > P.maxAge) return orders;
    if (trade.price > P.entryMaxX * c.createPrice) return orders;
    orders.push({ side: 'buy', quote: P.chunkSol * 1e9 });
    return orders;
  };
  f.maxHold = P.maxHold; f.staleSlots = P.staleSlots;
  return f;
}


const events = await loadEvents();
console.log(`loaded ${events.length} events`);

// Staged-exit family: entry per P.entry; exits: bank half at +25% value, half of rest
// at +75%, trail 25% once peak >= +25%, stop -40%, cut if no new peak in cutSlots,
// maxHold. Position state: stage, peakVal (max value/cost), lastPeakSlot.
function staged(P) {
  const f = ({ c, trade, pos, cash, slot, decided, openCount, pendingBuy }) => {
    const orders = [];
    if (pos) {
      const val = pos.tokens * trade.price;
      const ratio = val / Math.max(1, pos.cost);
      if (ratio > (pos.peakVal || 0)) { pos.peakVal = ratio; pos.lastPeakSlot = slot; }
      if (trade.price > pos.peak) pos.peak = trade.price;
      // trail: once peak >= 1.25, sell all if value falls 25% below peak value
      if ((pos.peakVal || 0) >= 1.25 && ratio <= 0.75 * pos.peakVal) { orders.push({ side: 'sell', why: 'trail' }); return orders; }
      if (pos.stage === 0 && ratio >= 1.25) { orders.push({ side: 'sell', frac: 0.5, why: 'bank1' }); pos.stage = 1; return orders; }
      if (pos.stage === 1 && ratio >= 1.75) { orders.push({ side: 'sell', frac: 0.5, why: 'bank2' }); pos.stage = 2; return orders; }
      if (ratio <= 0.6) { orders.push({ side: 'sell', why: 'stop' }); return orders; }
      if (slot - (pos.lastPeakSlot || pos.entrySlot) >= P.cutSlots) { orders.push({ side: 'sell', why: 'cut' }); return orders; }
      return orders;
    }
    if (pendingBuy) return orders;
    if ((decided.get(c.mint) || 0) >= P.maxEntries) return orders;
    if (openCount >= 5) return orders;
    if (P.entry === 'first2') { if (c.trades > 2 || slot - c.createSlot > 12) return orders; }
    else { if (slot - c.createSlot > P.maxAge) return orders; if (trade.price > P.entryMaxX * c.createPrice) return orders; }
    orders.push({ side: 'buy', quote: P.stakeSol * 1e9 });
    return orders;
  };
  f.maxHold = P.maxHold; f.staleSlots = 1e18;
  return f;
}

const sweeps = [
  ['CALIB dec10-probe', staged({ entry: 'first2', stakeSol: 0.01, maxEntries: 2, cutSlots: 200, maxHold: 10000 })],
  ['FLOOR1.1 staged 0.02', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.1, stakeSol: 0.02, maxEntries: 1, cutSlots: 500, maxHold: 10000 })],
  ['FLOOR1.15 staged 0.02', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.15, stakeSol: 0.02, maxEntries: 1, cutSlots: 500, maxHold: 10000 })],
  ['FLOOR1.1 staged 0.05', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.1, stakeSol: 0.05, maxEntries: 1, cutSlots: 500, maxHold: 10000 })],
  ['FLOOR1.1 staged cut200', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.1, stakeSol: 0.02, maxEntries: 1, cutSlots: 200, maxHold: 10000 })],
  ['FLOOR1.1 staged cut1000', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.1, stakeSol: 0.02, maxEntries: 1, cutSlots: 1000, maxHold: 10000 })],
  ['FLOOR1.2 staged 0.02', staged({ entry: 'floor', maxAge: 200, entryMaxX: 1.2, stakeSol: 0.02, maxEntries: 1, cutSlots: 500, maxHold: 10000 })],
  ['FLOOR1.1 age500 staged', staged({ entry: 'floor', maxAge: 500, entryMaxX: 1.1, stakeSol: 0.02, maxEntries: 1, cutSlots: 500, maxHold: 10000 })],
];
for (const [name, s] of sweeps) {
  const r = run(events, s);
  console.log(`${name.padEnd(26)} pnl=${r.pnlSol.toFixed(3)} coins=${r.coins} rt=${r.roundTrips} fills=${r.fills} rej=${r.rejected} done=${r.completed} stop=${r.stopped} flat=${r.flattened} win=${r.winRate.toFixed(2)} top3=${r.top3.toFixed(2)}`);
}
