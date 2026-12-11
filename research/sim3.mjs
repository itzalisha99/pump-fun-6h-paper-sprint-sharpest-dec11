// Fresh offline simulator v2 for the sharpest-dec11 build.
// Event-stream replay with pending-order resolution, completion cancellation,
// and parameterized strategy families. Written from scratch.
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

// Run one strategy over the event stream.
// strategy(ctx) is called per event with ctx {coin, ev, pos, cash, slot} and may return
// orders [{side:'buy', quote}|{side:'sell', frac}] decided at this slot.
// Fills: buy resolves at first later trade of the coin with slot >= decideSlot+2 at that
// trade's price; cancelled (refunded) if the coin completes first. Sell resolves the same way.
function run(events, strat) {
  const coins = new Map();
  let cash = START_CASH;
  const pos = new Map(); // mint -> {tokens, cost, entrySlot, entryPrice, peak}
  const pending = new Map(); // mint -> [{side, quote, fillAfter, why}]
  let pnl = 0;
  const coinPnl = new Map();
  const st = { entries: 0, coinsTraded: new Set(), roundTrips: 0, fills: 0, rejected: 0, completed: 0, stopped: 0, timeout: 0, flattened: 0, sells: 0 };
  const decided = new Map(); // mint -> count of entries (strategy may use)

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
    pos.delete(mint);
  }
  function resolvePending(mint, trade) {
    const q = pending.get(mint);
    if (!q) return;
    while (q.length && q[0].fillAfter <= trade.slot) {
      const f = q.shift();
      if (f.side === 'buy') {
        const tokens = f.quote * (1 - FEE) / trade.price;
        let p = pos.get(mint);
        if (!p) { p = { tokens: 0, cost: 0, entrySlot: trade.slot, entryPrice: trade.price, peak: trade.price }; pos.set(mint, p); }
        p.tokens += tokens; p.cost += f.quote + TX_FEE;
        if (trade.price > p.peak) p.peak = trade.price;
        st.fills++;
      } else {
        const p = pos.get(mint);
        if (p) {
          const net = Math.max(0, p.tokens * trade.price * (1 - FEE) - TX_FEE);
          cash += net;
          const cp = net - p.cost;
          pnl += cp; coinPnl.set(mint, (coinPnl.get(mint) || 0) + cp);
          st.roundTrips++; st.fills++; st.sells++;
          if (f.why === 'stop') st.stopped++; else if (f.why === 'timeout') st.timeout++;
          pos.delete(mint);
        }
      }
    }
  }

  for (const ev of events) {
    const mint = ev.mint;
    if (ev.event === 'CreateEvent') {
      coins.set(mint, { mint, createSlot: ev.slot, createPrice: priceOf(ev), peak: priceOf(ev), lastPrice: priceOf(ev), lastSlot: ev.slot, realSol: 0, trades: 0, complete: false, lastTradeSlot: ev.slot, buys: 0, distinctBuyers: new Set() });
      continue;
    }
    const c = coins.get(mint);
    if (!c) continue;
    if (ev.event === 'CompleteEvent') {
      c.complete = true;
      // cancel pending buys (refunded), close position at last price
      const q = pending.get(mint);
      if (q) { for (const f of q) if (f.side === 'buy') { cash += f.quote + TX_FEE; st.rejected++; } pending.delete(mint); }
      if (pos.has(mint)) closePos(mint, c.lastPrice, 'complete');
      continue;
    }
    if (ev.event !== 'TradeEvent') continue;
    const trade = { slot: ev.slot, price: priceOf(ev), realSol: Number(ev.real_sol_reserves) / 1e9, isBuy: ev.is_buy, user: ev.user };
    resolvePending(mint, trade);
    if (c.complete) continue;
    c.trades++; c.lastPrice = trade.price; c.lastSlot = trade.slot; c.realSol = trade.realSol; c.lastTradeSlot = trade.slot;
    if (trade.price > c.peak) c.peak = trade.price;
    if (trade.isBuy) { c.buys++; c.distinctBuyers.add(trade.user); }
    // strategy decisions
    const orders = strat({ c, trade, pos: pos.get(mint), cash, slot: trade.slot, decided, openCount: pos.size, pendingBuy: (pending.get(mint) || []).some(f => f.side === 'buy') }) || [];
    for (const o of orders) {
      if (o.side === 'buy') {
        const cap = 0.01 * trade.realSol * 1e9;
        const quote = Math.min(o.quote, cap);
        if (quote < 0.01e9 || cash < quote + TX_FEE) continue;
        cash -= quote + TX_FEE;
        const arr = pending.get(mint) || []; arr.push({ side: 'buy', quote, fillAfter: trade.slot + 2 }); pending.set(mint, arr);
        st.entries++; st.coinsTraded.add(mint);
        decided.set(mint, (decided.get(mint) || 0) + 1);
      } else if (o.side === 'sell' && pos.has(mint)) {
        const arr = pending.get(mint) || []; arr.push({ side: 'sell', fillAfter: trade.slot + 2, why: o.why || 'sell' }); pending.set(mint, arr);
      }
    }
  }
  // flatten remaining positions at last price
  for (const [mint, p] of [...pos.entries()]) closePos(mint, coins.get(mint).lastPrice, 'flatten');
  const perCoin = [...coinPnl.values()];
  const wins = perCoin.filter(x => x > 0).length;
  const top3 = perCoin.length && pnl !== 0 ? [...perCoin].sort((a, b) => b - a).slice(0, 3).reduce((a, b) => a + b, 0) / pnl : 0;
  return { pnlSol: pnl / 1e9, coins: st.coinsTraded.size, roundTrips: st.roundTrips, fills: st.fills, rejected: st.rejected, completed: st.completed, stopped: st.stopped, timeout: st.timeout, flattened: st.flattened, winRate: perCoin.length ? wins / perCoin.length : 0, top3 };
}

// ---- Strategy G: Graduation Chase ----
function gradChase(P) {
  return ({ c, trade, pos, cash, slot, decided, openCount, pendingBuy }) => {
    const orders = [];
    if (pos) {
      if (trade.price > pos.peak) pos.peak = trade.price;
      if (trade.price <= P.stopFrac * pos.entryPrice) { orders.push({ side: 'sell', why: 'stop' }); return orders; }
      if (slot - pos.entrySlot >= P.maxHold) { orders.push({ side: 'sell', why: 'timeout' }); return orders; }
      return orders;
    }
    if (pendingBuy) return orders;
    if ((decided.get(c.mint) || 0) >= P.maxEntries) return orders;
    if (openCount >= 5) return orders;
    if (slot - c.createSlot < P.minAge) return orders;
    if (c.realSol < P.minReal) return orders;
    if (trade.price > P.maxEntryX * c.createPrice) return orders;
    if (c.peak < P.minPeakX * c.createPrice) return orders;
    if (c.trades < P.minTrades) return orders;
    orders.push({ side: 'buy', quote: P.stakeSol * 1e9 });
    return orders;
  };
}


const events = await loadEvents();
console.log(`loaded ${events.length} events`);

// ---- Strategy S: Floor Scale-In ----
function floorScaleIn(P) {
  return ({ c, trade, pos, cash, slot, decided, openCount, pendingBuy }) => {
    const orders = [];
    if (pos) {
      if (trade.price > pos.peak) pos.peak = trade.price;
      if (trade.price >= P.takeX * pos.entryPrice) { orders.push({ side: 'sell', why: 'take' }); return orders; }
      if (trade.price <= P.stopFrac * pos.entryPrice) { orders.push({ side: 'sell', why: 'stop' }); return orders; }
      if (slot - pos.entrySlot >= P.maxHold) { orders.push({ side: 'sell', why: 'timeout' }); return orders; }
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
}

// ---- Strategy P2: Probe, single exit ----
function probeSingle(P) {
  return ({ c, trade, pos, cash, slot, decided, openCount, pendingBuy }) => {
    const orders = [];
    if (pos) {
      if (trade.price > pos.peak) pos.peak = trade.price;
      if (trade.price >= P.takeX * pos.entryPrice) { orders.push({ side: 'sell', why: 'take' }); return orders; }
      if (trade.price <= P.stopFrac * pos.entryPrice) { orders.push({ side: 'sell', why: 'stop' }); return orders; }
      if (slot - pos.entrySlot >= P.maxHold) { orders.push({ side: 'sell', why: 'timeout' }); return orders; }
      return orders;
    }
    if (pendingBuy) return orders;
    if ((decided.get(c.mint) || 0) >= 1) return orders;
    if (openCount >= 5) return orders;
    if (c.trades !== 1) return orders;
    orders.push({ side: 'buy', quote: P.stakeSol * 1e9 });
    return orders;
  };
}

const sweeps = [
  ['S age100 x1.3 take2', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.3 take3', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 3.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.3 take2 stop.85', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.85, maxHold: 20000 })],
  ['S age200 x1.3 take2', floorScaleIn({ maxAge: 200, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age50 x1.2 take2', floorScaleIn({ maxAge: 50, entryMaxX: 1.2, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.5 take2', floorScaleIn({ maxAge: 100, entryMaxX: 1.5, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.3 take2 stake.5', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.05, stakeMax: 0.5, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.3 take2 hold3000', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.0, stopFrac: 0.7, maxHold: 3000 })],
  ['S age100 x1.3 take1.5', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 1.5, stopFrac: 0.7, maxHold: 20000 })],
  ['S age100 x1.3 take2.5 stop.6', floorScaleIn({ maxAge: 100, entryMaxX: 1.3, chunkSol: 0.02, stakeMax: 0.2, takeX: 2.5, stopFrac: 0.6, maxHold: 20000 })],
  ['P2 0.01 take2', probeSingle({ stakeSol: 0.01, takeX: 2.0, stopFrac: 0.7, maxHold: 20000 })],
  ['P2 0.01 take3', probeSingle({ stakeSol: 0.01, takeX: 3.0, stopFrac: 0.7, maxHold: 20000 })],
  ['P2 0.01 take2 stop.85', probeSingle({ stakeSol: 0.01, takeX: 2.0, stopFrac: 0.85, maxHold: 20000 })],
  ['P2 0.01 hold-to-end', probeSingle({ stakeSol: 0.01, takeX: 100, stopFrac: 0.0, maxHold: 1e18 })],
];
for (const [name, s] of sweeps) {
  const r = run(events, s);
  console.log(`${name.padEnd(26)} pnl=${r.pnlSol.toFixed(3)} coins=${r.coins} rt=${r.roundTrips} fills=${r.fills} rej=${r.rejected} done=${r.completed} stop=${r.stopped} timeout=${r.timeout} flat=${r.flattened} win=${r.winRate.toFixed(2)} top3=${r.top3.toFixed(2)}`);
}
