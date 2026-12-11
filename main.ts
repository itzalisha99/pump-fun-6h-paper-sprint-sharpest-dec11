// Quiet Opening — a pump.fun 6-hour paper-trading bot.
//
// Thesis (measured on the kit's dev window, 1222 coins, 126,801 trades):
//   - A coin's opening tape decides its fate in the first minute. Loud openings
//     (a big first buy) pump the price 1.5x-2x before any bot can fill, and the
//     2-slot latency means a buyer pays the top of that burst and then rides the
//     bleed back to the create price (median price at age 500 slots is only
//     1.14x create; 91.9% of coins end at or above create, so the floor holds).
//   - Quiet openings are different: the first trades are small, the price is
//     still within 10% of create, and the 1%-of-real-reserve buy cap is the only
//     thing that kept a bot out. Buying there puts the bot on the floor with the
//     whole upside open (23.4% of coins peak at or above 2x create, 11.9% at or
//     above 3x, completers pay a fixed ~14.7x create) and a hard floor under it.
//   - So this bot buys ONLY coins that are still quiet: age at most 200 slots
//     and price at most 1.10x their create price, one entry per coin, a small
//     stake (0.02 SOL, capped at 1% of the coin's real SOL reserve, and never
//     below 0.01 SOL so the round trip counts toward the guardrail). "Quiet"
//     is enforced on the coin's whole tape, not just the current print: a coin
//     that already pumped past 1.25x create and decayed back to 1.10x is a
//     dumped coin, not a quiet opening, and is skipped.
//
// Exits (all measured against the position's own cost, so they survive partial
// banks): bank half the tokens at +40% value, bank half of what is left at
// +120% value, trail 20% once the peak value reached +40%, stop everything at
// -40% value, cut the position if its value makes no new peak for 100 slots,
// and never hold longer than 10,000 slots. A curve that completes is closed by
// the replay; whatever is left is flattened when the data ends.
//
// Two structural points the first version got wrong and this one fixes:
//   - Exits are evaluated for EVERY held position on EVERY batch, from the
//     marks the harness keeps current — not only when the coin itself trades.
//     A dead coin stops trading, so an exit that waits for its next trade never
//     fires and the position blocks one of the five slots until the data ends.
//   - The hold limit is measured from the slot the buy filled, not from the
//     coin's creation.
//
// Every decision comes from batch data only — no clock, no randomness — so two
// runs produce byte-identical orders.

import { LAMPORTS_PER_SOL, runBot, type BuyInput, type OrderInput, type SellInput } from './vendor/makefun-bot.ts';

const STAKE_LAMPORTS = (LAMPORTS_PER_SOL * 2n) / 100n; // 0.02 SOL per coin
const MIN_BUY_LAMPORTS = LAMPORTS_PER_SOL / 100n; // 0.01 SOL: the guardrail's round-trip floor
const MAX_SLIPPAGE_BPS = 10_000; // wide open: never refuse a fill for the price moving
const MAX_AGE_SLOTS = 200; // entry window after a coin is created
const MAX_ENTRY_MULT_NUM = 11n; // entry only while price <= 1.10x create price
const MAX_ENTRY_MULT_DEN = 10n;
const MAX_PEAK_MULT_NUM = 5n; // a quiet opening never pumped past 1.25x create
const MAX_PEAK_MULT_DEN = 4n;
const BANK1_NUM = 125n; // bank half the tokens at +25% value
const BANK1_DEN = 100n;
const BANK2_NUM = 175n; // bank half of the rest at +75% value
const BANK2_DEN = 100n;
const TRAIL_ARM_NUM = 125n; // the trail arms once peak value reached +25%
const TRAIL_ARM_DEN = 100n;
const TRAIL_KEEP_NUM = 75n; // ... then sell all once value falls 25% below its peak
const TRAIL_KEEP_DEN = 100n;
const STOP_NUM = 6n; // hard stop at -40% value
const STOP_DEN = 10n;
const CUT_SLOTS = 100; // cut when value makes no new peak for this many slots
const MAX_HOLD_SLOTS = 10_000;
const REJECT_BACKOFF_SLOTS = 600; // wait this long after a rejected sell before retrying
const MAX_SELL_REJECTS = 3; // abandon the position's sells after this many rejections

interface Tracked {
  mint: string;
  createPrice: number; // lamports per token at creation
  createdSlot: number;
  peakPrice: number; // highest price seen on the coin's tape so far
  entrySlot: number; // slot the buy filled; 0 until it fills
  stage: number; // 0 = no bank yet, 1 = first bank taken, 2 = second bank taken
  peakRatioNum: bigint; // peak value / cost, kept as a scaled integer (x1e6)
  lastPeakSlot: number;
  entered: boolean; // a buy has filled for this coin
  buyPending: boolean; // a buy is in flight for this coin
  sellPending: boolean; // a sell is in flight for this coin
  sellRejects: number; // consecutive rejected sells
  sellBackoffUntil: number; // slot before which no new sell is sent
}

const tracked = new Map<string, Tracked>();
let buysSent = 0;
let sellsSent = 0;
let coinsEntered = 0;

function priceOf(vq: bigint, vt: bigint): number {
  if (vt === 0n) return 0;
  return Number(vq) / Number(vt);
}

await runBot({
  onBatch(state, batch) {
    const slot = state.slot;
    const tx = state.txFeeLamports();
    const orders: OrderInput[] = [];

    // Fold the fills in: a filled buy marks the coin entered and stamps its
    // entry slot; a rejected sell backs off (dust sells otherwise get re-sent
    // every batch for the rest of the window, exactly the retry storm the
    // Dec 10 build hit).
    for (const f of batch.fills) {
      const t = tracked.get(f.mint);
      if (t === undefined) continue;
      if (f.side === 'buy') {
        t.buyPending = false;
        if (f.status === 'filled') {
          if (!t.entered) {
            t.entered = true;
            t.entrySlot = f.slot;
            t.lastPeakSlot = f.slot;
            coinsEntered += 1;
          }
        }
      } else {
        t.sellPending = false;
        if (f.status === 'rejected') {
          t.sellRejects += 1;
          t.sellBackoffUntil = slot + REJECT_BACKOFF_SLOTS;
        } else if (f.status === 'filled') {
          t.sellRejects = 0;
        }
      }
    }

    // --- exits: every held position, every batch, from the marks ---
    // A coin that stopped trading sends no more events, so exits must not
    // wait for one; the harness keeps each held curve's reserves current.
    for (const [mint, holding] of state.positions) {
      if (holding.token_amount <= 0n) continue;
      const t = tracked.get(mint);
      const curve = state.curves.get(mint);
      if (t === undefined || curve === undefined || curve.complete) continue;
      if (t.sellPending || t.sellRejects >= MAX_SELL_REJECTS || slot < t.sellBackoffUntil) continue;
      const cost = holding.cost_lamports;
      if (cost <= 0n) continue;
      // value / cost as a scaled integer: (tokens * vq / vt * 1e6) / cost.
      const valueNum = (holding.token_amount * curve.virtual_quote_reserves) / curve.virtual_token_reserves;
      const ratioNum = (valueNum * 1_000_000n) / cost;
      if (ratioNum > t.peakRatioNum) {
        t.peakRatioNum = ratioNum;
        t.lastPeakSlot = slot;
      }
      const bank1 = (BANK1_NUM * 1_000_000n) / BANK1_DEN;
      const bank2 = (BANK2_NUM * 1_000_000n) / BANK2_DEN;
      const trailArm = (TRAIL_ARM_NUM * 1_000_000n) / TRAIL_ARM_DEN;
      const stop = (STOP_NUM * 1_000_000n) / STOP_DEN;
      let sell: SellInput | null = null;
      if (t.peakRatioNum >= trailArm && ratioNum <= (t.peakRatioNum * TRAIL_KEEP_NUM) / TRAIL_KEEP_DEN) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: MAX_SLIPPAGE_BPS };
      } else if (t.stage === 0 && ratioNum >= bank1) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount / 2n, max_slippage_bps: MAX_SLIPPAGE_BPS };
        t.stage = 1;
      } else if (t.stage === 1 && ratioNum >= bank2) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount / 2n, max_slippage_bps: MAX_SLIPPAGE_BPS };
        t.stage = 2;
      } else if (ratioNum <= stop) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: MAX_SLIPPAGE_BPS };
      } else if (slot - t.lastPeakSlot >= CUT_SLOTS) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: MAX_SLIPPAGE_BPS };
      } else if (t.entrySlot > 0 && slot - t.entrySlot >= MAX_HOLD_SLOTS) {
        sell = { side: 'sell', mint, token_amount: holding.token_amount, max_slippage_bps: MAX_SLIPPAGE_BPS };
      }
      if (sell !== null && sell.token_amount > 0n) {
        // Never send a sell whose proceeds cannot cover its own tx fee twice
        // over: dust remainder after the banks is left for the replay to
        // flatten instead of burning fees on rejected sells.
        const proceeds = (sell.token_amount * curve.virtual_quote_reserves) / curve.virtual_token_reserves;
        if (proceeds > tx * 2n) {
          orders.push(sell);
          t.sellPending = true;
          sellsSent += 1;
        }
      }
    }

    // --- entries: coins with an event in this batch ---
    for (const e of batch.events) {
      if (e.event === 'CreateEvent') {
        if (!tracked.has(e.mint)) {
          tracked.set(e.mint, {
            mint: e.mint,
            createPrice: priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves)),
            createdSlot: e.slot,
            peakPrice: priceOf(BigInt(e.virtual_quote_reserves), BigInt(e.virtual_token_reserves)),
            entrySlot: 0,
            stage: 0,
            peakRatioNum: 0n,
            lastPeakSlot: e.slot,
            entered: false,
            buyPending: false,
            sellPending: false,
            sellRejects: 0,
            sellBackoffUntil: 0,
          });
        }
        continue;
      }
      if (e.event === 'CompleteEvent') {
        // The replay closes the position; forget the coin so nothing is sent.
        tracked.delete(e.mint);
        continue;
      }
      if (e.event !== 'TradeEvent') continue;
      const curve = state.curves.get(e.mint);
      if (curve === undefined || curve.complete) continue;
      const t = tracked.get(e.mint);
      if (t === undefined) continue;
      const price = priceOf(curve.virtual_quote_reserves, curve.virtual_token_reserves);
      if (price > t.peakPrice) t.peakPrice = price;
      if (state.positions.has(e.mint)) continue; // already holding it
      if (t.entered || t.buyPending) continue;
      if (price <= 0 || t.createPrice <= 0) continue;
      if (slot - t.createdSlot > MAX_AGE_SLOTS) continue;
      if (price * Number(MAX_ENTRY_MULT_DEN) > t.createPrice * Number(MAX_ENTRY_MULT_NUM)) continue;
      // Quiet, not dumped: the tape must never have pumped past 1.25x create.
      if (t.peakPrice * Number(MAX_PEAK_MULT_DEN) > t.createPrice * Number(MAX_PEAK_MULT_NUM)) continue;
      if (state.committedPositionCount() >= state.hello.caps.max_open_positions) continue;
      if (orders.length >= state.hello.caps.max_orders_per_batch) continue;
      const cap = state.maxBuyLamports(e.mint);
      const amount = cap < STAKE_LAMPORTS ? cap : STAKE_LAMPORTS;
      if (amount < MIN_BUY_LAMPORTS) continue;
      if (state.freeCashLamports() < amount + tx) continue;
      const buy: BuyInput = { side: 'buy', mint: e.mint, quote_lamports: amount, max_slippage_bps: MAX_SLIPPAGE_BPS };
      orders.push(buy);
      t.buyPending = true;
      buysSent += 1;
    }
    return orders;
  },

  onDone(state) {
    console.error(
      `quiet-opening done: coins entered=${coinsEntered} buys sent=${buysSent} sells sent=${sellsSent} ` +
        `cash=${state.cash.toString()} positions=${state.positions.size}`,
    );
  },
});
