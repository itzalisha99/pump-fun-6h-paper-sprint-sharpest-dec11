// Fresh analysis of the dev dataset: per-coin lifecycle stats.
// Written from scratch for the sharpest-dec11 build. Reads the kit dataset
// NDJSON parts in order and prints aggregate stats that guide strategy choice.
import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';

const KIT = process.env.HOME + '/workspace/makefun/kits/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3-kit/dataset/events';

const coins = new Map(); // mint -> stats
let nEvents = 0, nTrades = 0, nCreates = 0, nCompletes = 0;

function priceOf(vsol, vtok) { return Number(vsol) / Number(vtok); } // lamports per token

for (const part of ['part-00000.ndjson.gz', 'part-00001.ndjson.gz', 'part-00002.ndjson.gz']) {
  const rl = createInterface({ input: createReadStream(KIT + '/' + part).pipe(createGunzip()), crlfDelay: Infinity });
  for await (const line of rl) {
    if (!line.trim()) continue;
    const e = JSON.parse(line);
    nEvents++;
    if (e.event === 'CreateEvent') {
      nCreates++;
      coins.set(e.mint, {
        createSlot: e.slot, createPrice: priceOf(e.virtual_sol_reserves, e.virtual_token_reserves),
        peak: 0, peakSlot: 0, lastPrice: 0, lastSlot: 0, complete: false, completeSlot: 0,
        trades: 0, buys: 0, distinctBuyers: new Set(), maxRealSol: 0,
        priceAt: {}, // age-slot snapshots filled below
        firstTradeSlot: 0, firstTradePrice: 0,
      });
    } else if (e.event === 'TradeEvent') {
      nTrades++;
      const c = coins.get(e.mint);
      if (!c) continue;
      const p = priceOf(e.virtual_sol_reserves, e.virtual_token_reserves);
      c.trades++;
      if (e.is_buy) { c.buys++; c.distinctBuyers.add(e.user); }
      if (c.firstTradeSlot === 0) { c.firstTradeSlot = e.slot; c.firstTradePrice = p; }
      if (p > c.peak) { c.peak = p; c.peakSlot = e.slot; }
      c.lastPrice = p; c.lastSlot = e.slot;
      const rs = Number(e.real_sol_reserves) / 1e9;
      if (rs > c.maxRealSol) c.maxRealSol = rs;
      const age = e.slot - c.createSlot;
      for (const a of [50, 200, 500, 1000, 2000, 5000]) {
        if (c.priceAt[a] === undefined && age >= a) c.priceAt[a] = p;
      }
    } else if (e.event === 'CompleteEvent') {
      nCompletes++;
      const c = coins.get(e.mint);
      if (c) { c.complete = true; c.completeSlot = e.slot; }
    }
  }
}

console.log(`events=${nEvents} trades=${nTrades} creates=${nCreates} completes=${nCompletes} coins=${coins.size}`);
const arr = [...coins.values()];
const frac = (fn) => arr.filter(fn).length / arr.length;
const med = (xs) => { const s = [...xs].sort((a, b) => a - b); return s[Math.floor(s.length / 2)]; };

console.log('peak>=2x create:', frac(c => c.peak >= 2 * c.createPrice).toFixed(3));
console.log('peak>=3x create:', frac(c => c.peak >= 3 * c.createPrice).toFixed(3));
console.log('peak>=5x create:', frac(c => c.peak >= 5 * c.createPrice).toFixed(3));
console.log('end>=create (last price):', frac(c => c.lastPrice >= c.createPrice).toFixed(3));
console.log('end>=2x create:', frac(c => c.lastPrice >= 2 * c.createPrice).toFixed(3));
console.log('completed:', frac(c => c.complete).toFixed(3));
console.log('median trades/coin:', med(arr.map(c => c.trades)));
console.log('median maxRealSol:', med(arr.map(c => c.maxRealSol)).toFixed(2));
console.log('coins with >=10 trades:', arr.filter(c => c.trades >= 10).length);
console.log('coins with >=50 trades:', arr.filter(c => c.trades >= 50).length);
// Retrace structure: for coins that peaked >=2x, where is price at +500/+1000/+2000 slots after peak?
const peakers = arr.filter(c => c.peak >= 2 * c.createPrice && c.trades >= 10);
console.log('peakers>=2x with >=10 trades:', peakers.length);
for (const a of [500, 1000, 2000, 5000]) {
  const withSnap = peakers.filter(c => c.priceAt[a] !== undefined);
  if (withSnap.length) {
    console.log(`  at age ${a}: n=${withSnap.length} frac price>=create ${frac2(withSnap, a, 1).toFixed(3)} frac >=1.5x create ${frac2(withSnap, a, 1.5).toFixed(3)} median price/create ${med(withSnap.map(c => c.priceAt[a] / c.createPrice)).toFixed(2)}`);
  }
}
function frac2(list, a, mult) { return list.filter(c => c.priceAt[a] >= mult * c.createPrice).length / list.length; }
// After a 2x peak, how often does price revisit >=1.5x create later? (second-wave potential)
// Approximate: lastPrice vs peak
console.log('peakers: median lastPrice/peak:', med(peakers.map(c => c.lastPrice / c.peak)).toFixed(3));
console.log('peakers: frac lastPrice>=peak (still at high):', frac(c => c.peak >= 2 * c.createPrice && c.trades >= 10 && c.lastPrice >= 0.9 * c.peak).toFixed(3));
// Time from create to peak (slots)
console.log('peakers: median slots create->peak:', med(peakers.map(c => c.peakSlot - c.createSlot)));
// Distinct buyers in first trades: distribution of early breadth
const early = arr.filter(c => c.trades >= 5);
console.log('median distinct buyers (all trades):', med(early.map(c => c.distinctBuyers.size)));
// How many coins reach realSol >= 10 / 20 / 40?
for (const t of [5, 10, 20, 40]) console.log(`maxRealSol>=${t}:`, arr.filter(c => c.maxRealSol >= t).length);
// Of coins reaching maxRealSol>=20, what is end/create?
const big = arr.filter(c => c.maxRealSol >= 20);
console.log('big coins n=', big.length, 'median last/create:', big.length ? med(big.map(c => c.lastPrice / c.createPrice)).toFixed(2) : '-', 'frac complete:', big.length ? frac(c => c.maxRealSol >= 20 && c.complete).toFixed(3) : '-');
