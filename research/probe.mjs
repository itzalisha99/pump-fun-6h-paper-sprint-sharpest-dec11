import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';
const KIT = process.env.HOME + '/workspace/makefun/kits/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3-kit/dataset/events';
const coins = new Map();
for (const part of ['part-00000.ndjson.gz','part-00001.ndjson.gz','part-00002.ndjson.gz']) {
  const rl = createInterface({ input: createReadStream(KIT+'/'+part).pipe(createGunzip()), crlfDelay: Infinity });
  for await (const line of rl) {
    const e = JSON.parse(line);
    if (e.event==='CreateEvent') coins.set(e.mint,{createSlot:e.slot,createPrice:Number(e.virtual_sol_reserves)/Number(e.virtual_token_reserves),trades:[],completeSlot:0});
    else if (e.event==='TradeEvent') { const c=coins.get(e.mint); if(c) c.trades.push({slot:e.slot,price:Number(e.virtual_sol_reserves)/Number(e.virtual_token_reserves),realSol:Number(e.real_sol_reserves)/1e9}); }
    else if (e.event==='CompleteEvent') { const c=coins.get(e.mint); if(c) c.completeSlot=e.slot; }
  }
}
// For each coin: at the moment realSol first >= R, what is price/create? And later, min price while realSol>=R?
for (const R of [10,15,20]) {
  let n=0, nCheap=0, nCheapLater=0;
  let priceAtCross=[];
  for (const c of coins.values()) {
    let peak=0, crossed=false, cheapLater=false;
    for (const t of c.trades) {
      if (t.price>peak) peak=t.price;
      if (!crossed && t.realSol>=R) { crossed=true; priceAtCross.push(t.price/c.createPrice); if (t.price<=1.2*c.createPrice) nCheap++; }
      if (crossed && t.realSol>=R && t.price<=1.2*c.createPrice && peak>=1.8*c.createPrice) cheapLater=true;
    }
    if (crossed) { n++; if (cheapLater) nCheapLater++; }
  }
  priceAtCross.sort((a,b)=>a-b);
  const med = priceAtCross.length? priceAtCross[Math.floor(priceAtCross.length/2)].toFixed(2):'-';
  console.log(`R=${R}: crossed=${n} cheapAtCross=${nCheap} cheapLater(peak>=1.8)=${nCheapLater} median price/create at cross=${med}`);
}
// What does realSol do after the peak? For peakers>=2x: realSol at peak vs at age+500
let rows=[];
for (const c of coins.values()) {
  let peak=0, peakIdx=-1;
  c.trades.forEach((t,i)=>{ if(t.price>peak){peak=t.price;peakIdx=i;} });
  if (peak>=2*c.createPrice && peakIdx>=0) {
    const atPeak=c.trades[peakIdx].realSol;
    const later=c.trades.slice(peakIdx).find(t=>t.slot-c.trades[peakIdx].slot>=500);
    rows.push({atPeak, later: later? later.realSol: null, laterPrice: later? later.price/c.createPrice: null});
  }
}
console.log('peakers:', rows.length, 'median realSol at peak:', rows.length? rows.map(r=>r.atPeak).sort((a,b)=>a-b)[Math.floor(rows.length/2)].toFixed(1):'-');
const withLater=rows.filter(r=>r.later!==null);
console.log('with +500 slot trade:', withLater.length, 'median realSol later:', withLater.length? withLater.map(r=>r.later).sort((a,b)=>a-b)[Math.floor(withLater.length/2)].toFixed(1):'-', 'median price/create later:', withLater.length? withLater.map(r=>r.laterPrice).sort((a,b)=>a-b)[Math.floor(withLater.length/2)].toFixed(2):'-');
// Completion timing: create->complete slots
const comp=[...coins.values()].filter(c=>c.completeSlot).map(c=>c.completeSlot-c.createSlot).sort((a,b)=>a-b);
console.log('completions:', comp.length, 'median slots to complete:', comp.length? comp[Math.floor(comp.length/2)]:'-', 'p10:', comp.length? comp[Math.floor(comp.length*0.1)]:'-', 'p90:', comp.length? comp[Math.floor(comp.length*0.9)]:'-');
// Price at completion vs create for completers
let cr=[];
for (const c of coins.values()) if (c.completeSlot) { const last=c.trades[c.trades.length-1]; cr.push(last.price/c.createPrice); }
cr.sort((a,b)=>a-b);
console.log('completer last price/create median:', cr.length? cr[Math.floor(cr.length/2)].toFixed(2):'-', 'min:', cr.length? cr[0].toFixed(2):'-');
