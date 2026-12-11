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
    else if (e.event==='TradeEvent') { const c=coins.get(e.mint); if(c) c.trades.push({slot:e.slot,price:Number(e.virtual_sol_reserves)/Number(e.virtual_token_reserves),realSol:Number(e.real_sol_reserves)/1e9,isBuy:e.is_buy}); }
    else if (e.event==='CompleteEvent') { const c=coins.get(e.mint); if(c) c.completeSlot=e.slot; }
  }
}
for (const R of [20,30,40,50,60,70,80]) {
  let cross=0, comp=0, priceAtCross=[], slotsToComp=[], maxAfter=[];
  for (const c of coins.values()) {
    const idx=c.trades.findIndex(t=>t.realSol>=R);
    if (idx<0) continue;
    cross++;
    priceAtCross.push(c.trades[idx].price/c.createPrice);
    if (c.completeSlot) { comp++; slotsToComp.push(c.completeSlot-c.trades[idx].slot); }
    let m=0; for (let j=idx;j<c.trades.length;j++) if(c.trades[j].price>m) m=c.trades[j].price;
    maxAfter.push(m/c.createPrice);
  }
  const med=a=>{a=[...a].sort((x,y)=>x-y);return a.length?a[Math.floor(a.length/2)]:NaN;};
  console.log(`R=${R}: cross=${cross} complete=${comp} (${(100*comp/cross).toFixed(1)}%) medPriceAtCross=${med(priceAtCross).toFixed(2)}x medSlotsCross->complete=${med(slotsToComp)} medMaxAfter=${med(maxAfter).toFixed(2)}x fracMaxAfter>=14x=${(maxAfter.filter(x=>x>=14).length/Math.max(1,maxAfter.length)).toFixed(2)}`);
}
// Speed of crossing: slots from create to realSol>=40, for completers vs non
for (const R of [40]) {
  const compT=[], nonT=[];
  for (const c of coins.values()) {
    const idx=c.trades.findIndex(t=>t.realSol>=R);
    if (idx<0) continue;
    const dt=c.trades[idx].slot-c.createSlot;
    (c.completeSlot? compT: nonT).push(dt);
  }
  const med=a=>{a=[...a].sort((x,y)=>x-y);return a.length?a[Math.floor(a.length/2)]:NaN;};
  console.log(`R=${R} completers median slots create->cross: ${med(compT)} (n=${compT.length}), non-completers: ${med(nonT)} (n=${nonT.length})`);
  console.log('  completers slots:', compT.sort((a,b)=>a-b).join(','));
}
// What fraction of coins that peak>=2x within first 100 slots go on to complete?
let fast=0, fastComp=0;
for (const c of coins.values()) {
  let peak100=0;
  for (const t of c.trades) { if (t.slot-c.createSlot<=100 && t.price>peak100) peak100=t.price; }
  if (peak100>=2*c.createPrice) { fast++; if (c.completeSlot) fastComp++; }
}
console.log(`peak>=2x within 100 slots: ${fast}, complete: ${fastComp} (${(100*fastComp/Math.max(1,fast)).toFixed(1)}%)`);
// Distinct buyers early: for coins with >=5 buys in first 30 slots, completion rate?
let b5=0,b5c=0;
for (const c of coins.values()) {
  const early=c.trades.filter(t=>t.slot-c.createSlot<=30&&t.isBuy);
  const buyers=new Set(early.map(t=>t.user));
  if (buyers.size>=5) { b5++; if(c.completeSlot) b5c++; }
}
console.log(`>=5 distinct buyers in first 30 slots: ${b5}, complete: ${b5c} (${(100*b5c/Math.max(1,b5)).toFixed(1)}%)`);
