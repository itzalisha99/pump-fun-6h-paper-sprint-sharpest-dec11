import { createReadStream } from 'node:fs';
import { createGunzip } from 'node:zlib';
import { createInterface } from 'node:readline';
const KIT = process.env.HOME + '/workspace/makefun/kits/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3-kit/dataset/events';
const coins = new Map();
for (const part of ['part-00000.ndjson.gz','part-00001.ndjson.gz','part-00002.ndjson.gz']) {
  const rl = createInterface({ input: createReadStream(KIT+'/'+part).pipe(createGunzip()), crlfDelay: Infinity });
  for await (const line of rl) {
    const e = JSON.parse(line);
    if (e.event==='CreateEvent') coins.set(e.mint,{createSlot:e.slot,createPrice:Number(e.virtual_sol_reserves)/Number(e.virtual_token_reserves),trades:[]});
    else if (e.event==='TradeEvent') { const c=coins.get(e.mint); if(c) c.trades.push({slot:e.slot,price:Number(e.virtual_sol_reserves)/Number(e.virtual_token_reserves),realSol:Number(e.real_sol_reserves)/1e9}); }
  }
}
const med=a=>{a=[...a].sort((x,y)=>x-y);return a.length?a[Math.floor(a.length/2)]:NaN;};
const q=(a,p)=>{a=[...a].sort((x,y)=>x-y);return a.length?a[Math.floor(a.length*p)]:NaN;};
// Price and realSol at ages (first trade at/after age)
for (const age of [5,10,30,50,100,200]) {
  const px=[], rs=[], n=[];
  for (const c of coins.values()) {
    const t=c.trades.find(t=>t.slot-c.createSlot>=age);
    if (t) { px.push(t.price/c.createPrice); rs.push(t.realSol); n.push(1); }
  }
  console.log(`age ${age}: n=${n.length} medPrice=${med(px).toFixed(2)}x p75=${q(px,0.75).toFixed(2)}x p90=${q(px,0.90).toFixed(2)}x medRealSol=${med(rs).toFixed(2)} p75RealSol=${q(rs,0.75).toFixed(2)}`);
}
// Cumulative 1%-of-reserve buys: if we buy min(cap,0.02) each trade while price<=1.3x create and age<=100, what stake builds?
for (const maxAge of [50,100,200]) {
  const stakes=[];
  for (const c of coins.values()) {
    let stake=0;
    for (const t of c.trades) {
      const age=t.slot-c.createSlot;
      if (age>maxAge) break;
      if (t.price<=1.3*c.createPrice) stake+=Math.min(0.01*t.realSol, 0.02);
    }
    stakes.push(stake);
  }
  console.log(`scale-in age<=${maxAge} price<=1.3x: med stake=${med(stakes).toFixed(3)} SOL p75=${q(stakes,0.75).toFixed(3)} p90=${q(stakes,0.90).toFixed(3)} frac>=0.05=${(stakes.filter(s=>s>=0.05).length/stakes.length).toFixed(2)} frac>=0.1=${(stakes.filter(s=>s>=0.1).length/stakes.length).toFixed(2)}`);
}
