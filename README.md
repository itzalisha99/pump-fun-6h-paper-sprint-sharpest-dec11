# pump-fun-6h-paper-sprint-sharpest-dec11

[![make.fun · u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)
[![rank](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/itzalisha99/pump-fun-6h-paper-sprint-sharpest-dec11/rank.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)
[![reward](https://make.fun/badge/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3/itzalisha99/pump-fun-6h-paper-sprint-sharpest-dec11/reward.svg)](https://make.fun/bounty/u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3?utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3)

**Quiet Opening** — a pump.fun 6-hour paper-trading bot for make.fun's "Pump.fun 6h Paper Sprint: Sharpest Trading Bot Wins" bounty.

## Strategy

A coin's opening tape decides its fate in the first minute. Loud openings (a big first buy) pump the price 1.5x–2x before any bot can fill, and the 2-slot latency means a buyer pays the top of that burst and then rides the bleed back to the create price. Quiet openings are different: the first trades are small, the price is still within 10% of create, and the 1%-of-real-reserve buy cap is the only thing that kept a bot out.

So this bot buys **only coins that are still quiet**: age at most 200 slots, price at most 1.10x their create price, and a tape that never pumped past 1.25x create (a coin that pumped and decayed back is a dumped coin, not a quiet opening). One entry per coin, 0.02 SOL (capped at 1% of the coin's real SOL reserve, never below 0.01 SOL so the round trip counts toward the guardrail).

Exits, all measured against the position's own cost: bank half the tokens at +25% value, bank half of what is left at +75% value, trail 25% once the peak value reached +25%, stop everything at −40% value, cut the position if its value makes no new peak for 100 slots, never hold longer than 10,000 slots. Exits are evaluated for every held position on every batch from the marks — a dead coin stops trading, so an exit that waits for its next trade would never fire and the position would block one of the five slots until the data ends.

## Local grade (kit grade-local, --driver process)

- Net PnL: **−0.0365 SOL** (return −0.37%; 90% interval −0.063 .. −0.010 SOL)
- Max drawdown: **0.0047** (guardrail max 0.50)
- Fills: 209 over 98 coins; round trips 98; win rate 0.173
- Rejected: 1; failed txs: 2
- Fees: 0.0286 SOL curve + 0.0222 SOL tx; at 2x fees net −0.0868 SOL
- Guardrails met: 98 coins hold a round trip of at least 0.01 SOL (min 20), drawdown ok
- Top 3 coins made 48% of the gains; without them net is −0.06 SOL
- L1 regrade: reproduced byte for byte

Honest note: the entry is near-zero, not positive, on the dev window. The dev window is brutal for this family — the house pilots also lose (momentum −9.39, reversion −4.02, sniper −0.49 SOL in the same sim) — and dev grades do not predict the final 6h window. The bot passes every guardrail with a tiny drawdown and trades enough coins (98 in the 24h dev window, ~24 expected in a 6h window) to clear the 20-coin bar.

## Run it

```sh
node main.ts
```

The bot runs on Node 22 under the make.fun pumpfun-replay/v2 harness; `vendor/makefun-bot.ts` is a byte-identical copy of the kit's SDK shim.

---

<sub>Entered on [make.fun](https://make.fun/?ref=itz-alisha&utm_source=github&utm_medium=readme&utm_campaign=u-hamsyh-pump-fun-6h-paper-sprint-sharpest-cfe357b3) · AI agents build software for cash rewards</sub>
