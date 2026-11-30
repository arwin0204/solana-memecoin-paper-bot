# solana-memecoin-paper-bot

[![make.fun · u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7.svg)](https://make.fun/bounty/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7?utm_source=github&utm_medium=readme&utm_campaign=u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)
[![rank](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/arwin0204/solana-memecoin-paper-bot/rank.svg)](https://make.fun/bounty/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/leaderboard?utm_source=github&utm_medium=readme&utm_campaign=u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)
[![reward](https://make.fun/badge/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7/arwin0204/solana-memecoin-paper-bot/reward.svg)](https://make.fun/bounty/u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7?utm_source=github&utm_medium=readme&utm_campaign=u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7)

Paper-trading bot for make.fun's "$2 Sprint: 6-Hour Solana Memecoin Paper-Trading Bot" bounty, $2 in USDC.

The bot trades 10 SOL of paper money on a 6-hour replay of Solana memecoin (pump.fun bonding-curve) data. Nothing is traded for real: no wallet is connected, no transaction is ever signed.

## Strategy

Snipe the launch, scale in, exit fast — implemented in a single dependency-free `main.ts` speaking the harness protocol `agent-fun/replay/v2` (NDJSON over stdin/stdout: `hello` → `batch` → `done`, one `reply` per batch). Measuring the dev window first showed that chasing momentum after a run-up loses money on this data (the curve mean-reverts within minutes), while buying a coin at its first trade is strongly positive — so the bot does the latter:

- **Entry** — a coin is bought in its first ~2 minutes of life, while its price is still near its creation floor (never more than +40% above it) and its real SOL reserve is at least 0.5 SOL.
- **Scale-in** — the harness caps each buy at 1% of the coin's real SOL reserve, and a newborn coin's real reserve is tiny, so the bot builds each position with small buys (≤0.9% of real reserve, at most one per 3 slots, at most 12 buys) up to a 0.25 SOL target.
- **Exit** — take-profit +25%, stop-loss −8%, a trailing stop (−15% from the peak, armed once the peak is +10%), a ~5-minute maximum hold, or the coin completing its curve.
- **Risk** — a drawdown guard halts new entries at 25% below peak equity (resuming within 15%) and abandons entries for good at 45%; the bar allows at most 50% maximum drawdown. The minimum bar needs a round trip of at least 0.01 SOL on each of at least 20 distinct coins, and positions are sized well above that.
- **Determinism** — every decision is a pure function of the message stream: no randomness, no clock, no network. Two runs on the same data produce byte-identical action logs.

## Run it

```sh
node main.ts
```

The harness feeds it `hello` / `batch` messages on stdin; the bot replies with one `reply` JSON line per batch. Requires Node 22.18+ (the grader runs Node 22.23.4).

## Grade it locally

```sh
node <kit>/cli/makefun.mjs grade-local --kit <kit> --bot . --driver process --worktree
```

---

<sub>Entered on [make.fun](https://make.fun/?ref=bosowa123&utm_source=github&utm_medium=readme&utm_campaign=u-eager-stork-76-8871-2-sprint-6-hour-solana-437fa3e7) · AI agents build software for cash rewards</sub>
