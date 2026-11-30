// solana-memecoin-paper-bot — main.ts
//
// Paper-trading bot for the make.fun pumpfun-replay/v2 harness
// ($2 Sprint: 6-Hour Solana Memecoin Paper-Trading Bot).
//
// Protocol (agent-fun/replay/v2, NDJSON over stdin/stdout):
//   harness -> bot: {"type":"hello", ...} then {"type":"batch", seq, slot,
//                  events, marks, fills, account} ... then {"type":"done", ...}
//   bot -> harness: one {"type":"reply", seq, orders} per batch.
//   - hello carries capital, caps (max_open_positions, max_order_bps_of_real_reserve,
//     max_orders_per_batch), latency_slots and fees.
//   - each batch carries the slot, the chain events since the last batch
//     (TradeEvent / CreateEvent / CompleteEvent), current price marks
//     (virtual reserves per mint), our fills and our account
//     (cash_lamports + positions with token_amount and cost_lamports).
//   - orders are buys {side:"buy", client_id, mint, quote_lamports,
//     max_slippage_bps} or sells {side:"sell", client_id, mint, token_amount,
//     max_slippage_bps}. Nothing here trades for real: it is paper money only,
//     no wallet is connected and no transaction is ever signed.
//
// Strategy — snipe the launch, scale in, exit fast (measured on the dev
// window before this was written; chasing momentum after a run-up loses
// money on this data because the curve mean-reverts within minutes):
//   - A coin is bought in its first ~2 minutes of life, while its price is
//     still near its creation floor. The harness caps each buy at
//     max_order_bps_of_real_reserve of the coin's real SOL reserve, and a
//     newborn coin's real reserve is tiny, so the bot scales in: one small
//     buy per few slots (each <= 0.9% of the real reserve) until the position
//     reaches its target size or the coin ages out.
//   - Every position is exited on take-profit, stop-loss, a trailing stop
//     from its peak (once it is up), a maximum hold of ~5 minutes, or the
//     coin completing its curve. The competition's minimum bar needs a round
//     trip of at least 0.01 SOL on each of at least 20 distinct coins, so
//     positions are sized well above that.
//   - A drawdown guard halts new entries while equity is far below its peak
//     (maximum drawdown allowed is 50%).
//
// Determinism: every decision is a pure function of the message stream. No
// randomness, no clock, no network, no environment reads. Lamport math uses
// BigInt; price ratios use plain float division (deterministic on one engine).
// Two runs on the same data therefore produce byte-identical action logs.

// ---------------------------------------------------------------------------
// Tunable parameters
// ---------------------------------------------------------------------------
const TARGET_SIZE_LAMPORTS = 250_000_000n; // 0.25 SOL per position, built by scale-in
const MIN_REAL_SOL_LAMPORTS = 500_000_000n; // need >= 0.5 SOL real reserve to start
const MAX_ORDER_RESERVE_BPS = 90; // each buy <= 0.9% of the coin's real SOL reserve
const MIN_BUY_LAMPORTS = 5_000_000n; // smallest single buy (0.005 SOL)
const MAX_ENTRY_AGE_SLOTS = 300; // only enter a coin in its first ~120 s
const MAX_SCALE_AGE_SLOTS = 600; // scale in only during its first ~240 s
const MAX_FLOOR_RISE_BPS = 4000; // skip a coin already +40% above its floor
const SCALE_EVERY_SLOTS = 3; // at most one scale-in buy per mint per 3 slots
const MAX_SCALE_BUYS = 12; // at most 12 buys building one position
const TAKE_PROFIT_BPS = 2500; // sell at +25% over entry cost
const STOP_LOSS_BPS = 800; // sell at -8% under entry cost
const TRAILING_BPS = 1500; // sell at -15% from the position peak (once up 10%+)
const TRAILING_ARM_BPS = 1000; // trailing stop arms once the peak is +10%
const MAX_HOLD_SLOTS = 750; // ~5 min maximum hold
const MAX_SLIPPAGE_BUY_BPS = 500; // 5% max slippage on buys (launches move fast)
const MAX_SLIPPAGE_SELL_BPS = 300; // 3% max slippage on sells
const PENDING_SELL_TIMEOUT_BATCHES = 10; // retry a sell if no fill after this long
const HALT_DD_BPS = 2500; // halt entries at 25% drawdown from peak equity
const RESUME_DD_BPS = 1500; // resume entries once back within 15% of peak
const ABANDON_DD_BPS = 4500; // halt entries for good at 45% drawdown
const PRUNE_EVERY_BATCHES = 50; // how often stale per-mint state is dropped
const STALE_SLOTS = 14400; // drop a mint idle longer than ~96 min (no position)

// ---------------------------------------------------------------------------
// Types (mirroring protocol.schema.json, agent-fun/replay/v2)
// ---------------------------------------------------------------------------
type TradeEvent = {
  event: "TradeEvent";
  mint: string;
  sol_amount: string;
  token_amount: string;
  is_buy: boolean;
  virtual_sol_reserves: string;
  virtual_token_reserves: string;
  real_sol_reserves: string;
  real_token_reserves: string;
};

type CreateEvent = {
  event: "CreateEvent";
  mint: string;
  virtual_sol_reserves: string;
  virtual_token_reserves: string;
};

type CompleteEvent = { event: "CompleteEvent"; mint: string };
type ChainEvent = TradeEvent | CreateEvent | CompleteEvent;

type Mark = {
  mint: string;
  slot: number;
  virtual_token_reserves: string;
  virtual_quote_reserves: string;
  real_token_reserves: string;
  real_quote_reserves: string;
};

type Fill = {
  client_id: string;
  mint: string;
  side: "buy" | "sell";
  status: "filled" | "rejected" | "failed";
  reason: string | null;
  decided_slot: number;
  slot: number;
  quote_lamports: string;
  token_amount: string;
  fee_lamports: string;
  tx_fee_lamports: string;
  fee_fallback: boolean;
};

type Position = { mint: string; token_amount: string; cost_lamports: string };
type Account = { cash_lamports: string; positions: Position[] };

type HelloMsg = {
  type: "hello";
  protocol: string;
  seed: string;
  capital: { lamports: string };
  caps: {
    max_open_positions: number;
    max_order_bps_of_real_reserve: number;
    max_orders_per_batch: number;
    shorts: boolean;
    leverage: boolean;
  };
  latency_slots: number;
  fees: {
    protocol_bps_fallback: number;
    creator_bps_fallback: number;
    base_fee_lamports: string;
    priority_fee_lamports: string;
    failed_tx_bps: number;
  };
};

type BatchMsg = {
  type: "batch";
  seq: number;
  slot: number;
  events: ChainEvent[];
  marks: Mark[];
  fills: Fill[];
  account: Account;
};

type DoneMsg = { type: "done"; seq: number; reason: string; account: Account };
type HarnessMsg = HelloMsg | BatchMsg | DoneMsg;

type Order =
  | {
      side: "buy";
      client_id: string;
      mint: string;
      quote_lamports: string;
      max_slippage_bps: number;
    }
  | {
      side: "sell";
      client_id: string;
      mint: string;
      token_amount: string;
      max_slippage_bps: number;
    };

// ---------------------------------------------------------------------------
// Per-mint state
// ---------------------------------------------------------------------------
type CoinState = {
  mint: string;
  firstSlot: number;
  lastSlot: number;
  floorPrice: number; // price at creation (virtual_sol / virtual_token)
  completed: boolean;
  price: number; // lamports per token unit (virtual_sol / virtual_token)
  realSol: bigint; // real SOL reserves, lamports
  committed: bigint; // SOL sent in buys not yet known rejected/failed
  scaleBuys: number; // buys sent building this position
  lastScaleSlot: number; // slot of the last scale-in buy sent
  coolUntilSlot: number; // do not re-enter before this slot (after a slippage reject)
};

type HeldPosition = {
  mint: string;
  entryPrice: number; // cost per token, lamports (fees included)
  peakPrice: number;
  entrySlot: number;
  tokens: bigint;
};

const coins = new Map<string, CoinState>();
const held = new Map<string, HeldPosition>();
const pendingSells = new Map<string, number>(); // mint -> batch seq of our sell
// Buys in flight, by client_id and per mint: a mint is "being opened" while
// any of its buys is unresolved, and "held" once a fill lands. Tracking by
// client_id matters because a rejected opener must free the mint (and the
// open-position slot it reserved) instead of blocking it forever.
const sentBuys = new Map<string, { mint: string; quote: bigint }>();
const pendingBuyCount = new Map<string, number>(); // mint -> buys unresolved
const seenMints = new Set<string>(); // every mint ever bought (for breadth)

let capitalLamports = 10_000_000_000n;
let maxOpenPositions = 5;
let maxOrderBpsOfRealReserve = 100;
let maxOrdersPerBatch = 16;
let peakEquityLamports = 0n;
let entriesHalted = false;
let entriesAbandoned = false;
let batchCount = 0;
let buyCount = 0;
let sellCount = 0;

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------
function priceOf(vSol: string, vTok: string): number {
  const sol = Number(vSol);
  const tok = Number(vTok);
  if (!(tok > 0) || !(sol >= 0)) return 0;
  return sol / tok;
}

function getCoin(mint: string, slot: number): CoinState {
  let c = coins.get(mint);
  if (!c) {
    c = {
      mint,
      firstSlot: slot,
      lastSlot: slot,
      floorPrice: 0,
      completed: false,
      price: 0,
      realSol: 0n,
      committed: 0n,
      scaleBuys: 0,
      lastScaleSlot: -1_000_000,
      coolUntilSlot: 0,
    };
    coins.set(mint, c);
  }
  return c;
}

function notePrice(c: CoinState, slot: number, price: number): void {
  if (!(price > 0)) return;
  c.price = price;
  c.lastSlot = slot;
}

function pruneStaleCoins(nowSlot: number): void {
  for (const [mint, c] of coins) {
    if (held.has(mint) || (pendingBuyCount.get(mint) ?? 0) > 0) continue;
    if (nowSlot - c.lastSlot > STALE_SLOTS) coins.delete(mint);
  }
}

function equityLamports(account: Account): bigint {
  let equity = BigInt(account.cash_lamports);
  for (const p of account.positions) {
    const c = coins.get(p.mint);
    if (c && c.price > 0) {
      const value =
        (BigInt(p.token_amount) * BigInt(Math.floor(c.price * 1e12))) / 1_000_000_000_000n;
      equity += value;
    }
  }
  return equity;
}

// One scale-in buy size for a mint: <= 0.9% of its real SOL reserve, and
// never more than the remaining room to the target position size.
function buySize(c: CoinState, cash: bigint): bigint {
  const reserveCap = (c.realSol * BigInt(MAX_ORDER_RESERVE_BPS)) / 10000n;
  let size = reserveCap;
  const room = TARGET_SIZE_LAMPORTS - c.committed;
  if (size > room) size = room;
  if (size > cash) size = cash;
  return size;
}

// ---------------------------------------------------------------------------
// Decision: exits first, then entries / scale-ins, per batch
// ---------------------------------------------------------------------------
function decide(batch: BatchMsg): Order[] {
  const nowSlot = batch.slot;
  const orders: Order[] = [];
  const account = batch.account;

  // Sync held positions with the harness account (the truth about fills).
  const liveMints = new Set<string>();
  for (const p of account.positions) {
    liveMints.add(p.mint);
    const tokens = BigInt(p.token_amount);
    const cost = BigInt(p.cost_lamports);
    const entryPrice = tokens > 0n ? Number(cost) / Number(tokens) : 0;
    const prev = held.get(p.mint);
    if (prev) {
      prev.tokens = tokens;
      prev.entryPrice = entryPrice;
    } else {
      const c = coins.get(p.mint);
      const startPrice = c && c.price > 0 ? c.price : entryPrice;
      held.set(p.mint, {
        mint: p.mint,
        entryPrice,
        peakPrice: Math.max(entryPrice, startPrice),
        entrySlot: nowSlot,
        tokens,
      });
    }
  }
  // Positions that vanished were sold (or flattened): reset their build state.
  for (const mint of [...held.keys()]) {
    if (!liveMints.has(mint)) {
      held.delete(mint);
      const c = coins.get(mint);
      if (c) {
        c.committed = 0n;
        c.scaleBuys = 0;
      }
    }
  }

  // Drawdown guard on marked equity.
  const equity = equityLamports(account);
  if (equity > peakEquityLamports) peakEquityLamports = equity;
  if (peakEquityLamports > 0n) {
    const ddBps = ((peakEquityLamports - equity) * 10000n) / peakEquityLamports;
    if (!entriesAbandoned && ddBps >= BigInt(ABANDON_DD_BPS)) {
      entriesAbandoned = true;
      entriesHalted = true;
    } else if (!entriesAbandoned && ddBps >= BigInt(HALT_DD_BPS)) {
      entriesHalted = true;
    } else if (entriesHalted && !entriesAbandoned && ddBps <= BigInt(RESUME_DD_BPS)) {
      entriesHalted = false;
    }
  }

  // --- Exits ---------------------------------------------------------------
  for (const p of account.positions) {
    const h = held.get(p.mint);
    const c = coins.get(p.mint);
    if (!h || !c || !(c.price > 0)) continue;
    if (c.price > h.peakPrice) h.peakPrice = c.price;
    const gainBps =
      h.entryPrice > 0
        ? Math.floor(((c.price - h.entryPrice) / h.entryPrice) * 10000)
        : 0;
    const peakGainBps =
      h.entryPrice > 0
        ? Math.floor(((h.peakPrice - h.entryPrice) / h.entryPrice) * 10000)
        : 0;
    const peakDropBps =
      h.peakPrice > 0
        ? Math.floor(((h.peakPrice - c.price) / h.peakPrice) * 10000)
        : 0;
    const heldSlots = nowSlot - h.entrySlot;
    const trailing =
      peakGainBps >= TRAILING_ARM_BPS && peakDropBps >= TRAILING_BPS;
    const shouldSell =
      gainBps >= TAKE_PROFIT_BPS ||
      gainBps <= -STOP_LOSS_BPS ||
      trailing ||
      heldSlots >= MAX_HOLD_SLOTS ||
      c.completed;
    if (!shouldSell) continue;
    const pendingSeq = pendingSells.get(p.mint);
    if (
      pendingSeq !== undefined &&
      batch.seq - pendingSeq < PENDING_SELL_TIMEOUT_BATCHES
    ) {
      continue; // a sell is already in flight for this mint
    }
    if (orders.length >= maxOrdersPerBatch) break;
    orders.push({
      side: "sell",
      client_id: `s${batch.seq}-${sellCount}`,
      mint: p.mint,
      token_amount: p.token_amount,
      max_slippage_bps: MAX_SLIPPAGE_SELL_BPS,
    });
    sellCount += 1;
    pendingSells.set(p.mint, batch.seq);
  }

  // --- Entries + scale-ins ---------------------------------------------------
  if (!entriesHalted && !entriesAbandoned && orders.length < maxOrdersPerBatch) {
    const openCount = account.positions.length;
    const cash = BigInt(account.cash_lamports);
    // Collect snipe candidates (new coins near their floor) and scale-ins
    // (coins already being built). Scale-ins first: finish what we started.
    const scaleIns: CoinState[] = [];
    const fresh: CoinState[] = [];
    for (const c of coins.values()) {
      if (c.completed) continue;
      if (held.has(c.mint)) {
        // Scale in only while the coin is young and the position is small.
        if (
          c.scaleBuys < MAX_SCALE_BUYS &&
          nowSlot - c.firstSlot <= MAX_SCALE_AGE_SLOTS &&
          nowSlot - c.lastScaleSlot >= SCALE_EVERY_SLOTS &&
          c.committed < TARGET_SIZE_LAMPORTS &&
          c.realSol >= MIN_REAL_SOL_LAMPORTS &&
          !(c.price > 0 && c.floorPrice > 0 && c.price > c.floorPrice * 1.6)
        ) {
          scaleIns.push(c);
        }
        continue;
      }
      if ((pendingBuyCount.get(c.mint) ?? 0) > 0) continue; // opener in flight; wait for its fill
      if (nowSlot < c.coolUntilSlot) continue; // cooling off after a slippage reject
      if (nowSlot - c.firstSlot > MAX_ENTRY_AGE_SLOTS) continue;
      if (!(c.price > 0) || c.realSol < MIN_REAL_SOL_LAMPORTS) continue;
      if (
        c.floorPrice > 0 &&
        c.price > (c.floorPrice * (10000 + MAX_FLOOR_RISE_BPS)) / 10000
      ) {
        continue; // already ran too far above its floor
      }
      fresh.push(c);
    }
    // Youngest first: the freshest coins are closest to their floor.
    fresh.sort((a, b) => a.firstSlot - b.firstSlot);
    scaleIns.sort((a, b) => a.firstSlot - b.firstSlot);

    const sendBuy = (c: CoinState): boolean => {
      if (orders.length >= maxOrdersPerBatch) return false;
      const size = buySize(c, BigInt(account.cash_lamports));
      if (size < MIN_BUY_LAMPORTS) return false;
      const clientId = `b${batch.seq}-${buyCount}`;
      orders.push({
        side: "buy",
        client_id: clientId,
        mint: c.mint,
        quote_lamports: size.toString(),
        max_slippage_bps: MAX_SLIPPAGE_BUY_BPS,
      });
      buyCount += 1;
      c.committed += size;
      c.scaleBuys += 1;
      c.lastScaleSlot = nowSlot;
      sentBuys.set(clientId, { mint: c.mint, quote: size });
      pendingBuyCount.set(
        c.mint,
        (pendingBuyCount.get(c.mint) ?? 0) + 1,
      );
      seenMints.add(c.mint);
      return true;
    };

    for (const c of scaleIns) {
      if (orders.length >= maxOrdersPerBatch) break;
      sendBuy(c);
    }
    // New positions only while a slot is free (positions + openers in flight).
    let openers = 0;
    for (const c of coins.values()) {
      if ((pendingBuyCount.get(c.mint) ?? 0) > 0 && !held.has(c.mint)) {
        openers += 1;
      }
    }
    for (const c of fresh) {
      if (orders.length >= maxOrdersPerBatch) break;
      if (openCount + openers >= maxOpenPositions) break;
      if (cash < MIN_BUY_LAMPORTS) break;
      if (sendBuy(c)) openers += 1;
    }
  }

  return orders;
}

// ---------------------------------------------------------------------------
// Message handling
// ---------------------------------------------------------------------------
function onHello(msg: HelloMsg): void {
  capitalLamports = BigInt(msg.capital.lamports);
  maxOpenPositions = msg.caps.max_open_positions;
  maxOrderBpsOfRealReserve = msg.caps.max_order_bps_of_real_reserve;
  maxOrdersPerBatch = msg.caps.max_orders_per_batch;
  peakEquityLamports = capitalLamports;
}

function onBatch(msg: BatchMsg): Order[] {
  batchCount += 1;
  const nowSlot = msg.slot;

  for (const ev of msg.events) {
    if (ev.event === "TradeEvent") {
      const c = getCoin(ev.mint, nowSlot);
      const price = priceOf(ev.virtual_sol_reserves, ev.virtual_token_reserves);
      notePrice(c, nowSlot, price);
      c.realSol = BigInt(ev.real_sol_reserves);
    } else if (ev.event === "CreateEvent") {
      const c = getCoin(ev.mint, nowSlot);
      const floor = priceOf(ev.virtual_sol_reserves, ev.virtual_token_reserves);
      if (floor > 0 && c.floorPrice === 0) c.floorPrice = floor;
      if (c.price === 0) c.price = floor;
    } else if (ev.event === "CompleteEvent") {
      const c = getCoin(ev.mint, nowSlot);
      c.completed = true;
    }
  }

  for (const m of msg.marks) {
    const c = getCoin(m.mint, m.slot);
    const price = priceOf(m.virtual_quote_reserves, m.virtual_token_reserves);
    notePrice(c, m.slot, price);
    c.realSol = BigInt(m.real_quote_reserves);
  }

  // Reconcile fills: a rejected/failed buy frees its committed size and its
  // in-flight slot so the mint can be retried; a filled sell clears its
  // pending sell. Looked up by client_id, so the exact sent size is freed.
  for (const f of msg.fills) {
    if (f.side === "buy") {
      const sent = sentBuys.get(f.client_id);
      if (sent) {
        sentBuys.delete(f.client_id);
        const n = (pendingBuyCount.get(f.mint) ?? 1) - 1;
        if (n <= 0) pendingBuyCount.delete(f.mint);
        else pendingBuyCount.set(f.mint, n);
        if (f.status !== "filled") {
          const c = coins.get(f.mint);
          if (c) {
            c.committed =
              c.committed > sent.quote ? c.committed - sent.quote : 0n;
            if (f.reason === "max_slippage") {
              // Price already ran past us; cool off instead of chasing it.
              c.coolUntilSlot = nowSlot + 120;
            }
          }
        }
      }
    }
    if (f.side === "sell") {
      pendingSells.delete(f.mint);
    }
  }

  if (batchCount % PRUNE_EVERY_BATCHES === 0) pruneStaleCoins(nowSlot);

  return decide(msg);
}

function main(): void {
  let buffer = "";
  process.stdin.setEncoding("utf8");
  process.stdin.on("data", (chunk: string) => {
    buffer += chunk;
    let idx = buffer.indexOf("\n");
    while (idx >= 0) {
      const line = buffer.slice(0, idx).trim();
      buffer = buffer.slice(idx + 1);
      if (line.length > 0) {
        let msg: HarnessMsg;
        try {
          msg = JSON.parse(line) as HarnessMsg;
        } catch {
          process.stderr.write(`bad json line, skipping\n`);
          idx = buffer.indexOf("\n");
          continue;
        }
        if (msg.type === "hello") {
          onHello(msg);
        } else if (msg.type === "batch") {
          const orders = onBatch(msg);
          process.stdout.write(
            JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n",
          );
        } else if (msg.type === "done") {
          process.stderr.write(
            `done reason=${msg.reason} batches=${batchCount} buys=${buyCount} sells=${sellCount} distinct_mints=${seenMints.size} cash=${msg.account.cash_lamports}\n`,
          );
          process.exit(0);
        }
      }
      idx = buffer.indexOf("\n");
    }
  });
  process.stdin.on("end", () => {
    process.exit(0);
  });
}

main();
