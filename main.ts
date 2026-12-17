// Paper-trading bot for the pump.fun replay harness (protocol agent-fun/replay/v2).
// Run by the grader as `node main.ts`: it reads one JSON line per message on stdin (hello, then one
// batch per slot, then done) and answers every batch with one reply line carrying its orders.
//
// What the dev data says (see README): after the 1.25% curve fee on each side plus the 0.000105 SOL
// transaction fee per order, buying strength loses money at every reserve level, so this bot does two
// deliberately small things:
//
//   1. Probe leg. The competition's minimum bar is a round trip of at least 0.01 SOL on each of at
//      least 20 coins. The cheapest place to do one is a coin that has gone quiet (no trade for a
//      while): its price cannot move without a trade, so the round trip costs the fees and nothing
//      else. The bot buys PROBE_LAMPORTS of such a coin and sells it on the batch its fill arrives.
//
//   2. Scalp leg. One position at a time on an active, mature coin that has dipped from its recent
//      high but is still being bought. It leaves by a profit target valued with the exact curve math
//      on the harness's own marks (reserves shifted by the bot's impact), sent with a tight slippage
//      limit so the exit either fills near the target or is rejected for free; or by a stop loss or
//      a time stop. The leg switches itself off once the run is in profit or its loss budget is spent.
//
// Deterministic: no clock, no randomness, no environment; everything is a function of the batches.

import { createInterface } from 'node:readline';

const SOL = 1_000_000_000;

// ---------------------------------------------------------------- parameters

/** Probe leg: coins to round-trip (the bar is 20; the margin covers failed transactions). */
const PROBE_TARGET = 24;
/** SOL spent per probe buy, curve fees included (the bar counts buys of at least 0.01 SOL). */
const PROBE_LAMPORTS = 10_500_000n;
/** A probe needs 1% of the real reserve to cover the buy, with a little room. */
const PROBE_MIN_RESERVE_SOL = 1.2;
/** Slots without a trade before a coin counts as quiet. */
const PROBE_QUIET_SLOTS = 150;
const PROBE_MAX_CONCURRENT = 2;
const PROBE_SLIPPAGE_BPS = 300;

/** Scalp leg: SOL per entry (also capped by 1% of the coin's real reserve). */
const SCALP_LAMPORTS = 200_000_000;
const SCALP_MIN_RESERVE_SOL = 20;
const SCALP_MAX_RESERVE_SOL = 65;
const SCALP_MIN_AGE_SLOTS = 150;
/** Activity over the last ACTIVITY_SLOTS slots. */
const ACTIVITY_SLOTS = 60;
const SCALP_MIN_TRADES = 10;
const SCALP_MIN_BUYERS = 5;
/** Entry needs the price this far under the high of the last DIP_SLOTS slots. */
const DIP_SLOTS = 150;
const SCALP_DIP = 0.1;
/** ...but not a collapse: at least this share of the all-time high. */
const SCALP_MIN_OF_PEAK = 0.5;
const SCALP_ENTRY_SLIPPAGE_BPS = 150;
/** Exit when selling now would return cost * (1 + SCALP_TAKE_PROFIT) after every fee. */
const SCALP_TAKE_PROFIT = 0.03;
const SCALP_TP_SLIPPAGE_BPS = 100;
/** Exit when selling now would return less than cost * (1 - SCALP_STOP_LOSS). */
const SCALP_STOP_LOSS = 0.1;
const SCALP_MAX_HOLD_SLOTS = 600;
const SCALP_COOLDOWN_SLOTS = 400;
const SCALP_MAX_PER_COIN = 1;
/** The scalp leg stops for good once its realised PnL is under minus this. */
const SCALP_LOSS_BUDGET_LAMPORTS = 150_000_000;
/** ...or once the whole run is this far in profit with the probes done. */
const LOCK_PROFIT_LAMPORTS = 20_000_000;

// ---------------------------------------------------------------- state

interface Tick {
  slot: number;
  buy: boolean;
  user: string;
  price: number;
}

interface Coin {
  mint: string;
  createdSlot: number;
  complete: boolean;
  /** Recorded reserves after the coin's latest trade (lamports and token base units, as floats). */
  vq: number;
  vt: number;
  rq: number;
  lastTradeSlot: number;
  peak: number;
  ticks: Tick[];
  probeDone: boolean;
  probeTries: number;
  scalps: number;
  lastScalpExitSlot: number;
}

interface Held {
  kind: 'probe' | 'scalp';
  openedSlot: number;
  costLamports: number;
}

interface Pending {
  mint: string;
  side: 'buy' | 'sell';
  kind: 'probe' | 'scalp';
}

interface MarkState {
  vq: bigint;
  vt: bigint;
}

const coins = new Map<string, Coin>();
const held = new Map<string, Held>();
const pending = new Map<string, Pending>();
let capital = 10 * SOL;
let txFee = 105_000;
let maxOpen = 5;
let maxOrders = 16;
let reserveCapBps = 100;
let firstSlot = -1;
let nextId = 1;
let probesClosed = 0;
let scalpPnl = 0;
let scalpOff = false;

const price = (c: Coin): number => (c.vt > 0 ? c.vq / c.vt : 0);

/** What selling `tokens` against reserves (vq, vt) pays after the curve fee and the tx fee. */
function sellProceeds(tokens: bigint, m: MarkState, feeBps: number): number {
  if (tokens <= 0n) return 0;
  const q = Number((tokens * m.vq) / (m.vt + tokens));
  return q - Math.ceil((q * feeBps) / 10_000) - txFee;
}

function onHello(hello: any): void {
  capital = Number(hello.capital.lamports);
  txFee = Number(hello.fees.base_fee_lamports) + Number(hello.fees.priority_fee_lamports);
  maxOpen = hello.caps.max_open_positions;
  maxOrders = hello.caps.max_orders_per_batch;
  reserveCapBps = hello.caps.max_order_bps_of_real_reserve;
}

function onEvents(events: any[]): Coin[] {
  const traded: Coin[] = [];
  for (const e of events) {
    if (e.event === 'CreateEvent') {
      coins.set(e.mint, {
        mint: e.mint,
        createdSlot: e.slot,
        complete: false,
        vq: Number(e.virtual_quote_reserves),
        vt: Number(e.virtual_token_reserves),
        rq: 0,
        lastTradeSlot: e.slot,
        peak: 0,
        ticks: [],
        probeDone: false,
        probeTries: 0,
        scalps: 0,
        lastScalpExitSlot: -1,
      });
      continue;
    }
    const c = coins.get(e.mint);
    if (c === undefined) continue;
    if (e.event === 'CompleteEvent') {
      c.complete = true;
      continue;
    }
    c.vq = Number(e.virtual_quote_reserves);
    c.vt = Number(e.virtual_token_reserves);
    c.rq = Number(e.real_quote_reserves);
    c.lastTradeSlot = e.slot;
    const p = price(c);
    if (p > c.peak) c.peak = p;
    c.ticks.push({ slot: e.slot, buy: e.is_buy === true, user: e.user, price: p });
    if (traded[traded.length - 1] !== c) traded.push(c);
  }
  for (const c of traded) {
    const cut = c.lastTradeSlot - DIP_SLOTS;
    let drop = 0;
    while (drop < c.ticks.length && c.ticks[drop].slot < cut) drop++;
    if (drop > 0) c.ticks.splice(0, drop);
  }
  return traded;
}

function onFills(fills: any[], slot: number): void {
  for (const f of fills) {
    const p = pending.get(f.client_id);
    pending.delete(f.client_id);
    const c = coins.get(f.mint);
    if (p === undefined) {
      // One of the harness's own closes (curve completed, replay ended, write-off).
      const h = held.get(f.mint);
      if (h !== undefined && h.kind === 'scalp') scalpPnl += Number(f.quote_lamports) - h.costLamports;
      held.delete(f.mint);
      continue;
    }
    if (p.side === 'buy') {
      if (f.status === 'filled') {
        held.set(f.mint, { kind: p.kind, openedSlot: f.slot, costLamports: Number(f.quote_lamports) + txFee });
      } else if (p.kind === 'scalp' && f.status === 'failed') {
        scalpPnl -= txFee;
      }
      continue;
    }
    if (f.status !== 'filled') continue; // the position is still there: the next batch sells again
    const h = held.get(f.mint);
    held.delete(f.mint);
    if (p.kind === 'probe') {
      probesClosed++;
      if (c !== undefined) c.probeDone = true;
    } else {
      if (h !== undefined) scalpPnl += Number(f.quote_lamports) - txFee - h.costLamports;
      if (c !== undefined) c.lastScalpExitSlot = slot;
    }
  }
  if (scalpPnl <= -SCALP_LOSS_BUDGET_LAMPORTS) scalpOff = true;
}

function scalpSignal(c: Coin, slot: number): boolean {
  if (c.complete || c.scalps >= SCALP_MAX_PER_COIN) return false;
  if (c.lastScalpExitSlot >= 0 && slot - c.lastScalpExitSlot < SCALP_COOLDOWN_SLOTS) return false;
  const reserve = c.rq / SOL;
  if (reserve < SCALP_MIN_RESERVE_SOL || reserve > SCALP_MAX_RESERVE_SOL) return false;
  if (slot - c.createdSlot < SCALP_MIN_AGE_SLOTS) return false;
  const p = price(c);
  if (p < c.peak * SCALP_MIN_OF_PEAK) return false;
  let high = 0;
  let trades = 0;
  const buyers = new Set<string>();
  for (const t of c.ticks) {
    if (t.price > high) high = t.price;
    if (t.slot > slot - ACTIVITY_SLOTS) {
      trades++;
      if (t.buy) buyers.add(t.user);
    }
  }
  if (trades < SCALP_MIN_TRADES || buyers.size < SCALP_MIN_BUYERS) return false;
  if (p > high * (1 - SCALP_DIP)) return false;
  // The dip has to be met by buying: the coin's last trade of this slot is a buy.
  return c.ticks[c.ticks.length - 1].buy;
}

function onBatch(batch: any): any[] {
  const slot: number = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  onFills(batch.fills, slot);
  const traded = onEvents(batch.events);

  const cash = Number(batch.account.cash_lamports);
  const marks = new Map<string, MarkState>();
  for (const m of batch.marks) marks.set(m.mint, { vq: BigInt(m.virtual_quote_reserves), vt: BigInt(m.virtual_token_reserves) });

  const orders: any[] = [];
  const committed = new Set<string>();
  const selling = new Set<string>();
  let probesOpen = 0;
  let scalpOpen = false;
  let costHeld = 0;
  for (const p of pending.values()) {
    if (p.side === 'buy') {
      committed.add(p.mint);
      if (p.kind === 'probe') probesOpen++;
      else scalpOpen = true;
    } else selling.add(p.mint);
  }

  // Exits first.
  for (const pos of batch.account.positions) {
    const tokens = BigInt(pos.token_amount);
    if (tokens <= 0n) continue;
    committed.add(pos.mint);
    costHeld += Number(pos.cost_lamports);
    let h = held.get(pos.mint);
    if (h === undefined) {
      h = { kind: 'probe', openedSlot: slot, costLamports: Number(pos.cost_lamports) + txFee };
      held.set(pos.mint, h);
    }
    if (h.kind === 'probe') probesOpen++;
    else scalpOpen = true;
    const c = coins.get(pos.mint);
    if (selling.has(pos.mint) || c === undefined || c.complete || orders.length >= maxOrders) continue;
    let slippage = -1;
    if (h.kind === 'probe') {
      slippage = 10_000;
    } else {
      const mark = marks.get(pos.mint);
      const value = mark === undefined ? 0 : sellProceeds(tokens, mark, 125);
      if (mark !== undefined && value >= h.costLamports * (1 + SCALP_TAKE_PROFIT)) slippage = SCALP_TP_SLIPPAGE_BPS;
      else if (mark !== undefined && value <= h.costLamports * (1 - SCALP_STOP_LOSS)) slippage = 10_000;
      else if (slot - h.openedSlot >= SCALP_MAX_HOLD_SLOTS) slippage = 10_000;
    }
    if (slippage < 0) continue;
    const id = `s${nextId++}`;
    orders.push({ side: 'sell', client_id: id, mint: pos.mint, token_amount: tokens.toString(), max_slippage_bps: slippage });
    pending.set(id, { mint: pos.mint, side: 'sell', kind: h.kind });
  }

  let free = cash - txFee * (pending.size + 2);
  const profit = cash + costHeld - capital;
  const probesLeft = PROBE_TARGET - probesClosed - probesOpen;

  // Scalp entry: at most one position, on a coin that traded in this slot.
  if (!scalpOff && !scalpOpen && !(probesLeft <= 0 && profit >= LOCK_PROFIT_LAMPORTS) && committed.size < maxOpen) {
    for (const c of traded) {
      if (committed.has(c.mint) || !scalpSignal(c, slot)) continue;
      const cap = Math.floor((c.rq * reserveCapBps) / 10_000);
      const amount = Math.min(SCALP_LAMPORTS, cap - 1000);
      if (amount < SCALP_LAMPORTS / 4 || amount + txFee > free || orders.length >= maxOrders) continue;
      const id = `b${nextId++}`;
      orders.push({ side: 'buy', client_id: id, mint: c.mint, quote_lamports: String(amount), max_slippage_bps: SCALP_ENTRY_SLIPPAGE_BPS });
      pending.set(id, { mint: c.mint, side: 'buy', kind: 'scalp' });
      committed.add(c.mint);
      c.scalps++;
      free -= amount + txFee;
      break;
    }
  }

  // Probe entry: the quietest coin that can take the buy. One slot of the cap stays free for a scalp.
  if (probesLeft > 0 && probesOpen < PROBE_MAX_CONCURRENT && committed.size < maxOpen - 1 && orders.length < maxOrders) {
    const elapsed = slot - firstSlot;
    const quiet = elapsed > 30_000 ? 15 : elapsed > 15_000 ? 50 : PROBE_QUIET_SLOTS;
    let best: Coin | null = null;
    for (const c of coins.values()) {
      if (c.complete || c.probeDone || c.probeTries >= 3 || committed.has(c.mint)) continue;
      if (c.rq < PROBE_MIN_RESERVE_SOL * SOL || slot - c.lastTradeSlot < quiet) continue;
      if (best === null || c.lastTradeSlot < best.lastTradeSlot || (c.lastTradeSlot === best.lastTradeSlot && c.mint < best.mint)) best = c;
    }
    if (best !== null && Number(PROBE_LAMPORTS) + txFee <= free) {
      const id = `p${nextId++}`;
      orders.push({ side: 'buy', client_id: id, mint: best.mint, quote_lamports: PROBE_LAMPORTS.toString(), max_slippage_bps: PROBE_SLIPPAGE_BPS });
      pending.set(id, { mint: best.mint, side: 'buy', kind: 'probe' });
      best.probeTries++;
    }
  }
  return orders;
}

// ---------------------------------------------------------------- the wire

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on('line', (line: string) => {
  if (line.trim() === '') return;
  const msg = JSON.parse(line);
  if (msg.type === 'hello') {
    onHello(msg);
  } else if (msg.type === 'batch') {
    const orders = onBatch(msg);
    process.stdout.write(`${JSON.stringify({ type: 'reply', seq: msg.seq, orders })}\n`);
  } else if (msg.type === 'done') {
    rl.close();
  }
});
