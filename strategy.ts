// Risk-first completion-run strategy for the agent-fun/replay/v2 pump.fun replay
// (10 SOL paper capital, at most 5 open positions, buys capped at 1% of a curve's real
// SOL reserve per reply, 2-slot fill latency, 95+30 bps curve fees plus a fixed tx fee
// per order; a position left open at a curve's CompleteEvent or at the end of the data
// is closed by the harness at the curve's final reserves).
//
// Idea, stated plainly: most pump.fun curves die, and every entry family we measured on
// the kit's dev window (launch sniping, dip buying, generic momentum) lost money after
// fees. The one cohort with a positive after-fee mean was curves that had already
// demonstrated broad, sustained buying by reaching roughly 50 SOL of real reserves
// (about 59% of the way to the ~85 SOL completion point in reserve terms): in the dev
// window, 8 of the 29 non-instant curves that crossed 50 SOL went on to complete, and
// a take-profit/stop-loss exit from the crossing point averaged positive after fees.
// This bot therefore waits for that crossing and buys once, at the crossing batch only:
//
//   entry (all must hold on the first batch where real reserves reach 50 SOL):
//     - curve age at most 700 slots (slow grinds to 50 SOL rarely complete),
//     - at least 50 distinct buyers cumulatively, and no single wallet above 35% of
//       cumulative buy SOL (broad tape, not one wallet's exit liquidity),
//     - net inflow (buys minus sells) over the last 50 slots at least +3 SOL,
//     - the creator has not sold yet.
//   size: target 0.6 SOL, capped by the reply size cap (97% of it, for safety), by a
//     3 SOL total-exposure cap, and by a 1 SOL cash-reserve floor. At most 4 main
//     positions at once (the fifth slot stays free for guardrail probes and exits).
//
// Exits (checked every batch on liquidation value net of curve and tx fees):
//   stop loss -18% of cost, take profit +35%, trailing stop (arms at +12%, gives back
//   18% from the peak), time stop after 1500 slots, flow fade (net inflow over the last
//   40 slots below -2 SOL), and creator-sells-while-held. Above 65 SOL of real reserves
//   the trailing, fade and time exits are suspended (completion is near; only the stop
//   loss, take profit and creator-sale exits remain), because dev-window completers
//   routinely dipped mid-run. A completing curve is closed by the harness at its final
//   reserves regardless.
//
// Guardrails and kill-switches:
//   - The competition requires at least 20 coins with a closed round trip of at least
//     0.01 SOL. Pacing probes guarantee this on a fresh 6-hour window: whenever the
//     count of coins with at least 0.01 SOL of filled buys lags a linear pace toward
//     23 coins over 21,600 seconds of block time, the bot round-trips 0.0105 SOL on
//     the calmest tape trading that batch (most trades in the last 20 slots with net
//     flow closest to zero), selling as soon as the buy fills. On the dev window the
//     full probe programme cost about 0.02 SOL.
//   - Equity kill-switches: new main entries stop permanently if estimated equity
//     falls below 80% of starting capital, and pause while equity is more than 12%
//     below its peak (resuming only after it recovers to within 5% of the peak).
//     Probes are exempt (they are cheaper than non-compliance), as are all exits.
//   - Orders never exceed hello.caps.max_orders_per_batch or the per-mint reply size
//     cap, and cash is checked against free cash including pending orders and tx fees.
//
// Determinism: a pure function of the hello and batches (no clock, no randomness, no
// I/O; block_time from the events themselves is used only for probe pacing). Map/Set
// iteration follows insertion order from the batch stream, so both graded executions
// produce byte-identical action logs.

import type { Batch, Bot, BotState, OrderInput, Pubkey } from './vendor/makefun-bot.ts';

/** Strategy constants. Amounts in SOL unless named otherwise. */
export const P = {
  /** Real-reserve level (SOL) whose first crossing triggers the entry check. */
  entryRqSol: 50,
  maxEntryAgeSlots: 700,
  minBuyersCum: 50,
  /** Largest single wallet's share of cumulative buy SOL allowed at entry. */
  maxTopBuyerShare: 0.35,
  flowWindowSlots: 50,
  minNetFlowSol: 3,
  /** Target size per main position; the reply size cap binds first in practice. */
  stakeSol: 0.6,
  minBuySol: 0.02,
  maxExposureSol: 3,
  cashReserveSol: 1,
  maxMainPositions: 4,
  /** Exits, as fractions of cost / peak value. */
  stopLoss: 0.18,
  takeProfit: 0.35,
  trailArm: 0.12,
  trailGiveback: 0.18,
  maxHoldSlots: 1500,
  fadeWindowSlots: 40,
  fadeNetSol: 2,
  /** Above this real-reserve level, trail/fade/time exits are suspended. */
  rideRqSol: 65,
  buySlippageBps: 1500,
  sellSlippageBps: 10_000,
  /** Equity kill-switches (fractions of starting capital / peak equity). */
  killEquityFraction: 0.8,
  pauseBelowPeakFraction: 0.88,
  resumeAtPeakFraction: 0.95,
  /** Guardrail probes. */
  probeSol: 0.0105,
  probeTargetCoins: 23,
  probePaceSecs: 21_600, // the final window is 6 hours
  probeMinRqSol: 4,
  probeMaxRqSol: 70,
  /** Tape kept per mint (slots) for flow features. */
  tapeKeepSlots: 300,
} as const;

const LAMPORTS = 1e9; // lamports per SOL, only for float feature math
const CURVE_FEE_FRACTION = 0.0125; // 95 bps protocol + 30 bps creator, fallback rates

interface TapeTrade { slot: number; buy: boolean; sol: number; }
interface Tape {
  createdSlot: number | null;
  creator: string | null;
  recentTrades: TapeTrade[]; // last tapeKeepSlots of recorded trades
  buyersCum: Set<string>;
  buySolByUserCum: Map<string, number>;
  buySolCum: number;
  creatorSold: boolean;
  crossedEntryRq: boolean;
}

interface HeldMain {
  openedSlot: number;
  peakValueSol: number;
  investedSol: number; // SOL sent in buys for this position (target sizes, fees included)
  buysSent: number;
  exiting: boolean;
  filled: boolean;
  creatorSoldAtOpen: boolean;
}

export function createStrategy(): Bot {
  const tapes = new Map<Pubkey, Tape>();
  const held = new Map<Pubkey, HeldMain>();
  /** Probe round trips in flight: mint -> sell already sent? */
  const probes = new Map<Pubkey, boolean>();
  /** Filled buy SOL (fees included) per mint, for guardrail pacing. */
  const filledBuySolByMint = new Map<Pubkey, number>();
  let firstBlockTime: number | null = null;
  let lastBlockTime: number | null = null;
  let peakEquitySol = 0;
  let entriesKilled = false;
  let entriesPaused = false;

  const tapeOf = (mint: Pubkey): Tape => {
    let t = tapes.get(mint);
    if (t === undefined) {
      t = {
        createdSlot: null, creator: null, recentTrades: [],
        buyersCum: new Set(), buySolByUserCum: new Map(), buySolCum: 0,
        creatorSold: false, crossedEntryRq: false,
      };
      tapes.set(mint, t);
    }
    return t;
  };

  /** Net recorded SOL (buys minus sells) over the last w slots of a tape. */
  const netFlowSol = (t: Tape, now: number, w: number): number => {
    let net = 0;
    for (let i = t.recentTrades.length - 1; i >= 0; i--) {
      const tr = t.recentTrades[i]!;
      if (tr.slot <= now - w) break;
      net += tr.buy ? tr.sol : -tr.sol;
    }
    return net;
  };

  return {
    onBatch(state: BotState, batch: Batch): OrderInput[] {
      const now = batch.slot;
      const cap = state.hello.caps.max_orders_per_batch;
      const txSol = Number(state.txFeeLamports()) / LAMPORTS;
      const startSol = Number(state.hello.capital.lamports) / LAMPORTS;
      const orders: OrderInput[] = [];

      // ---- fills landing this batch: guardrail accounting
      for (const f of batch.fills) {
        if (f.status !== 'filled' || f.client_id.startsWith('_')) continue;
        if (f.side === 'buy') {
          const q = Number(f.quote_lamports) / LAMPORTS;
          filledBuySolByMint.set(f.mint, (filledBuySolByMint.get(f.mint) ?? 0) + q);
        }
      }

      // ---- ingest this batch's events into per-mint tapes
      const traded = new Set<Pubkey>();
      for (const e of batch.events) {
        if (e.block_time !== null) {
          if (firstBlockTime === null) firstBlockTime = e.block_time;
          if (lastBlockTime === null || e.block_time > lastBlockTime) lastBlockTime = e.block_time;
        }
        if (e.event === 'CreateEvent') {
          const t = tapeOf(e.mint);
          t.createdSlot = e.slot;
          t.creator = e.creator;
        } else if (e.event === 'TradeEvent') {
          const t = tapeOf(e.mint);
          const sol = Number(e.sol_amount) / LAMPORTS;
          const tr = { slot: e.slot, buy: e.is_buy, sol };
          t.recentTrades.push(tr);
          traded.add(e.mint);
          if (e.is_buy) {
            t.buyersCum.add(e.user);
            t.buySolByUserCum.set(e.user, (t.buySolByUserCum.get(e.user) ?? 0) + sol);
            t.buySolCum += sol;
          } else if (t.creator !== null && e.user === t.creator) {
            t.creatorSold = true;
          }
        }
      }
      for (const mint of traded) {
        const t = tapes.get(mint)!;
        let cut = 0;
        while (cut < t.recentTrades.length && t.recentTrades[cut]!.slot <= now - P.tapeKeepSlots) cut++;
        if (cut > 0) t.recentTrades.splice(0, cut);
      }

      const marks = new Map(batch.marks.map((m) => [m.mint, m] as const));
      const pendingByMint = new Map<Pubkey, { buy: boolean; sell: boolean }>();
      for (const po of state.pending.values()) {
        const e = pendingByMint.get(po.order.mint) ?? { buy: false, sell: false };
        if (po.order.side === 'buy') e.buy = true; else e.sell = true;
        pendingByMint.set(po.order.mint, e);
      }

      /** Liquidation value of a held position in SOL, curve and tx fees deducted. */
      const liquidationSol = (mint: Pubkey): number => {
        const pos = state.positions.get(mint);
        const curve = state.curves.get(mint);
        if (pos === undefined || curve === undefined) return 0;
        const mk = marks.get(mint);
        const vq = mk ? Number(mk.virtual_quote_reserves) : Number(curve.virtual_quote_reserves);
        const vt = mk ? Number(mk.virtual_token_reserves) : Number(curve.virtual_token_reserves);
        const rq = mk ? Number(mk.real_quote_reserves) : Number(curve.real_quote_reserves);
        const tokens = Number(pos.token_amount);
        let q = (tokens * vq) / (vt + tokens);
        if (q > rq) q = rq;
        return q * (1 - CURVE_FEE_FRACTION) / LAMPORTS - txSol;
      };

      // ---- equity kill-switch state
      let equitySol = Number(state.cash) / LAMPORTS;
      for (const mint of state.positions.keys()) equitySol += Math.max(0, liquidationSol(mint));
      if (equitySol > peakEquitySol) peakEquitySol = equitySol;
      if (equitySol < startSol * P.killEquityFraction) entriesKilled = true;
      if (!entriesPaused && peakEquitySol > 0 && equitySol < peakEquitySol * P.pauseBelowPeakFraction) entriesPaused = true;
      if (entriesPaused && peakEquitySol > 0 && equitySol >= peakEquitySol * P.resumeAtPeakFraction) entriesPaused = false;
      const entriesOpen = !entriesKilled && !entriesPaused;

      // ---- exits first, so freed slots and cash are visible below
      for (const [mint, h] of [...held]) {
        const pos = state.positions.get(mint);
        if (pos === undefined) {
          if (!pendingByMint.has(mint)) held.delete(mint);
          continue;
        }
        h.filled = true;
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete) continue;
        const t = tapeOf(mint);
        const valueSol = liquidationSol(mint);
        const costSol = Number(pos.cost_lamports) / LAMPORTS + txSol * h.buysSent;
        if (valueSol > h.peakValueSol) h.peakValueSol = valueSol;
        const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
        const riding = rqSol >= P.rideRqSol;
        let exit = h.exiting;
        if (!exit && costSol > 0 && valueSol < costSol * (1 - P.stopLoss)) exit = true;
        if (!exit && costSol > 0 && valueSol >= costSol * (1 + P.takeProfit)) exit = true;
        if (!exit && !riding && h.peakValueSol >= costSol * (1 + P.trailArm) && valueSol < h.peakValueSol * (1 - P.trailGiveback)) exit = true;
        if (!exit && !riding && netFlowSol(t, now, P.fadeWindowSlots) < -P.fadeNetSol) exit = true;
        if (!exit && t.creatorSold && !h.creatorSoldAtOpen) exit = true;
        if (!exit && !riding && now - h.openedSlot > P.maxHoldSlots) exit = true;
        if (!exit) continue;
        h.exiting = true;
        if (pendingByMint.get(mint)?.sell) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: pos.token_amount, max_slippage_bps: P.sellSlippageBps });
      }

      // ---- probe exits: sell each probe in full as soon as its buy has landed
      for (const [mint] of [...probes]) {
        if (!state.positions.has(mint)) {
          if (!pendingByMint.has(mint)) probes.delete(mint);
          continue;
        }
        const curve = state.curves.get(mint);
        if (curve === undefined || curve.complete || pendingByMint.has(mint)) continue;
        if (orders.length >= cap) break;
        orders.push({ side: 'sell', mint, token_amount: state.positions.get(mint)!.token_amount, max_slippage_bps: P.sellSlippageBps });
        probes.set(mint, true);
      }

      // ---- entries: the completion-run crossing check, once per mint
      let freeSol = Number(state.freeCashLamports()) / LAMPORTS - txSol * orders.length;
      let slotsLeft = state.hello.caps.max_open_positions - state.committedPositionCount();
      let mainLeft = P.maxMainPositions - held.size;
      let exposureSol = 0;
      for (const [mint, h] of held) {
        exposureSol += Math.max(h.investedSol, Number(state.positions.get(mint)?.cost_lamports ?? 0n) / LAMPORTS);
      }
      if (entriesOpen) {
        for (const mint of traded) {
          if (orders.length >= cap) break;
          const t = tapes.get(mint)!;
          const curve = state.curves.get(mint);
          if (curve === undefined || curve.complete || t.createdSlot === null) continue;
          const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
          const crossingNow = !t.crossedEntryRq && rqSol >= P.entryRqSol;
          if (rqSol >= P.entryRqSol) t.crossedEntryRq = true;
          if (!crossingNow) continue;
          if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
          if (slotsLeft <= 0 || mainLeft <= 0) continue;
          if (now - t.createdSlot > P.maxEntryAgeSlots) continue;
          if (t.creatorSold) continue;
          if (t.buyersCum.size < P.minBuyersCum) continue;
          let topSol = 0;
          for (const v of t.buySolByUserCum.values()) if (v > topSol) topSol = v;
          if (t.buySolCum <= 0 || topSol / t.buySolCum > P.maxTopBuyerShare) continue;
          if (netFlowSol(t, now, P.flowWindowSlots) < P.minNetFlowSol) continue;
          const sizeCapSol = Number(state.maxBuyLamports(mint)) / LAMPORTS;
          const amountSol = Math.min(P.stakeSol, sizeCapSol * 0.97, P.maxExposureSol - exposureSol, freeSol - txSol - P.cashReserveSol);
          if (amountSol < P.minBuySol) continue;
          orders.push({ side: 'buy', mint, quote_lamports: BigInt(Math.floor(amountSol * LAMPORTS)), max_slippage_bps: P.buySlippageBps });
          pendingByMint.set(mint, { buy: true, sell: false });
          held.set(mint, { openedSlot: now, peakValueSol: 0, investedSol: amountSol, buysSent: 1, exiting: false, filled: false, creatorSoldAtOpen: t.creatorSold });
          freeSol -= amountSol + txSol;
          exposureSol += amountSol;
          slotsLeft -= 1;
          mainLeft -= 1;
        }
      } else {
        // Still record crossings so a paused/killed bot does not chase stale crossings on resume.
        for (const mint of traded) {
          const curve = state.curves.get(mint);
          if (curve !== undefined && Number(curve.real_quote_reserves) / LAMPORTS >= P.entryRqSol) tapeOf(mint).crossedEntryRq = true;
        }
      }

      // ---- guardrail probes, paced toward the target over an assumed 6-hour window
      if (firstBlockTime !== null && lastBlockTime !== null && slotsLeft > 0 && probes.size === 0 && orders.length < cap) {
        const pace = Math.min(1, (lastBlockTime - firstBlockTime) / P.probePaceSecs);
        const needed = Math.ceil(P.probeTargetCoins * pace);
        let have = 0;
        for (const v of filledBuySolByMint.values()) if (v >= 0.01) have++;
        if (have < needed) {
          let bestMint: Pubkey | null = null;
          let bestScore = Infinity;
          for (const mint of traded) {
            if (held.has(mint) || probes.has(mint) || pendingByMint.has(mint) || state.positions.has(mint)) continue;
            if ((filledBuySolByMint.get(mint) ?? 0) >= 0.01) continue;
            const curve = state.curves.get(mint);
            if (curve === undefined || curve.complete) continue;
            const rqSol = Number(curve.real_quote_reserves) / LAMPORTS;
            if (rqSol < P.probeMinRqSol || rqSol > P.probeMaxRqSol) continue;
            if (Number(state.maxBuyLamports(mint)) / LAMPORTS < P.probeSol * 1.3) continue;
            const t = tapeOf(mint);
            let trades20 = 0, net20 = 0, gross20 = 0;
            for (let i = t.recentTrades.length - 1; i >= 0; i--) {
              const tr = t.recentTrades[i]!;
              if (tr.slot <= now - 20) break;
              trades20 += 1;
              gross20 += tr.sol;
              net20 += tr.buy ? tr.sol : -tr.sol;
            }
            if (trades20 < 2) continue;
            const score = gross20 > 0 ? Math.abs(net20) / gross20 : 9;
            if (score < bestScore) { bestScore = score; bestMint = mint; }
          }
          if (bestMint !== null && freeSol >= P.probeSol + txSol + 0.05) {
            orders.push({ side: 'buy', mint: bestMint, quote_lamports: BigInt(Math.floor(P.probeSol * LAMPORTS)), max_slippage_bps: P.buySlippageBps });
            probes.set(bestMint, false);
            freeSol -= P.probeSol + txSol;
            slotsLeft -= 1;
          }
        }
      }
      return orders;
    },
  };
}
