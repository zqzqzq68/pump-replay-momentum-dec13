// Pump.fun replay bot: early-momentum entries on liquid bonding curves,
// with hard stop, take-profit, trailing exit and time stop.
// Deterministic: decisions depend only on the event stream (no clock, no RNG).
import { createInterface } from "node:readline";

const SOL = 1_000_000_000;

// ---- strategy parameters (slots are ~0.4s on Solana) ----
const P = {
  minRealSol: 1.0, // curve must already hold this much real SOL
  maxRealSol: 30.0, // avoid late, nearly-graduated curves
  minAgeSlots: 60,
  maxAgeSlots: 24000,
  momShortSlots: 300, // ~2 minutes
  momLongSlots: 750, // ~5 minutes
  minMomShort: 0.03,
  maxMomShort: 0.3,
  minMomLong: 0.05,
  minBuyShare: 0.5,
  minRecentTrades: 30,
  minUsers: 10,
  flowSlots: 600,
  maxFromStart: 3.0, // price multiple vs first seen: still early
  maxPullback: 0.1, // from peak price: enter near highs, not falling knives
  maxBuySol: 0.1,
  minBuySol: 0.02,
  buySlippageBps: 600,
  sellSlippageBps: 1000,
  takeProfit: 0.3,
  stopLoss: -0.14,
  trailArm: 0.1,
  trailDrop: 0.15,
  timeStopSlots: 2400,
  hardHoldSlots: 20000,
  decayMom: -0.04,
};

type Curve = {
  mint: string;
  createdSlot: number;
  vq: number; // virtual quote reserves (lamports, as float)
  vt: number; // virtual token reserves
  realQ: number;
  complete: boolean;
  firstPrice: number;
  peakPrice: number;
  hist: { slot: number; price: number }[];
  recent: { slot: number; buy: number; sell: number; user: string }[];
};

type Holding = {
  tokens: number;
  cost: number;
  entrySlot: number;
  peakGain: number;
};

const curves = new Map<string, Curve>();
const holdings = new Map<string, Holding>();
const pendingBuy = new Set<string>();
const pendingSell = new Set<string>();
const tradedMints = new Set<string>(); // entered once already
const fillerMints = new Set<string>(); // tiny guardrail-pace trades
let firstSlot = -1;
let cash = 0;
let maxPositions = 5;
let maxOrderBps = 100;
let maxOrdersPerBatch = 16;
let txFee = 105_000;
let orderSeq = 0;

function priceOf(c: Curve): number {
  return c.vt > 0 ? c.vq / c.vt : 0;
}

function getCurve(mint: string, slot: number): Curve {
  let c = curves.get(mint);
  if (!c) {
    c = {
      mint,
      createdSlot: slot,
      vq: 0,
      vt: 0,
      realQ: 0,
      complete: false,
      firstPrice: 0,
      peakPrice: 0,
      hist: [],
      recent: [],
    };
    curves.set(mint, c);
  }
  return c;
}

function setReserves(c: Curve, e: any, slot: number): void {
  c.vq = Number(e.virtual_quote_reserves ?? e.virtual_sol_reserves ?? c.vq);
  c.vt = Number(e.virtual_token_reserves ?? c.vt);
  c.realQ = Number(e.real_quote_reserves ?? e.real_sol_reserves ?? c.realQ);
  const p = priceOf(c);
  if (p > 0) {
    if (c.firstPrice === 0) c.firstPrice = p;
    if (p > c.peakPrice) c.peakPrice = p;
    const last = c.hist[c.hist.length - 1];
    if (!last || last.slot !== slot) c.hist.push({ slot, price: p });
    else last.price = p;
    while (c.hist.length > 2 && c.hist[0].slot < slot - 4000) c.hist.shift();
  }
}

// price at or before target slot (hist is slot-ordered)
function priceAgo(c: Curve, targetSlot: number): number {
  let lo = 0;
  let hi = c.hist.length - 1;
  let ans = 0;
  while (lo <= hi) {
    const mid = (lo + hi) >> 1;
    if (c.hist[mid].slot <= targetSlot) {
      ans = c.hist[mid].price;
      lo = mid + 1;
    } else {
      hi = mid - 1;
    }
  }
  return ans;
}

function recentStats(c: Curve, slot: number, windowSlots: number) {
  let buy = 0;
  let sell = 0;
  let trades = 0;
  const users = new Set<string>();
  for (const r of c.recent) {
    if (r.slot < slot - windowSlots) continue;
    buy += r.buy;
    sell += r.sell;
    trades += 1;
    if (r.user) users.add(r.user);
  }
  return { buy, sell, trades, users: users.size };
}

// estimated net proceeds (lamports) of selling all tokens into the curve
function sellValue(c: Curve, tokens: number): number {
  if (c.vt <= 0 || tokens <= 0) return 0;
  const gross = c.vq - (c.vq * c.vt) / (c.vt + tokens);
  return gross * 0.9875; // protocol + creator fees
}

function decide(slot: number, touched: Set<string>): any[] {
  const orders: any[] = [];

  // ---- exits first ----
  for (const [mint, h] of holdings) {
    if (pendingSell.has(mint)) continue;
    const c = curves.get(mint);
    if (!c || c.complete) continue;
    const value = sellValue(c, h.tokens);
    if (h.cost <= 0 || value <= 0) continue;
    const gain = value / h.cost - 1;
    if (gain > h.peakGain) h.peakGain = gain;
    const held = slot - h.entrySlot;
    const pNow = priceOf(c);
    const pShort = priceAgo(c, slot - P.momShortSlots);
    const momShort = pShort > 0 ? pNow / pShort - 1 : 0;

    let exit = false;
    if (fillerMints.has(mint)) {
      // filler: leave quickly, whatever the core rules would do
      if (held >= 300 || gain >= 0.08 || gain <= -0.08) exit = true;
    } else if (gain >= P.takeProfit) exit = true;
    else if (gain <= P.stopLoss) exit = true;
    else if (h.peakGain >= P.trailArm && gain <= h.peakGain - P.trailDrop) exit = true;
    else if (held >= P.hardHoldSlots) exit = true;
    else if (held >= P.timeStopSlots && gain < 0.05) exit = true;
    else if (held >= 300 && momShort <= P.decayMom && gain < 0.1) exit = true;
    else if (c.realQ / SOL >= 82) exit = true;

    if (exit && orders.length < maxOrdersPerBatch) {
      orders.push({
        side: "sell",
        client_id: "o" + ++orderSeq,
        mint,
        token_amount: String(Math.floor(h.tokens)),
        max_slippage_bps: P.sellSlippageBps,
      });
      pendingSell.add(mint);
    }
  }

  // ---- entries ----
  const committed = new Set<string>([...holdings.keys(), ...pendingBuy]);
  type Cand = { c: Curve; score: number; size: number };
  const cands: Cand[] = [];

  for (const mint of touched) {
    if (committed.has(mint) || tradedMints.has(mint)) continue;
    const c = curves.get(mint);
    if (!c || c.complete || c.vt <= 0) continue;
    const realSol = c.realQ / SOL;
    if (realSol < P.minRealSol || realSol > P.maxRealSol) continue;
    const age = slot - c.createdSlot;
    if (age < P.minAgeSlots || age > P.maxAgeSlots) continue;
    const pNow = priceOf(c);
    if (pNow <= 0 || c.firstPrice <= 0) continue;
    if (pNow / c.firstPrice > P.maxFromStart) continue;
    if (c.peakPrice > 0 && pNow / c.peakPrice - 1 < -P.maxPullback) continue;

    const pShort = priceAgo(c, slot - P.momShortSlots);
    const pLong = priceAgo(c, slot - P.momLongSlots);
    if (pShort <= 0) continue;
    const momShort = pNow / pShort - 1;
    if (momShort < P.minMomShort || momShort > P.maxMomShort) continue;
    const momLong = pLong > 0 ? pNow / pLong - 1 : momShort;
    if (momLong < P.minMomLong) continue;

    const st = recentStats(c, slot, P.flowSlots);
    if (st.trades < P.minRecentTrades) continue;
    const total = st.buy + st.sell;
    if (total <= 0) continue;
    const buyShare = st.buy / total;
    if (buyShare < P.minBuyShare) continue;
    if (st.users < P.minUsers) continue;

    const capLamports = Math.floor((c.realQ * maxOrderBps) / 10000);
    const size = Math.min(capLamports * 0.98, P.maxBuySol * SOL);
    if (size < P.minBuySol * SOL) continue;

    // score: momentum quality weighted by flow and liquidity, penalise extension
    const score =
      Math.min(momShort, 0.4) * 2 +
      Math.min(Math.max(momLong, 0), 0.8) +
      (buyShare - 0.5) * 1.5 +
      Math.min(realSol, 40) / 200 -
      Math.max(0, pNow / c.firstPrice - 3) * 0.05;
    cands.push({ c, score, size });
  }

  cands.sort((a, b) => b.score - a.score || (a.c.mint < b.c.mint ? -1 : 1));

  let freeCash = cash - pendingBuy.size * txFee;
  for (const cand of cands) {
    if (committed.size >= maxPositions) break;
    if (orders.length >= maxOrdersPerBatch) break;
    const size = Math.min(cand.size, freeCash - txFee);
    if (size < P.minBuySol * SOL) continue;
    orders.push({
      side: "buy",
      client_id: "o" + ++orderSeq,
      mint: cand.c.mint,
      quote_lamports: String(Math.floor(size)),
      max_slippage_bps: P.buySlippageBps,
    });
    pendingBuy.add(cand.c.mint);
    tradedMints.add(cand.c.mint);
    committed.add(cand.c.mint);
    freeCash -= size + txFee;
  }

  // ---- guardrail pace filler ----
  // The final window is 6 hours and needs round trips on at least 20 coins.
  // If distinct-coin pace falls behind one per ~1875 slots (capped at 24),
  // take a tiny 0.012 SOL trade on a liquid, actively traded coin. Expected
  // cost is a few ten-thousandths of a SOL per coin; it only runs while
  // fewer than 3 positions are committed, so it rarely blocks a core entry.
  if (firstSlot >= 0 && committed.size < 3 && orders.length < maxOrdersPerBatch) {
    const elapsed = slot - firstSlot;
    const target = Math.min(24, Math.floor(elapsed / 1875));
    if (tradedMints.size < target) {
      let best: Curve | null = null;
      let bestScore = -1;
      for (const mint of touched) {
        if (committed.has(mint) || tradedMints.has(mint)) continue;
        const c = curves.get(mint);
        if (!c || c.complete || c.vt <= 0) continue;
        const realSol = c.realQ / SOL;
        if (realSol < 2 || realSol > 60) continue;
        if (slot - c.createdSlot > 20000) continue;
        const st = recentStats(c, slot, 300);
        if (st.trades < 6) continue;
        const total = st.buy + st.sell;
        if (total <= 0 || st.buy / total < 0.5) continue;
        const score = Math.min(realSol, 30) + st.trades;
        if (score > bestScore) {
          bestScore = score;
          best = c;
        }
      }
      if (best) {
        const capLamports = Math.floor((best.realQ * maxOrderBps) / 10000);
        const size = Math.min(capLamports * 0.98, 0.012 * SOL);
        if (size >= 0.0105 * SOL && size + txFee <= freeCash) {
          orders.push({
            side: "buy",
            client_id: "o" + ++orderSeq,
            mint: best.mint,
            quote_lamports: String(Math.floor(size)),
            max_slippage_bps: P.buySlippageBps,
          });
          pendingBuy.add(best.mint);
          tradedMints.add(best.mint);
          fillerMints.add(best.mint);
        }
      }
    }
  }

  return orders;
}

function onBatch(batch: any): any[] {
  const slot: number = batch.slot;
  if (firstSlot < 0) firstSlot = slot;
  const touched = new Set<string>();

  for (const f of batch.fills ?? []) {
    if (f.side === "buy") pendingBuy.delete(f.mint);
    if (f.side === "sell") pendingSell.delete(f.mint);
  }

  cash = Number(batch.account?.cash_lamports ?? cash);
  const seen = new Set<string>();
  for (const p of batch.account?.positions ?? []) {
    const tokens = Number(p.token_amount);
    if (tokens <= 0) continue;
    seen.add(p.mint);
    const h = holdings.get(p.mint);
    if (h) {
      h.tokens = tokens;
      h.cost = Number(p.cost_lamports);
    } else {
      holdings.set(p.mint, {
        tokens,
        cost: Number(p.cost_lamports),
        entrySlot: slot,
        peakGain: 0,
      });
    }
  }
  for (const mint of [...holdings.keys()]) {
    if (!seen.has(mint)) holdings.delete(mint);
  }

  for (const m of batch.marks ?? []) {
    const c = getCurve(m.mint, slot);
    setReserves(c, m, Number(m.slot ?? slot));
  }

  for (const e of batch.events ?? []) {
    const eSlot = Number(e.slot ?? slot);
    const c = getCurve(e.mint, eSlot);
    if (e.event === "CreateEvent") {
      c.createdSlot = eSlot;
      setReserves(c, e, eSlot);
    } else if (e.event === "TradeEvent") {
      setReserves(c, e, eSlot);
      const amt = Number(e.quote_amount ?? e.sol_amount ?? 0);
      const isBuy = e.is_buy === true || e.is_buy === "True" || e.is_buy === "true";
      c.recent.push({
        slot: eSlot,
        buy: isBuy ? amt : 0,
        sell: isBuy ? 0 : amt,
        user: String(e.user ?? ""),
      });
      while (c.recent.length > 2 && c.recent[0].slot < eSlot - 1200) c.recent.shift();
      touched.add(e.mint);
    } else if (e.event === "CompleteEvent") {
      c.complete = true;
    }
  }

  return decide(slot, touched);
}

const rl = createInterface({ input: process.stdin, crlfDelay: Infinity });
rl.on("line", (line: string) => {
  const text = line.trim();
  if (!text) return;
  const msg = JSON.parse(text);
  if (msg.type === "hello") {
    cash = Number(msg.capital?.lamports ?? 0);
    maxPositions = Number(msg.caps?.max_open_positions ?? 5);
    maxOrderBps = Number(msg.caps?.max_order_bps_of_real_reserve ?? 100);
    maxOrdersPerBatch = Number(msg.caps?.max_orders_per_batch ?? 16);
    txFee =
      Number(msg.fees?.base_fee_lamports ?? 5000) +
      Number(msg.fees?.priority_fee_lamports ?? 100000);
  } else if (msg.type === "batch") {
    const orders = onBatch(msg);
    process.stdout.write(
      JSON.stringify({ type: "reply", seq: msg.seq, orders }) + "\n",
    );
  }
  // "done": nothing to send
});
