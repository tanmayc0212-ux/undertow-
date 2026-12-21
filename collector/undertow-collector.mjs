#!/usr/bin/env node
// Undertow collector: saves a Hyperliquid snapshot every 5 minutes so Undertow's Track record
// can test its signals on real history. Uses only public data. No keys, no accounts, no trading.
//
// Run:   node undertow-collector.mjs
// Keep the Mac awake while it runs:   caffeinate -i node undertow-collector.mjs
// Output: ./undertow-data/YYYY-MM-DD.jsonl  (import these files in Undertow → Lab → Track record)
// Stop:   Ctrl+C
//
// Needs Node.js 18 or newer (22+ also records order flow, which uses the built-in WebSocket).

import {mkdirSync, appendFileSync, readFileSync, writeFileSync, readdirSync, existsSync} from 'node:fs';
import {join} from 'node:path';

const API = process.env.UNDERTOW_API || 'https://api.hyperliquid.xyz/info';
const WS_URL = process.env.UNDERTOW_WS || 'wss://api.hyperliquid.xyz/ws';
const LB_URL = process.env.UNDERTOW_LB || 'https://stats-data.hyperliquid.xyz/Mainnet/leaderboard';
const OUT = process.env.UNDERTOW_OUT || join(process.cwd(), 'undertow-data');
const SNAP_MS = 5 * 60e3, N_SMART = 150, N_DUMB = 150, LB_REFRESH = 6 * 3600e3;
const ONCE = process.argv.includes('--once');
const LISTEN = +(process.argv.find(a => a.startsWith('--listen=')) || '').split('=')[1] || 0;   // --once mode: seconds of order flow to record first
const WALLETS = process.env.UNDERTOW_WALLETS || '';   // optional file that caches the smart/dumb lists between runs
const MIN_OI = +process.env.UNDERTOW_MIN_OI || 2e5;

const sleep = ms => new Promise(r => setTimeout(r, ms));
const log = (...a) => console.log(new Date().toLocaleTimeString(), ...a);
mkdirSync(OUT, {recursive: true});

// --- polite rate budget (Hyperliquid allows about 1200 weight per minute per IP) ---
const used = [];
async function call(body, w = 20) {
  for (;;) {
    const now = Date.now(); while (used.length && now - used[0].t > 6e4) used.shift();
    if (used.reduce((s, x) => s + x.w, 0) + w <= 700) { used.push({t: now, w}); break; }
    await sleep(500);
  }
  for (let attempt = 0; attempt < 3; attempt++) {
    try {
      const r = await fetch(API, {method: 'POST', headers: {'Content-Type': 'application/json'}, body: JSON.stringify(body)});
      if (r.status === 429) { await sleep(5000 * (attempt + 1)); continue; }
      if (!r.ok) throw new Error('HTTP ' + r.status);
      return await r.json();
    } catch (e) { if (attempt === 2) throw e; await sleep(2000 * (attempt + 1)); }
  }
}

// --- smart and dumb money lists, same rules as the app ---
let smart = [], dumb = [], lbAt = 0;
const lbClass = ([acct, m, all]) => all >= 5e5 && m > 0 && acct >= 1e5 ? 'smart' : all <= -2.5e5 && m <= 0 && acct >= 2.5e4 ? 'dumb' : null;
async function loadLeaderboard() {
  if (WALLETS && existsSync(WALLETS)) {
    try { const w = JSON.parse(readFileSync(WALLETS, 'utf8')); if (Date.now() - w.t < LB_REFRESH) { smart = w.smart; dumb = w.dumb; lbAt = w.t; log(`Wallet lists from cache: ${smart.length} smart, ${dumb.length} dumb`); return; } } catch (e) {}
  }
  try {
    const j = await fetch(LB_URL).then(r => r.json());
    const rows = [];
    for (const r of j.leaderboardRows || []) {
      const acct = +r.accountValue; if (!(acct >= 1e4)) continue;
      const wp = Object.fromEntries(r.windowPerformances || []);
      rows.push([r.ethAddress.toLowerCase(), [acct, +(wp.month?.pnl || 0), +(wp.allTime?.pnl || 0)]]);
    }
    smart = rows.filter(([, v]) => lbClass(v) === 'smart').sort((a, b) => b[1][2] - a[1][2]).slice(0, N_SMART).map(r => r[0]);
    dumb = rows.filter(([, v]) => lbClass(v) === 'dumb').sort((a, b) => a[1][2] - b[1][2]).slice(0, N_DUMB).map(r => r[0]);
    lbAt = Date.now();
    if (WALLETS) writeFileSync(WALLETS, JSON.stringify({t: lbAt, smart, dumb}));
    log(`Leaderboard: tracking ${smart.length} smart and ${dumb.length} dumb wallets`);
  } catch (e) { log('Leaderboard failed, will retry:', e.message); }
}
const positions = new Map();   // addr -> [{coin, side, val}]
let walletsAt = 0;
async function refreshWallets() {
  if (Date.now() - walletsAt < 12e4) return;
  const list = [...smart, ...dumb];
  for (let i = 0; i < list.length; i += 3) {
    await Promise.all(list.slice(i, i + 3).map(async a => {
      try {
        const s = await call({type: 'clearinghouseState', user: a}, 2);
        walletsAt = Date.now(); positions.set(a, s.assetPositions.map(({position: p}) => ({coin: p.coin, side: +p.szi > 0 ? 'L' : 'S', val: +p.positionValue})).filter(p => p.val > 0));
      } catch (e) {}
    }));
  }
}

// --- order flow (net market buying minus selling) per coin, 5-minute window ---
const flow = new Map();   // coin -> [{t, net}]
let coins = [];
function startTrades() {
  if (typeof WebSocket === 'undefined') { log('No built-in WebSocket (Node < 22): order flow will not be recorded. Everything else works.'); return; }
  const seen = new Set();
  const ws = new WebSocket(WS_URL);
  ws.onopen = () => { for (const c of coins) ws.send(JSON.stringify({method: 'subscribe', subscription: {type: 'trades', coin: c}})); log(`Order flow: listening to ${coins.length} markets`); };
  ws.onmessage = ev => {
    const m = JSON.parse(ev.data); if (m.channel !== 'trades' || !m.data.length) return;
    const c = m.data[0].coin; if (!seen.has(c)) { seen.add(c); return; }   // skip the first (historical) batch
    const arr = flow.get(c) || []; for (const t of m.data) arr.push({t: t.time, net: (t.side === 'B' ? 1 : -1) * t.px * t.sz}); flow.set(c, arr);
  };
  ws.onclose = () => { log('Order-flow connection closed, reconnecting in 5s'); setTimeout(startTrades, 5000); };
  ws.onerror = () => {};
  setInterval(() => { try { ws.send(JSON.stringify({method: 'ping'})); } catch (e) {} }, 30e3);
}
const flowNet = c => { const since = Date.now() - Math.min(SNAP_MS, (LISTEN || 300) * 1000), arr = (flow.get(c) || []).filter(x => x.t >= since); flow.set(c, arr); return arr.reduce((s, x) => s + x.net, 0); };

// --- one snapshot ---
async function snapshot() {
  const [meta, ctx] = await call({type: 'metaAndAssetCtxs'});
  const coh = {};
  for (const [group, list] of [['s', smart], ['d', dumb]]) for (const a of list) for (const p of positions.get(a) || []) {
    const c = coh[p.coin] ||= {sL: 0, sS: 0, dL: 0, dS: 0}; c[group + p.side] += p.val;
  }
  const t = Math.floor(Date.now() / SNAP_MS) * SNAP_MS, c = {};
  meta.universe.forEach((u, i) => {
    const x = ctx[i]; if (!x || u.isDelisted) return;
    const mark = +(x.midPx || x.markPx), oi = +x.openInterest * mark; if (!(mark > 0) || oi < MIN_OI) return;
    const k = coh[u.name] || {sL: 0, sS: 0, dL: 0, dS: 0}, r = Math.round;
    c[u.name] = [+mark.toPrecision(7), r(oi), +(+x.funding * 100).toPrecision(5), r(+x.dayNtlVlm), r(k.sL), r(k.sS), r(k.dL), r(k.dS), r(flowNet(u.name))];
  });
  if (!coins.length) coins = Object.keys(c);
  const file = join(OUT, new Date(t).toISOString().slice(0, 10) + '.jsonl');
  appendFileSync(file, JSON.stringify({t, src: 'script', c}) + '\n');
  const days = readdirSync(OUT).filter(f => /^\d{4}-\d{2}-\d{2}\.jsonl$/.test(f)).map(f => f.slice(0, 10)).sort();
  writeFileSync(join(OUT, 'index.json'), JSON.stringify({updated: Date.now(), days}));
  log(`Snapshot saved: ${Object.keys(c).length} markets → ${file}`);
}

// --- main loop ---
async function main() {
  log('Undertow collector starting. Data folder:', OUT);
  await loadLeaderboard();
  if (ONCE && LISTEN > 0) {
    const [meta, ctx] = await call({type: 'metaAndAssetCtxs'});
    coins = meta.universe.map((u, i) => [u, ctx[i]]).filter(([u, x]) => !u.isDelisted && x && +x.openInterest * +(x.midPx || x.markPx) >= MIN_OI).map(([u]) => u.name);
    startTrades(); refreshWallets().catch(() => {});
    log(`Recording order flow for ${LISTEN}s`); await sleep(LISTEN * 1000);
  }
  if (!ONCE) { const [meta] = await call({type: 'metaAndAssetCtxs'}); coins = meta.universe.filter(u => !u.isDelisted).map(u => u.name); startTrades(); }
  for (;;) {
    try {
      if (Date.now() - lbAt > LB_REFRESH) await loadLeaderboard();
      await refreshWallets();
      await snapshot();
    } catch (e) { log('Snapshot failed, will retry next round:', e.message); }
    if (ONCE) process.exit(0);
    const next = Math.ceil(Date.now() / SNAP_MS) * SNAP_MS + 5e3;
    await sleep(Math.max(1e3, next - Date.now()));
  }
}
process.on('SIGINT', () => { log('Stopped. Your data is in', OUT); process.exit(0); });
main();
