// Extra market drivers for the dashboard + alerts. Every function fails soft (returns null).
const UA = { "User-Agent": "Mozilla/5.0 (compatible; notes-checker/1.0)" };
async function text(url) { const r = await fetch(url, { headers: UA }); if (!r.ok) throw new Error(url + " -> " + r.status); return r.text(); }
async function json(url) { return JSON.parse(await text(url)); }

// Weekly closes (weeks end Sunday 23:59 UTC) from daily [ms, close] rows, oldest first.
export function weekly(daily) {
  const weeks = new Map();
  for (const [ms, close] of daily) {
    const dt = new Date(ms), dow = (dt.getUTCDay() + 6) % 7; // Mon=0
    const monday = new Date(Date.UTC(dt.getUTCFullYear(), dt.getUTCMonth(), dt.getUTCDate() - dow)).toISOString().slice(0, 10);
    weeks.set(monday, { week: monday, close, lastDay: dow });
  }
  const all = [...weeks.values()].sort((a, b) => a.week.localeCompare(b.week));
  const done = all.filter((w) => w.lastDay === 6);
  let streak = 0, dir = null;
  for (let i = done.length - 1; i > 0; i--) {
    const d = done[i].close < done[i - 1].close ? "red" : "green";
    if (dir === null) dir = d;
    if (d !== dir) break;
    streak++;
  }
  const last = done.slice(-9).map((w, i, arr) => ({ week: w.week, close: Math.round(w.close), chg: i ? w.close / arr[i - 1].close - 1 : null })).slice(-8);
  return { streak, dir, weeks: last, latest: done[done.length - 1]?.week };
}

// Spot BTC ETF daily net flows (US$ millions) from Farside's public table.
export async function etfFlows() {
  try {
    const html = await text("https://farside.co.uk/bitcoin-etf-flow-all-data/");
    const rows = [];
    const re = /<tr[^>]*>([\s\S]*?)<\/tr>/gi; let m;
    while ((m = re.exec(html))) {
      const cells = [...m[1].matchAll(/<t[dh][^>]*>([\s\S]*?)<\/t[dh]>/gi)].map((x) => x[1].replace(/<[^>]+>/g, "").replace(/&nbsp;/g, " ").trim());
      if (cells.length < 3 || !/^\d{1,2} [A-Z][a-z]{2} \d{4}$/.test(cells[0])) continue;
      const raw = cells[cells.length - 1].replace(/,/g, "");
      if (raw === "" || raw === "-") continue;
      const v = /^\(.*\)$/.test(raw) ? -parseFloat(raw.slice(1, -1)) : parseFloat(raw);
      if (!isNaN(v)) rows.push({ date: new Date(cells[0] + " UTC").toISOString().slice(0, 10), total: v });
    }
    if (!rows.length) { console.log("etf: no rows parsed; first 300 chars:", html.slice(0, 300).replace(/\s+/g, " ")); return null; }
    rows.sort((a, b) => a.date.localeCompare(b.date));
    const last5 = rows.slice(-5);
    return { days: last5, sum5: last5.reduce((a, r) => a + r.total, 0), latest: rows[rows.length - 1] };
  } catch (e) { console.log("etf failed:", e.message); return null; }
}

// Nasdaq-100 vs BTC: day move and 30-day correlation of daily returns.
export async function techLink(daily) {
  try {
    let ndx = new Map(), src = "";
    // FRED (St. Louis Fed) official daily closes first; Yahoo as backup.
    try {
      const csv = await text("https://fred.stlouisfed.org/graph/fredgraph.csv?id=NASDAQ100");
      ndx = new Map(csv.trim().split("\n").slice(1).map((l) => l.split(",")).filter((c) => c.length === 2 && c[1] !== "" && c[1] !== "." && !isNaN(+c[1])).map((c) => [c[0], +c[1]]).slice(-150));
      src = "FRED";
    } catch (e) { console.log("tech fred failed:", e.message); }
    try {
      const j = await json("https://query1.finance.yahoo.com/v8/finance/chart/%5ENDX?range=6mo&interval=1d");
      const r = j.chart.result[0], cl = r.indicators.quote[0].close, y = new Map();
      r.timestamp.forEach((t, i) => { if (cl[i] != null) y.set(new Date(t * 1000).toISOString().slice(0, 10), cl[i]); });
      const overlap = [...ndx.keys()].filter((d) => y.has(d)).slice(-5);
      const agree = overlap.length >= 3 && overlap.every((d) => Math.abs(y.get(d) / ndx.get(d) - 1) < 0.005);
      const yLast = [...y.keys()].sort().pop(), fLast = [...ndx.keys()].sort().pop();
      console.log("tech yahoo last", [...y.entries()].sort().slice(-4).map((x) => x[0] + "=" + Math.round(x[1])).join(" "), "agree", agree);
      if ((ndx.size < 40 || (agree && yLast > fLast))) { ndx = y; src = "Yahoo"; }
    } catch (e) { console.log("tech yahoo failed:", e.message); }
    if (false) {
      try {
        const j = await json("https://query1.finance.yahoo.com/v8/finance/chart/%5ENDX?range=6mo&interval=1d");
        const r = j.chart.result[0], cl = r.indicators.quote[0].close;
        ndx = new Map();
        r.timestamp.forEach((t, i) => { if (cl[i] != null) ndx.set(new Date(t * 1000).toISOString().slice(0, 10), cl[i]); });
        src = "Yahoo";
      } catch (e) { console.log("tech yahoo failed:", e.message); }
    }
    if (ndx.size < 40) { console.log("tech: too little data"); return null; }
    const btc = new Map(daily.map(([ms, c]) => [new Date(ms).toISOString().slice(0, 10), c]));
    const dates = [...ndx.keys()].filter((d) => btc.has(d)).sort();
    const pairs = [];
    for (let i = 1; i < dates.length; i++) pairs.push([ndx.get(dates[i]) / ndx.get(dates[i - 1]) - 1, btc.get(dates[i]) / btc.get(dates[i - 1]) - 1]);
    const p = pairs.slice(-30), n = p.length;
    const mx = p.reduce((a, x) => a + x[0], 0) / n, my = p.reduce((a, x) => a + x[1], 0) / n;
    let sxy = 0, sxx = 0, syy = 0;
    for (const [x, y] of p) { sxy += (x - mx) * (y - my); sxx += (x - mx) ** 2; syy += (y - my) ** 2; }
    const nd = [...ndx.entries()].sort((a, b) => a[0].localeCompare(b[0]));
    const [lastD, lastV] = nd[nd.length - 1], prevV = nd[nd.length - 2][1], wkV = nd[nd.length - 6][1], moV = nd[Math.max(0, nd.length - 22)][1];
    const bLast = pairs.length ? pairs[pairs.length - 1] : [null, null];
    console.log("tech", src, "last", nd.slice(-3).map((x) => x.join("=")).join(" "));
    return { src, date: lastD, ndxDay: lastV / prevV - 1, ndxWeek: lastV / wkV - 1, ndxMonth: lastV / moV - 1, btcDay: bLast[1], corr30: sxy / Math.sqrt(sxx * syy) };
  } catch (e) { console.log("tech failed:", e.message); return null; }
}

// Perpetual futures funding rate (per 8h). Positive = longs pay (bullish crowd), negative = shorts pay.
export async function funding() {
  const tries = [
    async () => { const d = (await json("https://www.okx.com/api/v5/public/funding-rate-history?instId=BTC-USDT-SWAP&limit=21")).data; return { src: "OKX", rates: d.map((x) => +x.realizedRate || +x.fundingRate).reverse() }; },
    async () => { const d = (await json("https://api.bybit.com/v5/market/funding/history?category=linear&symbol=BTCUSDT&limit=21")).result.list; return { src: "Bybit", rates: d.map((x) => +x.fundingRate).reverse() }; },
    async () => { const d = await json("https://www.bitmex.com/api/v1/funding?symbol=XBTUSD&count=21&reverse=true"); return { src: "BitMEX", rates: d.map((x) => +x.fundingRate).reverse() }; }
  ];
  for (const t of tries) {
    try { const r = await t(); if (r.rates.length >= 3 && r.rates.every((x) => !isNaN(x))) {
      const avg = (a) => a.reduce((s, x) => s + x, 0) / a.length;
      return { src: r.src, last: r.rates[r.rates.length - 1], avg1d: avg(r.rates.slice(-3)), avg7d: avg(r.rates) };
    } } catch (e) { console.log("funding try failed:", e.message); }
  }
  return null;
}

// ---------- Options, futures curve, yen, leverage ----------
const MON = { JAN: 0, FEB: 1, MAR: 2, APR: 3, MAY: 4, JUN: 5, JUL: 6, AUG: 7, SEP: 8, OCT: 9, NOV: 10, DEC: 11 };
export function expiryMs(name) {
  const m = name.match(/^BTC-(\d{1,2})([A-Z]{3})(\d{2})/);
  return m && m[2] in MON ? Date.UTC(2000 + +m[3], MON[m[2]], +m[1], 8) : null;
}
const YEAR = 365 * 86400e3;
const pdf = (x) => Math.exp(-x * x / 2) / Math.sqrt(2 * Math.PI);
function cdf(x) {
  const t = 1 / (1 + 0.2316419 * Math.abs(x));
  const p = pdf(x) * t * (0.31938153 + t * (-0.356563782 + t * (1.781477937 + t * (-1.821255978 + t * 1.330274429))));
  return x >= 0 ? 1 - p : p;
}

// Contango (+) / backwardation (-): yearly premium of the dated future closest to 60 days out.
export function basisFrom(rows, now = Date.now()) {
  const c = rows.map((r) => ({ days: (expiryMs(r.instrument_name) - now) / 86400e3, prem: r.mark_price / r.estimated_delivery_price - 1, name: r.instrument_name }))
    .filter((r) => expiryMs(r.name) && r.days >= 20 && r.days <= 130 && isFinite(r.prem));
  if (!c.length) return null;
  const b = c.sort((a, z) => Math.abs(a.days - 60) - Math.abs(z.days - 60))[0];
  return { src: "Deribit", name: b.name, days: Math.round(b.days), annual: b.prem * 365 / b.days };
}

// Skew: 25-delta put IV minus call IV (points), ~30 days out. Positive = traders pay more for crash protection.
// Also the most crowded strikes and gamma, for expiries inside 35 days.
export function optionsFrom(rows, now = Date.now()) {
  const o = [];
  for (const r of rows) {
    const m = r.instrument_name.match(/-(\d+)-([CP])$/), ex = expiryMs(r.instrument_name);
    if (!m || !ex || ex <= now || !(r.mark_iv > 0) || !(r.underlying_price > 0)) continue;
    const K = +m[1], F = r.underlying_price, T = (ex - now) / YEAR, v = r.mark_iv / 100, sd = v * Math.sqrt(T);
    const d1 = (Math.log(F / K) + sd * sd / 2) / sd, call = m[2] === "C";
    o.push({ K, F, T, days: T * 365, ex, call, iv: r.mark_iv, oi: r.open_interest || 0, delta: call ? cdf(d1) : cdf(d1) - 1, gamma: pdf(d1) / (F * sd) });
  }
  const exps = [...new Set(o.filter((x) => x.days >= 14 && x.days <= 60).map((x) => x.ex))].sort((a, b) => Math.abs(a - now - 30 * 86400e3) - Math.abs(b - now - 30 * 86400e3));
  if (!exps.length) return null;
  const at25 = (call) => {
    const l = o.filter((x) => x.ex === exps[0] && x.call === call).map((x) => [Math.abs(x.delta), x.iv]).sort((a, b) => a[0] - b[0]);
    for (let i = 1; i < l.length; i++) if (l[i - 1][0] <= 0.25 && l[i][0] >= 0.25) {
      const w = (0.25 - l[i - 1][0]) / ((l[i][0] - l[i - 1][0]) || 1);
      return l[i - 1][1] + w * (l[i][1] - l[i - 1][1]);
    }
    return null;
  };
  const p = at25(false), c = at25(true);
  if (p == null || c == null) return null;
  const spot = o[0].F, near = o.filter((x) => x.days <= 35), by = {};
  for (const x of near) { const b = by[x.K] = by[x.K] || { K: x.K, call: 0, put: 0 }; b[x.call ? "call" : "put"] += x.oi; }
  const ks = Object.values(by), top = (k, f) => ks.filter(f).sort((a, b) => b[k] - a[k])[0];
  const cw = top("call", (x) => x.K > spot && x.K < spot * 1.3), pw = top("put", (x) => x.K < spot && x.K > spot * 0.7);
  const g1 = near.reduce((s, x) => s + x.gamma * x.oi, 0) * spot * spot * 0.01; // $ of hedging per 1% move, all open options
  return { src: "Deribit", days: Math.round((exps[0] - now) / 86400e3), putIv: p, callIv: c, skew: p - c,
    callWall: cw ? { strike: cw.K, btc: Math.round(cw.call) } : null, putWall: pw ? { strike: pw.K, btc: Math.round(pw.put) } : null, gammaUsdM: Math.round(g1 / 1e6) };
}
const deribit = async (kind) => (await json(`https://www.deribit.com/api/v2/public/get_book_summary_by_currency?currency=BTC&kind=${kind}`)).result;
export async function basis() { try { return basisFrom(await deribit("future")); } catch (e) { console.log("basis failed:", e.message); return null; } }
export async function options() { try { return optionsFrom(await deribit("option")); } catch (e) { console.log("options failed:", e.message); return null; } }

// Yen carry trade: a fast-rising yen (USD/JPY falling) forces borrowed-yen trades to close.
export async function yen() {
  try {
    const r = (await json("https://query1.finance.yahoo.com/v8/finance/chart/JPY=X?range=1mo&interval=1d")).chart.result[0];
    const c = r.indicators.quote[0].close.filter((x) => x > 0);
    if (c.length < 7) return null;
    const last = c[c.length - 1];
    return { src: "Yahoo", usdjpy: last, wk: last / c[c.length - 6] - 1 };
  } catch (e) { console.log("yen failed:", e.message); return null; }
}

// Minsky check: is borrowed-money exposure (open interest, counted in BTC) building up or being flushed?
export async function leverage(daily) {
  try {
    const d = (await json("https://www.okx.com/api/v5/rubik/stat/contracts/open-interest-volume?ccy=BTC&period=1D")).data.map((x) => [+x[0], +x[1]]).sort((a, b) => a[0] - b[0]);
    if (d.length < 9) return null;
    const px = (ms) => { let v = null; for (const [t, c] of daily) if (t <= ms + 12 * 3600e3) v = c; return v; };
    const a = d[d.length - 8], b = d[d.length - 1];
    const oi = (b[1] / px(b[0])) / (a[1] / px(a[0])) - 1;
    return isFinite(oi) ? { src: "OKX", usdB: b[1] / 1e9, wk: oi } : null;
  } catch (e) { console.log("leverage failed:", e.message); return null; }
}

// Each driver -> +1 tailwind, 0 neutral, -1 headwind. Fixed rules of thumb, not backtested.
export function tally({ etf, tech, funding: f, basis: b, options: o, yen: y, leverage: l }) {
  const t = [];
  const add = (id, name, v, lo, hi, txt) => t.push({ id, name, s: v > hi ? 1 : v < lo ? -1 : 0, txt });
  if (etf) add("etf", "ETF money", etf.sum5, -250, 250, etf.sum5 > 250 ? "flowing in" : etf.sum5 < -250 ? "flowing out" : "about flat");
  if (tech) add("tech", "Nasdaq week", tech.ndxWeek, -0.015, 0.015, tech.ndxWeek > 0.015 ? "rising" : tech.ndxWeek < -0.015 ? "falling" : "flat");
  if (f) t.push({ id: "funding", name: "Funding", s: f.avg1d > 0.0003 ? -1 : f.avg1d < -0.00003 ? 1 : 0, txt: f.avg1d > 0.0003 ? "too many bets up" : f.avg1d < -0.00003 ? "crowded bets down (squeeze fuel)" : "balanced" });
  if (b) t.push({ id: "basis", name: "Futures curve", s: b.annual < 0 || b.annual > 0.15 ? -1 : b.annual >= 0.04 ? 1 : 0, txt: b.annual < 0 ? "backwardation (stress)" : b.annual > 0.15 ? "overheated contango" : b.annual >= 0.04 ? "healthy contango" : "weak contango" });
  if (o) t.push({ id: "skew", name: "Options skew", s: o.skew > 6 ? -1 : o.skew < 0 ? 1 : 0, txt: o.skew > 6 ? "paying up for crash protection" : o.skew < 0 ? "paying up for upside" : "mild caution" });
  if (y) t.push({ id: "yen", name: "Yen carry", s: y.wk < -0.02 ? -1 : 0, txt: y.wk < -0.02 ? "yen jumping (unwind risk)" : "calm" });
  if (l) t.push({ id: "leverage", name: "Leverage", s: l.wk > 0.15 ? -1 : l.wk < -0.15 ? 1 : 0, txt: l.wk > 0.15 ? "building fast" : l.wk < -0.15 ? "flushed out" : "steady" });
  if (t.length < 4) return null;
  const pos = t.filter((x) => x.s > 0).length, neg = t.filter((x) => x.s < 0).length;
  return { pos, neg, neu: t.length - pos - neg, label: pos - neg >= 2 ? "Leaning positive" : neg - pos >= 2 ? "Leaning negative" : "Mixed", items: t };
}
