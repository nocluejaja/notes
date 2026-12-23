// Ask: a small on-device assistant for BTC TRACKER. No server and no account.
// A tiny neural network (data/chat-model.bin) works out what was asked; the answer is
// then built from the page's own numbers, so it can't invent a price. General questions
// ("what is ice cream") are looked up on Wikipedia, which needs no key or account.
(function () {
  const CSS = `
#cbOpen{position:fixed;right:16px;bottom:calc(76px + env(safe-area-inset-bottom));z-index:11;min-height:48px;padding:0 16px;border-radius:24px;font-size:15px;box-shadow:0 4px 16px rgba(0,0,0,.45)}
#cb{width:min(560px,100%);max-width:none;height:min(86dvh,760px);max-height:none;margin:auto auto 0;padding:0;border:1px solid var(--line);border-radius:16px 16px 0 0;background:var(--bg);color:var(--text);font-size:15px;line-height:1.45}
#cb[open]{display:flex;flex-direction:column}#cb::backdrop{background:rgba(0,0,0,.6)}#cb [hidden]{display:none!important}
#cb .cbTop{display:flex;align-items:center;gap:8px;padding:10px 12px;border-bottom:1px solid var(--line)}#cb .cbTop b{flex:1;font-size:16px}
#cb .cbTop button{min-width:44px;min-height:44px;padding:0 10px;background:var(--card);color:var(--text);border:1px solid var(--line);font-weight:500}
#cb .cbTop button[aria-pressed=true]{border-color:var(--btc);color:var(--btc)}
#cbLog{flex:1;overflow-y:auto;padding:12px;display:flex;flex-direction:column;gap:10px;overscroll-behavior:contain}
#cb .m{max-width:88%;padding:9px 12px;border-radius:12px;overflow-wrap:anywhere}
#cb .m.user{align-self:flex-end;background:var(--btc);color:#111;white-space:pre-wrap}#cb .m.ai{align-self:flex-start;background:var(--card);border:1px solid var(--line)}
#cb .m p{margin:0 0 8px}#cb .m p:last-child,#cb .m ul:last-child{margin-bottom:0}#cb .m ul{margin:0 0 8px;padding-left:18px}#cb .m ol{margin:0 0 8px;padding-left:26px}#cb .m li{margin:2px 0}#cb .m ol:last-child{margin-bottom:0}#cb .m .src{display:inline-block;padding:6px 0 2px;font-size:13px}
.cbChips{display:flex;flex-wrap:wrap;gap:8px}.cbChips button{min-height:44px;background:var(--card);color:var(--text);border:1px solid var(--line);font-weight:500;text-align:left}
#cbForm{display:flex;gap:8px;padding:10px 12px 4px;border-top:1px solid var(--line)}
#cbIn{flex:1;min-width:0;margin:0;padding:10px;font-size:16px;resize:none;border-radius:10px}
#cbForm button{min-width:48px;min-height:44px;border-radius:10px}#cbMic{background:var(--card);border:1px solid var(--line);font-size:18px}
#cbMic.on{background:#ef4444;border-color:#ef4444}
#cb .cbFoot{margin:0;padding:2px 12px max(10px,env(safe-area-inset-bottom));color:var(--muted);font-size:12px}
#cb button:focus-visible,#cbOpen:focus-visible,#cb textarea:focus-visible{outline:2px solid #fff;outline-offset:2px}`;
  const HTML = `<button id="cbOpen" type="button">💬 Ask</button>
<dialog id="cb" aria-labelledby="cbTitle">
  <div class="cbTop"><b id="cbTitle">Ask your tracker</b><button id="cbBig" type="button" aria-label="Big AI" aria-pressed="false">🧠</button><button id="cbVoice" type="button" aria-label="Read answers out loud" aria-pressed="false">🔈</button><button id="cbNew" type="button">Clear</button><button id="cbX" type="button" aria-label="Close chat">✕</button></div>
  <div id="cbLog" role="log" aria-live="polite"></div>
  <form id="cbForm"><button id="cbMic" type="button" aria-label="Ask by voice" hidden>🎤</button><textarea id="cbIn" rows="1" maxlength="400" aria-label="Your question" placeholder="Ask a question"></textarea><button type="submit">Send</button></form>
  <p class="cbFoot" id="cbFoot"></p>
</dialog>`;
  document.head.append(Object.assign(document.createElement("style"), { textContent: CSS }));
  document.body.insertAdjacentHTML("beforeend", HTML);

  const $ = (id) => document.getElementById(id), LS = "btc-tracker:chat";
  const RAW = "https://raw.githubusercontent.com/nocluejaja/notes/main/alerts/";
  const ASK = ["What does the signal mean right now?", "Give me feedback on my buys", "Why did BTC drop?", "What if BTC hits 100k?"];
  const store = (s, k, v) => { try { if (v === undefined) return JSON.parse(s.getItem(k) || "null"); s.setItem(k, JSON.stringify(v)); } catch (e) { return null; } };
  let msgs = store(sessionStorage, LS) || [], busy = false, speak = !!store(localStorage, LS + ":speak"), last = null, pending = null;

  // ---------- Screen ----------
  function inline(el, text) { // text nodes only, so nothing typed or loaded can run as code
    text.split(/(\*\*[^*]+\*\*)/).forEach((t) => { if (/^\*\*[^*]+\*\*$/.test(t)) { const b = document.createElement("b"); b.textContent = t.slice(2, -2); el.append(b); } else el.append(t); });
  }
  function fill(el, text) {
    let ul = null;
    text.split("\n").forEach((line) => {
      const num = line.match(/^(\d+)\. (.*)/);
      if (num) { if (!ul || ul.tagName !== "OL") { ul = document.createElement("ol"); ul.start = +num[1]; el.append(ul); } const n = document.createElement("li"); inline(n, num[2]); ul.append(n); return; }
      if (line.startsWith("- ")) { if (!ul || ul.tagName !== "UL") { ul = document.createElement("ul"); el.append(ul); } const n = document.createElement("li"); inline(n, line.slice(2)); ul.append(n); return; }
      ul = null; if (!line.trim()) return; const p = document.createElement("p"); inline(p, line); el.append(p);
    });
  }
  const log = $("cbLog"), down = () => { log.scrollTop = log.scrollHeight; };
  function bubble(cls, text, src) { const d = document.createElement("div"); d.className = "m " + cls; cls === "ai" ? fill(d, text) : (d.textContent = text); [].concat(src || []).filter((x) => /^https:\/\/(?:[a-z0-9-]+\.)*(?:wikipedia\.org|[a-z0-9-]+\.gov|tamu\.edu|score\.org)\//.test(x.url)).forEach((x, i) => { const a = document.createElement("a"); a.href = x.url; a.target = "_blank"; a.rel = "noopener"; a.textContent = (/wikipedia/.test(x.url) ? "Wikipedia: " : "") + x.title; a.className = "src"; if (i) d.append(" "); d.append(a); }); log.append(d); return d; }
  function chips(list) { // each item is a question, or [label, action]
    if (!list.length) return; const c = document.createElement("div"); c.className = "cbChips";
    list.forEach((q) => { const b = document.createElement("button"); b.type = "button"; b.textContent = Array.isArray(q) ? q[0] : q; b.onclick = () => (Array.isArray(q) ? send(q[0], { run: q[1] }) : send(q)); c.append(b); });
    log.append(c);
  }
  function draw() { log.textContent = ""; msgs.forEach((m) => bubble(m.who, m.text, m.src)); if (!msgs.length) { bubble("ai", "Hey. Ask me about BTC, your buys, your plan or your goals."); chips(ASK); } down(); }

  // ---------- The neural network ----------
  let net = null, netWait = null;
  function loadNet() {
    return (netWait = netWait || fetch("data/chat-model.bin?v=1").then((r) => { if (!r.ok) throw new Error("model " + r.status); return r.arrayBuffer(); }).then((buf) => {
      const n = new DataView(buf).getUint32(0, true), m = JSON.parse(new TextDecoder().decode(new Uint8Array(buf, 4, n)));
      let at = 4 + n; const take = (len) => { const a = new Int8Array(buf, at, len); at += len; return a; };
      m.ix = new Map(m.words.split(" ").map((w, i) => [w, i])); m.emb = take(m.ix.size * m.dim); m.size = m.nf + 2 * m.dim + 1;
      m.nets = m.scales.map((s, i) => ({ a: take(m.size * m.hidden), b: take(m.hidden * m.labels.length), s, bias: m.bias[i] }));
      return (net = m);
    }).catch((e) => { netWait = null; throw e; }));
  }
  const STOP = new Set("the a an is are was were of to in on at for and or it its my me i you do does did so just that this".split(" "));
  const norm = (s) => s.toLowerCase().replace(/’/g, "'").replace(/'/g, "").replace(/\$?\d[\d,.]*k?\b/g, " num ").replace(/[^a-z% ]/g, " ").split(" ").filter(Boolean).map((w) => (w === "bitcoin" || w === "bitcoins" ? "btc" : w)).slice(0, 24);
  const fnv = (t) => { let h = 2166136261; for (let i = 0; i < t.length; i++) h = Math.imul(h ^ t.charCodeAt(i), 16777619) >>> 0; return h; };
  function vector(s, m) {
    const w = norm(s), v = new Float32Array(m.size), add = (t, x) => { v[fnv(t) % 3072 % m.nf] += x; };
    w.forEach((x) => { add("w:" + x, 1); const y = "<" + x + ">"; if (x.length > 3) { for (let i = 0; i < y.length - 2; i++) add("c:" + y.slice(i, i + 3), .35); for (let i = 0; i < y.length - 3; i++) add("d:" + y.slice(i, i + 4), .35); } });
    const z = ["<", ...w, ">"]; for (let i = 0; i + 1 < z.length; i++) add("b:" + z[i] + " " + z[i + 1], 1);
    let n = 0; for (let i = 0; i < m.nf; i++) n += v[i] * v[i]; n = Math.sqrt(n) || 1; for (let i = 0; i < m.nf; i++) v[i] /= n;
    const mean = (list, at) => { const ids = list.filter((x) => m.ix.has(x)).map((x) => m.ix.get(x)); if (!ids.length) return; const a = new Float32Array(m.dim); ids.forEach((r) => { for (let d = 0; d < m.dim; d++) a[d] += m.emb[r * m.dim + d] / 127 / ids.length; }); const q = Math.sqrt(a.reduce((p, x) => p + x * x, 0)) + 1e-6; for (let d = 0; d < m.dim; d++) v[at + d] = a[d] / q * .8; };
    mean(w, m.nf); mean(w.filter((x) => !STOP.has(x)), m.nf + m.dim); v[m.size - 1] = Math.min(w.length, 12) / 12 * .5; return v;
  }
  function classify(s, m) {
    const v = vector(s, m), on = []; v.forEach((x, i) => { if (x) on.push(i); }); const L = m.labels.length, sum = new Float64Array(L);
    m.nets.forEach((k) => {
      const h = new Float64Array(m.hidden), o = new Float64Array(L);
      for (let j = 0; j < m.hidden; j++) { let x = k.bias[j]; for (const i of on) x += v[i] * k.a[i * m.hidden + j] * k.s[0]; h[j] = Math.max(0, x); }
      let top = -1e9; for (let c = 0; c < L; c++) { let x = k.bias[m.hidden + c]; for (let j = 0; j < m.hidden; j++) x += h[j] * k.b[j * L + c] * k.s[1]; o[c] = x; top = Math.max(top, x); }
      let t = 0; for (let c = 0; c < L; c++) { o[c] = Math.exp(o[c] - top); t += o[c]; } for (let c = 0; c < L; c++) sum[c] += o[c] / t / m.nets.length;
    });
    return [...sum].map((p, i) => [m.labels[i], p]).sort((a, b) => b[1] - a[1]);
  }

  // ---------- The bigger brain: understands what a sentence means, not just its words ----------
  // It is a 10 MB download kept on the device. If the page dies twice while starting it, it stays off and the small one answers.
  const BK = LS + ":brain"; let brain = null, brainWait = null, jobs = new Map(), jobId = 0;
  function loadBrain() {
    if (brainWait) return brainWait; const was = store(localStorage, BK); const tries = (was && was.starting) || 0; if (tries >= 2 || !window.Worker || !window.WebAssembly) return (brainWait = Promise.resolve(null));
    store(localStorage, BK, { starting: tries + 1 }); addEventListener("pagehide", () => { if (!brain) store(localStorage, BK, {}); }); // closing the page is not a crash
    return (brainWait = new Promise((done) => {
      const stop = () => { store(localStorage, BK, {}); brain = null; jobs.forEach((f) => f(null)); jobs.clear(); done(null); }; let w;
      try { w = new Worker("data/brain/worker.js?v=1", { type: "module" }); } catch (e) { return stop(); }
      w.onerror = stop; w.onmessage = async (m) => {
        const d = m.data; if (d.id) { const f = jobs.get(d.id); jobs.delete(d.id); return f && f(d.v || null); } if (d.failed) return stop(); if (!d.ready) return;
        store(localStorage, BK, { ok: 1 });
        try {
          const buf = await (await fetch("data/brain/head.bin?v=1")).arrayBuffer(), n = new DataView(buf).getUint32(0, true), h = JSON.parse(new TextDecoder().decode(new Uint8Array(buf, 4, n))); let at = 4 + n;
          h.w = new Int8Array(buf, at, h.labels.length * h.dim); at += h.w.length; h.v = new Int8Array(buf, at, h.names.length * h.dim);
          h.embed = (text) => new Promise((ok) => { const id = ++jobId; jobs.set(id, ok); w.postMessage({ id, text }); setTimeout(() => { if (jobs.delete(id)) ok(null); }, 1500); }); brain = h; done(h);
        } catch (e) { stop(); }
      };
    }));
  }
  const mul = (v, m, r, d, k) => { let t = 0; for (let i = 0; i < d; i++) t += v[i] * m[r * d + i]; return t * k; };
  async function understand(q) { // both brains vote; the small one alone until the bigger one is ready
    const base = classify(q, await loadNet()), v = brain && (await brain.embed(q)); if (!v) return base;
    const z = brain.labels.map((l, i) => mul(v, brain.w, i, brain.dim, brain.ws) + brain.bias[i]), top = Math.max(...z), e = z.map((x) => Math.exp(x - top)), sum = e.reduce((a, x) => a + x, 0), by = new Map(brain.labels.map((l, i) => [l, e[i] / sum]));
    return base.map(([l, p]) => [l, (p + (by.get(l) || 0)) / 2]).sort((a, b) => b[1] - a[1]);
  }
  async function alike(text) { // how close each idea is to what was said
    const v = brain && (await brain.embed(text)); return v ? new Map(brain.names.map((n, i) => [n, mul(v, brain.v, i, brain.dim, brain.vs)])) : null;
  }

  // ---------- The page's numbers ----------
  let files = null, filesAt = 0;
  async function snapshot() {
    const t = (id) => ($(id) ? $(id).textContent.trim().replace(/\s+/g, " ") : "");
    const s = await chrome.storage.local.get(["price", "priceAt", "ma365", "cycle", "journal", "buys", "plan"]);
    if (!files || Date.now() - filesAt > 10 * 60e3) {
      const get = (f) => fetch(RAW + f, { cache: "no-store" }).then((r) => (r.ok ? r.json() : null)).catch(() => null);
      const [market, research, backtest, state] = await Promise.all(["market.json", "research.json", "backtest.json", "state.json"].map(get));
      files = { market, research, backtest, state }; filesAt = market ? Date.now() : 0;
    }
    const open = s.journal && (s.journal.entries || []).find((e) => !e.graded);
    let cycle = s.cycle || null; const seen = files.state && files.state.cycle; // the hourly checker can catch a low this device missed
    if (cycle && seen && seen.peakDate === cycle.peakDate && seen.low < cycle.low) cycle = { ...cycle, low: seen.low, lowDate: seen.lowDate };
    return {
      price: s.price || null, priceAt: s.priceAt, ma365: s.ma365, cycle, buys: s.buys || [], plan: s.plan || null, ...files,
      signal: { label: t("sigLabel"), text: t("sigText"), checks: [...document.querySelectorAll("#sigChecks li.y, #sigChecks li.n")].map((li) => ({ ok: li.classList.contains("y"), what: [...li.childNodes].filter((n) => n.nodeType === 3).map((n) => n.textContent).join("").trim() })) },
      value: parseInt(t("vScore"), 10), trend: parseInt(t("tScore"), 10), combo: t("combo"),
      days: { halving: t("dHalving"), top: t("dPeak"), next: t("dNext") }, forecast: open || null, record: t("track")
    };
  }

  // ---------- Helpers ----------
  const usd = (n) => "$" + (Math.abs(n) >= 100 || Number.isInteger(n) ? Math.round(n).toLocaleString("en-US") : n.toFixed(2));
  const pc = (x, dp = 0) => (x >= 0 ? "+" : "−") + Math.abs(x * 100).toFixed(dp) + "%", share = (x) => Math.round(Math.abs(x) * 100) + "%";
  const day = (x) => new Date(String(x).length === 10 ? x + "T12:00:00" : x).toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
  const none = (what) => `I can't see ${what} right now. Check your connection, then ask again.`;
  const pick = (a) => a[Math.floor(Math.random() * a.length)];
  const NUM = { five: 5, ten: 10, fifteen: 15, twenty: 20, "twenty five": 25, thirty: 30, forty: 40, fifty: 50, sixty: 60, seventy: 70, "seventy five": 75, eighty: 80, ninety: 90, "a hundred": 100, "one hundred": 100, "two hundred": 200, "three hundred": 300, "five hundred": 500, "a thousand": 1000, "one thousand": 1000 };
  const digits = (q) => Object.keys(NUM).sort((a, b) => b.length - a.length).reduce((s, w) => s.replace(new RegExp("\\b" + w + "\\b(?= ?(dollars?|bucks?|worth|of|k|in|%|percent|$))", "g"), NUM[w]), q.toLowerCase());
  const money = (str) => { const m = str.match(/\$?\s*(\d[\d,]*(?:\.\d+)?)\s*(k|m|mil|million|thousand)?\b/i); if (!m) return null; const n = parseFloat(m[1].replace(/,/g, "")); return n * (/^m/i.test(m[2] || "") ? 1e6 : m[2] ? 1e3 : 1); };
  const hold = (s) => { const spent = s.buys.reduce((a, x) => a + x.usd, 0), btc = s.buys.reduce((a, x) => a + x.usd / x.price, 0); return { n: s.buys.length, spent, btc, avg: spent / btc }; };
  const sigRow = (s) => s.backtest && s.backtest.bySignal.find((r) => r.label === s.signal.label);
  function pace(s) {
    const p = s.plan; if (!p || !p.budget) return null;
    const regular = p.budget * (1 - (p.reserve || 0) / 100), weekly = regular / p.weeks, week = Math.max(0, Math.min(p.weeks, Math.floor((Date.now() - Date.parse(p.start + "T00:00:00")) / 6048e5) + 1));
    const spent = s.buys.filter((b) => b.date >= p.start).reduce((a, b) => a + b.usd, 0);
    return { weekly, week, weeks: p.weeks, spent, left: Math.max(0, p.budget - spent), budget: p.budget, reserve: p.budget - regular, diff: spent - Math.min(regular, weekly * week) };
  }

  // Questions with numbers in them are worked out directly.
  function maths(q, s) {
    const p = s.price, low = digits(q), h = hold(s); let m;
    m = low.match(/(\d+(?:\.\d+)?)\s*(?:%|percent) of \$?(\d[\d,.]*\s*k?)/); if (m) return `${m[1]}% of ${money(m[2]).toLocaleString("en-US")} is **${(m[1] / 100 * money(m[2])).toLocaleString("en-US", { maximumFractionDigits: 2 })}**.`;
    m = low.match(/^(?:what'?s|what is|how much is)?\s*(\d[\d,.]*)\s*(\+|-|x|\*|\/|plus|minus|times|divided by)\s*(\d[\d,.]*)\W*$/);
    if (m) { const a = money(m[1]), b = money(m[3]), o = m[2], r = /\+|plus/.test(o) ? a + b : /-|minus/.test(o) ? a - b : /x|\*|times/.test(o) ? a * b : a / b; return isFinite(r) ? `That's **${r.toLocaleString("en-US", { maximumFractionDigits: 4 })}**.` : "You can't divide by zero."; }
    if (!p) return null;
    m = low.match(/\b(?:hits?|reach(?:es)?|goes? (?:up |down |back )?to|gets? to|falls? to|drops? to|crash(?:es)? to)\s+(\$?\s*\d[\d,.]*\s*(?:k|m|mil|million|thousand)?)\b/);
    const to = m && money(m[1]), put = low.match(/\b(?:buy|bought|put(?: in)?|invest|with|spend|had)\s+(?:like\s+)?(\$?\s*\d[\d,.]*\s*(?:k|thousand)?)(?!\s*(?:btc|bitcoin|%|percent))\b/), amt = put && money(put[1]);
    if (to && to >= 1000 && (/\b(if|when|what|worth|were|how much)\b/.test(low) && !/\b(will|think|gonna|do we|could|can|when will|going to)\b/.test(low))) {
      const out = [`BTC at **${usd(to)}** would be **${pc(to / p - 1)}** from today's ${usd(p)}.`];
      if (amt) out.push(`${usd(amt)} bought today would be worth about **${usd(amt * to / p)}**, before fees.`);
      else if (h.n) out.push(`Your ${h.btc.toFixed(6)} BTC would be worth **${usd(h.btc * to)}**, which is ${pc(h.btc * to / h.spent - 1)} on the ${usd(h.spent)} you put in.`);
      return out.join("\n") + "\nThat's just math, not a forecast.";
    }
    m = low.match(/(\d*\.?\d+)\s*(?:btc|bitcoins?)\b/); if (m && parseFloat(m[1]) < 1000 && /\b(worth|how much is|whats?|what's)\b/.test(low) && !/\b(bought|log|add|mark|save)\b/.test(low)) return `${m[1]} BTC is worth about **${usd(parseFloat(m[1]) * p)}** at ${usd(p)}.`;
    m = low.match(/\bif\b.*\b(?:drops?|falls?|down|up|rises?|gains?|goes)\s+(?:another\s+|up\s+|down\s+)*(?:by\s+)?(\d+(?:\.\d+)?)\s*(?:%|percent)/);
    if (m) { const up = /\b(up|rises?|gains?)\b/.test(low), x = p * (1 + (up ? 1 : -1) * m[1] / 100); return `${m[1]}% ${up ? "up" : "down"} from ${usd(p)} is **${usd(x)}**.` + (h.n ? ` Your BTC would be worth ${usd(h.btc * x)}.` : ""); }
    m = low.match(/how (?:much|many) (?:btc|bitcoins?)\s+(?:is|for|can i (?:get|buy) (?:for|with)|do i get (?:for|with)|would i get (?:for|with))\s+(\$?\s*\d[\d,.]*\s*k?)/); if (m && money(m[1])) return `${usd(money(m[1]))} buys about **${(money(m[1]) / p).toFixed(6)} BTC** at ${usd(p)}, before fees.`;
    return null;
  }

  const TERMS = [
    [/\b(dca|dollar cost)/, "**DCA** means dollar-cost averaging: buying the same amount on a schedule, like $50 a week, instead of all at once. It spreads out your price so one bad day matters less."],
    [/\blimit (order|buy|sell)/, "A **limit order** tells the exchange to buy or sell only at the price you pick. If the price never gets there, nothing happens."], [/\bmarket order/, "A **market order** buys or sells right now at whatever the price is."],
    [/\bhalvi?(ng|ening)/, "A **halving** cuts the new BTC paid to miners in half. It happens about every four years, so new coins come out more slowly."],
    [/\brealized (price|value|cap)/, "**Realized price** is roughly the average price everyone paid for their BTC. When the price is below it, the average holder is losing money. Past lows formed near it."],
    [/\b(fear|greed)/, "**Fear and greed** is a 0 to 100 score of market mood. Near 0 means people are scared, near 100 means they're greedy."], [/\bspot\b(?!.*etf)/, "**Spot** means buying the real coin at today's price, not a bet on its future price."],
    [/\betfs?\b/, "A **Bitcoin ETF** is a fund you can buy like a stock. It holds BTC for you. Money flowing in means funds are buying, and money flowing out means they're selling."],
    [/\b(moving average|wma|200 (day|week)|365 day)/, "A **moving average** is the average price over a set time, like 200 weeks. It smooths out the noise so you can see the direction."],
    [/\bbear/, "A **bear market** is a long stretch of falling prices. In BTC's last two, the price fell about 80% over roughly a year."], [/\bbull (trap)/, "A **bull trap** is a short bounce that looks like a recovery, then falls again."], [/\bbull/, "A **bull market** is a long stretch of rising prices."],
    [/\bdead cat/, "A **dead cat bounce** is a quick jump in the middle of a bigger fall. It looks like a recovery but doesn't last."], [/\bath\b|all time high/, "**ATH** means all-time high, the highest price ever."],
    [/\bdrawdown/, "A **drawdown** is how far the price has fallen from its last top. $100 down to $60 is a 40% drawdown."], [/\bhodl/, "**HODL** started as a typo for \"hold\". It means keeping your BTC through the ups and downs."],
    [/\b(satoshi nakamoto|who (is|was) satoshi|who (made|created|invented) (btc|bitcoin|it|crypto)\b)/, "**Satoshi Nakamoto** is the name used by whoever created Bitcoin in 2008. Nobody knows for sure who it was."], [/\b(satoshis?|sats?)\b/, "A **satoshi**, or sat, is the smallest piece of a bitcoin. There are 100 million in one BTC."],
    [/\b(seed phrase|recovery phrase)/, "A **seed phrase** is 12 or 24 words that unlock a wallet. Anyone who has it can take the coins. Never type it into a website or share it, with anyone."], [/\bprivate key/, "A **private key** is the secret code that lets you spend your coins. Whoever has it controls them."],
    [/\b(cold (storage|wallet)|hardware wallet|ledger)/, "**Cold storage** keeps your keys offline, often on a small device called a hardware wallet. It's harder to hack, but if you lose the recovery words, the coins are gone."], [/\bwallets?\b/, "A **wallet** holds the keys to your coins. Hot wallets are online and easy. Cold wallets are offline and safer."],
    [/\b(mining|miners?|hash ?rate)/, "**Mining** is how new BTC is made. Computers race to add the next block of transactions, and the winner gets paid in BTC. Hash rate is how much computing power is racing."], [/\b(blockchain|node|fork|mempool)/, "A **blockchain** is a shared list of every transaction, copied across thousands of computers so no one person can change it."],
    [/\b(contango|backwardation|futures curve)/, "**Contango** means futures cost more than today's price, which is normal for BTC. **Backwardation** is the reverse and usually shows up when traders are stressed or being forced to sell."],
    [/\b(volatility skew|options? skew|skew)\b/, "**Skew** compares the cost of betting on a crash with the cost of betting on a jump. If crash bets cost a lot more, traders are nervous."],
    [/\bgamma/, "A **gamma squeeze** is when options sellers have to buy more as the price rises, which pushes it up even faster. It can fade just as quickly."],
    [/\b(yen|carry trade)/, "The **yen carry trade** is borrowing cheap yen to buy riskier things. If the yen jumps, those traders may have to sell fast, and BTC can get hit too."],
    [/\bminsky/, "A **Minsky moment** is when good times lead to too much borrowing, then everyone sells at once. For BTC, watch whether leverage is building fast."],
    [/\b(leverage|margin|liquidat)/, "**Leverage** is trading with borrowed money. A small move against you can wipe out everything you put in. That wipeout is called a liquidation."], [/\b(funding|perps?|perpetual)/, "**Funding** is a small fee between traders betting up and down. Positive means the up side is paying, so more people are leaning that way."],
    [/\b(going short|shorting|a short|short squeeze|shorts)/, "**Shorting** is betting the price will fall. A short squeeze is when those people are forced to buy back, which pushes the price up fast."], [/\bstable ?coins?/, "A **stablecoin** is a coin meant to stay at $1, like USDC. It can still fail, so it isn't the same as cash in a bank."],
    [/\b(altcoins?|alts|meme ?coins?)/, "**Altcoins** are every coin that isn't Bitcoin. Most are riskier, and many go to zero."], [/\b(ethereum|eth)\b/, "**Ethereum** is the second biggest coin. It runs apps, while Bitcoin is mainly money. I don't track its price."], [/\b(nfts?|defi|staking|apy)\b/, "That's from the wider crypto world: apps, tokens and ways to earn on coins. They carry extra risk. I only track Bitcoin."],
    [/\b(cpi|inflation)/, "**CPI** measures how fast prices are rising. A high number can push interest rates up, which often hurts BTC. A low one often helps."], [/\b(fomc|the fed|federal reserve|fed)\b/, "**The Fed** is the US central bank. It sets interest rates. Higher rates usually pull money away from risky things like BTC, and lower rates do the opposite."],
    [/\b(quantitative|qe|qt)\b/, "**Quantitative easing** is when the Fed adds money to the system by buying bonds. Tightening is the reverse."], [/\brecession/, "A **recession** is when the economy shrinks for a while and people lose jobs."],
    [/\bmarket cap/, "**Market cap** is the price times the number of coins. It's the total value of everything out there."], [/\b(volatil)/, "**Volatility** is how much the price jumps around. BTC moves a lot more than most stocks."], [/\b(liquidity)/, "**Liquidity** is how easily something can be bought or sold without moving the price."],
    [/\b(support)\b/, "**Support** is a price where buyers have stepped in before. It can break."], [/\bresistance/, "**Resistance** is a price where sellers have stepped in before, so the price struggles to get past it."], [/\b(cost basis)/, "**Cost basis** is what you paid for something. It's used to work out your profit and your taxes."], [/\broi\b/, "**ROI** is your profit as a percent of what you put in."],
    [/\b(whales?)\b/, "A **whale** is someone holding a huge amount of BTC. Their trades can move the price."], [/\b(fomo)\b/, "**FOMO** is fear of missing out. It makes people buy after a big jump, which is often a bad time."], [/\b(fud)\b/, "**FUD** means fear, uncertainty and doubt: scary talk, true or not."], [/\b(rekt)\b/, "**Rekt** means someone lost a lot of money."], [/\bdiamond hands/, "**Diamond hands** means not selling, no matter how bad it gets."],
    [/\b(oversold|overbought)/, "**Oversold** means the price fell fast and may be due for a bounce. **Overbought** is the opposite. Neither one is a promise."], [/\b(backtest)/, "A **backtest** runs today's rules on old prices to see how they would have done. Good past results don't guarantee anything."], [/\b(correction)/, "A **correction** is a drop of around 10% or more after a climb."], [/\b(candles?)\b/, "A **candle** shows where a price opened, closed, and how far it moved in between. Green closed up, red closed down."],
    [/\b(compound interest)/, "**Compound interest** is earning interest on your interest. It starts slow, then snowballs. It works against you on debt."], [/\b(exchange)\b/, "An **exchange** is a site or app where you buy and sell coins, like Coinbase."], [/\b(volume)\b/, "**Volume** is how much was bought and sold in a period."], [/\b(fees?|gas)\b/, "**Fees** are what you pay to trade or send coins. Check them before small buys, because they eat a bigger share."],
    [/\bday ?trad(ing|er)/, "**Day trading** is buying and selling within the same day to profit from small moves. Most people who try it lose money, partly because of fees."],
    [/\b(trading|traders?)\b/, "**Trading** is buying and selling often to profit from price moves. It's different from investing, where you buy and hold for years. Most short-term traders lose money. Your tracker is built for the slower way: small buys on a plan."],
    [/\binvest(ing|ment|ments|or|ors)?\b/, "**Investing** is putting money into something you think will be worth more years from now. It can lose value too, so people usually spread it out and only use money they won't need soon."],
    [/\b(crypto|cryptocurrency|cryptocurrencies)\b/, "**Crypto** is digital money that runs on shared computer networks instead of a bank. Bitcoin was the first. There are thousands of others, and most are much riskier."],
    [/\b(stocks?|shares?)\b/, "A **stock** is a small piece of a company. If the company does well, your piece can be worth more. If it does badly, it can be worth less."],
    [/\bportfolio/, "A **portfolio** is everything you own as investments, added together."], [/\b(passive income)/, "**Passive income** is money that keeps coming in without much daily work, like rent or a vending machine. Most of it takes money or work to set up first."],
    [/\b(interest rates?|interest)\b/, "**Interest** is the cost of borrowing money, or what you earn for saving it. Higher rates usually pull money away from risky things like BTC."],
    [/\b(btc|bitcoins?)\b/, "**Bitcoin** is digital money that no bank or government runs. Only 21 million will ever exist. Its price moves a lot, both ways."]
  ];
  const JOKES = ["Why did the bitcoin go to therapy? Too many ups and downs.", "I told my friend I was buying the dip. He brought chips.", "What's a bitcoin holder's favorite exercise? Holding.", "I asked my wallet how it was feeling. It said, \"A little light.\"", "Why don't candles ever win arguments? They always end up red.", "My savings and my sleep schedule have one thing in common. Both crashed.", "How does a bear pay for dinner? He doesn't. He waits for it to get cheaper.", "I'm great at timing the market. I buy right before it finds out."];
  const OTHERCOIN = /\b(eth|ethereum|sol|solana|xrp|ripple|doge|dogecoin|shiba|cardano|ada|bnb|nvidia|nvda|tesla|tsla|apple stock|amazon|google|microsoft|amd|palantir|gold|silver|oil)\b/;

  const SAY = {
    price(s) { if (!s.price) return none("the price"); const c = s.cycle; return `BTC is **${usd(s.price)}**` + (c ? `, down ${share(s.price / c.peak - 1)} from the ${usd(c.peak)} top.` : ".") + (Date.now() - s.priceAt > 36e5 ? ` That's from ${new Date(s.priceAt).toLocaleString([], { month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}, so it may be old.` : ""); },
    signal(s) { const c = s.signal.checks, n = c.filter((x) => x.ok).length; return `The signal is **${s.signal.label}**. ${s.signal.text}` + (c.length ? `\n**${n} of ${c.length} checks** pass:\n` + c.map((x) => `- ${x.ok ? "✓" : "✗"} ${x.what}`).join("\n") : ""); },
    change(s) { const no = s.signal.checks.filter((x) => !x.ok).map((x) => "- " + x.what); return `A **buy zone** needs a value score of 70 or more and a trend score of 40 or more.\n- Value is **${s.value}** ${s.value >= 70 ? "✓" : "✗"}\n- Trend is **${s.trend}** ${s.trend >= 40 ? "✓" : "✗"}` + (no.length ? `\nThese checks still fail:\n${no.join("\n")}` : "\nEvery check passes."); },
    should(s) { const r = sigRow(s), p = pace(s); return `That's your call, and I'm not a financial advisor. Here's what the tracker shows. The signal is **${s.signal.label}**: ${s.signal.text}` + (r && r.med12 != null ? `\nAfter past days like this, BTC's middle result was **${pc(r.med12)}** a year later, after first dipping about ${share(r.medDrop12)}. That comes from only a few cycles, so it's thin evidence.` : "") + (p ? `\nYour own plan says about ${usd(p.weekly)} a week.` : "") + "\nOnly use money you can leave alone for a long time."; },
    compare(s) { const c = s.cycle; if (!c) return none("the cycle numbers"); return "From top to bottom:\n" + CYCLES.map(enrich).map((x) => `- **${x.bottomDate.slice(0, 4)}:** ${usd(x.peak)} to ${usd(x.bottom)}, down ${share(x.drawdown)} in ${x.peakToBottom} days`).join("\n") + `\n- **Now:** ${usd(c.peak)} to a low of ${usd(c.low)} so far, down ${share(c.low / c.peak - 1)}. It's been ${s.days.top} days since the top.\nThat's only two past cycles, so treat it as context, not a rule.`; },
    top(s) { const c = s.cycle; return c && s.price ? `The top was **${usd(c.peak)}** on ${day(c.peakDate)}. The low so far is **${usd(c.low)}** on ${day(c.lowDate)}.\nBTC is now down ${share(s.price / c.peak - 1)} from the top and ${s.price >= c.low ? "up" : "down"} ${share(s.price / c.low - 1)} from that low. Nobody can tell yet if that was the bottom.` : none("the top and low"); },
    events(s) { const e = ((s.market && s.market.events) || []).filter((x) => Date.parse(x.date) > Date.now()).slice(0, 4); return e.length ? "Coming up:\n" + e.map((x) => `- **${day(x.date)}:** ${x.name}`).join("\n") + "\nBTC often moves more than usual around these." : none("any upcoming events"); },
    mood(s) { const f = s.market && s.market.fng; return f ? `Fear and greed is **${f.value} out of 100**, which is ${f.label}. The reading before was ${f.prev}. Low means scared, high means greedy.` : none("the fear and greed reading"); },
    etf(s) { const e = s.market && s.market.etf; if (!e) return none("the ETF numbers"); const w = (n) => `${usd(Math.round(Math.abs(n)))}M ${n >= 0 ? "in" : "out"}`; return `Bitcoin ETFs had **${w(e.sum5)}** over the last 5 trading days.\n` + e.days.map((x) => `- ${day(x.date)}: ${w(x.total)}`).join("\n"); },
    research(s) { const r = s.research; return r ? `I can't see live news. The latest note is from **${day(r.date)}**: ${r.summary}` : none("the Sunday research"); },
    forecast(s) { const f = s.forecast, r = s.research; return "Nobody can know that. Here are the tracker's ranges." + (f ? `\n- **Until ${day(f.dueAt)}:** ${usd(f.low)} to ${usd(f.high)}, leaning ${f.direction}` : "") + (r ? `\n- **Sunday research from ${day(r.date)}:** ${usd(r.low)} to ${usd(r.high)}, leaning ${r.lean}` : "") + (s.record ? `\n${s.record}` : ""); },
    backtest(s) { const b = s.backtest; if (!b) return none("the backtest"); const r = sigRow(s); return (r && r.med12 != null ? `After past days with today's signal, the middle result was **${pc(r.med12)}** a year later, after first dipping about ${share(r.medDrop12)}.\n` : "") + "Every signal, a year later:\n" + b.bySignal.filter((x) => x.med12 != null).map((x) => `- **${x.label}:** ${pc(x.med12)}`).join("\n") + `\n- Any day: ${pc(b.all.med12)}\nThose days bunch together in a few cycles, so it's weaker proof than it looks.`; },
    halving: (s) => `The last halving was ${s.cycle ? day(s.cycle.halving) : "in April 2024"}, ${s.days.halving} days ago. The next one is about **${s.days.next} days** away. Earlier ones were in 2012, 2016 and 2020.`,
    scores: (s) => `**Value is ${s.value} out of 100.** Higher means cheaper than in past cycles.\n**Trend is ${s.trend} out of 100.** Higher means the price is climbing.\n${s.combo}`,
    average(s) { const p = s.price, r = []; if (!p) return none("the price"); const add = (n, v) => v && r.push(`- **${n}:** ${usd(v)}. The price is ${share(p / v - 1)} ${p >= v ? "above" : "below"} it`); add("365-day average", s.ma365); add("200-week average", s.market && s.market.ma200w); add("Realized price, estimated", typeof REALIZED_PRICE === "number" ? REALIZED_PRICE : 0); return `BTC is ${usd(p)}.\n` + r.join("\n") + (s.cycle ? `\nThe cycle low, ${usd(s.cycle.low)}, is the nearest level where buyers stepped in.` : "") + "\nI don't track the 50-day or 200-day line by number."; },
    weekly(s) { const w = s.market && s.market.weekly; return w ? "Last weekly closes:\n" + w.weeks.slice(-5).map((x) => `- Week of ${day(x.week)}: ${usd(x.close)}, ${pc(x.chg, 1)}`).join("\n") + `\nThat's ${w.streak} ${w.dir} ${w.streak === 1 ? "week so far" : "weeks in a row"}.` : none("the weekly closes"); },
    tech(s) { const t = s.market && s.market.tech, f = s.market && s.market.funding; return t ? `The Nasdaq is ${pc(t.ndxWeek, 1)} over the last week. Its 30-day link with BTC is **${t.corr30.toFixed(2)}**. 1 means they move together and 0 means no link.` + (f ? `\nFunding averaged ${(f.avg7d * 100).toFixed(4)}% over 7 days. ${Math.abs(f.avg7d) < 5e-5 ? "That's near zero, so traders aren't leaning hard either way." : f.avg7d > 0 ? "Longs are paying shorts." : "Shorts are paying longs."}` : "") : none("the stock market data"); },
    buys(s) { const h = hold(s); if (!h.n) return "You haven't logged any buys yet. Tell me something like **\"I bought $50 at 47k\"** and I'll save it."; const v = h.btc * s.price, b = s.buys[s.buys.length - 1]; return `You've put in **${usd(h.spent)}** over ${h.n} ${h.n === 1 ? "buy" : "buys"} and hold **${h.btc.toFixed(6)} BTC**. Your average price is ${usd(h.avg)}.` + (s.price ? `\nIt's worth **${usd(v)}** now, so you're ${v >= h.spent ? "up" : "down"} **${usd(Math.abs(v - h.spent))}**, or ${share(v / h.spent - 1)}.` : "") + `\nYour last buy was ${usd(b.usd)} on ${day(b.date)}.`; },
    plan(s) { const p = pace(s), m = s.market; if (!p) return "You don't have a buy plan yet. Tap **Set up / edit plan** on the BTC tab, then pick a budget and how many weeks to spread it over."; return `Your plan is **${usd(p.budget)}**, about **${usd(p.weekly)} a week**. You're in week ${p.week} of ${p.weeks}.\n` + (Math.abs(p.diff) < 1 ? "You're right on track." : p.diff < 0 ? `You're behind by **${usd(-p.diff)}**.` : `You're ahead by **${usd(p.diff)}**.`) + ` ${usd(p.left)} of the budget is left` + (p.reserve ? `, including ${usd(p.reserve)} for limit orders.` : ".") + (m && m.buyDay ? `\nYour reminder day is ${m.buyDay.weekday}.` : ""); },
    feedback(s) {
      const h = hold(s), p = pace(s); if (!h.n && !p) return "I need something to look at first. Tell me about a buy, like **\"I bought $50 at 47k\"**, or set up a buy plan on the BTC tab.";
      const good = [], work = [], b = s.buys; let pts = 7;
      if (p) { const off = p.diff / Math.max(p.weekly, 1); if (Math.abs(off) <= 1) { good.push("You're within a week of your own plan. That's the hard part."); pts += 2; } else if (off > 1) { work.push(`You're ${usd(p.diff)} ahead of your plan, about ${Math.round(off)} weeks' worth. Going faster leaves less for later if the price drops more.`); pts -= off > 4 ? 3 : 2; } else { work.push(`You're ${usd(-p.diff)} behind your plan, about ${Math.round(-off)} weeks' worth. Either catch up slowly or lower the plan to what you can really do.`); pts -= off < -4 ? 3 : 2; } }
      else { work.push("You're buying without a plan. A set amount each week takes the guessing out."); pts -= 2; }
      if (h.n >= 2) {
        const mean = b.reduce((a, x) => a + x.price, 0) / h.n, big = Math.max(...b.map((x) => x.usd)) / h.spent;
        if (h.avg < mean * .995) { good.push(`You put more in when the price was lower. Your average is ${usd(h.avg)}, better than the ${usd(mean)} you'd get from equal buys.`); pts += 1; } else if (h.avg > mean * 1.01) { work.push(`Your bigger buys were at higher prices. Your average is ${usd(h.avg)}, against ${usd(mean)} with equal buys.`); pts -= 1; }
        if (h.n >= 3 && big > .5) { work.push(`One buy is ${share(big)} of everything you've put in. Smaller, even buys depend less on one day's price.`); pts -= 1; } else if (h.n >= 4) good.push("Your buys are spread out instead of one big bet.");
        const chase = b.filter((x, i) => i && x.price > b[i - 1].price * 1.1).length; if (chase) { work.push(`${chase} of your buys came after the price had jumped over 10% from your last one. That can be chasing.`); pts -= 1; }
      } else if (h.n === 1) work.push("You only have one buy logged, so there isn't a pattern to judge yet.");
      if (h.n && s.cycle) good.push(`You bought at an average ${share(h.avg / s.cycle.peak - 1)} below the top, not near it.`);
      if (h.n && s.price) { const v = h.btc * s.price / h.spent - 1; (v >= 0 ? good : work).push(v >= 0 ? `You're up ${share(v)} so far.` : `You're down ${share(v)} so far. A few weeks is too short to judge a plan by.`); }
      return `I'd give your habits **${Math.max(1, Math.min(10, pts))} out of 10**.` + (good.length ? `\n**Going well**\n${good.map((x) => "- " + x).join("\n")}` : "") + (work.length ? `\n**Watch out for**\n${work.map((x) => "- " + x).join("\n")}` : "") + "\nThat grades how you're buying, not whether BTC is a good investment.";
    },
    simple(s) { if (!s.price || isNaN(s.value) || isNaN(s.trend)) return none("the numbers"); const h = hold(s), f = s.market && s.market.fng; return `BTC is **${usd(s.price)}**.\n- It looks **${s.value >= 70 ? "cheap" : s.value >= 40 ? "about normal" : "expensive"}** next to past cycles.\n- The price has been **${s.trend >= 60 ? "climbing" : s.trend >= 40 ? "steadying" : "falling"}** lately.` + (f ? `\n- People feel **${f.label.toLowerCase()}**.` : "") + `\n- The tracker says **${s.signal.label}**.` + (h.n ? `\n- Your buys are ${h.btc * s.price >= h.spent ? "up" : "down"} ${share(h.btc * s.price / h.spent - 1)}.` : ""); },
    goal() { const t = $("pTotal"), g = $("pGap"), n = document.querySelectorAll("#pStreams .stream").length; return t ? `In your worst month you'd bring in **${t.textContent}**. ${g.textContent}.\nYou have ${n || "no"} side income ${n === 1 ? "source" : "sources"} saved. You can change these on the Plan tab.` : none("your income plan"); },
    night() { const x = (q) => { const e = document.querySelector("#nChapter " + q); return e ? e.textContent.trim() : ""; }, open = [...document.querySelectorAll("#nGoals .gl:not(.done)")].map((e) => e.textContent.replace(/[×✕]/g, "").trim()).filter(Boolean).slice(0, 3), goal = document.querySelector("#nChapter .ngoal span"); return x(".ntitle") ? `Tonight's chapter is **${x(".ntitle")}**. ${x(".nmeta")}.\n${$("nStreak").textContent}.` + (goal ? `\n**Goal for tomorrow:** ${goal.textContent.replace("Your goal for tomorrow", "").trim()}` : "") + (open.length ? `\n**Still open:**\n${open.map((g) => "- " + g).join("\n")}` : "") : none("tonight's chapter"); },
    worry(s) { const h = hold(s); return "That sounds rough, and lots of people feel it when prices fall. You don't have to decide anything today.\n- Close the chart for a while. Checking more won't change it.\n- If you put in money you need for rent or bills, take care of those first.\n- Talk it over with someone you trust." + (h.n && s.price && h.btc * s.price < h.spent ? `\nFor the facts: you're down ${usd(h.spent - h.btc * s.price)} on paper right now.` : "") + "\nIf it keeps weighing on you, talking to a counselor can really help."; },
    joke: () => pick(JOKES),
    hello(s, q) {
      const h = new Date().getHours(), time = h < 12 ? "Morning" : h < 18 ? "Afternoon" : "Evening", again = msgs.some((m) => m.who === "ai" && /BTC is at \*\*/.test(m.text)); if (again) return pick(["Hey again. What's on your mind?", "I'm here. What do you need?", "Yo. Ask me anything."].filter((x) => x !== (msgs[msgs.length - 1] || {}).text));
      const c = s.cycle, f = s.market && s.market.fng; return (/morning|afternoon|evening|\bgm\b/i.test(q) ? time : pick(["Hey", "Yo", "What's good"])) + "." + (s.price ? ` BTC is at **${usd(s.price)}**${c ? `, ${share(s.price / c.low - 1)} ${s.price >= c.low ? "above" : "below"} its low` : ""}.` : "") + (f ? ` People feel **${f.label.toLowerCase()}**.` : "") + " What do you want to know?"; },
    thanks: () => pick(["Anytime.", "Got you.", "No problem."]), bye: () => pick(["Later.", "Take it easy.", "Night. I'll be here."]),
    who: () => "I'm a small AI built into your tracker. I'm not ChatGPT. A tiny neural network on this device works out what you're asking, and I answer from your tracker's numbers.\nWhat you type stays on this device, with two exceptions. General questions get looked up on Wikipedia, and if you use the mic, your browser may send the audio to Apple or Google to turn it into text.\nMy opinions come from set rules plus facts from .gov, .edu and .org pages, so I show my reasons and link sources.\nIn testing I understood about 9 out of 10 questions, so double-check anything important.",
    help: () => "You can ask me about:\n- The price, signal, scores and past cycles\n- Why it moved, coming events, ETF flows, fear and greed\n- Your buys, your plan and feedback on both\n- Math, like \"what if BTC hits 100k\"\n- Your $5K goal, tonight's chapter or side hustle ideas\n- My opinion, like \"is dog walking a good idea\" or \"which one is best\"\n- What a word means, or quick facts like \"how tall is the Eiffel Tower\"\nI can also save a buy (\"I bought $50 at 47k\") or open a tab.",
    time: () => `It's ${new Date().toLocaleString("en-US", { weekday: "long", month: "long", day: "numeric", year: "numeric", hour: "numeric", minute: "2-digit" })}.`
  };
  // ---------- Looking things up ----------
  const subject = (q) => q.toLowerCase().replace(/’/g, "'").replace(/[?!.,]+/g, " ").replace(/^\s*(?:(?:hey|yo|ok|okay|so|um|and|please|alexa|bro|but)\s+)*/, "")
    .replace(/^(?:can|could|will) (?:you|u) /, "").replace(/^do (?:you|u) know (?=what|who|where|when|about)/, "").replace(/^(?:do (?:you|u) know about|tell me (?:all )?about|teach me about|explain|define|look ?up|search(?: for)?|google|info on|whats up with)\s+/, "")
    .replace(/^(?:what|who|where|when|which)(?:'?s| is| are| was| were| does| do| did)?\s+/, "").replace(/\s+(?:mean|means|stand for|exactly|anyway|rn|right now|bro|please|pls|to me)\s*$/, "").replace(/^(?:a|an|the|some)\s+/, "").replace(/\s+/g, " ").trim();
  const FACT = /^\W*(?:(?:hey|yo|ok|okay|so|um|and|please|alexa|bro)\s+)*(?:do (?:you|u) know |can (?:you|u) )?(?:what|who|where|when|which|why|how (?:tall|old|big|far|many|long|deep|fast|high|heavy|hot|cold|large|wide|do(?:es)?(?! i\b)|did|is|are)\b|tell me about|define|explain|look ?up|search|google|teach me)/i;
  const CANT = /^\W*(?:(?:can|could) (?:you|u) |please |go )?(?:play|call|text|message|email|send|set|turn|remind|order|book|buy me|draw|translate|navigate|take a|start|stop|pause|skip|sing|roll|flip)\b|\b(?:weather|forecast for|umbrella|(?:rain|snow)(?:ing)? (?:today|tonight|tomorrow|this week|on)|going to rain|gonna rain|is it (?:raining|snowing|cold|hot)|traffic|near me|nearest|closest|who won|who'?s winning|score of|final score|playing (?:tonight|next)|next game|tickets?)\b/i;
  async function wiki(params) {
    const stop = new AbortController(), t = setTimeout(() => stop.abort(), 7000);
    try {
      const u = "https://en.wikipedia.org/w/api.php?" + new URLSearchParams(Object.entries({ action: "query", format: "json", formatversion: "2", origin: "*", redirects: "1", prop: "extracts|pageprops", exintro: "1", explaintext: "1", exlimit: "3", ppprop: "disambiguation", ...params }).filter((x) => x[1] !== null));
      const pages = ((await (await fetch(u, { signal: stop.signal })).json()).query || {}).pages || [];
      return pages.filter((x) => x.extract && !(x.pageprops && "disambiguation" in x.pageprops)).sort((a, b) => (a.index || 0) - (b.index || 0));
    } finally { clearTimeout(t); }
  }
  const sentences = (x) => (x.replace(/\s*\([^()]*(?:[\u0250-\u02af\u02c8]|\b[A-Z]{2,}-|French:|Latin:|pronounced)[^()]*\)/g, "").replace(/\s+/g, " ").match(/.+?[.!?]["”']?(?=\s+["“(]?[A-Z0-9]|$)/g) || [x]).reduce((a, t) => { if (a.length && /(?:\b(?:[A-Z]|Dr|Mr|Mrs|Ms|St|Jr|Sr|Inc|vs|No|U\.S|c|ca|approx))\.$/.test(a[a.length - 1])) a[a.length - 1] += t; else a.push(t.trim()); return a; }, []);
  const ASIDE = new Set("what whats who whos where when which why how does do did is are was were the a an of in on to for and or it its that this many much long about you me tell can have has with from".split(" "));
  async function lookup(q) {
    const sub = subject(q), how = /\b(how|when|where|why)\b/i.test(q), bare = !FACT.test(q); if (sub.length < 2) return null;
    // "how tall is the eiffel tower" -> "eiffel tower": look up the thing itself, then find the sentence that answers.
    const why = /\bwhy\b/i.test(q), thing = sub.replace(/^how (?:\w+ )??(?:is|are|was|were|does|do|did|has|have)\s+(?:a |an |the )?/, "").replace(/^how (?:\w+ )?/, "").replace(/^(?:created|invented|made|founded|built|wrote|painted|discovered|started|owns|runs)\s+(?:the )?/, "").replace(/\s+(?:born|die|died|invented|built|made|founded|start|started|end|ended|happen|happened|come out|created|weigh|cost|live|tall|old|big|work)$/, "").trim() || sub;
    const keys = (q.toLowerCase().match(/[a-z0-9]+/g) || []).filter((w) => !ASIDE.has(w) && w.length > 2), flat = (x) => x.toLowerCase().normalize("NFD").replace(/[\u0300-\u036f]/g, "");
    let page = null, pages = why ? [] : await wiki({ titles: thing }); page = pages[0];
    if (!page && !bare) { // search, but only trust a page whose name matches what was asked
      const fit = (x) => { const w = (flat(x.title).match(/[a-z0-9]+/g) || []).filter((y) => !ASIDE.has(y)); return w.filter((y) => keys.some((k) => y === k || y.replace(/s$/, "") === k.replace(/s$/, ""))).length / (w.length || 1); };
      pages = (await wiki({ generator: "search", gsrsearch: why ? q : thing, gsrlimit: "5", exlimit: "5" })).map((x) => [x, fit(x)]).sort((x, y) => y[1] - x[1]); page = pages[0] && pages[0][1] >= (why ? .3 : .5) ? pages[0][0] : null;
    }
    if (!page) return null;
    const all = sentences(page.extract), title = page.title.toLowerCase(), extra = keys.filter((k) => !title.includes(k.replace(/s$/, "")));
    const hint = /\bwhen\b|\bhow old\b/i.test(q) ? /\b(1\d{3}|20\d\d)\b/ : /\bhow (tall|high|big|long|deep|far|fast|heavy|wide|large)\b/i.test(q) ? /\d[\d,.]*\s*(?:m|metres?|meters?|ft|feet|km|mi|miles?|kg|lb|mph)\b/ : /\bhow many\b/i.test(q) ? /\d/ : null;
    let best = 0, at = 0; if (how && (extra.length || hint)) all.slice(0, 14).forEach((t, i) => { const l = t.toLowerCase(), n = extra.filter((k) => l.includes(k)).length * 2 + (hint && hint.test(t) ? 2 : 0); if (n > best) { best = n; at = i; } });
    const show = at > 0 ? [all[at]] : all.slice(0, 2), src = { title: page.title, url: "https://en.wikipedia.org/?curid=" + page.pageid };
    reading = { rest: at > 0 ? all.filter((t, i) => i !== at) : all.slice(2), src };
    return { text: show.join(" ").slice(0, 600), src, more: reading.rest.length ? ["Tell me more"] : [] };
  }
  let reading = null, ideas = null;
  let facts = [];
  // Tags for the researched list, so both lists can be filtered and weighed the same way.
  const TAGS = [["r", /rental|Turo|Rent out/i], ["o", /Websites|AI auto|Chrome|iPhone app|Shopify|SaaS|Etsy/], ["g", /Websites|AI auto|Chrome|iPhone app|Shopify|SaaS|3D|electronics/], ["m", /Lawn|Window|vending|ATM|claw|candy|gumball|Pet|SaaS|AI auto|Turo co-host|storage/i], ["w", /Snow|Holiday/], ["s", /Lawn mowing|Kayak|Boat|jet ski/i], ["x", /flip/i], ["p", /wash|Lawn|Window|Snow|Gutter|Junk|Moving|hauling|Carpet|light/i], ["t", /Junk|Dump|Utility trailer|Food trailer|Party rental/], ["v", /wash|detail|Gutter|Window|Pet|notary|Carpet|Lawn|van/i], ["f", /Hot dog|Food trailer/], ["l", /Hot dog|Food trailer|notary/i], ["e", /Photo booth|Bounce|Party|Table|Hot dog|Food trailer/], ["c", /shirts|3D/], ["a", /Pet/], ["q", /Etsy|Chrome|iPhone|Shopify|SaaS|storage/], ["b", /Websites|AI auto|Window|ATM|vending/i], ["h", /Etsy|shirts|3D|storage/]];
  const getIdeas = async () => {
    if (ideas) return ideas; const own = (await (await fetch("data/ideas.json")).json()).ideas; let pack = { ideas: [], facts: [] }; try { pack = await (await fetch("data/ideas2.json?v=1")).json(); } catch (e) {}
    facts = pack.facts; own.forEach((x) => { const t = TIERS.find((y) => y[0] === x.b); x.tags = TAGS.filter((y) => y[1].test(x.name)).map((y) => y[0]).join(""); x.lo = t[1]; x.hi = t[2] > 1e8 ? 6000 : t[2]; });
    pack.ideas.forEach((x) => { x.est = true; x.cost = `${usd(x.lo)}–${usd(x.hi).slice(1)}`; }); const all = [...own, ...pack.ideas]; if (pack.ideas.length) ideas = all; return all;
  };
  const card = (x) => x.est ? `**${x.name}**\n${x.pays}\n- **To start:** about ${x.cost} (my estimate)\n- **Risk:** ${x.risk}\n- **First step:** ${x.first}` : `**${x.name}**\n${x.pays}\n- **To start:** ${x.cost}\n- **Money:** ${x.money}\n- **Risk:** ${x.risk}\nThe Assets tab has the steps.`;
  const ALSO = [[/\bfreelanc|\bweb ?(?:design|sites?|dev)/, /^Websites/, "**Freelancing** is doing paid jobs for clients instead of working for one boss. You pick the work and set the price, but the money isn't steady and you handle your own taxes. The closest idea on your list:\n"], [/\b(?:car ?wash|detailing|detail cars)/, /detailing/], [/\bvending/, /^Used vending/], [/\bturo\b/, /^Car on Turo/], [/\b(?:flip|flipping|resell|reselling|thrift)/, /^Thrift/], [/\betsy|printables/, /^Etsy/], [/\b(?:dog ?walk|pet ?sit|rover)/, /^Pet/], [/\b(?:lawn|mowing|mow|landscap)/, /^Lawn mowing/], [/\bpressure ?wash|power ?wash/, /^Pressure/], [/\bairbnb|bounce house/, /^Bounce/], [/\bnotary/, /notary/], [/\b3d print/, /^3D/], [/\bfood truck|food trailer/, /^Food/], [/\bsaas\b/, /SaaS/], [/\bautomation|ai agency/, /^AI auto/], [/\batms?\b/, /^ATM/], [/\bmoving help|\bmovers?\b/, /^Moving/], [/\bjunk removal/, /^Junk/], [/\b(?:t ?shirts?|custom shirts|merch)/, /shirts/]];
  async function ideaFor(q) { const a = ALSO.find((x) => x[0].test(q.toLowerCase())); if (!a) return null; const x = (await getIdeas()).find((i) => a[1].test(i.name)); if (x) picked = x; return x ? (a[2] || "") + card(x) : null; }
  function term(q) { // the glossary, unless the word is only a small part of what was asked ("gas station")
    const sub = subject(q).replace(/\b(people|when|say|by|of|in|a|the|work|even|how|does|is|called)\b/g, " ").replace(/\s+/g, " ").trim() || q.toLowerCase(), t = TERMS.find((x) => x[0].test(q.toLowerCase())); if (!t) return null;
    const hit = q.toLowerCase().match(t[0])[0]; return { text: t[1], strong: hit.length >= sub.length * .5 || /\b(btc|bitcoin|difference|order)\b/.test(q.toLowerCase()) };
  }
  async function general(q, weak) {
    const own = await ideaFor(q).catch(() => null); if (own) return { text: own, more: ["Give me another idea"] };
    if (CANT.test(q)) return { text: "I can't do that from here. I can look up facts, but I can't see live weather or scores, or control your phone.", more: ASK.slice(0, 3) };
    const price = OTHERCOIN.test(q.toLowerCase()) && /\b(at|price|worth|cost|trading|buy|sell|stock|share|above|below|up|down|how much)\b/i.test(q); if (price) return { text: "I only track Bitcoin's price, so I don't have that one.", more: ["What's the price?"] };
    if (FACT.test(q) || q.trim().split(/\s+/).length <= 4) {
      try { const f = await lookup(q); if (f) { last = "wiki"; return f; } } catch (e) { if (weak) return { text: weak, more: [] }; return { text: "I couldn't reach Wikipedia. Check your connection, then try again.", more: [q] }; }
    }
    if (weak) return { text: weak, more: [] };
    return { text: "I don't have a good answer for that. I'm best with your tracker and quick facts, like \"what is freelancing\" or \"how tall is the Eiffel Tower\".", more: ASK.slice(0, 3) };
  }
  async function idea(q) {
    let d; try { d = { ideas: await getIdeas() }; } catch (e) { return none("the ideas list"); }
    const m = money(digits(q)), cap = [["b1", 50], ["b2", 300], ["b3", 500], ["b4", 1000], ["b5", 3000], ["b6", 1e9]], b = m ? (cap.find((x) => m <= x[1]) || cap[5])[0] : null, list = d.ideas.filter((x) => (b ? x.b === b : x.b === "b1" || x.b === "b2") && x.name !== idea.last);
    const fresh = list.filter((x) => !seen.has(x.name)), x = pick(fresh.length ? fresh : list.length ? list : d.ideas); idea.last = x.name; seen.add(x.name); picked = x; return card(x);
  }
  // Lists of ideas: "list out 15, budget 1-3k", "5 more", "under 500", "number 3".
  const TIERS = [["b1", 0, 50], ["b2", 50, 300], ["b3", 300, 500], ["b4", 500, 1000], ["b5", 1000, 3000], ["b6", 3000, 1e9]];
  // [what someone says, name in the list, tags that count, tags that rule it out]
  const KINDS = [[/\b(online|remote|apps?|software|tech|computer|laptop)\b/, "online", "o", ""], [/\b(from|at) home\b|\bhome.?based\b/, "from-home", "oh", "v"], [/\b(truck|pickup|trailer)\b/, "truck", "t", ""], [/\b(rentals?|rent(ing)? (stuff|things) out)\b/, "rental", "r", ""], [/\b(no talking|without talking|dont (want to|like to|like) talk|hate (talking|people)|introvert|no people|shy|alone|quiet)\b/, "low-talking", "q", ""],
    [/\b(week ?ends?|events?|part(y|ies))\b/, "weekend and event", "e", ""], [/\b(passive|hands.?off)\b/, "more hands-off", null, "", /vending|ATM|claw|candy|gumball|Rent out|trailer rental|Parking spot|templates|Stock/i], [/\b(winter|snow|christmas|holidays?)\b/, "winter", "w", ""], [/\b(summer|outdoors?|outside)\b/, "summer", "s", ""], [/\b(flip|flipping|resell|reselling)\b/, "flipping", "x", ""], [/\b(dogs?|cats?|pets?|animals?)\b/, "pet", "a", ""], [/\b(kids?|children|parents)\b/, "kids and family", "k", ""],
    [/\b(food|cook|cooking|bake|baking|kitchen)\b/, "food", "f", ""], [/\b(crafts?|handmade|art|artsy|creative)\b/, "craft", "c", ""], [/\b(drones?)\b/, "drone", "d", ""], [/\b(monthly|repeat|regulars?|recurring|steady)\b/, "repeat-customer", "m", ""], [/\b(no car|without a car|dont have a car|dont drive|no license)\b/, "no-car", "ohqckfe", "vtd"], [/\b(for (small )?businesses|b2b|from (shops|companies))\b/, "business-client", "b", ""]];
  const isKind = (k, x) => (k[4] ? k[4].test(x.name) : [...k[2]].some((t) => x.tags.includes(t))) && ![...k[3]].some((t) => x.tags.includes(t));
  const kindsIn = (l) => { const a = KINDS.filter((k) => k[0].test(l)); return a.length ? { label: a.map((k) => k[1]).join(", "), list: a } : null; };
  const AMT = "\\$?\\s*(\\d[\\d,]*(?:\\.\\d+)?)\\s*(k|grand|thousand)?";
  function budget(l) {
    const val = (n, k) => parseFloat(n.replace(/,/g, "")) * (k ? 1000 : 1); let m = l.match(new RegExp(AMT + "\\s*(?:-|–|to|and)\\s*" + AMT + "\\b"));
    if (m) { const hi = val(m[3], m[4]); let lo = val(m[1], m[2] || (m[4] && parseFloat(m[1]) < 100 ? "k" : "")); if (hi >= 50) return { lo: Math.min(lo, hi), hi: Math.max(lo, hi), text: m[0] }; }
    m = l.match(new RegExp("\\b(?:under|below|less than|up to|max|at most|no more than)\\s*(?:of\\s*)?" + AMT + "\\b")); if (m) return { lo: 0, hi: val(m[1], m[2]), text: m[0] };
    m = l.match(new RegExp("\\b(?:over|above|more than|at least)\\s*" + AMT + "\\b")); if (m && val(m[1], m[2]) >= 50) return { lo: val(m[1], m[2]), hi: 1e9, text: m[0] };
    m = l.match(new RegExp("(?:\\b(?:budget(?: is| of)?|with|for|around|about|got|have|spend)\\s*:?\\s*)" + AMT + "\\b(?!\\s*(?:ideas?|more|hustles?|options?))")) || l.match(/(\$)\s*(\d[\d,]*)\s*(k)?/) && l.match(new RegExp(AMT)) || l.match(new RegExp(AMT + "\\s*(?:bucks|dollars|budget)")) || l.match(/\b(\d+)\s*(k|grand)\b/);
    if (m) { const v = val(m[1], m[2]), t = TIERS.find((x) => v <= x[2]); return { lo: t[1], hi: v, text: m[0] }; } return null;
  }
  let shelf = null, seen = new Set(); // the last list shown, and every idea shown so far
  const remember = () => store(sessionStorage, LS + ":ideas", { last, seen: [...seen], shelf: shelf && { items: shelf.items.map((x) => x.name), rest: shelf.rest.map((x) => x.name), b: shelf.b, kind: shelf.kind ? shelf.kind.label : null } });
  let recalled = false;
  async function recall() {
    if (recalled) return; recalled = true; const m = store(sessionStorage, LS + ":ideas"); if (!m || !msgs.length) return; last = last || m.last; seen = new Set(m.seen || []);
    if (m.shelf) { const all = await getIdeas(), by = (n) => all.find((x) => x.name === n); shelf = { items: m.shelf.items.map(by).filter(Boolean), rest: m.shelf.rest.map(by).filter(Boolean), b: m.shelf.b, kind: m.shelf.kind ? { label: m.shelf.kind, list: KINDS.filter((k) => m.shelf.kind.split(", ").includes(k[1])) } : null }; }
  }
  const label = (b) => (b.hi >= 1e9 ? `over ${usd(b.lo)}` : b.lo ? `${usd(b.lo)}–${usd(b.hi).slice(1)}` : `under ${usd(b.hi)}`);
  const tiersIn = (b) => TIERS.filter((t) => (b.hi >= 1e9 ? t[1] >= b.lo * .99 : t[1] < b.hi && t[2] > b.lo)).map((t) => t[0]);
  const short = (x) => { if (x.est) return x.cost + " est.";  const c = x.cost.split(/[(;:+]| — /)[0].trim(); return c.length > 60 ? c.slice(0, 57).replace(/\s\S*$/, "") + "…" : c; };
  async function ideaTurn(q, sure) { // null when this isn't about ideas
    const l = digits(q).replace(/[’']/g, ""), topic = /\b(ideas?|hustles?|side (gigs?|jobs?|money|income)|business(es)?|gigs?|ways to (make|earn)|(make|earn) (extra |more |some )?(money|cash|income))\b/.test(l) || sure || /^\W*(?:(?:can you|please|ok|yo|hey)\s+)*(?:list|give me|show me|name)(?: out| me)?\s+(?:like\s+)?\d{1,2}\b(?!\s*(?:%|dollars|bucks|k\b|weeks?|days?|years?|months?|events?|reasons?|facts?|closes))/.test(l) || (/\bbudget\b/.test(l) && /\b(list|show|give|options|start)\b/.test(l) && !!budget(l)), here = last === "idea";
    if (/\b(bought|my (buys?|plan|btc|bitcoin|bag|goal)|btc|bitcoin|signal|halving|price of|log|sats?|events?|checks?|closes?|weeks|reasons?|facts?|jokes?|cycles?|chapters?|goals?)\b/.test(l)) return null; if (!topic && !here) return null;
    let m = here && shelf && (l.match(/^\W*(?:(?:tell me (?:more )?about|whats?|more on|explain|show me|open|pick|i like|lets do)\s+)?(?:the\s+)?(?:number|no\.?|#|idea|option)?\s*(\d{1,2})(?:st|nd|rd|th)?(?:\s+one)?\W*$/) || l.match(/\b(first|second|third|fourth|fifth|last) one\b/));
    if (m) { const n = { first: 1, second: 2, third: 3, fourth: 4, fifth: 5, last: shelf.items.length }[m[1]] || +m[1], x = shelf.items[n - 1]; if (x) { picked = x; return { text: card(x), more: ["What do you think of it?", "Show more ideas"] }; } if (!/\b(ideas?|more)\b/.test(l)) return { text: `The list only goes up to ${shelf.items.length}. Pick a number from it.`, more: [] }; }
    const b = budget(l), free = b ? l.replace(b.text, " ") : l, c = free.match(/\b(\d{1,2})\b/), kind = kindsIn(l), more = /\b(more|next|other|others|different|else|another)\b/.test(l), cheap = /\b(cheap(er|est)?|low(er)? (cost|budget)|free|no money|broke)\b/.test(l), many = c || /\b(list|ideas|hustles|gigs|options|some|few|couple|bunch|all|every|businesses|jobs|ways)\b/.test(l);
    if (!topic && !b && !c && !kind && !more && !cheap && !/\b(list|all)\b/.test(l)) return null;
    if (!many && !b && !kind && !cheap && !(more && shelf)) return null; // a single idea: handled below
    const all = await getIdeas(); let want = c ? Math.max(1, +c[1]) : /\b(all|every)\b/.test(l) ? 60 : /\bcouple\b/.test(l) ? 2 : 5;
    if (more && shelf && !b && !kind && !cheap) {
      let intro = ""; if (!shelf.rest.length) {
        const order = TIERS.map((t) => t[0]), at = shelf.b ? order.indexOf(tiersIn(shelf.b)[0]) : 0, near = (x) => Math.abs(order.indexOf(x.b) - at);
        shelf.rest = all.filter((x) => !seen.has(x.name)).sort((x, y) => near(x) - near(y)); if (!shelf.rest.length) { const n = seen.size; seen = new Set(); shelf = null; return { text: `That's all ${n} ideas I have. Ask for ideas again and I'll start over.`, more: ["Give me 5 ideas", "Give me 5 online ideas"] }; }
        intro = shelf.b || shelf.kind ? `You've seen everything for ${[shelf.kind && shelf.kind.label + " ideas", shelf.b && label(shelf.b)].filter(Boolean).join(", ")}. Here are ${Math.min(want, shelf.rest.length)} others:\n` : "";
      }
      const add = shelf.rest.splice(0, want), from = shelf.items.length; shelf.items.push(...add); add.forEach((x) => seen.add(x.name)); return { text: (intro || `${add.length} more:\n`) + add.map((x, i) => `${from + i + 1}. **${x.name}:** ${short(x)}`).join("\n"), more: [`Tell me about number ${from + 1}`, "Show more ideas"] }; }
    const use = b || (cheap ? { lo: 0, hi: 50 } : here && shelf && shelf.b && !topic ? shelf.b : null), k = kind || (here && shelf && !topic && !cheap && !b ? shelf.kind : null), pool = all.filter((x) => !k || k.list.every((y) => isKind(y, x))), order = TIERS.map((t) => t[0]);
    const ids = use ? tiersIn(use) : order, hit = pool.filter((x) => ids.includes(x.b)), mix = (a) => a.map((x) => [Math.random(), x]).sort((x, y) => x[0] - y[0]).map((x) => x[1]);
    const low = use ? order.indexOf(ids[0]) : 0, cheaper = use ? pool.filter((x) => order.indexOf(x.b) < low).sort((x, y) => order.indexOf(y.b) - order.indexOf(x.b) || !!x.est - !!y.est) : [];
    const main = mix(hit).sort((x, y) => seen.has(x.name) - seen.has(y.name) || !!x.est - !!y.est), got = main.slice(0, want), fill = c ? cheaper.slice(0, Math.max(0, want - got.length)) : [];
    if (!got.length && !fill.length) return { text: `I don't have any ${k ? k.label + " " : ""}ideas ${use ? label(use) : "like that"} yet.`, more: ["Give me 5 ideas"] };
    if (!use && !k) got.sort((x, y) => order.indexOf(x.b) - order.indexOf(y.b));
    [...got, ...fill].forEach((x) => seen.add(x.name)); const items = [...got, ...fill], line = (x, i) => `${i + 1}. **${x.name}:** ${short(x)}`; shelf = { items, rest: [...main.slice(want), ...(fill.length ? cheaper.slice(fill.length) : [])], b: use, kind: k };
    const what = (n) => `${k ? k.label + " " : ""}${n === 1 ? "idea" : "ideas"}`; let text = got.length ? `${got.length === items.length && got.length < hit.length ? "Here are" : use || k ? "I have" : "Here are"} ${got.length} ${what(got.length)}${use ? " for " + label(use) : ""}:\n${got.map(line).join("\n")}` : `Nothing for ${label(use)}, but these cost less:`;
    if (fill.length) text += (got.length ? `\n**${fill.length} more that cost less to start:**` : "") + "\n" + fill.map((x, i) => line(x, got.length + i)).join("\n");
    if (c && items.length < want) text += `\nThat's all I have that fits.`; return { text: text + (items.some((x) => x.est) ? "\n\"est.\" means the cost is my estimate." : "") + "\nSay a number to hear more, or ask me which one is best.", more: ["Which one is best?", "Show more ideas"] };
  }
  // ---------- Opinions: weigh what is known about an idea, then say why ----------
  let told = 0, picked = null; // the idea being talked about
  const stem = (w) => w.replace(/(?:ing|ers?|ed|es|s)$/, "").replace(/(.)\1$/, "$1"), SKIP = new Set("a an the of for to in on and or with my me i is it be do you u think about good idea business hustle side start starting doing do worth what whats your thought opinion take should would could have get into make money small local people at from bad smart that this one really profitable legit scam any some like as job work pros cons rate how vs better than best which".split(" "));
  const words = (t) => (t.toLowerCase().replace(/[’']/g, "").replace(/photograph\w*/g, "photo").replace(/hotdog/g, "hot dog").match(/[a-z0-9]+/g) || []).filter((w) => !SKIP.has(w)).map(stem).filter((w) => w.length > 1);
  async function findIdea(q) { // the idea whose name fits best, or null
    const w = [...new Set(words(q))]; if (!w.length) return null; const all = await getIdeas(); let best = null, top = 0;
    for (const x of all) { const n = words(x.name), hit = w.filter((y) => n.includes(y)).length; if (!hit) continue; const sc = hit / w.length * .65 + hit / n.length * .35 - (x.est ? .01 : 0); if (sc > top) { top = sc; best = [x, hit / w.length]; } }
    if (best && best[1] > .6) return best[0]; const a = ALSO.find((x) => x[0].test(q.toLowerCase())); return (a && all.find((i) => a[1].test(i.name))) || null;
  }
  function weigh(x, b) { // plain rules, so every point can be explained
    const t = (c) => x.tags.includes(c), good = [], bad = [], mo = new Date().getMonth(), cold = mo > 9 || mo < 2, warm = mo > 2 && mo < 9; let n = 4;
    const add = (v, why) => { n += v; (v > 0 ? good : bad).push([Math.abs(v), why]); };
    if (b && x.lo >= b.hi) add(-3, `It costs more than your ${label(b)} budget.`); else if (x.hi <= 100) add(2, `You can test it for under ${usd(x.hi)}, so a miss won't hurt much.`); else if (x.hi <= 300) add(1.5, `It's cheap to test, under ${usd(x.hi)}.`); else if (x.hi <= 500) add(.5, "The startup cost is moderate."); else if (x.hi > 3000) add(-2, "It takes thousands up front before you know if it works."); else if (x.hi > 1000) add(-1, "You could spend over $1,000 before your first customer.");
    if (t("m")) add(1.5, "Customers can come back, so you aren't starting from zero each week.");
    if (t("b")) add(.5, "Businesses can be steadier customers than one-time buyers.");
    if (t("o") && !t("m")) add(-1, "Online is crowded, so the first sale can take a while."); else if (t("c")) add(-.5, "You pay for supplies and make it before you get paid."); else if (!t("x") && !t("r") && !t("o")) add(1, "You can get paid the day you do the work.");
    if (t("x")) add(-.5, "Your cash is stuck until things sell."); if (t("r")) add(-.5, "Damage and no-shows come out of your pocket.");
    if (t("l") || t("d") || t("f")) add(-1, t("d") ? "You need an FAA license first." : "You likely need a license or permit first."); else if (t("u")) add(-.5, "Older homes bring lead-paint rules.");
    if (t("w")) add(cold ? .5 : -1, cold ? "It's in season right now." : "It's out of season right now."); if (t("s")) add(warm ? .5 : -1, warm ? "It's in season right now." : "It mostly sells in warm weather, so it's a slow time to start.");
    if (t("p")) bad.push([.1, "It's physical, and your hours limit what you earn."]);
    return { n: Math.max(1, Math.min(9, Math.round(n))), raw: n, good: good.sort((p, q) => q[0] - p[0]).map((p) => p[1]), bad: bad.sort((p, q) => q[0] - p[0]).map((p) => p[1]) };
  }
  const says = (n) => (n >= 7 ? "I like it as a first try" : n >= 5 ? "Worth a small test" : n >= 3 ? "Mixed, so test it before spending much" : "I'd skip it for now");
  function proof(x) { // research that fits this idea
    const has = (c) => x.tags.includes(c) && !(c === "f" && x.tags.includes("a")), own = ["d", "z", "f", "u", "x", "j", "l", "p", "m"].filter(has), care = /babysit|date night|homework help/i.test(x.name) ? ["care"] : [];
    const turn = ["odds", "tax", "scam"][told++ % 3], ids = [...care, ...own].slice(0, 1).concat(turn); return ids.map((c) => facts.find((f) => f.tag === c)).filter(Boolean);
  }
  const cite = (a) => a.map((f) => ({ title: f.name, url: f.url }));
  function take(x, b) {
    const w = weigh(x, b), f = proof(x); picked = x;
    return { text: `**My take on ${x.name}: ${w.n} out of 10.** ${says(w.n)}.` + (w.good.length ? `\n**For it**\n${w.good.slice(0, 3).map((y) => "- " + y).join("\n")}` : "") + `\n**Against it**\n${[...w.bad.slice(0, 2), x.risk].map((y) => "- " + y).join("\n")}` + (f.length ? `\n**What the research says**\n${f.map((y) => `- ${y.text} (${y.name})`).join("\n")}` : "") + (x.est ? `\n**Cheapest way to test it:** ${x.first}` : "") + "\nI score on cost, repeat customers, paperwork and season. I can't see demand in your area.", src: cite(f), more: ["Which one is best?", "Show more ideas"] };
  }
  function rank3(items, b, what) {
    const r = items.map((x) => [x, weigh(x, b)]).sort((p, q) => q[1].raw - p[1].raw || !!p[0].est - !!q[0].est).slice(0, 3); picked = r[0][0]; const used = new Set(), plus = (w) => { const g = w.good.find((y) => !used.has(y)) || w.good[0] || "Nothing stands out in its favor."; used.add(g); return g; }, tag = ["odds", "scam", "tax"][told++ % 3], f = facts.filter((y) => y.tag === tag);
    return { text: `${what} I'd test **${r[0][0].name}** first.\n` + r.map(([x, w], i) => `${i + 1}. **${x.name}, ${w.n} out of 10:** ${plus(w)} Watch out: ${x.risk.replace(/^[A-Z](?=[a-z])/, (c) => c.toLowerCase())}`).join("\n") + (f.length ? `\n${f[0].text} (${f[0].name})` : "") + "\nThat's based on cost, repeat customers, paperwork and season. You know your area and skills better than I do.", src: cite(f), more: ["Why that one?", "Show more ideas"] };
  }
  const CON = /\b(fraud\w*|scams?|pyramid|bankrupt\w*|fail(?:s|ed|ure|ures)?|risk\w*|criticis\w*|criticiz\w*|low margins?|thin margins?|competition|competitors|illusion|mislead\w*|decepti\w+|exploit\w*|victims?|loss(?:es)?|lawsuits?|illegal|regulat\w+|licen[sc]\w+|expensive|debt|declin\w+|controvers\w+)\b/i, PRO = /\b(profitab\w+|popular|grow(?:n|ing|th)|demand|low(?:er)? (?:start-?up |overhead |capital )?costs?|inexpensive|flexib\w+|convenien\w+|success\w*)\b/i;
  async function wikiTake(sub) { // not on the list: read the whole Wikipedia page and weigh what it says
    let pg = (await wiki({ titles: sub, exintro: null, exlimit: "1" }))[0];
    if (!pg) { const r = (await wiki({ generator: "search", gsrsearch: sub, gsrlimit: "3" })).find((x) => words(sub).some((w) => words(x.title).includes(w))); if (r) pg = (await wiki({ titles: r.title, exintro: null, exlimit: "1" }))[0] || r; }
    if (!pg) return null; const body = pg.extract.split(/\n==\s*(?:See also|References|Notes|Further reading|External links)/)[0].replace(/^=+.*=+$/gm, ""), all = sentences(body).filter((t) => t.length > 40 && t.length < 260);
    const con = all.filter((t) => CON.test(t) && !PRO.test(t)), pro = all.filter((t) => PRO.test(t) && !CON.test(t)), c = con.length, p = pro.length, f = facts.filter((y) => y.tag === "scam" || y.tag === "odds");
    const lean = c + p < 2 ? "There isn't enough there for me to lean either way." : c > p * 1.5 ? "I lean **careful**. The page has more warnings than good signs." : p > c * 1.5 ? "I lean **worth a look**. The page has more good signs than warnings." : "I'm **split**. The good signs and warnings are about even.";
    const quote = (t) => "- " + (t.length > 170 ? t.slice(0, 167).replace(/\s\S*$/, "") + "…" : t);
    return { text: `I don't have **${pg.title}** on my list, so I read its Wikipedia page. ${lean}` + (p ? `\n**Good signs**\n${pro.slice(0, 2).map(quote).join("\n")}` : "") + (c ? `\n**Warnings**\n${con.slice(0, 2).map(quote).join("\n")}` : "") + (f.length ? `\n**What else I know**\n${f.map((y) => `- ${y.text} (${y.name})`).join("\n")}` : "") + "\nI'm matching words on a page, so read it yourself before you spend anything.", src: [{ title: pg.title, url: "https://en.wikipedia.org/?curid=" + pg.pageid }, ...cite(f)], more: ["Give me 5 ideas"] };
  }
  async function opinion(q) { // null when nobody asked for an opinion on an idea
    const l = digits(q).toLowerCase().replace(/[’']/g, ""), flat = (t) => " " + (t.toLowerCase().replace(/[’']/g, "").match(/[a-z0-9]+/g) || []).join(" ") + " ";
    if (/\b(think|good|worth|thoughts|opinion|rate|should i)\b/.test(l)) { const x = (await getIdeas()).filter((y) => / \S+ /.test(flat(y.name).trim() + " ") && flat(y.name).trim().includes(" ") && flat(l).includes(flat(y.name))).sort((y, z) => z.name.length - y.name.length)[0]; if (x) return take(x, budget(l)); }
    if (/\b(btc|bitcoin|crypto|coins?|eth|ethereum|solana|signal|my (buys?|plan|btc|bag|goal|habits)|halving|stocks?|etfs?|invest\w*|trading|feedback|buy|buying|wait|hold|hodl|sell(ing)? my|president|election|trump|biden|abortion|religion|god)\b/.test(l)) return null;
    const b = budget(l) || (shelf && shelf.b) || null, ask = /\b(what (do|would) (you|u) (think|pick|choose|do|recommend)|wdyt|(your|ur) (thoughts?|take|opinion|pick|favou?rite)|thoughts on|opinions? on|pros and cons|is (it|that|this|.{3,40}?) (a )?(good|bad|worth|smart|profitable|legit|scam|dumb)|worth (it|doing|trying|starting)|should i (start|do|try|get into|open)|good (idea|business|hustle)|rate )/.test(l), which = /\b(which|whats|what is|pick|choose|rank|your)\b.*\b(best|better|easiest|top|favou?rite|one|them|these)\b|\bbest (one|idea|hustle|business|side)|\bpick (one|for me)\b|\bbest\b.*\b(ideas?|hustles?|business(es)?|gigs?)\b/.test(l), why = /^\W*why (that one|this one|that)\W*$/.test(l) && picked && last === "idea";
    if (!ask && !which && !why && !/ (or|vs|versus) /.test(l)) return null; if (/\b(next|last|first) (halving|event)\b/.test(l)) return null;
    const all = await getIdeas(), idy = /\b(ideas?|hustles?|business(es)?|gigs?|start|side)\b/.test(l) || last === "idea";
    const pair = l.replace(/\b(which|what|whats)( one)?( is|s)?( the)? (better|best|smarter|easier)\b|\b(should i (do|start|try|pick)|is it better to (do|start)|would you (pick|do))\b/g, " ").match(/^\W*([a-z][a-z ]{2,40}?)\s+(?:or|vs\.?|versus)\s+([a-z][a-z ]{2,40}?)\W*$/);
    if (pair) { const x = await findIdea(pair[1]), y = await findIdea(pair[2]); if (x && y && x !== y) return rank3([x, y], b, "Between those two,"); }
    const num = l.match(/\b(?:number|no|#|idea|option)\s*(\d{1,2})\b/); if (num && shelf && shelf.items[num[1] - 1]) return take(shelf.items[num[1] - 1], b);
    if (why) return take(picked, b);
    if (which && idy) { const k = kindsIn(l), bb = budget(l); if (shelf && shelf.items.length > 1 && !k && !bb) return rank3(shelf.items, b, "Out of the ones I showed you,"); const pool = all.filter((x) => (!k || k.list.every((y) => isKind(y, x))) && (!b || (x.hi <= b.hi && x.hi > b.lo * .5))); if (pool.length) return rank3(pool, b, `${k || b ? `Out of ${pool.length} ${[k && k.label, "ideas", b && label(b)].filter(Boolean).join(" ")},` : `Out of all ${pool.length} ideas,`}`); }
    if (!ask) return null;
    const sub = l.replace(/\b(what (do|would) (you|u) think( about| of)?|wdyt( about| of)?|whats|(your|ur) (thoughts?|take|opinion)( on| about)?|thoughts on|opinions? on|pros and cons of|should i (start|do|try|get into|open)( doing)?|rate|is|are|would|it|that|this|worth (it|doing|trying|starting)|an?|the|really|actually|good|bad|smart|dumb|profitable|legit|scam|idea|business(es)?|side hustle|hustle|to start|rn|bro|tho|my own|as|still|for me|of|in 20\d\d)\b/g, " ").replace(/[^a-z0-9& -]/g, " ").replace(/\s+/g, " ").trim();
    if (!sub || /^(one|idea|these|them|those)$/.test(sub)) return picked && last === "idea" ? take(picked, b) : null;
    const x = await findIdea(sub); if (x) return take(x, budget(l));
    if (!/\b(business(es)?|hustles?|start|open|get into|profitable|legit|scam|worth|money|idea)\b/.test(l)) return null;
    try { return (await wikiTake(sub)) || { text: `I don't know enough about **${sub}** to have an opinion. I can weigh any idea on my list, or anything with a Wikipedia page.`, more: ["Give me 5 ideas", "What's the best idea under $100?"] }; } catch (e) { return { text: "I couldn't reach Wikipedia to read up on that. Check your connection, then try again.", more: [q] }; }
  }
  // ---------- Talking about one idea: "what is honey 22", "how do I start it", "do I need a license" ----------
  const flatten = (t) => " " + (t.toLowerCase().replace(/[’']/g, "").match(/[a-z0-9]+/g) || []).join(" ") + " ";
  const OFFIDEA = /\b(btc|bitcoin|crypto|signal|halving|my (buys?|plan|btc|bag|goal|habits)|bought|events?|price of|fear|etfs?|nasdaq|fed|forecast|trend)\b/;
  function unnumber(q) { // swap a list number for the idea it points to
    if (last !== "idea" || !shelf || /^\W*\d{1,2}\W*$/.test(q)) return q; const l = q.toLowerCase();
    if (OFFIDEA.test(l) || /\b(more|ideas|hustles|list|give|top|next|others?|another|under|over|below|budget|around|between|bucks|dollars|percent|hours?|days?|weeks?|months?|years?|people|jobs?)\b|[$%]|\d\s*(k|grand)\b|\d\s*(-|–)\s*\d/.test(l)) return q;
    const says = (ideas || []).some((x) => flatten(q).includes(flatten(x.name)) && (shelf.items.includes(x) || x.name.length > 4));
    return q.replace(/(?:\b(?:number|no\.?|idea|option)\s*|#\s*)?\b(\d{1,2})(?:st|nd|rd|th)?\b(?:\s+one\b)?/gi, (m, n) => { if (says) return ""; const x = shelf.items[n - 1]; if (!x) return m; const name = flatten(x.name).trim(); return words(x.name).some((w) => words(q).includes(w)) ? "" : name; });
  }
  const ASPECT = [["cost", /\b(how much (is|does|do|would|will|to|money (do|would|does))|costs?|price|expensive|afford|startup|investment)\b/], ["earn", /\b(how much .*(make|earn|profit|charge)|earn(ings?)?|profit(able)?|income|(make|making) (money|bank)|(can|could|do|would) (i|you|u) make|charge|pay(s|ing)? (well|off)|break ?even)\b/], ["start", /\b(how (do|would|can|should|to) ?(i|you|u)? ?(start|begin|do|get (into|started)|set)|steps?|get started|where do i (start|begin)|what do i do first|walk me through)\b/],
    ["risk", /\b(risks?|risky|dangerous|danger|safe|go wrong|downsides?|catch|problems?|worst)\b/], ["license", /\b(licen[sc]es?|permits?|legal|illegal|allowed|laws?|rules|certified|certification|llc)\b/], ["tax", /\b(tax(es)?|irs)\b/], ["insurance", /\b(insurance|insured|liable|liability)\b/], ["car", /\b(need|have|without|require)\b.*\b(car|truck|van|vehicle|drive)\b/], ["home", /\b((from|at) home|at my house|in my (garage|kitchen|apartment|room))\b/], ["season", /\b(season(al)?|winter|summer|year round|what time of year|right now|christmas)\b/], ["customers", /\b(customers?|clients?|advertise|marketing|find people|who (pays|buys|would pay))\b/]];
  const FILL = new Set("what whats is are it this that one the a an of to for on in with about tell me more explain show open pick do does did i you u can could would should need have how much many hey yo ok please so and or like mean means exactly even thing idea number would be will my get also then actually lol bro compare someone person who".split(" ").flatMap((w) => [w, stem(w)]));
  function aspects(x, keys) {
    const t = (c) => x.tags.includes(c), src = [], f = (c) => { const y = facts.find((z) => z.tag === c); if (y && !src.includes(y)) src.push(y); return y ? `${y.text} (${y.name})` : ""; }, out = [];
    const say = {
      cost: () => `**To start:** ${x.est ? `about ${x.cost}. That's my estimate, so check prices near you.` : x.cost + "."}`,
      earn: () => `**Money:** ${x.est ? `${x.pays} I don't have real earnings numbers for it.` : x.money}${x.hi <= 3000 ? ` As an example, if you cleared $50 a job, it would take ${Math.ceil(x.hi / 50)} job${x.hi > 50 ? "s" : ""} to earn back ${usd(x.hi)}.` : ""}`,
      start: () => x.steps ? `**How to start:**\n${x.steps.map((y, i) => `${i + 1}. **${y[0]}:** ${y[1]}`).join("\n")}` : `**First step:** ${x.first}\nThen do it for two or three people, write down your hours and costs, and set your price from that.`,
      risk: () => `**Main risk:** ${x.risk}`,
      license: () => { const c = ["d", "f", "z", "u", "x", "l"].find(t); return c ? `**Rules:** ${f(c)}${c === "l" ? "" : " Check your city and state too."}` : `**Rules:** I don't know of a special license for this one, but I can't see your local rules. ${f("l")}`; },
      tax: () => `**Taxes:** ${f("tax")}`, insurance: () => `**Insurance:** ${f("p")}`,
      car: () => `**Getting around:** ${t("t") ? "You'd want a truck or trailer." : t("v") ? "You'd want a car, since you go to the customer." : "You can likely do this one without a car."}`,
      home: () => `**From home:** ${t("h") || t("o") ? "Yes, you can do most of it from home." : "Not really. The work happens somewhere else."}`,
      season: () => `**Season:** ${t("w") ? "It's mostly a winter or holiday thing." : t("s") ? "It's mostly a warm-weather thing." : "It isn't tied to a season."}`,
      customers: () => `**Customers:** ${t("b") ? "Businesses pay for this one, so walk in or call a few." : "Start with people you know, then local groups."} ${x.pays}`
    };
    keys.forEach((k) => out.push(say[k]())); picked = x;
    const next = [["start", "How do I start it?"], ["risk", "What's the risk?"], ["license", "Do I need a license?"], ["earn", "How much could it make?"]].filter((y) => !keys.includes(y[0])).slice(0, 2).map((y) => y[1]);
    return { text: `**${x.name}**\n${out.join("\n")}`, src: cite(src), more: [...next, "What do you think of it?"] };
  }
  async function about(q) { // null when this isn't about one idea
    if (/^\W*i(?:[’']?m| am)? (really )?(have|own|got|like|love|enjoy|into|good)\b/i.test(q) && !/\?/.test(q)) return null; // telling me about yourself
    const l = digits(q).toLowerCase().replace(/[’']/g, ""); const here = last === "idea", all = await getIdeas(), fl = flatten(l);
    let keys = ASPECT.filter((a) => a[1].test(l)).map((a) => a[0]); if (keys.includes("earn")) keys = keys.filter((k) => k !== "cost" || /\b(cost|start)/.test(l));
    const named = all.filter((x) => { const n = flatten(x.name); return fl.includes(n) && (here || n.trim().includes(" ")); }).sort((x, y) => y.name.length - x.name.length); let x = named[0]; if (OFFIDEA.test(l) && !x) return null;
    if (/\b(compare|difference between|versus|vs|or|better)\b/.test(l) && named.length > 1) return rank3(named.slice(0, 3), null, "Comparing those,");
    if (/\b(ideas|hustles|list|more ideas|others?|another)\b/.test(l) && !x) return null;
    const rest = words(fl).filter((w) => !FILL.has(w) && !/^\d+$/.test(w)), left = rest.filter((w) => !keys.length || !/^(cost|much|pric|expensiv|afford|startup|invest|earn|profit|profitabl|incom|charg|pay|wel|off|break|even|step|first|begin|walk|through|risk|risky|danger|dangerou|saf|go|wrong|downsid|catch|problem|worst|licen|license|licens|licenc|licence|permit|legal|illegal|allow|law|rul|certifi|certification|llc|tax|ir|insur|insurance|insuranc|liabl|liability|car|truck|van|vehicl|driv|requir|without|hom|hous|garag|kitchen|apartm|apartment|room|season|seasonal|wint|sum|year|round|tim|right|now|christma|custom|client|advertis|market|find|who|buy|bank|set)$/.test(w));
    if (!x && here && shelf && left.length) { const hit = shelf.items.map((i) => [i, left.filter((w) => words(i.name).includes(w)).length]).filter((y) => y[1] === left.length); if (hit.length === 1 || (hit.length && keys.length)) x = hit[0][0]; }
    if (!x && keys.length && left.length >= (here ? 1 : 2)) { const i = await findIdea(left.join(" ")); if (i && left.every((w) => words(i.name).includes(w))) x = i; }
    if (!x && here && picked && keys.length && !left.length) x = picked;
    if (!x) return null; if (keys.length) return aspects(x, keys.slice(0, 3));
    const own = words(x.name), odd = left.filter((w) => !own.includes(w)); picked = x;
    if (!here && odd.length) return null;
    return { text: (odd.length ? "I'm not sure about that part, but here's what I have.\n" : "") + card(x), more: ["How do I start it?", "What do you think of it?", "Show more ideas"] };
  }
  async function fits(q) { // "I like cooking", "something with bikes", "I have a garage": search inside every idea
    const l = q.toLowerCase().replace(/[’']/g, ""), m = l.match(/\b(?:something|anything|ideas?|hustles?|business(?:es)?|one|ones|jobs?) (?:with|for|about|involving|using|around|where i|that uses?)\s+(.+)|\bi(?:m| am)? (?:like|love|enjoy|have|own|got|know|know how to|into|good at|good with|really good at|really good with|really like|really into)\s+(.+)|\b(?:good|great) (?:at|with)\s+(.+)/); if (!m || OFFIDEA.test(l) || budget(digits(l)) || /\b(i have (a )?(question|no)|i like (it|that|this)|i love (you|it|that))\b/.test(l)) return null;
    if (last !== "idea" && !/\b(ideas?|hustles?|business(es)?|gigs?|money|earn|side)\b|^\W*(something|anything) (with|for|about|involving|using)\b|\bgood (at|with)\b/.test(l)) return null;
    const want = [...new Set(words(m[1] || m[2] || m[3]))].filter((w) => !FILL.has(w) && !/^(lot|few|old|new|extra|spar|free|tim|can|use|using|work|lov|lik|me|give|idea|there|any)$/.test(w)); if (!want.length && !(brain && /\b(old|people|seniors?)\b/.test(l))) return null;
    const all = await getIdeas(), body = all.map((x) => [x, new Set(words(x.name)), new Set(words(`${x.pays} ${x.first || ""}`))]), df = (w) => body.filter((y) => y[1].has(w) || y[2].has(w)).length;
    let ws = want.map((w) => [w, 1]); if (!brain && !want.some(df)) { const n = await loadNet().catch(() => null); if (n) want.forEach((w) => near(n, m[1] || m[2] || m[3]).forEach(([v, c]) => ws.push([v, c]))); }
    const sim = await alike((m[1] || m[2] || m[3]).replace(/^(a|an|the|my)\s+/, "")).catch(() => null), ok = sim ? [...sim.values()].sort((y, z) => z - y)[9] : 0;
    const hit = body.map(([x, a, b]) => [x, (sim && sim.get(x.name) >= Math.max(.34, ok) ? sim.get(x.name) : 0) + (sim ? .6 : 1) * ws.reduce((t, [w, c]) => t + (a.has(w) ? 2 * c : b.has(w) ? c : 0) / Math.sqrt(1 + df(w)), 0)]).filter((y) => y[1] > 0).sort((y, z) => z[1] - y[1] || weigh(z[0]).raw - weigh(y[0]).raw).map((y) => y[0]); if (!hit.length) return null;
    const items = hit.slice(0, 5); items.forEach((x) => seen.add(x.name)); shelf = { items, rest: hit.slice(5), b: null, kind: null };
    return { text: `${items.length === 1 ? "This one fits" : "These fit"} that best:\n${items.map((x, i) => `${i + 1}. **${x.name}:** ${short(x)}`).join("\n")}\nSay a number to hear more, or ask me which one is best.`, more: items.length > 1 ? ["Which one is best?", "Show more ideas"] : ["Tell me about number 1"] };
  }
  function near(n, text) { // words with a close meaning, from the word vectors already on the device
    const out = [], len = (r) => { let t = 0; for (let d = 0; d < n.dim; d++) t += n.emb[r * n.dim + d] ** 2; return Math.sqrt(t) || 1; };
    norm(text).filter((w) => n.ix.has(w) && !STOP.has(w) && !FILL.has(w)).forEach((w) => { const a = n.ix.get(w), la = len(a), top = []; n.ix.forEach((r, v) => { if (r === a) return; let t = 0; for (let d = 0; d < n.dim; d++) t += n.emb[a * n.dim + d] * n.emb[r * n.dim + d]; top.push([stem(v), t / la / len(r)]); }); top.sort((x, y) => y[1] - x[1]).slice(0, 12).forEach((x) => x[1] > .6 && out.push(x)); }); return out;
  }
  function sums(q) { // "15% of 400", "12 x 30", "200 / 8"
    const l = q.toLowerCase().replace(/,(?=\d{3})/g, "").replace(/\$/g, ""), out = (n) => Number(n.toFixed(4)).toLocaleString("en-US", { maximumFractionDigits: 4 });
    let m = l.match(/(\d+(?:\.\d+)?)\s*(?:%|percent)\s*(?:of|off)\s*(\d+(?:\.\d+)?)(k?)\W*$/); if (m) { const v = +m[2] * (m[3] ? 1000 : 1), part = v * m[1] / 100; return / off /.test(l) ? `${m[1]}% off ${out(v)} is **${out(v - part)}**.` : `${m[1]}% of ${out(v)} is **${out(part)}**.`; }
    m = l.match(/^\W*(?:whats|what's|what is|how much is|calculate|solve)?\s*(\d+(?:\.\d+)?)\s*(\+|-|\*|x|×|\/|÷|plus|minus|times|divided by)\s*(\d+(?:\.\d+)?)\s*[=?]?\s*$/); if (!m) return null;
    const a = +m[1], b = +m[3], o = m[2]; if (/^(\/|÷|div)/.test(o) && !b) return "You can't divide by zero."; return `That's **${out(/^(\+|plus)/.test(o) ? a + b : /^(-|minus)/.test(o) ? a - b : /^(\/|÷|div)/.test(o) ? a / b : a * b)}**.`;
  }
  function nav(q) {
    const l = q.toLowerCase(), t = /\b(asset|hustle|idea)/.test(l) ? "assets" : /\b(night|bedtime|story|chapter)/.test(l) ? "night" : /\b(income|goal|5k)\b/.test(l) ? "plan" : /\b(dca|buy plan)\b/.test(l) ? "btc" : /\bplan\b/.test(l) ? "plan" : /\b(btc|bitcoin|main|home|chart|first|price)\b/.test(l) && !/\b(refresh|reload|update|latest|newest|sync)\b/.test(l) ? "btc" : null;
    if (!t) { files = null; $("refresh").click(); return { text: "Refreshing the numbers now.", more: ["What's the price?"] }; }
    const b = document.querySelector(`#tabbar [data-tab=${t}]`); b.click(); const name = { btc: "BTC", assets: "Assets", plan: "Plan", night: "Night" }[t]; setTimeout(() => $("cb").close(), 700); return { text: `Opening the ${name} tab.`, more: [] };
  }
  function logbuy(q, s) {
    const l = digits(q); let price = null, usdIn = null, m = l.match(/(?:\bat|@)\s*(\$?\s*\d[\d,.]*\s*(?:k|thousand)?)\b/); if (m) { price = money(m[1]); if (price < 1000 && price >= 10) price *= 1000; }
    const rest = m ? l.replace(m[0], " ") : l, sats = rest.match(/(\d[\d,]*)\s*sats?\b/), coin = rest.match(/(\d*\.\d+|\d+)\s*(?:btc|bitcoins?)\b/); price = price || s.price;
    if (!price) return { text: none("the price"), more: [] };
    if (sats) usdIn = parseFloat(sats[1].replace(/,/g, "")) / 1e8 * price; else if (coin && parseFloat(coin[1]) < 10 && !/\$\s*\d|dollar|buck/.test(rest)) usdIn = parseFloat(coin[1]) * price; else usdIn = money(rest);
    if (!usdIn) { pending = { kind: "amount", price }; return { text: "How much did you spend? You can say something like **$50**.", more: [] }; }
    const when = new Date(Date.now() - (/\byesterday\b/.test(l) ? 864e5 : 0)).toLocaleDateString("en-CA"), buy = { date: when, usd: Math.round(usdIn * 100) / 100, price: Math.round(price * 100) / 100 };
    pending = { kind: "confirm", buy }; return { text: `Save this buy? **${usd(buy.usd)}** at **${usd(buy.price)}** on ${day(when)}. That's ${(buy.usd / buy.price).toFixed(6)} BTC.` + (m ? "" : "\nI used today's price. If yours was different, tell me again with \"at\" and the price."), more: [["Yes, save it", "yes"], ["No", "no"]] };
  }
  async function saveBuy(buy) { const { buys = [] } = await chrome.storage.local.get("buys"); buys.push(buy); buys.sort((a, b) => a.date.localeCompare(b.date)); await chrome.storage.local.set({ buys }); $("refresh").click(); }
  async function undoBuy(buy) { const { buys = [] } = await chrome.storage.local.get("buys"), i = buys.findIndex((b) => b.date === buy.date && b.usd === buy.usd && b.price === buy.price); if (i >= 0) buys.splice(i, 1); await chrome.storage.local.set({ buys }); $("refresh").click(); return i >= 0; }

  // What each topic leads to when someone says "why" or "tell me more", and the follow-ups offered.
  const NEXT = { price: "top", signal: "change", change: "scores", should: "backtest", compare: "top", top: "compare", events: "mood", mood: "etf", etf: "research", research: "etf", forecast: "signal", backtest: "compare", halving: "compare", scores: "average", average: "weekly", weekly: "research", tech: "research", buys: "feedback", plan: "feedback", feedback: "plan", simple: "signal", goal: "idea", idea: "idea", night: "goal", worry: "simple", joke: "joke" };
  const QUESTION = { price: "What's the price?", signal: "What does the signal mean?", change: "What has to change for a buy zone?", should: "Should I buy now?", compare: "How does this compare with past cycles?", top: "Where are the top and low?", events: "What events are coming up?", mood: "How scared is the market?", etf: "How are ETF flows?", research: "Why did BTC move?", forecast: "Where is BTC going?", backtest: "Has this signal worked before?", halving: "When is the next halving?", scores: "Is BTC cheap or expensive?", average: "Where are the averages and support?", weekly: "How did the last weeks close?", tech: "Is BTC following stocks?", buys: "How are my buys doing?", plan: "How is my plan going?", feedback: "Give me feedback on my buys", simple: "Give me a quick summary", goal: "How close am I to my $5K goal?", night: "What's tonight's chapter?", idea: "Give me a side hustle idea", nav: "Refresh the numbers", logbuy: "Log a buy", define: "What does DCA mean?", worry: "I'm stressed about my money", joke: "Tell me a joke", who: "Who are you?", help: "What can you do?", time: "What day is it?" };
  const CANON = new Map(Object.entries(QUESTION).map(([k, v]) => [v.toLowerCase(), k])); ASK.forEach((q, i) => CANON.set(q.toLowerCase(), ["signal", "feedback", "research", "maths"][i]));
  const moreFor = (t) => { const a = NEXT[t], b = a && NEXT[a]; return [a, b].filter((x, i, l) => x && x !== t && l.indexOf(x) === i).map((x) => QUESTION[x]); };

  async function answer(q, forced) {
    const low = q.toLowerCase().replace(/’/g, "'"), s = await snapshot();
    if (/\b(kill myself|killing myself|end my life|end it all|suicid|want to die|don'?t want to (be here|live)|hurt myself|better off dead)\b/.test(low)) { pending = null; return { text: "I'm really glad you said that. You matter a lot more than any number on this page.\nAre you safe right now? If you might act on this, please call or text **988** now. It's the Suicide & Crisis Lifeline in the US, free, any time. If you're in danger, call **911**.\nIf someone you trust is close by, tell them what you just told me and stay with them.", more: [] }; }
    if (pending) {
      const p = pending, yes = forced === "yes" || /^(y|ye|yes|yeah|yep|yup|sure|ok|okay|save it|do it|correct|right)\b/.test(low), no = forced === "no" || /^(n|no|nah|nope|cancel|stop|never ?mind|wrong|don'?t)\b/.test(low);
      if (p.kind === "confirm" && yes) { pending = { kind: "undo", buy: p.buy }; await saveBuy(p.buy); last = "buys"; return { text: `Saved: ${usd(p.buy.usd)} at ${usd(p.buy.price)}. It's only on this device.`, more: [["Undo that", "undo"], "How are my buys doing?"] }; }
      if (p.kind === "undo" && (forced === "undo" || /^undo\b/.test(low))) { pending = null; return { text: (await undoBuy(p.buy)) ? "Removed it." : "I couldn't find that buy to remove.", more: ["How are my buys doing?"] }; }
      if (p.kind !== "undo" && no) { pending = null; return { text: "Okay, I didn't save anything.", more: [] }; }
      if (p.kind === "amount" && /\d/.test(digits(q))) { pending = null; return logbuy(digits(q) + (p.price !== s.price ? " at " + p.price : ""), s); }
      if (p.kind !== "undo") pending = null;
    }
    if (forced === "undo") return { text: "There's nothing to undo.", more: [] };
    await recall().catch(() => {});
    if (!forced) { const n = sums(q); if (n) return { text: n, more: [] }; }
    const said = q; if (!forced) q = unnumber(q);
    if (!forced) { const ab = await about(q).catch(() => null); if (ab && (/ out of 10:/.test(ab.text) || !/\b(think|thoughts|opinion|worth|good|should i|better|best)\b/i.test(q))) { last = "idea"; return ab; } const o = await opinion(q).catch(() => null); if (o) { last = "idea"; return o; } const ft = await fits(q).catch(() => null); if (ft) { last = "idea"; return ft; } q = said; const i = await ideaTurn(q).catch(() => null); if (i) { last = "idea"; return i; } }
    const m = maths(q, s); if (m) { last = "buys"; return { text: m, more: [QUESTION.buys, QUESTION.signal] }; }
    // "what is passive income": a plain definition. Words that also have a live number on the page go to the network instead.
    const w = subject(q), g = /^\W*(?:what(?:'?s| is| are)|define|explain|what does)\b(?! (?:the|my)\b)/.test(low) && TERMS.find((x) => x[0].test(w) && w.match(x[0])[0].length >= w.length * .8);
    if (!forced && g && !/fear|greed|realized|average|funding|support|btc|bitcoin|volume|halv|etf|nasdaq/.test(w)) return { text: g[1], more: [QUESTION.simple] };
    let t = forced || CANON.get(low.trim()) || (/\b(news|headlines?|current events)\b/.test(low) && !/\b(write|ideas?|side hustle|business)\b/.test(low) ? "research" : null), rank = null;
    if (!t) { rank = await understand(q); t = rank[0][0]; if (OTHERCOIN.test(low) && !/\b(btc|bitcoin|nasdaq|vs|than|difference)\b/.test(low) && t !== "define") { t = "other"; rank[0][1] = 1; } }
    if (rank && t === "logbuy" && (!/\b(bought|buys?|buying|purchas\w*|log|logged|record|save|add|mark|put|grabbed|picked up|scooped|copped|threw|dropped|spent|got|track|note|enter|made|btc|bitcoins?|sats?|dca)\b/.test(low) || /\b(list|ideas?|budget|hustles?)\b/.test(low))) { rank.shift(); t = rank[0][0]; rank[0][1] = Math.min(rank[0][1], .39); }
    if (rank && t !== "other" && t !== "define" && rank[0][1] < .6 && !/\b(btc|bitcoin|my|signal|buy|sell|market|price|plan|cycle|it)\b/.test(low) && (FACT.test(q) || (await ideaFor(q).catch(() => null)))) { const g = await general(q); if (g.src || /^\*\*/.test(g.text)) return g; }
    if (t === "define") { const d = term(q); if (d && d.strong) return { text: d.text, more: [QUESTION.signal] }; return general(q, d && d.text); }
    if (t === "other") return general(q);
    if (rank && rank[0][1] < .4) { const opts = rank.filter((r) => QUESTION[r[0]]).slice(0, 3).map((r) => QUESTION[r[0]]); return { text: "I'm not sure what you meant. Was it one of these?", more: opts }; }
    if (t === "repeat") { const p = [...msgs].reverse().find((x) => x.who === "ai"); return { text: p ? p.text : "I haven't said anything yet.", more: [] }; }
    if (t === "more" && last === "wiki" && reading) { const a = reading.rest.splice(0, 3); return a.length ? { text: a.join(" ").slice(0, 800), src: reading.src, more: reading.rest.length ? ["Tell me more"] : [] } : { text: "That's all I have. Tap the link for the full page.", src: reading.src, more: [] }; }
    if (t === "more") { t = last ? NEXT[last] || "simple" : "simple"; }
    if (t === "nav") return nav(q); if (t === "logbuy") return logbuy(q, s);
    if (!["hello", "thanks", "bye", "who", "help", "time"].includes(t)) last = t;
    if (t === "idea" && budget(digits(q))) { const i = await ideaTurn(q, true).catch(() => null); if (i) return i; }
    if (t === "idea") return { text: await idea(q), more: ["Give me another idea", QUESTION.goal] };
    return { text: SAY[t](s, q), more: t === "hello" ? ASK.slice(0, 3) : t === "help" ? [QUESTION.simple, QUESTION.feedback, QUESTION.idea] : moreFor(t) };
  }

  // ---------- The big AI (off until he turns it on): a 1 GB language model on this phone's graphics chip ----------
  // It only writes answers to everyday questions. Bitcoin, buys and plan answers stay on the page's own numbers.
  // If the page dies twice while it is loading or writing, it turns itself off.
  const BIG = "LiquidAI/LFM3-1.7B-GGUF", BIGK = LS + ":big"; let big = store(localStorage, BIGK) || {}, bigLLM = null, bigWait = null, bigReady = false, bigNote = "", bigState = "";
  const bigSave = () => store(localStorage, BIGK, big);
  if (big.busy) { big.strikes = (big.strikes || 0) + 1; big.busy = 0; if (big.strikes >= 2) { big.on = false; bigNote = "I turned the big AI off because the page closed while it was running. Tap 🧠 to try again."; } bigSave(); }
  const bigButton = () => $("cbBig").setAttribute("aria-pressed", !!big.on);
  const engine = () => import("./data/big/index.js?v=1").then((m) => (bigLLM = bigLLM || new m.WebGLLM({ contextLength: 2048, promptCacheBytes: 32 * 2 ** 20, promptCacheDiskBytes: 0 })));
  function bigLoad() {
    if (!big.on) return Promise.resolve(null);
    return (bigWait = bigWait || (async () => {
      const { WebGLLM } = await import("./data/big/index.js?v=1"); if (!WebGLLM.isSupported()) throw Object.assign(new Error("unsupported"), { code: "webgl2-unavailable" });
      const l = await engine(); let started = false;
      await l.loadModel(BIG, { contextLength: 2048, onProgress: (p) => { if (p.phase === "load" && !started) { started = true; big.busy = 1; bigSave(); } bigState = p.phase === "download" ? `still downloading (${Math.min(100, Math.round((p.progress / 0.9) * 100))}%)` : "still starting"; if ($("cb").open && !busy) foot(p.phase === "download" ? `Downloading the big AI: ${Math.min(100, Math.round((p.progress / 0.9) * 100))}% (one time, about 1 GB)` : "Starting the big AI…"); } });
      big.busy = 0; big.strikes = 0; bigSave(); bigReady = true; bigState = ""; big.err = ""; if ($("cb").open && !busy) foot("Big AI is on."); return l;
    })().catch((e) => {
      console.error(e); big.busy = 0; bigWait = null; bigReady = false; big.err = String((e.code ? e.code + ": " : "") + (e.message || e)).slice(0, 160); bigState = "couldn't load (" + big.err + ")";
      if (/webgl2-unavailable|unsupported|model-not-supported/.test(e.code + " " + e.message)) { big.on = false; bigButton(); foot("This phone's browser can't run the big AI, so I turned it off."); }
      else if (/storage-full/.test(e.code)) { big.on = false; bigButton(); foot("Not enough free space for the big AI (about 1 GB), so I turned it off."); }
      else foot("The big AI didn't load this time. The regular Ask still works."); bigSave(); return null;
    }));
  }
  function bigDrop() { bigReady = false; bigState = ""; bigWait = null; if (bigLLM) bigLLM.unloadModel().catch(() => {}); if (big.busy) { big.busy = 0; bigSave(); } }
  $("cbBig").onclick = async () => {
    if (busy) return;
    if (!big.on) {
      if (!confirm("Turn on the big AI?\n\nIt downloads about 1 GB one time, so use Wi-Fi. It runs on this phone and your questions stay here.\n\nIt's smarter for everyday questions but can still be wrong. It could close the page on some phones. If that happens twice, it turns itself off.")) return;
      big = { on: true }; bigSave(); bigButton(); foot("Getting the big AI ready…"); bigLoad(); return;
    }
    big.on = false; bigSave(); bigButton(); const del = confirm("Big AI is off. Also delete its 1 GB download from this phone?"); bigDrop();
    if (del) await engine().then((l) => l.models.delete(BIG)).catch(() => {}); foot(del ? "Big AI is off and deleted." : "Big AI is off. Tap 🧠 to turn it back on.");
  };
  const MONEYQ = /\b(btc|bitcoin|crypto|coins?|sats?|price|signal|buy|buys|bought|buying|sell|selling|sold|hold|holding|dca|plan|invest\w*|stocks?|market|etf|halving|fear|greed|portfolio|lost|losing|loss|losses|average|wallet|exchange)\b/i;
  const wantsBig = (q, a, any) => big.on && (bigReady || any) && !MONEYQ.test(q) && !a.more.some((m) => Array.isArray(m)) && !/988|Save this buy|How much did you spend|^Saved:|Removed it|didn't save/.test(a.text) &&
    (/^I'm not sure what you meant|^I don't have a good answer/.test(a.text) || !!a.src || /My take on| out of 10:/.test(a.text) || /^\W*(write|draft|explain|describe|tell me (why|how)|how (do|can|should|would|could) i|why|what should|help me|give me (tips|advice|a plan)|is it (smart|better)|which (is|one|would)|compare|should i|what do you think|can you)\b/i.test(q));
  const BIGSYS = "You are Ask, a friendly helper in Jay's phone app. He's working toward $5,000 a month from side hustles. Answer in 2 to 5 short, plain sentences. When he asks what you think, give your opinion and one reason. If notes are given, use them and don't contradict them. Never make up prices, costs or facts you aren't sure of. Never give advice about buying, selling or holding bitcoin, crypto or stocks. Don't use placeholders like [Your Name].";
  const ADVICE = /\b(buy|buying|sell|selling|hold|holding|cut (your )?loss(es)?|stay out|all in|load up|dump|invest|investing)\b[^.!?]*\b(btc|bitcoin|crypto|coins?|stocks?|market|shares)\b|\b(btc|bitcoin|crypto|stocks?)\b[^.!?]*\b(buy|sell|hold|invest)|\b(pause|stop|keep|start) (buying|selling)|\bstay out\b|\bcut (your )?loss|\b(buy|sell) (it|everything|now|more|the dip)\b|\btake profits?\b/i;
  async function bigReply(q, a, el) {
    const notes = a.src || /My take on| out of 10:/.test(a.text) ? a.text.replace(/\*\*/g, "").slice(0, 1200) : "";
    const hist = msgs.slice(-4).map((m) => ({ role: m.who === "user" ? "user" : "assistant", content: m.text.replace(/\*\*/g, "").slice(0, 600) }));
    let out = ""; big.busy = 1; bigSave();
    try {
      const st = await bigLLM.chat.completions.create({ model: BIG, stream: true, reasoning_effort: "none", max_tokens: 260, temperature: 0.4, messages: [{ role: "system", content: BIGSYS }, ...hist, { role: "user", content: (notes ? "Notes: " + notes + "\n\n" : "") + q }] });
      for await (const c of st) { out += (c.choices[0] && c.choices[0].delta && c.choices[0].delta.content) || ""; el.textContent = ""; fill(el, out.replace(/<think>[\s\S]*?(<\/think>|$)/g, "") || "…"); down(); }
    } finally { big.busy = 0; big.strikes = 0; bigSave(); }
    out = out.replace(/<think>[\s\S]*?<\/think>/g, "").trim();
    return !out || ADVICE.test(out) || /\[[A-Z][^\]]{2,30}\]/.test(out) ? null : out;
  }

  // ---------- Voice ----------
  const canSpeak = "speechSynthesis" in window, Rec = window.SpeechRecognition || window.webkitSpeechRecognition; let rec = null;
  function say(text) {
    if (!canSpeak) return; speechSynthesis.cancel();
    const clean = text.replace(/\*\*/g, "").replace(/^- ✓ /gm, "Passing: ").replace(/^- ✗ /gm, "Not yet: ").replace(/^- /gm, "").replace(/−(?=\d)/g, "minus ").replace(/\+(?=\d)/g, "up ").replace(/\bBTC\b/g, "bitcoin").replace(/\$([\d,]+)M\b/g, "$1 million dollars").replace(/~/g, "about ").replace(/([^.!?:,\n])\n/g, "$1. ").replace(/\n/g, " ");
    const u = new SpeechSynthesisUtterance(clean); u.lang = "en-US"; u.rate = 1.05; speechSynthesis.speak(u);
  }
  function voiceButton() { const b = $("cbVoice"); b.hidden = !canSpeak; b.textContent = speak ? "🔊" : "🔈"; b.setAttribute("aria-pressed", speak); }
  $("cbVoice").onclick = () => { speak = !speak; store(localStorage, LS + ":speak", speak); if (!speak && canSpeak) speechSynthesis.cancel(); voiceButton(); foot(speak ? "Answers will be read out loud." : ""); };
  const foot = (t) => { $("cbFoot").textContent = t || "Runs on this device. General facts come from Wikipedia. Can be wrong. Not financial advice."; };
  if (Rec) {
    $("cbMic").hidden = false;
    $("cbMic").onclick = () => {
      if (rec) { rec.stop(); return; } if (canSpeak) { speechSynthesis.cancel(); speechSynthesis.speak(new SpeechSynthesisUtterance("")); } // the empty line lets iPhones speak the answer later
      const r = (rec = new Rec()); r.lang = "en-US"; r.interimResults = true; let heard = "", failed = "";
      r.onresult = (e) => { heard = [...e.results].map((x) => x[0].transcript).join(""); $("cbIn").value = heard; };
      r.onerror = (e) => { failed = e.error; };
      r.onend = () => { rec = null; $("cbMic").classList.remove("on"); $("cbMic").setAttribute("aria-label", "Ask by voice"); foot(failed === "not-allowed" || failed === "service-not-allowed" ? "The mic is blocked. Allow it in your browser settings, or type instead." : heard ? "" : "I didn't hear anything. Tap the mic and try again."); if (heard.trim()) { $("cbIn").value = ""; send(heard, { aloud: true }); } };
      try { r.start(); $("cbMic").classList.add("on"); $("cbMic").setAttribute("aria-label", "Stop listening"); foot("Listening…"); } catch (e) { rec = null; foot("The mic didn't start. Type your question instead."); }
    };
  }

  async function send(q, o = {}) { loadBrain();
    q = q.trim(); if (!q || busy) return; busy = true;
    if (!msgs.length) log.textContent = ""; log.querySelectorAll(".cbChips").forEach((e) => e.remove());
    const mine = bubble("user", q); down(); let a;
    try { a = await answer(q, o.run); } catch (e) { console.error(e); a = { text: "I couldn't load. Check your connection, then try again.", more: [q] }; }
    if (!bigReady && big.on && wantsBig(q, a, true)) a = { ...a, text: a.text + `\n\n(The big AI is ${bigState || (big.err ? "not loaded: " + big.err : "still getting ready")}, so the regular Ask answered.)` };
    if (wantsBig(q, a)) { const el = bubble("ai", "…"); down(); const t = await bigReply(q, a, el).catch((e) => { console.error(e); return null; }); el.remove(); if (t) a = { text: t, src: a.src, more: a.more }; }
    bubble("ai", a.text, a.src); chips(a.more.filter((x) => x !== q)); down();
    if (mine.getBoundingClientRect().top < log.getBoundingClientRect().top) log.scrollTop += mine.getBoundingClientRect().top - log.getBoundingClientRect().top - 8; // long answer: start at its top
    msgs = [...msgs.slice(-40), { who: "user", text: q }, { who: "ai", text: a.text, src: a.src }]; store(sessionStorage, LS, msgs); remember(); busy = false;
    if (speak || o.aloud) say(a.text);
  }
  $("cbOpen").onclick = () => { $("cb").showModal(); voiceButton(); bigButton(); foot(bigNote); bigNote = ""; draw(); bigLoad(); loadNet().catch(() => {}); loadBrain(); };
  $("cbX").onclick = () => $("cb").close(); $("cb").onclose = () => { bigDrop(); if (rec) rec.abort(); if (canSpeak && !speak) speechSynthesis.cancel(); };
  $("cb").onclick = (e) => { if (e.target === $("cb")) $("cb").close(); };
  $("cbNew").onclick = () => { if (busy) return; msgs = []; last = pending = reading = shelf = picked = null; seen = new Set(); remember(); store(sessionStorage, LS, msgs); if (canSpeak) speechSynthesis.cancel(); draw(); };
  $("cbForm").onsubmit = (e) => { e.preventDefault(); const q = $("cbIn").value; if (!q.trim() || busy) return; $("cbIn").value = ""; send(q); };
  $("cbIn").onkeydown = (e) => { if (e.key === "Enter" && !e.shiftKey && !e.isComposing) { e.preventDefault(); $("cbForm").requestSubmit(); } };
  window.__ask = { wantsBig, ADVICE, big: () => big, loadBrain, understand, alike, classify: async (q) => classify(q, await loadNet()), answer };
})();
