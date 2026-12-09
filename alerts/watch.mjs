// Event watcher: 5-minute heads-up before scheduled releases, then (for Fed events) an alert
// the moment the statement/minutes appear on federalreserve.gov, then BTC's reaction 15 min later.
// Started by the checker when an event is near; waits in chunks under GitHub's 6-hour job limit.
import fs from "node:fs";
import path from "node:path";
import { createRequire } from "node:module";

const here = path.dirname(new URL(import.meta.url).pathname);
const CONFIG = JSON.parse(fs.readFileSync(path.join(here, "config.json"), "utf8"));
const STATE = path.join(here, "watch-state.json");
const st = fs.existsSync(STATE) ? JSON.parse(fs.readFileSync(STATE, "utf8")) : { done: [] };
const DRY = process.env.DRY_RUN === "1";
const SPEED = +(process.env.WATCH_SPEED || 1); // tests only
const LOOKAHEAD = 32 * 3600e3, CHUNK = 5.3 * 3600e3;
const WARN = (CONFIG.warnMinutes || 5) * 60e3;
const sleep = (ms) => new Promise((r) => setTimeout(r, Math.max(0, ms) / SPEED));
const nowMs = () => (process.env.FAKE_NOW ? +process.env.FAKE_NOW + (Date.now() - START) * SPEED : Date.now());
const START = Date.now();
const money = (n) => "$" + Math.round(n).toLocaleString("en-US");
const ct = (ms) => new Date(ms).toLocaleTimeString("en-US", { timeZone: "America/Chicago", hour: "numeric", minute: "2-digit" }) + " CT";

let webpush = null;
if (process.env.PUSH_SUB && process.env.VAPID_PRIVATE) {
  try { webpush = createRequire(import.meta.url)("web-push"); webpush.setVapidDetails(CONFIG.appUrl, (process.env.VAPID_PUBLIC || "").trim() || CONFIG.vapidPublic, process.env.VAPID_PRIVATE); }
  catch (e) { console.log("web-push unavailable:", e.message); }
}
async function push(title, body) {
  console.log(new Date(nowMs()).toISOString(), "NOTIFY:", title, "|", body);
  if (DRY || !webpush) return;
  try { await webpush.sendNotification(JSON.parse(process.env.PUSH_SUB), JSON.stringify({ title, body, url: CONFIG.appUrl }), { TTL: 3600, urgency: "high" }); }
  catch (e) { console.log("push failed:", e.statusCode, e.body || e.message); }
}
async function btc() {
  try { const r = await fetch("https://api.coinbase.com/v2/prices/BTC-USD/spot"); return parseFloat((await r.json()).data.amount); } catch (e) { return null; }
}
const save = () => fs.writeFileSync(STATE, JSON.stringify(st, null, 1));
const id = (e) => e.date + " " + e.name;

// Fed press releases feed (monetary policy)
async function fedItems() {
  const r = await fetch("https://www.federalreserve.gov/feeds/press_monetary.xml", { headers: { "User-Agent": "Mozilla/5.0 notes-watch", "Cache-Control": "no-cache" } });
  const xml = await r.text();
  return [...xml.matchAll(/<item>([\s\S]*?)<\/item>/g)].map((m) => {
    const g = (t) => (m[1].match(new RegExp(`<${t}>(?:<!\\[CDATA\\[)?([\\s\\S]*?)(?:\\]\\]>)?</${t}>`)) || [])[1]?.trim() || "";
    return { title: g("title"), link: g("link"), date: Date.parse(g("pubDate")) };
  });
}
function decisionFrom(html) {
  const text = html.replace(/<[^>]+>/g, " ").replace(/&nbsp;/g, " ").replace(/\s+/g, " ");
  const m = text.match(/decided to (raise|lower|maintain)[^.]{0,160}?target range for the federal funds rate[^.]{0,80}?(?:at|to) ([0-9][0-9\-\/ ]*? to [0-9][0-9\-\/ ]*?) percent/i);
  if (!m) return null;
  const verb = { raise: "RAISED rates", lower: "CUT rates", maintain: "HELD rates" }[m[1].toLowerCase()];
  const votes = (text.match(/Voting for (?:the|this) (?:monetary policy )?action were ([^.]+)\./i) || [])[1];
  const against = (text.match(/Voting against (?:the|this) action (?:was|were) ([^.]+)\./i) || [])[1];
  return `${verb}: ${m[2].replace(/\s+/g, " ").trim()}%` + (against ? ` (dissent: ${against.split(",")[0].replace(/ who.*$/, "")})` : votes ? " (unanimous)" : "");
}

async function watchFed(e, kind) {
  const t = Date.parse(e.date), re = kind === "fedMinutes" ? /minutes/i : /FOMC statement/i;
  const seen = new Set((await fedItems().catch(() => [])).map((i) => i.link));
  while (nowMs() < t + 25 * 60e3) {
    try {
      const hit = (await fedItems()).find((i) => re.test(i.title) && !seen.has(i.link));
      if (hit) {
        const price = await btc();
        let detail = "";
        if (kind === "fedStatement") { try { detail = decisionFrom(await (await fetch(hit.link, { headers: { "User-Agent": "Mozilla/5.0" } })).text()) || ""; } catch (x) {} }
        await push(kind === "fedMinutes" ? "Fed minutes are out" : `Fed decision is out${detail ? " — " + detail.split(":")[0] : ""}`,
          `${detail ? detail + ". " : ""}${hit.title}. BTC ${price ? money(price) : "—"}. Press conference usually 30 min later.`);
        return { at: nowMs(), price };
      }
    } catch (x) { console.log("feed error:", x.message); }
    await sleep(nowMs() < t - 60e3 ? 30e3 : 8e3);
  }
  console.log("no release found in the feed by T+25m");
  return null;
}

async function main() {
  const upcoming = (CONFIG.events || []).filter((e) => !st.done.includes(id(e)) && Date.parse(e.date) - WARN > nowMs() - 10 * 60e3).sort((a, b) => Date.parse(a.date) - Date.parse(b.date));
  const e = upcoming[0];
  if (!e) return "idle";
  const t = Date.parse(e.date), warnAt = t - WARN;
  if (warnAt - nowMs() > LOOKAHEAD) return "idle";
  if (warnAt - nowMs() > CHUNK) { console.log("next:", id(e), "- waiting", (CHUNK / 3600e3).toFixed(1), "h then handing off"); await sleep(CHUNK); return "again"; }
  console.log("next:", id(e), "warn at", new Date(warnAt).toISOString());
  await sleep(warnAt - nowMs());
  const p0 = await btc();
  if (nowMs() < t) await push(`In ${Math.max(1, Math.round((t - nowMs()) / 60e3))} min: ${e.name}`, `${ct(t)}. Big releases often move BTC sharply both ways. BTC now ${p0 ? money(p0) : "—"}.`);
  let rel = null;
  if (e.watch) rel = await watchFed(e, e.watch);
  else await sleep(t - nowMs());
  const base = rel?.at || t;
  await sleep(base + 15 * 60e3 - nowMs());
  const p1 = await btc();
  if (p0 && p1) await push(`BTC 15 min after ${e.name.replace(/ \(.*\)$/, "")}`, `${money(p1)} (${p1 >= p0 ? "+" : "−"}${Math.abs((p1 / p0 - 1) * 100).toFixed(1)}% since the heads-up).`);
  st.done.push(id(e)); st.done = st.done.slice(-60); save();
  const next = (CONFIG.events || []).find((x) => !st.done.includes(id(x)) && Date.parse(x.date) - WARN > nowMs());
  return next && Date.parse(next.date) - WARN - nowMs() < LOOKAHEAD ? "again" : "idle";
}

try { const it = await fedItems(); console.log("fed feed ok:", it.length, "items; latest:", it[0]?.title, it[0] && new Date(it[0].date).toISOString()); } catch (e) { console.log("fed feed check failed:", e.message); }
const result = await main();
console.log("result:", result);
if (process.env.GITHUB_OUTPUT) fs.appendFileSync(process.env.GITHUB_OUTPUT, `next=${result}\n`);
