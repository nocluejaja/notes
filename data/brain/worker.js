// Turns a sentence into numbers that stand for its meaning. Runs off the main thread, on this device.
import init, { embed } from "./tern_engine.js";
const URL_ = new URL("./tern_engine_bg.wasm", import.meta.url).href, STORE = "ask-brain-1";
async function bytes() {
  let c = null; try { c = await caches.open(STORE); const hit = await c.match(URL_); if (hit) return hit.arrayBuffer(); } catch (e) { c = null; }
  const r = await fetch(URL_); if (!r.ok) throw new Error("brain " + r.status); if (c) await c.put(URL_, r.clone()).catch(() => {}); return r.arrayBuffer();
}
const ready = bytes().then((module_or_path) => init({ module_or_path })).then(() => { embed("hello"); postMessage({ ready: true }); }, (e) => { postMessage({ failed: String(e) }); throw e; });
onmessage = async (m) => { try { await ready; postMessage({ id: m.data.id, v: embed(m.data.text.slice(0, 400)) }); } catch (e) { postMessage({ id: m.data.id, failed: String(e) }); } };
