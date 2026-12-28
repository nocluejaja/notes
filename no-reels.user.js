// ==UserScript==
// @name         No Reels
// @description  Instagram without the Reels feed. Keeps friends' posts, stories, DMs and reels people send you.
// @version      1.0
// @updateURL    https://nocluejaja.github.io/notes/no-reels.user.js
// @downloadURL  https://nocluejaja.github.io/notes/no-reels.user.js
// @match        https://www.instagram.com/*
// @run-at       document-start
// @inject-into  content
// @grant        none
// @noframes
// ==/UserScript==

(function () {
  'use strict';
  if (window.__noReels) return;
  window.__noReels = true;

  // ---------- settings (stay on this phone) ----------
  const KEY = 'noReelsSettings';
  const OPTIONS = [
    ['reels', 'Hide reels in feed'],
    ['suggested', 'Hide suggested posts'],
    ['ads', 'Hide sponsored posts'],
    ['explore', 'Hide Explore grid']
  ];
  const set = { reels: true, suggested: true, ads: true, explore: true };
  try { Object.assign(set, JSON.parse(localStorage.getItem(KEY) || '{}')); } catch (e) {}
  const save = () => { try { localStorage.setItem(KEY, JSON.stringify(set)); } catch (e) {} };

  // ---------- styles ----------
  const CSS = `
    a[href="/reels/"], a[href^="/reels/?"] { display: none !important; }
    .nr-hide { display: none !important; }
    article.nr-end { display: block !important; height: 220vh !important; min-height: 0 !important; overflow: hidden !important; position: relative !important; border: 0 !important; }
    article.nr-end > * { display: none !important; }
    article.nr-end::before { content: "You're all caught up \\2713"; display: block; text-align: center; padding: 48px 20px; font: 600 17px -apple-system, sans-serif; color: #8e8e8e; }
    html.nr-explore main a[href*="/p/"], html.nr-explore main a[href*="/reel/"], html.nr-explore main a[href*="/reels/"] { display: none !important; }
    #nr-pill { position: fixed; right: 8px; top: 42%; z-index: 2147483000; width: 40px; height: 40px; border-radius: 50%; border: 0; padding: 0; background: rgba(120,130,255,.85); color: #fff; font: 700 18px -apple-system, sans-serif; opacity: .55; }
    #nr-panel { position: fixed; right: 8px; top: calc(42% + 48px); z-index: 2147483000; width: 250px; box-sizing: border-box; padding: 14px 16px; border-radius: 16px; background: #1c1c1e; color: #fff; font: 15px -apple-system, sans-serif; box-shadow: 0 8px 30px rgba(0,0,0,.4); }
    #nr-panel[hidden] { display: none; }
    #nr-panel b { display: block; margin-bottom: 6px; font-size: 16px; }
    #nr-panel label { display: flex; justify-content: space-between; align-items: center; min-height: 44px; }
    #nr-panel input { width: 22px; height: 22px; accent-color: #7882ff; }
    #nr-stop { position: fixed; inset: 0; z-index: 2147483001; display: flex; flex-direction: column; align-items: center; justify-content: center; gap: 12px; background: #000; color: #fff; font: 600 17px -apple-system, sans-serif; }
    #nr-stop span { font-size: 46px; }
  `;
  function addStyles() {
    const s = document.createElement('style');
    s.textContent = CSS;
    (document.head || document.documentElement).appendChild(s);
    if (!s.sheet && window.CSSStyleSheet && 'adoptedStyleSheets' in document) {
      const sheet = new CSSStyleSheet();
      sheet.replaceSync(CSS);
      document.adoptedStyleSheets = [...document.adoptedStyleSheets, sheet];
    }
  }

  // ---------- one reel at a time ----------
  const reelCode = (p) => (p.match(/^\/(?:[^/]+\/)?reels?\/([A-Za-z0-9_-]{5,})/) || [])[1] || null;
  const isReelsTab = (p) => /^\/reels\/?$/.test(p);
  let lastPlace = '/';     // last page that wasn't a reel
  let openReel = null;     // the one reel you chose to open
  let leaving = false;

  function goBack() {
    if (leaving) return;
    leaving = true;
    document.querySelectorAll('video').forEach((v) => v.pause());
    const box = document.createElement('div');
    box.id = 'nr-stop';
    const hand = document.createElement('span');
    hand.textContent = '\u270B';
    const text = document.createElement('div');
    text.textContent = lastPlace.startsWith('/direct') ? 'Returning to chat' : 'Going back';
    box.append(hand, text);
    document.documentElement.appendChild(box);
    setTimeout(() => location.replace(lastPlace), 700);
  }

  function checkPage() {
    if (leaving) return;
    const p = location.pathname;
    document.documentElement.classList.toggle('nr-explore', set.explore && /^\/explore\/?$/.test(p));
    if (isReelsTab(p)) return goBack();
    const code = reelCode(p);
    if (!code) { lastPlace = p + location.search; openReel = null; return; }
    if (!openReel) { openReel = code; return; }
    if (code !== openReel) goBack();
  }

  // A swipe up or down in the full-screen player means "next reel". Comments still scroll.
  let startY = null;
  addEventListener('touchstart', (e) => {
    const inPopup = e.target.closest && e.target.closest('[role="dialog"], #nr-panel');
    startY = /^\/reels\//.test(location.pathname) && !inPopup && e.touches.length === 1 ? e.touches[0].clientY : null;
  }, { passive: true, capture: true });
  addEventListener('touchmove', (e) => {
    if (startY !== null && Math.abs(e.touches[0].clientY - startY) > 70) { startY = null; goBack(); }
  }, { passive: true, capture: true });

  // ---------- clean the home feed ----------
  const AD = new Set(['Sponsored', 'Ad']);
  const SUGGESTED = new Set(['Suggested for you', 'Suggested posts', 'Follow']);
  function verdict(a) {
    if (set.reels && a.querySelector('a[href*="/reel/"], a[href*="/reels/"]')) return true;
    if (!set.ads && !set.suggested) return false;
    for (const el of a.querySelectorAll('span, button, a, div[role="button"]')) {
      if (el.childElementCount) continue;
      const t = el.textContent.trim();
      if (t.length > 20) continue;
      if (set.ads && AD.has(t)) return true;
      if (set.suggested && SUGGESTED.has(t)) return true;
    }
    return false;
  }
  function cleanFeed() {
    const home = location.pathname === '/';
    const posts = [...document.querySelectorAll('article')];
    let tail = 0;
    for (const a of posts) {
      const hide = home && verdict(a);
      a.classList.toggle('nr-hide', hide);
      if (hide) { tail++; a.querySelectorAll('video').forEach((v) => { if (!v.paused) v.pause(); }); } else tail = 0;
    }
    // If the end of the feed is all junk, show an end card so Instagram stops loading more and more.
    posts.forEach((a, i) => a.classList.toggle('nr-end', tail >= 4 && i === posts.length - 1));
  }

  // ---------- floating button ----------
  function addButton() {
    if (document.getElementById('nr-pill')) return;
    const pill = document.createElement('button');
    pill.id = 'nr-pill';
    pill.textContent = '=';
    pill.setAttribute('aria-label', 'No Reels settings');
    const panel = document.createElement('div');
    panel.id = 'nr-panel';
    panel.hidden = true;
    const title = document.createElement('b');
    title.textContent = 'No Reels';
    panel.append(title);
    for (const [id, name] of OPTIONS) {
      const row = document.createElement('label');
      const box = document.createElement('input');
      box.type = 'checkbox';
      box.checked = set[id];
      box.addEventListener('change', () => { set[id] = box.checked; save(); checkPage(); cleanFeed(); });
      row.append(name, box);
      panel.append(row);
    }
    pill.addEventListener('click', () => { panel.hidden = !panel.hidden; });
    document.body.append(pill, panel);
  }

  // ---------- run ----------
  function start() {
  if (!document.documentElement) return setTimeout(start, 10);
  addStyles();
  checkPage();
  setInterval(checkPage, 250);
  let queued = false;
  const queue = () => {
    if (queued) return;
    queued = true;
    setTimeout(() => { queued = false; if (document.body) { addButton(); cleanFeed(); } }, 200);
  };
  new MutationObserver(queue).observe(document.documentElement, { childList: true, subtree: true });
  queue();
  }
  start();
})();
