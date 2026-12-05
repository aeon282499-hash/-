// core.js — 共通ユーティリティ・データ読込・テーマ・ルーター（v5→v7: 2026-10-13 再設計・🔥ライブを外し 🎯前夜/📋作戦/📊データ/🧮電卓 の4本）
const CFG = {
  VERSION: "8.16.1",
  LIVE_BASE: "https://chimp-live.aeon282499.workers.dev",   // 🔥ライブ配信ハブ（Cloudflare DO）
  LIVE_POLL_MS: 30000,                                        // WebSocketが切れている時のポーリング間隔
};
const fmtPct = v => (v == null || isNaN(v)) ? "—" : (v >= 0 ? "+" : "") + Number(v).toFixed(2) + "%";
const fmtPct1 = v => (v == null || isNaN(v)) ? "—" : (v >= 0 ? "+" : "") + Number(v).toFixed(1) + "%";
const cls = v => (v == null || isNaN(v)) ? "muted" : (v >= 0 ? "pos" : "neg");
const esc = s => String(s == null ? "" : s).replace(/[&<>"]/g, c => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", "\"": "&quot;" }[c]));
const $ = s => document.querySelector(s);
const yen = v => "¥" + Math.round(Number(v) || 0).toLocaleString();
// 円 → 億（1億未満は小数1桁・それ以上は整数）
const oku = v => { const o = (Number(v) || 0) / 1e8; return o >= 10 ? Math.round(o).toLocaleString() + "億" : o >= 1 ? o.toFixed(1) + "億" : (o * 100).toFixed(0) + "百万"; };
function pctTag(r1) {
  if (r1 == null || isNaN(r1)) return "";
  const c = r1 > 0 ? "var(--up)" : r1 < 0 ? "var(--dn)" : "var(--mut)", s = r1 > 0 ? "+" : "";
  return `<span style="color:${c};font-weight:700">${s}${Number(r1).toFixed(1)}%</span>`;
}
let DATA = null;
// 端末の今日(YYYY-MM-DD)。v5までは live.js にあった→v7で live.js を外したので core へ（signals.js の持ち株フォームが使う）
function todayStr() { const d = new Date(); return `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`; }

async function fetchFirst(cands) {
  for (const u of cands) {
    try { const r = await fetch(u, { cache: "no-store" }); if (r.ok) return await r.json(); } catch (e) { /* next */ }
  }
  return null;
}
async function load() {
  DATA = await fetchFirst(["../data/latest.json", "data/latest.json", "./data/latest.json"]);
  if (!DATA) throw new Error("latest.json が見つかりません（build_data.py を実行してください）");
  if (typeof computeNewCodes === "function") computeNewCodes();
}
function freshnessText() {
  const lag = DATA.data_lag_days;
  if (lag == null) return "終値";
  if (lag <= 0) return "当日終値";
  if (lag === 1) return "前営業日終値";
  return `${lag}日前の終値`;
}

// ── テーマ（dark 既定・localStorage: kabuai_theme = dark|light）──
function applyTheme() {
  let t = "dark";
  try { t = localStorage.getItem("kabuai_theme") || "dark"; } catch (e) { /* ignore */ }
  if (document.documentElement && document.documentElement.setAttribute) document.documentElement.setAttribute("data-theme", t);
  const m = document.querySelector('meta[name="theme-color"]'); if (m && m.setAttribute) m.setAttribute("content", t === "light" ? "#f3f5f8" : "#0a0e14");
}
function toggleTheme() {
  let t = "dark";
  try { t = localStorage.getItem("kabuai_theme") || "dark"; localStorage.setItem("kabuai_theme", t === "dark" ? "light" : "dark"); } catch (e) { /* ignore */ }
  applyTheme();
}

// ── ルーター ──
const ROUTES = [];   // {test:(hash)=>bool, view:(hash)=>html, nav:"live"}
function route(prefix, nav, fn) { ROUTES.push({ prefix, nav, fn }); }
function setNav(h) {
  const r = ROUTES.find(x => h.startsWith(x.prefix)) || ROUTES[ROUTES.length - 1];
  // v8.7（2026-11-08 本人「いるのはモメンタム・電卓・AI調教だけ」）: 🩳空売り/🚩初動/📋作戦はナビから外した（コードと直リンクは残置）
  // v8.10（2026-12-05 本人「US連動は削除」）: 🇺🇸連動をナビ・ルート・uslink.js ごと削除
  // v8.11（2026-12-05 本人「おすすめで」）: 🧮電卓をナビ・ルート・calc.js ごと削除（上髭の表の計算部品は arena.js へ）
  // v8.13（2026-12-05 本人「新しいタブで今日のストップ高」）: 🚀S高を追加＝ナビ3本
  // v8.15（2026-12-05 本人「値幅スクリーニングタブも」）: 📏値幅を追加＝ナビ4本
  // v8.16（2026-12-05 本人「日足のダブルボトムとダブルトップひろってほしい」）: 📐ダブルを追加＝ナビ5本
  ["momentum", "sh", "neba", "dbdt", "coach"].forEach(k => {
    const el = document.getElementById("nav-" + k); if (el && el.classList) el.classList.toggle("on", r.nav === k);
  });
}
function render() {
  const h = location.hash || "#/";
  setNav(h);
  window.scrollTo(0, 0);
  try {
    const r = ROUTES.find(x => h.startsWith(x.prefix)) || ROUTES[ROUTES.length - 1];
    $("#view").innerHTML = r.fn(h);
  } catch (e) {
    $("#view").innerHTML = `<div class="card"><b>表示エラー</b><div class="muted" style="font-size:16px;margin-top:6px">${esc(e.message)}</div></div>`;
  }
}

// ── v5.2.1 タブ整理（2026-09-17 本人「タブがわかりづらい」）: いつ見るかで4本 ──
//   📋朝の作戦(寄り前) / 🔥場中ライブ / 🎯前夜の準備(土俵+材料+明日の決算) / 📊データ(売り・EOD・探検はこの中でサブタブ)
function whenBar(icon, when, what) {   // v8: バナーではなく1行のメモ（本人「もっとUIよくして・検証を簡素化」2026-10-17）
  return `<div class="note" style="margin:-6px 2px 10px">${icon} <b>${esc(when)}</b> … ${esc(what)}</div>`;
}
// v8: 検証の数字は1行の結論＋折りたたみ（開かなければ見えない）
function vnote(one, detail, label = "検証の数字") {
  return `<div class="vnote"><b>${one}</b>${detail ? `<details><summary>${esc(label)}</summary><div class="vbody">${detail}</div></details>` : ""}</div>`;
}
function flowSubNav(active) {
  const t = [["shodo", "#/explore", "🚩 初動"], ["hot", "#/flow/hot", "🔥 人気テーマ"]];   // v8.14: 📢開示を削除（2026-12-05 本人「開示もいらない」）   // v8.4.1: 💴資金・連動は切替から外した（本人「この資金連動もいらない」2026-10-19・#/flow は直リンクで生存）
  return `<div class="seg">${t.map(([k, h, l]) => `<a href="${h}" class="${k === active ? "on" : ""}">${l}</a>`).join("")}</div>`;
}
function dataSubNav(active) {
  const t = [["sell", "#/sell", "🔻 売り"], ["momentum", "#/momentum", "🐵 EODランキング"], ["search", "#/search", "🔍 銘柄検索"]];
  return `<div class="seg">${t.map(([k, h, l]) => `<a href="${h}" class="${k === active ? "on" : ""}">${l}</a>`).join("")}</div>`;
}
