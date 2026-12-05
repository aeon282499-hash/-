// v7フロント（2026-10-13 再設計）の DOMシム検証。feedback_kabuai_spa_verify: node vm + DOMシムで全ルートを実データに対して実行し、
// 表示エラー/NaN/undefined ゼロを確認してから push。 実行: node _harness_v7.mjs   データ置き場は KABUAI_DATA で差し替え可（本番の latest.json を curl したもの推奨）
import fs from "node:fs";
import vm from "node:vm";

const html = fs.readFileSync("web/index.html", "utf8");
const DD = process.env.KABUAI_DATA || "data";
const DATA = JSON.parse(fs.readFileSync(DD + "/latest.json", "utf8"));
const SIDX = JSON.parse(fs.readFileSync(DD + "/search_index.json", "utf8"));
const EXPJ = JSON.parse(fs.readFileSync(DD + "/explorer.json", "utf8"));
// v8.10（2026-12-05 本人「US連動は削除」）: 🇺🇸連動タブと uslink.js を消したので、本番ハブ(chimp-live)の取得もやめた

const srcs = [...html.matchAll(/<script src="([^"?]+)(?:\?[^"]*)?"><\/script>/g)].map(m => m[1]);
if (!srcs.length) { console.error("FAIL: script tags not found"); process.exit(1); }
const code = srcs.map(s => fs.readFileSync("web/" + s, "utf8")).join("\n;\n");

const ctxProxy = new Proxy({}, { get: () => () => {}, set: () => true });
const store = {};
function mkEl(id) {
  return { _id: id, _html: "", style: {}, clientWidth: 360, parentElement: { clientWidth: 360 },
    set innerHTML(v) { this._html = v; }, get innerHTML() { return this._html; },
    textContent: "", classList: { toggle() {}, add() {}, remove() {} }, focus() {}, setAttribute() {},
    getContext: () => ctxProxy, querySelector() { return mkEl("c"); }, querySelectorAll() { return []; } };
}
function $get(sel) { return store[sel] || (store[sel] = mkEl(sel)); }
const documentShim = { querySelector: $get, getElementById: id => $get("#" + id), addEventListener() {},
  querySelectorAll: () => [], createElement: () => mkEl("new"), body: mkEl("body"), documentElement: mkEl("html") };
const locationShim = { hash: "#/" };
const windowShim = { addEventListener() {}, scrollTo() {}, location: locationShim, innerWidth: 390, devicePixelRatio: 1 };
const lsStore = {};
const localStorageShim = { getItem: k => (k in lsStore ? lsStore[k] : null), setItem: (k, v) => { lsStore[k] = String(v); }, removeItem: k => { delete lsStore[k]; } };
const stockJson = code => { try { return JSON.parse(fs.readFileSync(`${DD}/stocks/${code}.json`, "utf8")); } catch (e) { return null; } };
const sandbox = { document: documentShim, window: windowShim, location: locationShim, localStorage: localStorageShim,
  console, navigator: {}, history: { back() {} }, Date,
  fetch: async (u, opt) => {
    const s = String(u);
    for (const [hk, hv] of Object.entries((opt && opt.headers) || {})) {   // v8.15.1: 本物のブラウザと同じく、見出しに ISO-8859-1 の外の文字があれば送れない
      if (/[^\u0000-\u00ff]/.test(String(hv))) { sandbox._hdrErr = (sandbox._hdrErr || 0) + 1; throw new TypeError("Failed to execute 'fetch' on 'Window': Failed to read the 'headers' property from 'RequestInit': String contains non ISO-8859-1 code point."); }
    }
    if (s.includes("api.anthropic.com")) { sandbox._api = { url: s, opt }; (sandbox._apiCalls = sandbox._apiCalls || []).push({ url: s, opt }); const m = sandbox._apiMode || "ok";
      if (Array.isArray(sandbox._apiSeq) && sandbox._apiSeq.length) { const r = sandbox._apiSeq.shift(); return { ok: true, status: 200, json: async () => JSON.parse(JSON.stringify(r)) }; }
      if (m === "401") return { ok: false, status: 401, json: async () => ({ error: { type: "authentication_error", message: "invalid x-api-key" } }) };
      if (m === "refusal") return { ok: true, status: 200, json: async () => ({ stop_reason: "refusal", stop_details: { category: "policy" }, content: [] }) };
      if (m === "net") throw new TypeError("Failed to fetch");
      return { ok: true, status: 200, json: async () => ({ model: "claude-opus-5-5", stop_reason: "end_turn", content: [{ type: "text", text: "結論: 持つな。" }], usage: { input_tokens: 1234, output_tokens: 321 } }) }; }
    if (s.includes("chimp-live")) { sandbox._hubCalls = (sandbox._hubCalls || 0) + 1; return { ok: false, status: 404, json: async () => ({}) }; }   // v8.10: もう呼ばれないはず（呼ばれたら数える）
    if (s.includes("neba_all")) { sandbox._nebaCalls = (sandbox._nebaCalls || 0) + 1; const j = sandbox._nebaAll; return j ? { ok: true, status: 200, json: async () => JSON.parse(JSON.stringify(j)) } : { ok: false, status: 404, json: async () => ({}) }; }   // v8.15 📏値幅の指定
    if (s.includes("search_index")) return { ok: true, status: 200, json: async () => SIDX };
    if (s.includes("explorer")) return { ok: true, status: 200, json: async () => EXPJ };
    const m = s.match(/stocks\/([^./]+)\.json/);
    if (m) { const j = stockJson(m[1]); return { ok: !!j, status: j ? 200 : 404, json: async () => j }; }
    return { ok: true, status: 200, json: async () => DATA };
  },
  setTimeout: (fn) => 0, clearTimeout() {}, setInterval: () => 0, requestAnimationFrame: fn => fn() };
sandbox.globalThis = sandbox;
vm.createContext(sandbox);
vm.runInContext(code, sandbox);
const ev = expr => vm.runInContext(expr, sandbox);
await new Promise(r => setTimeout(r, 50));

let fail = 0;
const check = (n, c, x = "") => { if (c) console.log(`  OK ${n}${x ? " — " + x : ""}`); else { fail++; console.log(`  NG ${n}${x ? " — " + x : ""}`); if (process.env.HDEBUG) console.log("     >> " + String(x || view()).replace(/\s+/g, " ").slice(0, 700)); } };
const clean = hv => !hv.includes("表示エラー") && !hv.includes("NaN") && !hv.includes("undefined") && !hv.includes("[object");
const view = () => $get("#view").innerHTML;
const go = h => { locationShim.hash = h; sandbox.render(); return view(); };

console.log("── 0) 起動・データ ──");
check("DATAロード", !!ev("DATA && DATA.data_date"), ev("DATA && DATA.data_date"));
check("ROUTES登録", ev("ROUTES.length") === 17, `${ev("ROUTES.length")}本`);   // v8.16: #/dbdt を足して17本 ／ v8.15: #/neba を足して16本 ／ v8.14: #/news を消して15本 ／ v8.13: #/sh を足して16本 ／ v8.10: #/uslink・v8.11: #/calc を消して15本   // v8.5 #/search・v8.6 #/news で16本（ナビから外した画面も直リンクで生存）
check("datepill", $get("#datepill").textContent.includes("EOD"), $get("#datepill").textContent);
check("v7: LIVE未定義でも起動", ev("typeof LIVE") === "undefined");

console.log("── 1) 🌙前夜の準備（ホーム）＋🕯️上髭 ──");
let hv = go("#/arena");
check("#/arena＝前夜の準備（v8.2でタブ外）", clean(hv) && hv.includes("前夜の準備") && hv.includes("上髭逆指値") && hv.includes("土俵"));
// 📰 IR（v7.5・2026-10-17）: 無い時は空メッセージ・ある時は 好/悪/要精査 のタブと答え合わせ
{ ev('ROUTES.unshift({ prefix: "#/ir", nav: "ir", fn: viewIR })');   // v8.2: #/ir は外したので検証中だけ差し込む
  const bak = DATA.ir; DATA.ir = null; hv = go("#/ir"); check("IR 無し→空メッセージ", clean(hv) && hv.includes("IRの好材料・悪材料") && hv.includes("まだ作られていません"));
  const mk = (id, date, time, code, name, title, tags, label, score, llm, react) => ({ id, date, time, intraday: time <= "15:30", code, name, sector: "情報･通信業", title, pdf: "https://www.release.tdnet.info/inbs/" + id + ".pdf", tags, material: true, admin: false,
    rule: { label, score, reason: "r" }, llm, final: llm || { label, score, reason: "r", model: "rule" }, react: react || { day_chg: null, next_gap: null, next_chg: null, next_oc: null, next_date: null }, close: 1234, tov20_oku: 12.3 });
  const D = DATA.data_date;
  DATA.ir = { date: D, generated_at: "x", window: [D, "2026-01-01"], fetched: { [D]: 3, "2026-01-01": 2 },
    rows: [mk("a1", D, "15:30", "7203", "トヨタ", "自己株式の取得に関するお知らせ", ["自社株買い"], "好材料", 2, null),
           mk("a2", D, "16:00", "6758", "ソニー", "業績予想の修正に関するお知らせ", ["予想修正"], "要精査", 0, { label: "悪材料", score: -2, reason: "通期を12%下方修正", conf: 80, priced: false, model: "claude-opus-5-5", facts: "営業益 1,000→880億円" }),
           mk("a3", D, "17:00", "9984", "ＳＢＧ", "第三者割当による新株式発行", ["エクイティ"], "悪材料", -2, null),
           mk("b1", "2026-01-01", "14:00", "8306", "三菱ＵＦＪ", "増配のお知らせ", ["配当"], "好材料", 2, null, { day_chg: 1.5, next_gap: 0.8, next_chg: 0.2, next_oc: -0.6, next_date: "2026-01-02" })],
    tags_count: { "自社株買い": 1, "予想修正": 1, "エクイティ": 1, "配当": 1 },
    stats: { days: 2, from: "2026-01-01", to: D, rule: { "好材料": { n: 2, n_scored: 1, gap: 0.8, gap_hit: 100, chg: 0.2, chg_hit: 100, oc: -0.6, oc_hit: 0, day: 1.5, day_hit: 100, n_day: 1 }, "悪材料": { n: 1, n_scored: 0 } }, llm: { "好材料": { n: 0 }, "悪材料": { n: 1, n_scored: 0 } } },
    llm: { available: true, judged: 1, model: "claude-opus-5-5", note: "n" }, basis: "b", rules: ["r1"] };
  hv = go("#/ir");
  check("IR 今日: 👍1/👎2/🔍0 と答え合わせ", clean(hv) && hv.includes("👍 好 1") && hv.includes("👎 悪 2") && hv.includes("🔍 要精査 0") && hv.includes("翌日 寄り平均") && hv.includes("Claude判定 1件"));
  check("IR 好タブ: トヨタ行・既出・表題ルール", (hv.match(/class="irrow"/g) || []).length === 1 && hv.includes("トヨタ") && hv.includes("📌 既出") && hv.includes("📏 表題ルール"));
  sandbox.irSetTab("bad"); hv = view();
  check("IR 悪タブ: Claude判定の行にルール差とfacts", (hv.match(/class="irrow"/g) || []).length === 2 && hv.includes("🤖 Claude") && hv.includes("ルールは要精査") && hv.includes("営業益 1,000→880億円") && hv.includes("翌営業日の寄りで答え合わせ"));
  sandbox.irSetDay("window"); sandbox.irSetTab("good"); hv = view();
  check("IR 既出を含む: 三菱ＵＦＪの反応つき", (hv.match(/class="irrow"/g) || []).length === 2 && hv.includes("三菱ＵＦＪ") && hv.includes("+1.50%") && hv.includes("+0.80%"));
  sandbox.irSetTab("all"); hv = view(); check("IR 全部タブ", clean(hv) && hv.includes("中立 0件") && hv.includes("事務開示 0件"));
  // 🔍開示検索（v7.6）: 検索箱＋例チップ・本文ファイル（IR_TXT）を注入して AND 検索・表記ゆれ・本文の一致箇所・無い日は表題で代用
  check("IR 検索箱と例チップ", hv.includes('id="irq"') && hv.includes("フィジカルAI") && hv.includes("エヌヴィディア") && hv.includes('id="irmain" style=""'));
  ev(`IR_IDX = { days: [{ date: "${D}", n: 2, n_text: 2 }, { date: "2026-01-01", n: 1, n_text: 0 }], n: 3, n_text: 2, pending: 1 };
      IR_TXT["${D}"] = { date: "${D}", n: 2, n_text: 2, rows: [
        { id: "a1", time: "15:30", code: "7203", name: "トヨタ", title: "自己株式の取得に関するお知らせ", pdf: "https://x/a1.pdf", tags: ["自社株買い"], intraday: false, label: "好材料", score: 2, react: { day_chg: null, next_gap: null, next_chg: null, next_date: null }, t: "当社は、フィジカル ＡＩ 戦略の一環として NVIDIA と協業し、自己株式を取得します。", p: 2 },
        { id: "a9", time: "12:00", code: "4689", name: "ＬＩＮＥヤフー", title: "サイバーセキュリティ対策の強化について", pdf: "", tags: ["その他"], intraday: true, label: "中立", score: 0, react: { day_chg: -0.5, next_gap: null, next_chg: null, next_date: null }, t: "セキュリティ 体制を強化", p: 1 }] };`);
  sandbox.irSearchSet("フィジカルAI"); hv = view();
  check("IR 検索: フィジカルAI→本文で1件・一致箇所・一覧は隠す", clean(hv) && hv.includes("🔍「フィジカルAI」 1件") && hv.includes("<mark>フィジカルai</mark>") && hv.includes("トヨタ") && hv.includes('id="irmain" style="display:none"'));
  sandbox.irSearchSet("エヌヴィディア"); hv = view(); check("IR 検索: 表記ゆれ エヌヴィディア→nvidia", hv.includes("🔍「エヌヴィディア」 1件") && hv.includes("<mark>nvidia</mark>"));
  sandbox.irSearchSet("サイバーセキュリティ トヨタ"); hv = view(); check("IR 検索: AND で0件", hv.includes("「サイバーセキュリティ トヨタ」 0件") && hv.includes("該当なし"));
  sandbox.irSearchSet("セキュリティ"); hv = view(); check("IR 検索: 表題・本文の両方で1件（既出の反応つき）", hv.includes("「セキュリティ」 1件") && hv.includes("ＬＩＮＥヤフー") && hv.includes("📌 既出") && hv.includes("-0.50%"));
  sandbox.irSetScope("all"); sandbox.irSearchSet("増配"); hv = view(); check("IR 検索: 本文ファイルの無い日は表題で代用（三菱ＵＦＪ）", hv.includes("「増配」 1件") && hv.includes("三菱ＵＦＪ") && hv.includes("本文は未取得"));
  DATA.ir.hot_themes = { fetched_at: "2026-10-17 20:40", page_time: "2026-10-17 20:30", period: "3日間のアクセス", themes: Array.from({ length: 30 }, (_, i) => ({ rank: i + 1, name: i === 0 ? "サイバーセキュリティ" : i === 4 ? "蓄電池" : `テーマ${i + 1}`, stocks: i === 0 ? [{ code: "3692", name: "ＦＦＲＩセキュリティ" }, { code: "4498", name: "サイバートラスト" }] : [] })) };
  sandbox.irSearchSet("サイバーセキュリティ"); hv = view();
  check("IR 検索: 株探 人気テーマのチップ(上位12)＋代表銘柄", clean(hv) && hv.includes("株探 人気テーマ（3日間のアクセス・10-17 20:30）") && hv.includes("蓄電池") && !hv.includes("テーマ13") && hv.includes("＋18") && hv.includes("1位「サイバーセキュリティ」の代表") && hv.includes("ＦＦＲＩセキュリティ"));
  sandbox.irHotToggle(); hv = view(); check("IR 検索: 人気テーマ30件全部", hv.includes("テーマ30") && hv.includes("上位12に戻す")); sandbox.irHotToggle();
  sandbox.irSearchSet("宇宙開発関連"); hv = view(); check("IR 検索: 「〜関連」を落として本文と照合（衛星→0件でも宇宙の語で）", hv.includes("「宇宙開発関連」 0件"));
  ev(`IR_TXT["${D}"].rows[1].t = "量子コンピュータの開発";`); sandbox.irSearchSet("量子コンピューター"); hv = view(); check("IR 検索: 末尾の長音を落として照合", hv.includes("「量子コンピューター」 1件") && hv.includes("<mark>量子コンピュータ</mark>"));
  DATA.ir.hot_themes = null; hv = go("#/ir"); check("IR 検索: 人気テーマ無し→予備の例（蓄電池入り）", hv.includes("例:") && hv.includes("蓄電池") && hv.includes("kabutan_hot_pc.py"));
  sandbox.irSetScope("window"); sandbox.irSearchSet(""); hv = view(); check("IR 検索: 消すと一覧に戻る", hv.includes('id="irmain" style=""') && hv.includes("👍 好 2") && !hv.includes("🔍「"));
  sandbox.irSetDay("today"); sandbox.irSetTab("good"); DATA.ir = bak; }
const mkRow = (code, name, close, high, low, t500, extra = {}) => Object.assign({ code, name, sector: "情報･通信業", close, open: close * 0.99, high, low, chg: 1.23, uw_pct: 4.1, rng_pct: 6.2, uw_ratio: 0.66, atr_pct: 5.5,
  turnover_oku: 42.1, tov20_oku: 30.5, tov_ratio: 1.4, vol_ratio: 1.3, body_up: true, t500, tick: t500 ? 0.5 : 1, buy_level: high + (t500 ? 0.5 : 1), sell_level: low - (t500 ? 0.5 : 1),
  shortable: "○", jsf_stop: false, jsf_warn: false, tse_reg: false }, extra);
const uw = { date: DATA.data_date, target_date: "2099-01-04", generated_at: "x", fresh: true, n_day: 4000, matched: 3, iss_known: true, alert_known: true, scale_known: true,
  calc: { tp: 1.5, sl: 3, loss_yen: 20000 }, rules: ["r1", "r2"], stats: { period: "p", buy: "b", sell: "s", control: "c", caveat: "v" },
  buy: [mkRow("3103", "ユニチカ", 1520, 1602, 1499, false), mkRow("7003", "三井Ｅ＆Ｓ", 4204, 4447, 4190, true, { jsf_warn: true }), mkRow("9999", "テスト売り禁", 800, 850, 790, false, { jsf_stop: true })],
  sell: [mkRow("3103", "ユニチカ", 1520, 1602, 1499, false), mkRow("7003", "三井Ｅ＆Ｓ", 4204, 4447, 4190, true, { jsf_warn: true })], n_sell_blocked: 1 };
{ const bak = DATA.uwick, fbak = DATA.flow; DATA.flow = null;   // flow も uwrow を使うので行数チェックの間は外す
  DATA.uwick = uw; hv = go("#/arena");
  check("上髭 買い3本", clean(hv) && (hv.match(/class="uwrow/g) || []).length === 3 && hv.includes("1,603") && hv.includes("4,447.5") && hv.includes("買い逆指値") && hv.includes("勝てるとは言いません"));
  check("上髭 買い: 利確/損切り/株数チップ（v8.11 電卓へのリンクは無し）", hv.includes("利確 1") && hv.includes("損切り 1") && hv.includes("株（損失2万円）") && !hv.includes("電卓へ"));
  sandbox.uwSetSide("sell"); hv = view();
  check("上髭 売り2本（売り禁は除外済み・注意喚起チップ）", clean(hv) && (hv.match(/class="uwrow/g) || []).length === 2 && hv.includes("売り逆指値") && hv.includes("1,498") && hv.includes("注意喚起") && hv.includes("1本除外"));
  sandbox.uwSetSide("buy");
  DATA.uwick = { ...uw, fresh: false }; hv = go("#/arena"); check("上髭 過去分バナー", clean(hv) && hv.includes("過去分"));
  DATA.uwick = { ...uw, buy: [], sell: [], matched: 0 }; hv = go("#/arena"); check("上髭 0件", clean(hv) && hv.includes("条件に合う銘柄がありません"));
  DATA.uwick = { ...uw, sell: [], iss_known: false }; sandbox.uwSetSide("sell"); hv = go("#/arena"); check("上髭 売り: 貸借不明バナー", clean(hv) && hv.includes("貸借区分が取れなかった")); sandbox.uwSetSide("buy");
  DATA.uwick = { error: "boom" }; hv = go("#/arena"); check("上髭 error", clean(hv) && hv.includes("今回は作れませんでした"));
  DATA.uwick = null; hv = go("#/arena"); check("上髭 無し", clean(hv) && hv.includes("まだ作られていません"));
  DATA.uwick = bak; DATA.flow = fbak; }
{ const bak = DATA.arena; DATA.arena = null; hv = go("#/arena"); check("土俵なしでも落ちない", clean(hv) && hv.includes("土俵リストがまだありません")); DATA.arena = bak; }

console.log("── 1b) 💴資金の流れ→🔗連動株（flow_builder・2026-10-14）──");
{ const bak = DATA.flow;
  let fl = null;
  try { fl = JSON.parse(fs.readFileSync("_flow_test.json", "utf8")); } catch (e) { fl = null; }
  const mk = (code, name, r1, extra = {}) => Object.assign({ code, name, sector: "非鉄金属", close: 1234, r1, r5: 3.2, tov_oku: 56.7, tov_ratio: 2.9, dev25: 8.1, rng: 5.0, shortable: "○", jsf_stop: false, daily_pub: false, tse_reg: false }, extra);
  const sample = { date: DATA.data_date, target_date: "2099-01-04", fresh: true, generated_at: "x", n_universe: 1067, window: 60, floor: 0.5, null_max: 0.42, n_groups_cand: 1, weak_day: true,
    groups: [{ kind: "テーマ", label: "インジウム", n: 6, n_hot: 2, passed: true, strong: true, score: 2.5, ratio_med: 2.1, ratio_sum: 1.8, breadth: 100, avg_r1: 6.8, avg_r5: 4.3, coh: 0.41,
      lead: mk("5711", "三菱マテリアル", 5.84, { n_links: 2, n_big: 7 }), n_chain: 2, n_out: 3, n_big: 7,
      members: [mk("5711", "三菱マテリアル", 5.84, { corr: null, n_links: 2, n_big: 7 }), mk("5713", "住友金属鉱山", 10.76, { corr: 0.71, n_links: 2, same_day: 86, n_big: 7, pts: 1300, pts_dev: -0.03, pts_time: "23:58 10/13" }), mk("5714", "ＤＯＷＡ", 5.64, { corr: 0.59, n_links: 1, same_day: 57, n_big: 7, daily_pub: true })],
      members_out: [mk("5706", "三井金属", 1.2, { corr: 0.31, n_links: 0, same_day: 43, n_big: 7, shortable: "×" })],
      linked_out: [mk("4401", "ＡＤＥＫＡ", 2.1, { corr: 0.65, same_day: 100, n_big: 5, pts: 3000, pts_dev: 1.2 })],
      hidden: [mk("4382", "ＨＥＲＯＺ", 27.1, { corr_grp: 0.59, tov_ratio: 35.5, pts: 1428, pts_dev: 2.1 })] }],
    movers: [{ lead: mk("5713", "住友金属鉱山", 10.76, { pts: 1300, pts_dev: -0.03 }), linked: [mk("5714", "ＤＯＷＡ", 5.64, { corr: 0.78, same_day: 100, n_big: 9 }), mk("5707", "東邦亜鉛", 9.38, { corr: 0.66, same_day: null, n_big: 1, shortable: "×" })] },
             { lead: mk("3350", "メタプラネット", 16.06), linked: [] }],
    pts: { known: true, ok: 38, tried: 65, asof: "23:58 10/13", err: {}, skipped: false }, iss_known: true, alert_known: true,
    rules: ["r1", "r2"], stats: { chase: "後追い検証", day3: "祭り3日目", use: "使い道" }, elapsed_s: 1 };
  DATA.flow = sample; sandbox.flowSetTab("link"); hv = go("#/flow");
  check("連動 既定タブ＝主役→連動（2主役・連動2本＋単独）", clean(hv) && hv.includes("資金の流れ") && hv.includes("🎯") && hv.includes("住友金属鉱山") && hv.includes("0.78") && hv.includes("同日100%（9回）") && hv.includes("同日 —") && hv.includes("単独で動いた") && hv.includes("後追い買いは効きません"));
  check("連動: PTS表示（取れた/取れない）", hv.includes("PTS ¥1,300") && hv.includes("PTS —") && hv.includes("23:58 10/13 時点") && hv.includes("38/65本"));
  check("連動: 貸借/売り禁/日々公表チップ", hv.includes("貸借○") && hv.includes("貸借×"));
  sandbox.flowSetTab("sector"); hv = go("#/flow");
  check("資金セクター タブ（🔥・主役チップ・グループ外連動・弱い日バナー）", clean(hv) && hv.includes("🔥 インジウム") && hv.includes("×2.1") && hv.includes("上昇100%") && hv.includes("主役</span>") && hv.includes("グループ外で主役に連動") && hv.includes("ＡＤＥＫＡ") && hv.includes("日々公表") && hv.includes("資金が集まったグループが少ない日"));
  check("資金セクター v7.2: 鎖の本数・同日連動・+5%日・鎖の外(折りたたみ)・🧲隠れ連動", hv.includes("⛓️鎖2本／6") && hv.includes("鎖2本") && hv.includes("同日86%") && hv.includes("+5%日 7回") && hv.includes("鎖の外 3本") && hv.includes("三井金属") && hv.includes("0.31") && hv.includes("偶然の範囲") && hv.includes("群全体に連動") && hv.includes("ＨＥＲＯＺ") && hv.includes("0.59") && hv.includes("×36"));
  { const g0 = { ...sample.groups[0], members_out: [], hidden: [], n_chain: 0, n_out: 0 }; DATA.flow = { ...sample, groups: [g0] }; hv = go("#/flow"); check("資金セクター v7.2: 鎖の外/隠れ連動が空でも崩れない", clean(hv) && !hv.includes("鎖の外") && !hv.includes("群全体に連動")); DATA.flow = sample; hv = go("#/flow"); }
  DATA.flow = { ...sample, groups: [], movers: [], weak_day: false }; hv = go("#/flow"); check("資金セクター 0件", clean(hv) && hv.includes("資金が集まったグループがありません"));
  sandbox.flowSetTab("link"); hv = go("#/flow"); check("連動 0件", clean(hv) && hv.includes("主役がいません"));
  DATA.flow = { ...sample, pts: { known: false, ok: 0, tried: 40, err: { http403: 40 }, skipped: false } }; hv = go("#/flow"); check("PTS取れず（403）の注記", clean(hv) && hv.includes("PTSは取れませんでした") && hv.includes("http403"));
  DATA.flow = { ...sample, pts: { skipped: true } }; hv = go("#/flow"); check("PTSスキップの注記", clean(hv) && hv.includes("PTSは取っていません"));
  if (fl && !fl.error) { DATA.flow = fl; hv = go("#/flow"); check(`実データ(_flow_test.json ${fl.date}) 連動タブ`, clean(hv) && hv.includes("資金の流れ"), `主役${(fl.movers || []).length}`); sandbox.flowSetTab("sector"); hv = go("#/flow"); check("実データ 資金セクタータブ", clean(hv), `グループ${(fl.groups || []).length}`); sandbox.flowSetTab("link"); }
  else console.log("  (skip) _flow_test.json なし＝実データ検証は省略");
  // 📚連動集（v7.3・2026-10-15）
  { const bb = DATA.linkbook;
    const mkb = (code, name, hub, extra = {}) => Object.assign({ code, name, sector: "銀行業", close: 1234, r1: 1.2, r5: 3.4, tov_med_oku: 9.8, rng20: 2.3, hub, shortable: "○", jsf_stop: false, daily_pub: false, tse_reg: false }, extra);
    const sampleB = { date: DATA.data_date, target_date: "2099-01-04", n_universe: 804, n_days: 81, half_days: 40, period: "06/16〜10/14", floor: 0.5, floor_half: 0.54, n_edges: 4195, n_groups: 72,
      groups: [{ label: "地方銀行", kind: "テーマ", alts: ["金利上昇メリット"], sectors: "銀行業12", n: 2, n_core: 5, n_theme: 9, codes: "8336 7380", cross: false, corr: 0.8, stab: 0.76, h1: 0.8, h2: 0.82, score: 2.6, avg_r1: 0.5, avg_r5: 1.1, tov_med_oku: 9.8, members: [mkb("8336", "武蔵野銀行", 0.83), mkb("7380", "十六フィナンシャルグループ", 0.83, { daily_pub: true, shortable: "×" })] },
               { label: "地方銀行", kind: "テーマ", alts: [], sectors: "銀行業2", n: 2, cross: true, corr: 0.7, stab: 0.6, h1: 0.6, h2: 0.7, score: 2.0, avg_r1: -0.3, avg_r5: 0.2, tov_med_oku: 30, members: [mkb("7337", "ひろぎんホールディングス", 0.7), mkb("7327", "第四北越フィナンシャルグループ", 0.7)] }],
      rules: ["b1"], stats: { chase: "翌日買い検証", use: "使い道B" } };
    DATA.flow = sample; DATA.linkbook = sampleB; sandbox.flowSetTab("book"); hv = go("#/flow");
    check("📚連動集 タブ（番号・重複ラベルの（2）・安定/前半後半・仲間との平均・代金中央・🧩・alts・買い推奨ではない・📋コピー・核/テーマ内）", clean(hv) && hv.includes("📚 連動集 2") && hv.includes("コードをコピー") && hv.includes("8336 7380") && hv.includes("核5本（上位2本を表示）／テーマ内9本") && hv.includes("SBIに登録") && hv.includes("1. 地方銀行") && hv.includes("2. 🧩 地方銀行（2）") && hv.includes("安定 <b>0.76") && hv.includes("前半0.80・後半0.82") && hv.includes("武蔵野銀行") && hv.includes("0.83") && hv.includes("金利上昇メリット") && hv.includes("買い推奨ではありません") && hv.includes("翌日買い検証") && hv.includes("81営業日") && hv.includes("日々公表"));
    DATA.linkbook = { ...sampleB, groups: [] }; hv = go("#/flow"); check("📚連動集 0件", clean(hv) && hv.includes("両期間で成立する連動グループがありません"));
    DATA.linkbook = { error: "boomB" }; hv = go("#/flow"); check("📚連動集 error", clean(hv) && hv.includes("boomB"));
    DATA.linkbook = null; hv = go("#/flow"); check("📚連動集 無し", clean(hv) && hv.includes("まだ作られていません"));
    DATA.flow = null; DATA.linkbook = sampleB; hv = go("#/flow"); check("flow 無しでも📚連動集は見られる", clean(hv) && hv.includes("1. 地方銀行"));
    let rb = null; try { rb = JSON.parse(fs.readFileSync("_linkbook_test.json", "utf8")); } catch (e) { rb = null; }
    if (rb && !rb.error) { DATA.flow = sample; DATA.linkbook = rb; hv = go("#/flow"); check(`実データ(_linkbook_test.json ${rb.date}) 📚連動集`, clean(hv) && hv.includes("📚 連動集"), `グループ${(rb.groups || []).length}/${rb.n_groups}`); }
    else console.log("  (skip) _linkbook_test.json なし");
    DATA.linkbook = bb; sandbox.flowSetTab("link"); }
  DATA.flow = { error: "boom" }; hv = go("#/flow"); check("flow error", clean(hv) && hv.includes("今回は作れませんでした"));
  DATA.flow = null; hv = go("#/flow"); check("flow 無し", clean(hv) && hv.includes("まだ作られていません"));
  DATA.flow = bak; }

console.log("── 2) 🧮電卓の削除 v8.11（計算部品は arena.js へ） ──");
check("電卓: ナビ・calc.js・viewCalc が無い", !html.includes('id="nav-calc"') && !srcs.includes("js/calc.js") && !fs.existsSync("web/js/calc.js") && ev("typeof viewCalc") === "undefined" && ev("typeof calcPick") === "undefined");
hv = go("#/calc"); check("電卓: 古いブックマーク #/calc でも落ちずにランキング", clean(hv) && hv.includes("ランキング") && !hv.includes("買値を入れると"));
{ const a = ev("calcLevels(3057, 'buy', false)"), b = ev("calcLevels(3057, 'buy', true)"), c = ev("calcLevels(3057, 'sell', true)"), d = ev("calcLevels(9800, 'buy', false)");
  check("計算部品 買い 3057 一般（利確3,105・損切り2,966・200株）", a.tp === 3105 && a.sl === 2966 && a.auto === 200, JSON.stringify(a));
  check("計算部品 買い 3057 TOPIX500（3,103・2,965.5）", b.tp === 3103 && b.sl === 2965.5, JSON.stringify(b));
  check("計算部品 空売り 3057 TOPIX500（3,011・3,148）", c.tp === 3011 && c.sl === 3148, JSON.stringify(c));
  check("計算部品 9800円は自動0株", d.auto === 0); }

console.log("── 3) 📋作戦（✅チェック吸収） ──");
hv = go("#/plan"); check("作戦(データ無しでも落ちない)", clean(hv) && hv.includes("作戦"));
{ const bak = DATA.plan; DATA.plan = JSON.parse(fs.readFileSync("_plan_sample.json", "utf8"));
  hv = go("#/plan"); check("作戦: サンプル注入", clean(hv) && hv.includes("寄指") && hv.includes("朝の作戦"));
  check("作戦 v8.4.1: ✅チェック/📝答え合わせ/💰ラダーは出さない（本人「いらない」）", !hv.includes("注文前チェック") && !hv.includes("直近の答え合わせ") && !hv.includes("資金ラダー（ルール）") && !hv.includes("現金余力") && !hv.includes("今日の実弾") && !hv.includes("実弾の注文 <span"));
  hv = go("#/arena"); check("前夜: 材料＋明日の決算", clean(hv) && hv.includes("材料") && hv.includes("明日の決算発表"));
  sandbox.planSetCash("20"); hv = go("#/plan"); check("作戦: 現金余力20万→②ゼロ", clean(hv) && hv.includes("今日は出さない"));
  sandbox.planSetCash(""); localStorageShim.removeItem("kabuai_cash");
  DATA.plan = { ...DATA.plan, orders: [], paper: [], news: [], earnings_tomorrow: [] }; hv = go("#/plan"); check("作戦: 全部ゼロ件", clean(hv) && hv.includes("撃つ玉なし"));
  DATA.plan = bak; }

console.log("── 4) 📊データ: 🔻売り / 🐵EOD / 🧭探検 / 検索 / 詳細 ──");
hv = go("#/sell"); check("売り", clean(hv) && hv.includes("フェード") && hv.includes("モメンタム終了") && hv.includes("EODランキング"));
hv = go("#/momentum"); check("EODランキング", clean(hv) && hv.includes("モメンタム") && (hv.match(/class="mrow/g) || []).length >= 10, `${(hv.match(/class="mrow/g) || []).length}行`);
sandbox.setMomGrade("A"); hv = view(); check("EOD: Aフィルタ", clean(hv)); sandbox.setMomGrade("all");
{ const r0 = DATA.ranking[0], bak = { ...r0 };   // v8: 売り印と空売り残高
  Object.assign(r0, { shortable: true, jsf_stop: false, jsf_warn: true, tse_reg: false, daily_pub: true, short_vol: 1234567, long_vol: 800000, ratio: 0.65, short_days: 1.4, short_chg: 23.4 });
  const nHeavy = () => DATA.ranking.filter(r => sandbox.momHeavy(r)).length, nStop = () => DATA.ranking.filter(r => r.jsf_stop).length;
  hv = go("#/short"); check("🩳空売り: 貸借○・注意喚起・🔥空売り多の印 ＋ 言葉の表(v8.4.2)", clean(hv) && hv.includes('class="sbadge up">貸借○ 空売り可') && hv.includes("⚠️ 注意喚起") && hv.includes('class="sbadge hot">🔥 空売り多') && hv.includes("<b>123万株</b>") && hv.includes('<b class="hot">1.4日分</b>') && hv.includes("売り長") && hv.includes("売り1：買い0.7") && hv.includes("先週より +23%") && hv.includes("🔥 重い") && !hv.includes("取組") && !hv.includes('class="sm-bar"') && hv.includes(`🔥 空売り多 ${nHeavy()}</a>`));
  check("🩳空売り: 🔥空売り残高が多いカード（上部・買い戻し日数と売り長/買い長）", hv.includes(`🔥 空売り残高が多い ${nHeavy()}本`) && hv.includes('class="srow"') && hv.includes("1.4日分") && hv.includes("買い戻しに") && hv.includes("印の読み方"));
  check("🩳空売り: 既定は📉売残多い順 → 1行目が r0", hv.includes("売残多い順 ✓") && hv.indexOf(`#/detail/${r0.code}"`) < hv.indexOf('class="mrow') + 200 && hv.indexOf('class="mrow') > 0);
  sandbox.toggleMomSort(); hv = view(); check("🩳空売り: 🐵ランキング順に切替", hv.includes("ランキング順") && !hv.includes("売残多い順 ✓")); sandbox.toggleMomSort();
  sandbox.setShFilter("heavy"); hv = view(); check("🩳空売り: 🔥空売り多フィルタ", (hv.match(/class="mrow/g) || []).length === nHeavy()); sandbox.setShFilter("stop"); hv = view(); check("🩳空売り: 🚫売り禁フィルタ", (hv.match(/class="mrow/g) || []).length === nStop()); sandbox.setShFilter("all");
  Object.assign(r0, { shortable: null, jsf_stop: true, short_vol: null }); hv = go("#/short"); check("🩳空売り: 🚫売り禁（札＋上部の売り禁一覧）", hv.includes('class="sbadge dn">🚫 売り禁') && hv.includes(`🚫 売り禁 ${nStop()}本`) && hv.includes(`🚫 ${r0.name}`) && (hv.match(/class="sbadge up">貸借○ 空売り可/g) || []).length === DATA.ranking.filter(r => r.shortable === true && !r.jsf_stop).length);
  hv = go("#/"); check("🐵ランキング v8.4: 🚫売り禁は小さい印だけ・ゲージなし", clean(hv) && hv.includes("🚫売り禁") && !hv.includes("smeter") && !hv.includes("shortsum"));
  Object.assign(r0, { short_vol: 500000, long_vol: 900000, ratio: 1.8, short_days: 2.2 }); go(`#/detail/${r0.code}`); await sandbox.loadStockDetail(r0.code); hv = $get("#dbody").innerHTML;
  check("詳細: 🩳空売りの状況カード", clean(hv) && hv.includes("🩳 空売りの状況") && hv.includes("🚫 売り禁") && hv.includes("2.2日分") && hv.includes("買残90万株"));
  Object.keys(r0).forEach(k => { if (!(k in bak)) delete r0[k]; }); Object.assign(r0, bak); }
hv = go("#/explore"); await new Promise(r => setTimeout(r, 20)); hv = go("#/explore"); check("探検トップ", clean(hv) && hv.includes("初動"));
for (const c of ev("Object.keys(CAT_DEFS)")) { hv = go(`#/explore/${c}`); check(`探検/${c}`, clean(hv)); }
hv = go("#/explore/break60"); check("探検/break60 翌朝ルールと新高値の数字", clean(hv) && hv.includes("寄りが前日終値+3%超なら買わない") && hv.includes("+1.35%/件"));
{ const bak = EXPJ.categories.break60; EXPJ.categories.break60 = [{ code: "3042", name: "セキュアヴェイル", price: 325, r1: 9.1, date: "2026-10-01", volx: 4.2, hi60: 314, chg: 9.1, over60: 3.5, new250: true, atr_pct: 2.1, calm: true, today: true },
    { code: "9999", name: "荒い株", price: 1000, r1: 3, date: "2026-10-01", volx: 2.0, hi60: 980, chg: 3.0, over60: 2.0, new250: false, atr_pct: 6.5, calm: false, today: false }];
  hv = go("#/explore/break60"); check("探検/break60 行: 🆕新高値・凪/荒いのチップ", clean(hv) && hv.includes("🆕 新高値(250日)") && hv.includes("凪 ATR 2.1%") && hv.includes("荒い ATR 6.5%") && hv.includes("当日 +9.1%"));
  // 📝本命（v7.7）: ボタン→localStorage→台帳・候補全体との比較。🧪材料が出たC/D。
  check("探検/break60 本命ボタン", hv.includes('class="hbtn "') && hv.includes(">本命</button>"));
  sandbox.honmeiToggle("3042"); hv = view(); check("本命を押すと📝に変わる", hv.includes("📝 本命") && ev("honmeiLoad().picks.length") === 1 && ev("honmeiLoad().picks[0].cands.length") === 2);
  hv = go("#/explore/honmei"); check("本命の台帳: 行と候補数", clean(hv) && hv.includes("セキュアヴェイル") && hv.includes("候補 2本") && hv.includes("同じ晩の候補の残り"));
  { const ch = { dates: ["2026-10-01", "2026-10-02", "2026-10-03"], o: [320, 330, 335], h: [330, 340, 345], l: [310, 325, 330], c: [325, 338, 340], v: [1, 1, 1] };
    const r = sandbox.honmeiEval({ chart: ch }, "2026-10-01"); check("本命の答え合わせ: 翌寄り建て・進行中", r.status === "open" && r.entry === 330 && Math.abs(r.pnl - (340 / 330 - 1) * 100) < 1e-9 && r.days === 1);
    const r2 = sandbox.honmeiEval({ chart: { ...ch, o: [320, 336, 335] } }, "2026-10-01"); check("本命の答え合わせ: 寄り+3%超は見送り", r2.status === "skip");
    const r3 = sandbox.honmeiEval({ chart: { ...ch, l: [310, 325, 270] } }, "2026-10-01"); check("本命の答え合わせ: −15%で損切り", r3.status === "done" && r3.pnl === -15 && r3.how === "損切り"); }
  sandbox.honmeiToggle("3042"); check("本命をもう一度押すと消える", ev("honmeiLoad().picks.length") === 0);
  EXPJ.categories.break60 = bak; }
{ const bak = DATA.precursor; DATA.precursor = null; hv = go("#/explore/precursor"); check("材料が出たC/D: 無し", clean(hv) && hv.includes("まだ作られていません"));
  DATA.precursor = { date: DATA.data_date, n_cd: 1500, n: 2, counts: { ir: 1, theme: 1, flow: 1 }, hot_time: "2026-10-17 20:30", note: "n",
    rows: [{ code: "3042", name: "セキュアヴェイル", grade: "D", momentum: 3.1, price: 298, r1: 2.4, vol_x: 1.2, turnover_oku: 1.5, sector: "情報･通信業", ir: { label: "好材料", score: 2, title: "大型受注のお知らせ", time: "15:30", intraday: false, pdf: "https://x/a.pdf" }, themes: [{ rank: 1, name: "サイバーセキュリティ" }], groups: [], trig: ["ir"], n_trig: 1, moving: false },
      { code: "4382", name: "ＨＥＲＯＺ", grade: "C", momentum: 31.3, price: 893, r1: 4.6, vol_x: 2.5, turnover_oku: 3.2, sector: "情報･通信業", ir: null, themes: [{ rank: 6, name: "人工知能" }], groups: ["テーマセキュリティソフト"], trig: ["theme", "flow"], n_trig: 2, moving: true }] };
  hv = go("#/explore/precursor"); check("材料が出たC/D: 2行・IR/テーマ/資金のチップ", clean(hv) && hv.includes("📰 好材料 +2") && hv.includes("🔥 1位 サイバーセキュリティ") && hv.includes("💴 テーマセキュリティソフト") && hv.includes("出来高 2.5倍") && hv.includes("まだ動いていない") && hv.includes("大型受注"));
  hv = go("#/explore"); check("探検トップに本命と材料の箱", hv.includes("本命の台帳") && hv.includes("C/Dに材料が出た") && hv.includes("株探の人気テーマ30"));
  DATA.precursor.hot_themes = [{ rank: 1, name: "サイバーセキュリティ", stocks: [{ code: "3692", name: "ＦＦＲＩセキュリティ" }], n_dict: 40, n: 12, n_moving: 7, avg_r1: 6.3, grades: { S: 1, A: 0, B: 2, C: 3, D: 6 }, flow: { score: 9.6, n_hot: 11, strong: true },
      movers: [{ code: "2326", name: "デジタルアーツ", grade: "D", r1: 8.17, vol_x: 5.5, price: 4000 }, { code: "3042", name: "セキュアヴェイル", grade: "S", r1: 18.8, vol_x: 1.9, price: 950 }] }];
  hv = go("#/explore/hot"); check("人気テーマ30: 順位・中身・動いた銘柄・💴", clean(hv) && hv.includes("1位 サイバーセキュリティ") && hv.includes("12本中 動いた <b>7</b>") && hv.includes("S1 B2 C3 D6") && hv.includes("💴 資金 強 熱11本") && hv.includes("デジタルアーツ D +8.2% ×5.5") && hv.includes("🔍 開示を検索"));
  DATA.precursor.hot_themes = null; hv = go("#/explore/hot"); check("人気テーマ30: 中身なし→株探の順位だけ", clean(hv) && (hv.includes("中身（母集団・動いた本数）は次のビルドから") || hv.includes("まだ取れていません")));
  DATA.precursor = bak; }
hv = go("#/search"); await new Promise(r => setTimeout(r, 20));
sandbox.onSearchInput("72"); hv = $get("#searchres").innerHTML; check("検索 '72'", clean(hv) && hv.includes("rcard"));
const codes = (DATA.ranking || []).slice(0, 2).map(r => r.code).concat(((DATA.arena || {}).rows || []).slice(0, 1).map(r => r.code));
for (const c of codes) {
  go(`#/detail/${c}`); await sandbox.loadStockDetail(c);
  const d = $get("#dbody").innerHTML; check(`詳細 ${c}`, clean(d) && (d.includes("日足") || d.includes("EODデータ") || d.includes("の終値")), process.env.HDEBUG ? d.replace(/<[^>]+>/g, " ").replace(/\s+/g, " ").slice(0, 400) : "");
}
hv = go("#/about"); check("使い方 v8.4.1", clean(hv) && hv.includes("v8.4.1") && hv.includes("空売り") && hv.includes("ランキング") && hv.includes("本命の台帳") && !hv.includes("ライブの数字の読み方"));

console.log("── 5) 不在チェック・残置 ──");
check("ナビは5本（ランキング/S高/値幅/ダブル/AI調教）v8.16", (html.match(/<nav>[\s\S]*?<\/nav>/) || [""])[0].split("<a ").length - 1 === 5 && html.includes('id="nav-neba"') && html.includes('id="nav-dbdt"') && html.includes('id="nav-sh"') && !html.includes('id="nav-uslink"') &&!html.includes('id="nav-short"') && html.includes('id="nav-coach"') && html.includes('id="nav-momentum"') && !html.includes('id="nav-shodo"') && !html.includes('id="nav-plan"') && !html.includes('id="nav-calc"') && !html.includes('id="nav-ir"') && !html.includes('id="nav-flow"') && !html.includes('id="nav-data"') && !html.includes('id="nav-arena"') && !html.includes('id="nav-live"'));
hv = go("#/short"); check("🩳空売り v8.4: 描画（データ有＝一覧・無＝空メッセージ）", clean(hv) && hv.includes("🩳 空売り") && ((hv.includes("gchip") && hv.includes("空売り残高が多い")) || hv.includes("付いていません")));
hv = go("#/"); check("🐵ランキング v8.4: 売残ゲージと🔥カードは出さない", clean(hv) && !hv.includes("shortsum") && !hv.includes("smeter") && !hv.includes("売残多い順"));
hv = go("#/"); check("ホーム＝🐵ランキング v8.2", clean(hv) && hv.includes("EODランキング") || hv.includes("ランキング"));
hv = go("#/explore"); check("🚩初動の切替は 🔥人気テーマ だけ（v8.4.1 資金・連動は外した）", hv.includes("🔥 人気テーマ") && !hv.includes("💴 資金・連動"));
hv = go("#/ir"); check("📰IRタブ", clean(hv) && hv.includes("IRの好材料・悪材料") && !hv.includes("上髭逆指値"));
hv = go("#/flow"); check("💴資金（初動の切替）", clean(hv) && hv.includes("資金の流れ") && hv.includes("人気テーマ"));
hv = go("#/flow/hot"); check("💴資金→🔥人気テーマ", clean(hv) && hv.includes("株探の人気テーマ30") && !hv.includes("← 初動"));
hv = go("#/arena"); check("ホームに IR と資金が無い（別タブ）", clean(hv) && !hv.includes("IRの好材料・悪材料") && !hv.includes("資金の流れ →") && hv.includes("上髭逆指値") && hv.includes("土俵"));
check("検証の数字は折りたたみ", hv.includes('class="vnote"') && hv.includes("<summary>検証の数字</summary>") && !hv.includes('class="banner info"><b>勝てる'));
check("live.js を読み込まない", !srcs.includes("js/live.js") && srcs.includes("js/coach.js"));
check("旧画面残置", fs.existsSync("web/legacy_v5.html") && fs.existsSync("web/legacy_v6.html") && fs.existsSync("web/js/day.js") && fs.existsSync("web/js/live.js"));
console.log("── 6) 🧠AI調教（v8.3・2026-10-19） ──");
{ hv = go("#/coach"); check("AI調教: 空で描画", clean(hv) && hv.includes("AI調教") && hv.includes("人格をコピー") && hv.includes("sk-ant-") && !hv.includes(">🤖 Claude に聞く<"));
  const c0 = DATA.ranking[0].code; sandbox.coachPick(c0); hv = $get("#coach-stock").innerHTML; check("AI調教: 銘柄を選ぶ→事実カード", clean(hv) && hv.includes("解剖プロンプトをコピー") && hv.includes(DATA.ranking[0].name));
  { const P = ev("COACH_PERSONA"); check("AI調教 v8.12: 人格に10年検証の数字（新規イン−0.37%・高値更新−0.30%・静かな株+0.84%・損切り−10%・1本に賭けるな）", P.includes("−0.37%") && P.includes("−0.30%") && P.includes("+0.84%") && P.includes("−10%") && P.includes("1本に全力で賭けさせるな") && P.includes("39%の回は負け") && !P.includes("強い株・トレンドが出ている株の順張りだけを肯定")); }
  { const W = (DATA.winnable || {}).members || []; if (W.length) { const pw = ev(`coachStockPrompt("${W[0].code}")`); check("AI調教 v8.12: 解剖に『静かに上がり続ける株』の順位", pw.includes("【静かに上がり続ける株") && pw.includes("上位20の1位") && !pw.includes("【上髭逆指値")); } }
  sandbox.coachSet("words", "ランキングに新しく入ったしストップ高だから飛び乗る"); { const eh = $get("#coach-excuse").innerHTML; check("AI調教 v8.12: 言い訳『追いかけ』に検証の数字", eh.includes("追いかけ") && eh.includes("−0.37%")); } sandbox.coachSet("words", "");
  const p = ev(`coachStockPrompt("${c0}")`); check("AI調教: 解剖プロンプト（人格＋数字＋問い）", p.includes("前提ペルソナ") && p.includes("【値動き】") && p.includes("【需給】") && p.includes("【あなたへの問い】") && !p.includes("undefined") && !p.includes("NaN"), `${p.length}字`);
  sandbox.coachSet("words", "ここまで下げたからそろそろ戻るはず。決算まで持てばナンピンでも取り返せる"); hv = $get("#coach-excuse").innerHTML; check("AI調教: 言い訳チェッカー4型", (hv.match(/🔪/g) || []).length === 4);
  sandbox.coachSet("words", ""); sandbox.coachPick("0000"); hv = $get("#coach-stock").innerHTML; check("AI調教: 無いコード", clean(hv) && hv.includes("データに無い"));
  sandbox.coachSetKey("sk-ant-test-1234567890"); sandbox.coachPick(c0); sandbox.render(); hv = view(); check("AI調教: 鍵あり→Claudeに聞くボタン", clean(hv) && hv.includes(">🤖 Claude に聞く<") && hv.includes("🔑 sk-ant-tes")); sandbox.coachSetKey("");
  hv = go(`#/coach/${c0}`); check("AI調教: #/coach/<code> で直接開く", clean(hv) && hv.includes(DATA.ranking[0].name));
  { const sc = ev("coachScreenRows()"); const W = DATA.winnable || {};
    check("🏆最強候補 v8.12: 勝ちやすい順張りの上位（点数降順・株価300〜2万）", sc.n > 30 && sc.ok.length >= 5 && sc.ok.every(x => x.r.price >= 300 && x.r.price <= 20000) && sc.ok.every((x, i, a) => !i || a[i - 1].sc >= x.sc) && sc.ok[0].r.code === ((W.members || [])[0] || {}).code, `${sc.n}→価格帯${sc.band}→${sc.ok.length}本`);
    hv = go("#/coach"); check("🏆最強候補 v8.12: 画面に上位5・解剖・20営業日・損切り−10%・検証の数字", clean(hv) && hv.includes("🏆 最強候補") && hv.includes("静かに上がり続ける株") && sc.ok.slice(0, 5).every(x => hv.includes(x.r.name)) && !hv.includes(sc.ok[5] ? ">" + sc.ok[5].r.name + "<" : "@@none@@") && hv.includes(">解剖<") && hv.includes("20営業日後の引け") && hv.includes("−10%") && hv.includes("市場より+0.84%") && hv.includes("市場に勝った年9/10") && hv.includes("39%の回は負け") && !hv.includes("・勝ち年") && hv.includes("候補ごとコピー") && !hv.includes("Claude に危険を確かめさせる") && !hv.includes("上髭 買い側"));
    const sp = ev("coachScreenPrompt()"); check("🏆最強候補 v8.12: 候補プロンプト（人格＋上位5本＋危険の確認・1本に絞るな）", sp.startsWith("【前提ペルソナ】") && sp.includes("【候補】") && sp.includes("上から順に") && sp.includes("市場に勝った年9/10") && !sp.includes("勝ち年") && sp.includes("20営業日") && sp.includes(sc.ok[0].r.name) && (sp.match(/^\d\. /gm) || []).length >= 5 + 3 && !/NaN|undefined|null/.test(sp), `${sp.length}字`);
    sandbox.coachSetKey("sk-ant-test-1234567890"); hv = go("#/coach"); check("🏆最強候補: 鍵あり→Claudeに危険を確かめさせる", hv.includes("Claude に危険を確かめさせる")); sandbox._api = null; await sandbox.coachAsk("screen"); { const b = sandbox._api && JSON.parse(sandbox._api.opt.body); check("🏆最強候補: 🤖は候補プロンプトを送る", !!b && b.messages[0].content.includes("【候補】") && !b.messages[0].content.includes("【前提ペルソナ】")); } sandbox.coachSetKey(""); sandbox._api = null;
    DATA.winnable = { ...W, members: [] }; hv = go("#/coach"); check("🏆最強候補: 候補0本でも落ちない", clean(hv) && hv.includes("今日は候補なし")); DATA.winnable = W; }
  sandbox.coachPick(c0); await sandbox.coachAsk(); check("AI調教: 鍵なし→APIを呼ばない", !sandbox._api);
  sandbox.coachSetKey("sk-ant-test-1234567890"); sandbox.coachPick(c0); await sandbox.coachAsk();
  { const a = sandbox._api, hd = a && a.opt.headers, b = a && JSON.parse(a.opt.body);
    check("AI調教: API本文（model/system=人格/userに人格を二重に入れない/fallbacks既定）", !!b && b.model === "claude-opus-5-5" && b.max_tokens === 4000 && b.fallbacks === "default" && hd["anthropic-beta"] === "server-side-fallback-2026-07-01" && hd["anthropic-dangerous-direct-browser-access"] === "true" && b.system.startsWith("【前提ペルソナ】") && !b.messages[0].content.includes("【前提ペルソナ】") && b.messages[0].content.includes("【あなたへの問い】"));
    hv = $get("#coach-out").innerHTML; check("AI調教: 成功→回答と使用量", clean(hv) && hv.includes("持つな") && hv.includes("入力1234"));
    sandbox._apiMode = "401"; await sandbox.coachAsk(); const e1 = $get("#coach-out").innerHTML.includes("HTTP 401");
    sandbox._apiMode = "refusal"; await sandbox.coachAsk(); const e2 = $get("#coach-out").innerHTML.includes("断られた");
    sandbox._apiMode = "net"; await sandbox.coachAsk(); const e3 = $get("#coach-out").innerHTML.includes("Failed to fetch") && ev("COACH.busy") === false;
    check("AI調教: 401/拒否/通信失敗を落ちずに表示", e1 && e2 && e3); sandbox._apiMode = "ok"; sandbox.coachSetKey(""); }
  go(`#/detail/${c0}`); await sandbox.loadStockDetail(c0); check("詳細→🧠AI調教リンク", $get("#dbody").innerHTML.includes(`#/coach/${c0}`)); }
{ console.log("── 🇺🇸連動の削除 v8.10（2026-12-05 本人「US連動は削除」） ──");
  check("🇺🇸連動: uslink.js を読み込まない・ファイルも無い", !srcs.includes("js/uslink.js") && !fs.existsSync("web/js/uslink.js"));
  check("🇺🇸連動: viewUsLink が無い", ev("typeof viewUsLink") === "undefined");
  const hv = go("#/uslink"); check("🇺🇸連動: 古いブックマーク #/uslink でも落ちずにランキングを出す", clean(hv) && hv.includes("ランキング") && !hv.includes("🇺🇸"));
  await new Promise(r => setTimeout(r, 30));
  check("🇺🇸連動: 本番ハブ(chimp-live)を一度も呼ばない", !sandbox._hubCalls, `${sandbox._hubCalls || 0}回`); }
{ console.log("── 7) 🚀S高 v8.13（2026-12-05 本人「新しいタブで今日のストップ高」） ──");
  const FX = JSON.parse(fs.readFileSync("_sh_fixture_1204.json", "utf8"));   // 12/4 の本物（J-Quants UL＋TDnet）で作った見本。本番 latest.json に stophigh が来たらそちらも確かめる
  const real = DATA.stophigh;
  if (real && !real.error) { const hv0 = go("#/sh"); check("🚀S高: 本番データで描画", clean(hv0) && hv0.includes("🚀 ストップ高") && (real.items || []).every(it => hv0.includes(it.name)), `${real.date} ${real.n}本`); }
  else console.log("  (info) 本番 latest.json に stophigh がまだ無い → 見本で確かめる");
  DATA.stophigh = FX; let hv = go("#/sh");
  check("🚀S高: 12/4 見本 11本（引け7・一日中1・一時4）＝本人のレポートと同じ", clean(hv) && FX.n === 11 && FX.n_close === 7 && FX.n_allday === 1 && FX.n_touch === 4 && hv.includes("11本 ・ 引け 7（一日中 1） ・ 一時 4") && hv.includes("前日 8（引け 6）"));
  check("🚀S高: 網屋（上限の10円手前）は入らない", !hv.includes("網屋") && !FX.items.some(x => x.code === "4258"));
  check("🚀S高: 全銘柄・区分チップ・一時は高値", FX.items.every(it => hv.includes(it.name)) && (hv.match(/class="shrow/g) || []).length === 11 && (hv.match(/>引け</g) || []).length === 6 && (hv.match(/>一日中</g) || []).length === 1 && (hv.match(/>一時</g) || []).length === 4 && hv.includes("高値 ¥774") && hv.includes("高値 ¥4,745") && hv.includes("高値 ¥576") && hv.includes("高値 ¥616"));
  check("🚀S高: 並び＝引け→一時", hv.indexOf("ハイブリッドテクノロジーズ") < hv.indexOf("ＺｅｎｍｕＴｅｃｈ") && hv.indexOf("ユビキタスＡＩ") < hv.indexOf("ショーケース"));
  check("🚀S高: 数字の行（代金・出来高・連続・20日で・市場・業種）と株探リンク", hv.includes("代金 12億") && hv.includes("代金 2.3億") && hv.includes("出来高 18倍") && hv.includes("引けS高 2日連続") && hv.includes("20日で5回") && hv.includes("グロース") && hv.includes("kabutan.jp/stock/news?code=4260"));
  check("🚀S高: 直近の開示（PDFリンク）", hv.includes("事業計画及び成長可能性") && hv.includes("11/30 16:00") && hv.includes("代表取締役の異動") && hv.includes('target="_blank" rel="noopener"'));
  const sp = ev("shPrompt()");
  check("🚀S高: 調べる文（日付・全銘柄・開示・確認できなければわからない・推測です・売買の判断は書かない）", sp.includes(FX.date) && FX.items.every(it => sp.includes(it.code + " " + it.name)) && sp.includes("中期経営計画FY2027") && sp.includes("直接の理由はわかりません") && sp.includes("（推測です）") && sp.includes("売買の判断") && sp.includes("高値 774円") && !/NaN|undefined|null|¥/.test(sp), `${sp.length}字`);
  check("🚀S高: 鍵なし→🤖ボタン無し・APIを呼ばない", !hv.includes("Claude に理由を調べさせる") && hv.includes("📋 理由を調べる文をコピー"));
  sandbox._api = null; sandbox._apiCalls = []; await sandbox.shAsk(); check("🚀S高: 鍵なしで shAsk → 呼ばない", !sandbox._api && sandbox._apiCalls.length === 0);
  sandbox.coachSetKey("sk-ant-test-1234567890"); hv = go("#/sh"); check("🚀S高: 鍵あり→🤖ボタン", hv.includes("Claude に理由を調べさせる"));
  sandbox._apiSeq = [
    { model: "claude-opus-5-5", stop_reason: "pause_turn", container: { id: "cntr_test1" }, content: [{ type: "server_tool_use", id: "srvtoolu_1", name: "web_search", input: { query: "ストップ高 12月4日 耐量子暗号" } }, { type: "web_search_tool_result", tool_use_id: "srvtoolu_1", content: [{ type: "web_search_result", url: "https://kabutan.jp/news/x", title: "株探 x", encrypted_content: "e" }] }], usage: { input_tokens: 1000, output_tokens: 100, server_tool_use: { web_search_requests: 2 } } },
    { model: "claude-opus-5-5", stop_reason: "end_turn", content: [{ type: "text", text: "【共通の材料】米NSAが耐量子暗号への移行を要請。" , citations: [{ type: "web_search_result_location", url: "https://www.nsa.gov/x", title: "NSA 12/2", cited_text: "…" }] }, { type: "text", text: "\n■4260 ハイブリッドテクノロジーズ（引け）\n理由: 直接の理由はわかりません。", citations: [{ type: "web_search_result_location", url: "https://kabutan.jp/news/x", title: "株探 12/4 15:40", cited_text: "…" }, { type: "web_search_result_location", url: "https://www.nsa.gov/x", title: "NSA 12/2", cited_text: "…" }] }], usage: { input_tokens: 5000, output_tokens: 800, server_tool_use: { web_search_requests: 1 } } }];
  sandbox._apiCalls = []; await sandbox.shAsk();
  { const calls = sandbox._apiCalls, b1 = JSON.parse(calls[0].opt.body), b2 = calls[1] && JSON.parse(calls[1].opt.body), hd = calls[0].opt.headers;
    check("🚀S高: API本文（opus5.5・web_search/web_fetch 2026-03-18・effort・fallbacks・ブラウザ直）", b1.model === "claude-opus-5-5" && b1.tools.some(t => t.type === "web_search_20260318" && t.name === "web_search" && t.max_uses === 15) && b1.tools.some(t => t.type === "web_fetch_20260318") && b1.output_config.effort === "medium" && b1.fallbacks === "default" && hd["anthropic-dangerous-direct-browser-access"] === "true" && hd["x-api-key"].startsWith("sk-ant-") && b1.messages.length === 1 && b1.messages[0].content.includes("【銘柄】") && !b1.container);
    check("🚀S高: pause_turn → 返事をそのまま足して container つきで再開（追加の user 文なし）", calls.length === 2 && b2.messages.length === 2 && b2.messages[1].role === "assistant" && b2.messages[1].content[0].type === "server_tool_use" && b2.container === "cntr_test1");
    hv = $get("#sh-out").innerHTML;
    check("🚀S高: 回答・出典（重複なし）・検索回数と使用量", clean(hv) && hv.includes("米NSAが耐量子暗号") && hv.includes("直接の理由はわかりません") && (hv.match(/nsa\.gov\/x/g) || []).length === 1 && hv.includes("株探 12/4 15:40") && hv.includes("検索3回") && hv.includes("入力6000") && ev("SH.busy") === false); }
  sandbox._apiSeq = null;
  sandbox._apiMode = "401"; await sandbox.shAsk(); const e1 = $get("#sh-out").innerHTML.includes("HTTP 401");
  sandbox._apiMode = "refusal"; await sandbox.shAsk(); const e2 = $get("#sh-out").innerHTML.includes("断られた");
  sandbox._apiMode = "net"; await sandbox.shAsk(); const e3 = $get("#sh-out").innerHTML.includes("Failed to fetch") && ev("SH.busy") === false;
  check("🚀S高: 401/拒否/通信失敗を落ちずに表示", e1 && e2 && e3); sandbox._apiMode = "ok"; sandbox.coachSetKey("");
  DATA.stophigh = { ...FX, items: [], n: 0, n_close: 0, n_allday: 0, n_touch: 0 }; hv = go("#/sh"); check("🚀S高: 0本", clean(hv) && hv.includes("今日はストップ高なし") && !hv.includes("理由を調べる文"));
  DATA.stophigh = { error: "x" }; hv = go("#/sh"); check("🚀S高: error", clean(hv) && hv.includes("作れませんでした"));
  DATA.stophigh = null; hv = go("#/sh"); check("🚀S高: 無い", clean(hv) && hv.includes("まだ作られていません"));
  DATA.stophigh = real; }
{ console.log("── 🤫静かな初動と📢開示の削除 v8.14（2026-12-05 本人「消して」「開示もいらない」） ──");
  check("📢開示: news.js を読み込まない・ファイルも無い・viewNews が無い", !srcs.includes("js/news.js") && !fs.existsSync("web/js/news.js") && ev("typeof viewNews") === "undefined");
  let hv = go("#/"); check("📢開示: ホームに『今日の開示』の行が無い", clean(hv) && !hv.includes('href="#/news"') && !hv.includes("今日の開示"));
  hv = go("#/news"); check("📢開示: 古いブックマーク #/news でも落ちずにランキングを出す", clean(hv) && hv.includes("ランキング") && !hv.includes("📢 開示"));
  hv = go("#/explore"); check("📢開示: 🚩初動の切替は 🚩初動／🔥人気テーマ だけ", clean(hv) && !hv.includes("#/news") && hv.includes("🔥 人気テーマ") && hv.includes("🚩 初動"));
  check("🤫: カテゴリ定義に無い・探検トップに出ない", ev("typeof CAT_DEFS.nagi") === "undefined" && !hv.includes("静かな初動") && !hv.includes("#/explore/nagi"));
  hv = go("#/explore/nagi"); check("🤫: 古いリンク #/explore/nagi でも落ちない", clean(hv) && hv.includes("不明なカテゴリ"));
  check("🚀S高の『直近の開示』は残す", fs.readFileSync("web/js/stophigh.js", "utf8").includes("直近の開示")); }
{ console.log("── 8) 📏値幅 v8.15（2026-12-05 本人「値幅スクリーニングタブも・99円とか420円とか」） ──");
  const FX = JSON.parse(fs.readFileSync("_neba_fixture_1204.json", "utf8"));   // 12/4 の本物（J-Quants 生の終値）で作った見本
  const real = DATA.neba;
  if (real && !real.error) { const hv0 = go("#/neba"); check("📏値幅: 本番データで描画", clean(hv0) && hv0.includes("📏 値幅") && (hv0.match(/class="nbrow/g) || []).length === real.n, `${real.date} ${real.n}本`); }
  else console.log("  (info) 本番 latest.json に neba がまだ無い → 見本で確かめる");
  const nbReset = () => { ev("NB.f = 'all'; NB.liq = false; NB.all = null; NB.loading = false; NB.err = ''"); sandbox.localStorage.removeItem("kabuai_neba_mine"); sandbox._nebaAll = null; sandbox._nebaCalls = 0; };
  nbReset(); DATA.neba = FX; let hv = go("#/neba");
  check("📏値幅: 12/4 見本 54本（3,677銘柄中・代金1億↑15）・区分の数", clean(hv) && hv.includes("54本（3,677銘柄中） ・ 代金1億↑ 15本") && hv.includes(">全部 54<") && hv.includes(">1円下 9<") && hv.includes(">S高が境目 19<") && hv.includes(">境目 22<") && hv.includes(">S高2〜3回 4<") && !hv.includes(">指定 ") && (hv.match(/class="nbrow/g) || []).length === 54);
  check("📏値幅: 本人の例（99円＝1円下・420円＝S高¥500が境目）", hv.includes("メドレックス") && hv.includes("境目 ¥100まで 1円（¥100から値幅 30→50円）") && hv.includes("明日のS高 ¥129（+30.3%）") && hv.includes("ＴＯＮＥ") && hv.includes("明日のS高 ¥500（+19%）＝境目") && hv.includes("-7円") && hv.includes("代金 8.3億") && hv.includes("代金 46百万") && hv.includes("代金 100万未満") && hv.includes("代金 16億"));
  check("📏値幅: S高2〜3回（260→340→420→500・340→420→500）とTOPIX500の1呼値下（横浜ゴム ¥6,992）", hv.includes("S高 ¥340→¥420→¥500（3回）") && hv.includes("S高 ¥420→¥500（2回）") && hv.includes("境目 ¥7,000まで 8円"));
  check("📏値幅: 並び＝終値の安い順", hv.indexOf("ＴＨＥ") < hv.indexOf("ぐるなび") && hv.indexOf("ぐるなび") < hv.indexOf("ＲＯＸＸ") && hv.indexOf("ＲＯＸＸ") < hv.indexOf("守谷商会") && hv.indexOf("守谷商会") < hv.indexOf("那須電機鉄工"));
  check("📏値幅: 値幅の表（東証）", hv.includes("100円未満") && hv.includes("30%以上") && hv.includes("1,000〜1,500円未満") && hv.includes("300円") && hv.includes("30%→20%") && hv.includes("30,000〜50,000円未満") && hv.includes("7,000円") && hv.includes("23%→14%"));
  check("📏値幅: 検証の数字（翌日のS高は少し届きやすい・平均は差なし）", hv.includes("1円下 1.4%") && hv.includes("全部買っても儲からない") && hv.includes("320→400"));
  sandbox.nbFilter("below"); hv = view(); check("📏値幅: 絞り込み 1円下＝9本", clean(hv) && (hv.match(/class="nbrow/g) || []).length === 9 && hv.includes("メドレックス") && !hv.includes("ＴＯＮＥ"));
  sandbox.nbFilter("chain"); hv = view(); check("📏値幅: 絞り込み S高2〜3回＝4本", (hv.match(/class="nbrow/g) || []).length === 4 && hv.includes("ダイダン"));
  sandbox.nbFilter("all"); sandbox.nbLiq(); hv = view(); check("📏値幅: 代金1億↑だけ＝15本", (hv.match(/class="nbrow/g) || []).length === 15 && hv.includes("代金1億↑ ✓") && !hv.includes("大運"));
  sandbox.nbLiq();
  // 指定の終値（端末だけ）: 2100 2400 99 → 三和油化工業・スパークス（2,400）＋メドレックス（99・1円下に印を足す）
  sandbox._nebaAll = { date: FX.date, rows: [["4125", "三和油化工業", 2400, -3.65, 0.57, -91], ["8739", "スパークス・グループ", 2400, -1.19, 1.87, -29], ["4586", "メドレックス", 99, -6.6, 8.29, -7], ["7203", "トヨタ自動車", 3000.5, 0.1, 500, 3]] };
  sandbox.nbSaveMine("2100、2400 99"); await new Promise(r => setTimeout(r, 30)); hv = go("#/neba");
  check("📏値幅: 指定 2100・2400・99 → 3本（重なったメドレックスは印を足す）・保存は端末", clean(hv) && sandbox._nebaCalls === 1 && sandbox.localStorage.getItem("kabuai_neba_mine") === "2100、2400 99" && hv.includes(">指定 3<") && (hv.match(/class="nbrow/g) || []).length === 3 && hv.includes("三和油化工業") && hv.includes("スパークス・グループ") && hv.includes("明日のS高 ¥2,900（+20.8%）") && hv.includes("-91円") && hv.includes('value="2100 2400 99"'));
  { const it = ev("nbItems(DATA.neba, nbMine())").find(x => x.code === "4586"); check("📏値幅: 重なった株は 1円下＋指定", !!it && it.tags.join(",") === "below,mine"); }
  sandbox.nbFilter("all"); hv = view(); check("📏値幅: 全部＝54＋2本", (hv.match(/class="nbrow/g) || []).length === 56);
  ev("NB.all = null"); sandbox._nebaAll = { date: "2026-12-03", rows: sandbox._nebaAll.rows }; await sandbox.nbLoadAll(); hv = go("#/neba");
  check("📏値幅: 全銘柄の終値が別の日 → 突き合わせない", clean(hv) && hv.includes("日付が違うので突き合わせない") && hv.includes(">指定 0<"));
  ev("NB.all = null"); sandbox._nebaAll = null; await sandbox.nbLoadAll(); hv = go("#/neba");
  check("📏値幅: 全銘柄の終値が読めない → ⚠️で落ちない", clean(hv) && hv.includes("全銘柄の終値を読めませんでした"));
  sandbox.nbSaveMine(""); hv = go("#/neba"); check("📏値幅: 指定を消す → 指定の切替が消える", clean(hv) && !hv.includes(">指定 ") && (hv.match(/class="nbrow/g) || []).length === 54);
  nbReset(); DATA.neba = { ...FX, items: [], n: 0, n_liq: 0 }; hv = go("#/neba"); check("📏値幅: 0本", clean(hv) && hv.includes("該当なし"));
  DATA.neba = { error: "x" }; hv = go("#/neba"); check("📏値幅: error", clean(hv) && hv.includes("作れませんでした"));
  DATA.neba = null; hv = go("#/neba"); check("📏値幅: 無い", clean(hv) && hv.includes("まだ作られていません"));
  DATA.neba = real; nbReset(); }
{ console.log("── 9) 🔑 APIキーの掃除 v8.15.1（2026-12-05 本人「non ISO-8859-1 code point でる」） ──");
  const realSH = DATA.stophigh; DATA.stophigh = JSON.parse(fs.readFileSync("_sh_fixture_1204.json", "utf8"));
  const LS = "kabuai_coach_key", ok = { model: "claude-opus-5-5", stop_reason: "end_turn", content: [{ type: "text", text: "理由: 直接の理由はわかりません。" }], usage: { input_tokens: 10, output_tokens: 5 } };
  const tryKey = async raw => { sandbox.localStorage.setItem(LS, raw); sandbox._apiCalls = []; sandbox._hdrErr = 0; sandbox._apiSeq = [ok]; go("#/sh"); await sandbox.shAsk(); sandbox._apiSeq = null;
    const c = sandbox._apiCalls[0]; return { n: sandbox._apiCalls.length, key: c && c.opt.headers["x-api-key"], out: $get("#sh-out").innerHTML, hdr: sandbox._hdrErr }; };
  let r = await tryKey("sk-ant-test-1234567890　"); check("🔑 後ろに全角スペース → 消して送れる", r.n === 1 && r.key === "sk-ant-test-1234567890" && r.out.includes("直接の理由はわかりません") && !r.hdr);
  r = await tryKey("﻿ sk-ant-test-​1234567890\n"); check("🔑 見えない文字・改行 → 消して送れる", r.n === 1 && r.key === "sk-ant-test-1234567890" && !r.hdr);
  r = await tryKey("ｓｋ－ａｎｔ－ｔｅｓｔ－１２３４５６７８９０"); check("🔑 全角の英数字 → 半角にして送れる", r.n === 1 && r.key === "sk-ant-test-1234567890" && !r.hdr);
  r = await tryKey("sk-ant-api03-abcd…wxyz"); check("🔑 「…」で省略された鍵 → 送らずに理由", r.n === 0 && !r.hdr && r.out.includes("省略された形") && !r.out.includes("ISO-8859-1"));
  r = await tryKey("sk-ant-テスト"); check("🔑 日本語が混じる → 送らずに理由", r.n === 0 && !r.hdr && r.out.includes("使えない文字"));
  r = await tryKey("abc123"); check("🔑 sk-ant- で始まらない → 送らずに理由", r.n === 0 && r.out.includes("sk-ant- で始まります"));
  sandbox.localStorage.setItem(LS, "sk-ant-api03-abcd…wxyz"); sandbox._apiCalls = []; sandbox.coachPick(DATA.ranking[0].code); await sandbox.coachAsk();
  check("🔑 🧠AI調教も同じ（送らずに理由）", sandbox._apiCalls.length === 0 && $get("#coach-out").innerHTML.includes("省略された形"));
  let hv = go("#/coach"); check("🔑 🧠AI調教の🔑欄に⚠️と文字数", clean(hv) && hv.includes("⚠️ APIキーが「…」で省略された形") && hv.includes("文字）"));
  sandbox.coachSetKey("  sk-ant-test-1234567890　"); check("🔑 保存の時も掃除する", sandbox.localStorage.getItem(LS) === "sk-ant-test-1234567890");
  hv = go("#/coach"); check("🔑 きれいな鍵なら⚠️なし", clean(hv) && !hv.includes("⚠️ APIキー") && hv.includes("（22文字）"));
  sandbox._apiMode = "401"; go("#/sh"); await sandbox.shAsk(); check("🔑 401は日本語で（鍵が違う・入れ直す）", $get("#sh-out").innerHTML.includes("HTTP 401: APIキーが違うか無効です"));
  sandbox._apiMode = "ok"; sandbox.coachSetKey(""); check("🔑 消すと空", sandbox.localStorage.getItem(LS) === null);
  DATA.stophigh = realSH; }
{ console.log("── 10) 📐ダブル v8.16→v8.17 終値ベース（2026-12-05 本人「日足のダブルボトムとダブルトップひろってほしい」「もっと終値ベースで」） ──");
  const FX = JSON.parse(fs.readFileSync("_dbdt_fixture_1001.json", "utf8"));   // 10/1 の終値（10年パネル）で build_dbdt（終値ベース）を回した見本。10年検証 _bt_dbdt_close_1205.py と7日・22本で全一致
  const real = DATA.dbdt;
  if (real && !real.error) { ev("DB.side = 'db'; DB.liq = false"); const hv0 = go("#/dbdt"); const nDB = (real.items || []).filter(x => x.side === "db").length;
    check("📐ダブル: 本番データで描画", clean(hv0) && hv0.includes("📐 ダブルボトム・ダブルトップ") && (hv0.match(/class="dbrow/g) || []).length === nDB, `${real.date} ${real.basis || "hl"} DB完成${real.n_db_break}・形成中${real.n_db_form} DT完成${real.n_dt_break}・形成中${real.n_dt_form}`); }
  else console.log("  (info) 本番 latest.json に dbdt がまだ無い → 見本で確かめる");
  ev("DB.side = 'db'; DB.liq = false"); DATA.dbdt = FX; let hv = go("#/dbdt");
  check("📐ダブル: 見本 10/1 ボトム（完成3・形成中16・終値ベース）", clean(hv) && hv.includes("📐 ダブルボトム・ダブルトップ（日足・終値ベース・2026-10-01）") && hv.includes(">ダブルボトム 3・16<") && hv.includes(">ダブルトップ 3・23<") && hv.includes("今日の終値でダブルボトム完成（ネック越え） <span") && (hv.match(/class="dbrow/g) || []).length === 19);
  check("📐ダブル: 東京エレクトロン（終値のネック¥12,018 8/17を越え・底¥10,000→¥10,130・深さ20.2%）", hv.includes("東京エレクトロン") && hv.includes("ネック ¥12,018（8/17）を越え（+4.7%）") && hv.includes("底 ¥10,000（7/29）→ ¥10,130（9/15）") && hv.includes("深さ 20.2%") && hv.includes("代金 2,182億") && hv.includes(">完成</span>"));
  check("📐ダブル: 完成は代金の大きい順・形成中はネックに近い順（古河電気工業 +0.4%）", hv.indexOf("東京エレクトロン") < hv.indexOf("ＡＩメカテック") && hv.indexOf("ＡＩメカテック") < hv.indexOf("タツモ") && hv.indexOf("タツモ") < hv.indexOf("形成中（ネックまで5%以内・近い順）") && hv.includes("ネック ¥4,129（9/9）まで +0.4%") && hv.indexOf("古河電気工業") < hv.indexOf("ｅＷｅＬＬ") && hv.indexOf("ｅＷｅＬＬ") < hv.indexOf("ナブテスコ"));
  sandbox.dbSide("dt"); hv = view();
  check("📐ダブル: トップ（完成3・形成中23）とＥＲＩホールディングス", clean(hv) && hv.includes("今日の終値でダブルトップ完成（ネック割れ） <span") && (hv.match(/class="dbrow/g) || []).length === 26 && hv.includes("ネック ¥1,518（9/11）を割れ（-4.7%）") && hv.includes("天井 ¥1,745（8/13）→ ¥1,758（9/29）") && hv.includes("高さ 15.8%") && hv.includes("ネック ¥2,589（9/11）まで -0.04%") && !hv.includes("東京エレクトロン"));
  sandbox.dbLiq(); hv = view(); check("📐ダブル: 代金1億↑だけ（トップ 1＋16）", (hv.match(/class="dbrow/g) || []).length === 17 && hv.includes("代金1億↑ ✓") && hv.includes("ＥＲＩホールディングス") && !hv.includes("ＢｌｕｅＭｅｍｅ") && !hv.includes("ヨシムラ"));
  sandbox.dbLiq(); sandbox.dbSide("db");
  check("📐ダブル: 10年の数字（終値ベース: ボトムは市場並み・トップは寄り→引けだけ薄いプラス）", hv.includes("−0.18%") && hv.includes("+0.11%") && hv.includes("形の分の上乗せは無い") && hv.includes("終値だけで見る"));
  { const tos = x => [...x.matchAll(/まで ([+-]?\d+(?:\.\d+)?)%/g)].map(m => +m[1]); ev("DB.side = 'db'; DB.liq = false"); DATA.dbdt = FX; const a = tos(go("#/dbdt")); sandbox.dbSide("dt"); const b = tos(view()); sandbox.dbSide("db");
    check("📐ダブル: 形成中の「ネックまで」はどれも5%以内（v8.16.1 本人に見える数字と同じ物差しで絞る）", a.length === 16 && b.length === 23 && a.every(x => x >= 0 && x <= 5) && b.every(x => x <= 0 && x >= -5), `ボトム +${Math.min(...a)}〜+${Math.max(...a)}% ／ トップ ${Math.max(...b)}〜${Math.min(...b)}%`); }
  { const old = { ...FX, basis: undefined }; DATA.dbdt = old; const h2 = go("#/dbdt"); check("📐ダブル: 前の形（高値・安値）のデータでも描ける", clean(h2) && h2.includes("（日足・2026-10-01）") && !h2.includes("終値ベース")); }
  DATA.dbdt = { ...FX, items: [], n: 0, n_db_break: 0, n_db_form: 0, n_dt_break: 0, n_dt_form: 0 }; hv = go("#/dbdt"); check("📐ダブル: 0本", clean(hv) && (hv.match(/今日はなし/g) || []).length === 2);
  DATA.dbdt = { error: "x" }; hv = go("#/dbdt"); check("📐ダブル: error", clean(hv) && hv.includes("作れませんでした"));
  DATA.dbdt = null; hv = go("#/dbdt"); check("📐ダブル: 無い", clean(hv) && hv.includes("まだ作られていません"));
  DATA.dbdt = real; ev("DB.side = 'db'; DB.liq = false"); }
{ console.log("── 11) 地合い（EOD）カードの削除 v8.16.2（2026-12-05 本人「いらない」） ──");
  const mk0 = DATA.market; if (!(mk0 && mk0.available)) DATA.market = { available: true, label: "市場全体", score: 59.8, grade: "B", regime: "下げ／もみ合い", breadth_pct: 66, trail20_pct: -0.9, ma_dev_pct: 0.8, segments: {} };
  const hm = go("#/"); check("🐵ランキングに地合いカードが出ない（データはあっても）", clean(hm) && !hm.includes("地合い") && !hm.includes("25MA乖離") && !hm.includes("上昇銘柄") && hm.includes("🐵 モメンタム") && (hm.match(/class="mrow/g) || []).length >= 10, mk0 && mk0.available ? `本番 market あり（${mk0.score}[${mk0.grade}]）` : "見本の market で確認");
  DATA.market = mk0; }
console.log(fail ? `\n${fail} 件 NG` : "\nALL GREEN");
process.exit(fail ? 1 : 0);
