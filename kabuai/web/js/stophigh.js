// stophigh.js — 🚀 ストップ高（v8.13・2026-12-05 本人「新しいタブで今日のストップ高」）
// データ: latest.json の stophigh（build_data.build_stophigh・J-Quants の UL＝その日の高値が値幅の上限に届いた印で判定）。
//   区分: 引け＝終値がストップ高／一日中＝始値から終値までストップ高（寄らず＝比例配分を含む）／一時＝場中に届いたが終値は下。
//   開示は ir_builder が取った直近15営業日の TDnet（銘柄ごとに新しい順で4件まで）。
// 理由はアプリが書かない（決めつけない）。📋の文をAIに貼るか、APIキーがあれば 🤖 Claude にネット検索で調べさせる
//   （鍵は🧠AI調教と同じ・端末の localStorage だけ）。売買の判断は書かせない（デイトレ化しない）。
const SH = { out: "", err: "", busy: false, usage: "", cites: [], model: "claude-opus-5-5" };
const SH_KIND = { close: ["引け", "up"], allday: ["一日中", "hot"], touch: ["一時", "wa"] };
const shPx = v => (v == null || isNaN(v)) ? "—" : "¥" + Number(v).toLocaleString(undefined, { maximumFractionDigits: 1 });
const shMD = s => { const m = String(s || "").match(/^\d{4}-(\d{2})-(\d{2})$/); return m ? `${+m[1]}/${+m[2]}` : String(s || ""); };
function shData() { return DATA.stophigh || null; }
function shFacts(it) {
  const f = [];
  if (it.va_oku != null) f.push(`代金 ${it.va_oku >= 10 ? Math.round(it.va_oku) : it.va_oku}億`);
  if (it.volx != null) f.push(`出来高 ${it.volx}倍`);
  if (it.streak >= 2) f.push(`引けS高 ${it.streak}日連続`);
  if (it.n20 >= 2) f.push(`20日で${it.n20}回`);
  if (it.first) f.push("前日なし");
  if (it.mkt) f.push(it.mkt);
  if (it.sector) f.push(it.sector);
  return f;
}
function shRow(it) {
  const k = SH_KIND[it.kind] || SH_KIND.touch, code = esc(it.code);
  const ir = (it.ir || []).map(x => `<div style="font-size:12px;margin-top:2px">📄 ${esc(shMD(x.date))} ${esc(x.time || "")} ${x.pdf ? `<a href="${esc(x.pdf)}" target="_blank" rel="noopener">${esc(x.title)}</a>` : esc(x.title)}</div>`).join("");
  return `<div class="shrow" style="padding:7px 0;border-top:1px solid var(--line)">
    <div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><span class="chip ${k[1]}">${k[0]}</span>
      <a href="#/detail/${code}"><b>${esc(it.name)}</b></a><span class="muted" style="font-size:12px">${code}</span>
      <span>${shPx(it.close)}</span>${pctTag(it.r1)}${it.kind === "touch" ? `<span class="muted" style="font-size:12px">高値 ${shPx(it.high)}</span>` : ""}</div>
    <div class="muted" style="font-size:12px;margin-top:2px">${esc(shFacts(it).join(" ・ "))} ・ <a href="https://kabutan.jp/stock/news?code=${code}" target="_blank" rel="noopener">株探</a></div>${ir}</div>`;
}
function shPrompt() {
  const s = shData(); if (!s || !(s.items || []).length) return "";
  const lines = s.items.map((it, i) => {
    const k = (SH_KIND[it.kind] || SH_KIND.touch)[0];
    const head = `${i + 1}. ${it.code} ${it.name}（${[it.mkt, it.sector].filter(Boolean).join("・") || "市場不明"}）終値 ${shPx(it.close).slice(1)}円 ${it.r1 != null ? (it.r1 >= 0 ? "+" : "") + it.r1 + "%" : ""}・${k}${it.kind === "touch" ? `（高値 ${shPx(it.high).slice(1)}円）` : ""}${it.streak >= 2 ? `・引けS高${it.streak}日連続` : ""}${it.n20 >= 2 ? `・20営業日でS高${it.n20}回` : ""}${it.va_oku != null ? `・売買代金${it.va_oku}億円` : ""}`;
    const ir = (it.ir || []).map(x => `${shMD(x.date)} ${x.time || ""} ${x.title}`.replace(/\s+/g, " ").trim());
    return head + (ir.length ? `\n   このアプリにある直近の開示: ${ir.join("／")}` : "");
  });
  return `あなたは日本株の材料を確かめる記者です。私は個人投資家で、売買の判断は自分でします。
以下は ${s.date} に東証でストップ高（値幅制限の上限）に届いた株です。
区分: 引け＝終値がストップ高／一日中＝始値から終値までストップ高（比例配分を含む）／一時＝場中に届いたが終値は下。

【銘柄】
${lines.join("\n")}

【調べ方】
- ${s.date} 当日と前日の報道（株探・日経・ロイター・みんかぶ・ブルームバーグなど）と、会社の開示（TDnet・会社サイト）をネットで検索して確かめる。
- 確認できた理由だけを書く。確認できないときは「直接の理由はわかりません」と書く。推測を書くときは文の最後に「（推測です）」と付ける。
- その日の新しい材料か、前から出ていた材料（既出）かを分ける。既出なら最初に出た日付を書く。
- 同じテーマで何銘柄も上がっているときは、共通の材料を最初に1回だけ書く。
- 受注額・利益などの数字は情報源にあるものだけ。無い数字は作らない。
- 売買の判断（買い・売り・明日どうなるか）は書かない。

【書き方】
【共通の材料】（あれば2〜4行）
続けて1銘柄ずつ:
■コード 銘柄名（区分）
理由: …（新しい材料／既出 ○月○日）
情報源: 名前・日時`;
}
function shCopy(btn) { const p = shPrompt(); if (p) coachCopy(btn, p, "📋 理由を調べる文をコピー"); }
async function shAsk() {
  const key = coachKey(), prompt = shPrompt();
  if (!key || !prompt || SH.busy) return;
  const bad = coachKeyProblem(key);   // v8.15.1: 送れない鍵は fetch の前に止めて理由を出す
  if (bad) { SH.err = bad; SH.out = ""; SH.cites = []; SH.usage = ""; shPaint(); return; }
  SH.busy = true; SH.err = ""; SH.out = ""; SH.cites = []; SH.usage = ""; shPaint();
  const t0 = Date.now();
  let inTok = 0, outTok = 0, nSearch = 0, model = SH.model, container = null, j = null;
  const messages = [{ role: "user", content: prompt }], blocks = [];
  try {
    for (let turn = 0; turn < 5; turn++) {   // 検索が長いと pause_turn で止まる → 返事をそのまま足して再開（最大5回）
      const body = { model: SH.model, max_tokens: 16000, output_config: { effort: "medium" }, fallbacks: "default",
        tools: [{ type: "web_search_20260318", name: "web_search", max_uses: 15 }, { type: "web_fetch_20260318", name: "web_fetch", max_uses: 8 }],
        messages };
      if (container) body.container = container;
      const res = await fetch("https://api.anthropic.com/v1/messages", {
        method: "POST",
        headers: { "content-type": "application/json", "x-api-key": key, "anthropic-version": "2023-06-01", "anthropic-dangerous-direct-browser-access": "true", "anthropic-beta": "server-side-fallback-2026-07-01" },
        body: JSON.stringify(body),
      });
      j = await res.json().catch(() => null);
      if (!res.ok) throw new Error(coachHttpErr(res.status, j));
      const u = (j && j.usage) || {};
      inTok += u.input_tokens || 0; outTok += u.output_tokens || 0; nSearch += (u.server_tool_use && u.server_tool_use.web_search_requests) || 0;
      if (j.container && j.container.id) container = j.container.id;
      model = j.model || model;
      blocks.push(...(j.content || []));
      if (j.stop_reason !== "pause_turn") break;
      messages.push({ role: "assistant", content: j.content || [] });
    }
    if (j.stop_reason === "refusal") throw new Error(`回答を断られた（${(j.stop_details && j.stop_details.category) || "理由不明"}）`);
    const texts = blocks.filter(b => b.type === "text");
    SH.out = texts.map(b => b.text).join("").trim() || "（空の回答）";
    if (j.stop_reason === "pause_turn") SH.out += "\n\n（調べ物が長く、途中で止まりました）";
    if (j.stop_reason === "max_tokens") SH.out += "\n\n（長すぎて途中で切れました）";
    const seen = new Set();
    for (const b of texts) for (const c of (b.citations || [])) {
      if (c && c.url && !seen.has(c.url)) { seen.add(c.url); SH.cites.push({ url: c.url, title: c.title || c.url }); }
    }
    SH.usage = `${model} ・ 検索${nSearch}回 ・ 入力${inTok}／出力${outTok}トークン ・ ${((Date.now() - t0) / 1000).toFixed(0)}秒`;
  } catch (e) { SH.err = String(e && e.message || e); }
  SH.busy = false; shPaint();
}
function shPaint() { const el = document.getElementById("sh-out"); if (el) el.innerHTML = shOutHtml(); }
function shOutHtml() {
  if (SH.busy) return `<div class="note">🤖 Claude がネットで調べ中…（${esc(SH.model)}・1〜3分）</div>`;
  if (SH.err) return `<div class="note" style="color:var(--dn)">⚠️ ${esc(SH.err)}</div>`;
  if (!SH.out) return "";
  const cites = SH.cites.slice(0, 30).map(c => `<div style="font-size:12px"><a href="${esc(c.url)}" target="_blank" rel="noopener">${esc(c.title)}</a></div>`).join("");
  return `<div class="card" style="margin:0;border-color:rgba(79,156,255,.45)"><div style="font-weight:800">🤖 Claude が調べた理由 <span class="muted" style="font-weight:400;font-size:12px">${esc(SH.usage || "")}</span></div>
    <pre style="white-space:pre-wrap;font-size:14px;line-height:1.7;margin:6px 0 0">${esc(SH.out)}</pre>
    ${cites ? `<div style="margin-top:8px"><b style="font-size:13px">出典</b>${cites}</div>` : ""}</div>`;
}
function viewStopHigh() {
  const s = shData();
  const head = `<h2 style="font-size:15px">🚀 ストップ高${s && s.date ? `（${esc(s.date)} 終値）` : ""}</h2>`;
  if (!s) return `<div class="card">${head}<div class="empty">まだ作られていません（夕方の更新から出ます）</div></div>`;
  if (s.error) return `<div class="card">${head}<div class="empty">今回は作れませんでした</div></div>`;
  const items = s.items || [], hasKey = !!coachKey();
  const prev = (s.history || []).find(h => h.date < s.date);
  const sum = `${s.n || 0}本 ・ 引け ${s.n_close || 0}${s.n_allday ? `（一日中 ${s.n_allday}）` : ""} ・ 一時 ${s.n_touch || 0}${prev ? ` ・ 前日 ${prev.n}（引け ${prev.n_close}）` : ""}`;
  return `<div class="card">${head}<div class="note">${esc(sum)}</div>
    ${items.length ? items.map(shRow).join("") : `<div class="empty">今日はストップ高なし</div>`}
    ${items.length ? `<div class="chips" style="margin-top:10px"><button class="btn" onclick="event.preventDefault();shCopy(this)">📋 理由を調べる文をコピー</button>
      ${hasKey ? `<button class="btn" onclick="event.preventDefault();shAsk()" ${SH.busy ? "disabled" : ""}>🤖 Claude に理由を調べさせる</button>` : `<span class="muted" style="font-size:12px">🤖は🧠AI調教でAPIキーを入れると出ます</span>`}</div>
    <div id="sh-out" style="margin-top:8px">${shOutHtml()}</div>` : ""}
    ${vnote("", "区分: 引け＝終値がストップ高 ／ 一日中＝始値から終値までストップ高（寄らず＝比例配分を含む）／ 一時＝場中に届いたが終値は下。判定は J-Quants のストップ高の印（推定の上限値は使わない）。株式だけ（ETF・REITは入れない）。開示は直近15営業日の TDnet から4件まで。理由はアプリでは決めつけず、AIに情報源つきで調べさせる。", "区分と出典")}</div>`;
}
