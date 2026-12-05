// neba.js — 📏 値幅（v8.15・2026-12-05 本人「値幅スクリーニングタブも・終わり値が境目の1円下（99円とか）・420円とか・
//   ストップ高の切りのいい数字を意識させる終値」）
// データ: latest.json の neba（build_data.build_neba・J-Quants の生の終値）。区分:
//   1円下＝値幅の境目（100・200・500・700・1,000・1,500・2,000・3,000・5,000…円）の1呼値下（3,000円以下は1円下＝99・499・999…）
//   S高が境目＝明日のS高（終値＋値幅）が境目ちょうど（70→100・420→500・850→1,000…）
//   境目＝終値が境目ちょうど（明日の値幅が広い）／S高2〜3回＝S高を続けると境目（260→340→420→500）
// 指定＝自分で決めた終値（端末の localStorage だけ）。data/neba_all.json（全銘柄の終値）を読んで突き合わせる。
// 5年の検証（my-first-project/_bt_neba_1205.py）: 翌日にS高へ届く率は少し高いが、翌日の平均は同じ値段帯の他の株と差なし。
const NB = { f: "all", liq: false, all: null, loading: false, err: "" };
const NB_TAG = { below: ["1円下", "hot"], sbound: ["S高が境目", "up"], edge: ["境目", "wa"], chain: ["S高2〜3回", "acc"], mine: ["指定", ""] };
const NB_KEY = "kabuai_neba_mine";
const nbYen = v => (v == null || isNaN(v)) ? "—" : "¥" + Number(v).toLocaleString(undefined, { maximumFractionDigits: 1 });
const nbNum = v => Number(v).toLocaleString(undefined, { maximumFractionDigits: 1 });
const nbOku = o => o >= 10 ? Math.round(o).toLocaleString() + "億" : o >= 1 ? o.toFixed(1) + "億" : o >= 0.01 ? Math.round(o * 100) + "百万" : "100万未満";   // core の oku と同じ刻み
function nbMine() {
  let raw = "";
  try { raw = localStorage.getItem(NB_KEY) || ""; } catch (e) { raw = ""; }
  const out = [];
  for (const t of String(raw).split(/[\s,、，・\/]+/)) {
    const v = Number(t.replace(/[^\d.]/g, ""));
    if (v > 0 && !out.includes(v)) out.push(v);
  }
  return out.slice(0, 40);
}
function nbSaveMine(v) {
  try { localStorage.setItem(NB_KEY, String(v || "").trim()); } catch (e) { /* ignore */ }
  NB.f = nbMine().length ? "mine" : "all";
  render();
  if (nbMine().length && !NB.all) nbLoadAll();
}
async function nbLoadAll() {
  if (NB.all || NB.loading) return;
  NB.loading = true; NB.err = "";
  try {
    const j = await fetchFirst(["../data/neba_all.json", "data/neba_all.json", "./data/neba_all.json"]);
    if (j && Array.isArray(j.rows)) NB.all = j; else NB.err = "全銘柄の終値を読めませんでした";
  } catch (e) { NB.err = String(e && e.message || e); }
  NB.loading = false;
  if (location.hash.startsWith("#/neba")) render();
}
function nbWidth(c, limits) {
  for (const [b, w] of (limits || [])) if (c < b) return w;
  return null;
}
function nbFilter(k) { NB.f = k; render(); }
function nbLiq() { NB.liq = !NB.liq; render(); }
// 決まりで拾った株＋指定の終値に一致した株（重なったら印を足す）
function nbItems(s, mine) {
  const items = (s.items || []).map(it => ({ ...it, tags: [...(it.tags || [])] }));
  if (!mine.length || !NB.all || NB.all.date !== s.date) return items;
  const by = new Map(items.map(it => [it.code, it]));
  for (const [code, name, close, r1, va, df] of NB.all.rows) {
    if (!mine.includes(close)) continue;
    const it = by.get(code);
    if (it) { if (!it.tags.includes("mine")) it.tags.push("mine"); continue; }
    const w = nbWidth(close, s.limits);
    const diff = df != null ? df : null;
    const n = { code, name, mkt: "", close, r1, va_oku: va, diff, tags: ["mine"], w,
      s_high: w != null ? close + w : null, s_pct: w != null ? Math.round(w / close * 1000) / 10 : null };
    items.push(n); by.set(code, n);
  }
  items.sort((a, b) => a.close - b.close || String(a.code).localeCompare(String(b.code)));
  return items;
}
function nbRow(it) {
  const code = esc(it.code), t = it.tags || [];
  const chips = t.map(k => { const c = NB_TAG[k] || [k, ""]; return `<span class="chip ${c[1]}">${c[0]}</span>`; }).join("");
  const f = [];
  if (t.includes("below") && it.nb != null) f.push(`境目 ${nbYen(it.nb)}まで ${nbNum(it.nb - it.close)}円（${nbYen(it.nb)}から値幅 ${nbNum(it.w)}→${nbNum(it.w_up)}円）`);
  if (it.s_high != null) f.push(`明日のS高 ${nbYen(it.s_high)}（+${it.s_pct}%）${t.includes("sbound") ? "＝境目" : ""}`);
  if (t.includes("chain") && Array.isArray(it.path)) f.push(`S高 ${it.path.map(nbYen).join("→")}（${it.path.length}回）`);
  if (it.va_oku != null) f.push(`代金 ${nbOku(it.va_oku)}`);
  if (it.mkt) f.push(it.mkt);
  const diff = it.diff != null ? `<span class="muted" style="font-size:12px">${it.diff > 0 ? "+" : ""}${nbNum(it.diff)}円</span>` : "";
  return `<div class="nbrow" style="padding:7px 0;border-top:1px solid var(--line)">
    <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">${chips}
      <a href="#/detail/${code}"><b>${esc(it.name)}</b></a><span class="muted" style="font-size:12px">${code}</span>
      <b>${nbYen(it.close)}</b>${diff}${pctTag(it.r1)}</div>
    <div class="muted" style="font-size:12px;margin-top:2px">${esc(f.join(" ・ "))}</div></div>`;
}
function nbTable(limits) {
  const rows = (limits || []).map(([b, w], i) => {
    const lo = i ? limits[i - 1][0] : 0;
    const pct = lo ? `${Math.round(w / lo * 100)}%→${Math.round(w / b * 100)}%` : `${Math.round(w / b * 100)}%以上`;
    return `<tr><td>${lo ? nbNum(lo) + "〜" : ""}${nbNum(b)}円未満</td><td style="text-align:right">${nbNum(w)}円</td><td style="text-align:right">${pct}</td></tr>`;
  }).join("");
  return `<details style="margin-top:10px"><summary style="font-size:13px">値幅の表（東証・基準は前日の終値）</summary>
    <table style="width:100%;font-size:13px;margin-top:6px"><tr class="muted"><td>基準値段</td><td style="text-align:right">値幅</td><td style="text-align:right">比率</td></tr>${rows}</table></details>`;
}
function viewNeba() {
  const s = DATA.neba || null;
  const head = `<h2 style="font-size:15px">📏 値幅${s && s.date ? `（${esc(s.date)} 終値）` : ""}</h2>`;
  if (!s) return `<div class="card">${head}<div class="empty">まだ作られていません（夕方の更新から出ます）</div></div>`;
  if (s.error) return `<div class="card">${head}<div class="empty">今回は作れませんでした</div></div>`;
  const mine = nbMine();
  if (mine.length && !NB.all && !NB.loading && !NB.err) setTimeout(nbLoadAll, 0);
  const items = nbItems(s, mine);
  if (NB.f === "mine" && !mine.length) NB.f = "all";
  const cnt = k => items.filter(it => it.tags.includes(k)).length;
  const shown = items.filter(it => (NB.f === "all" || it.tags.includes(NB.f)) && (!NB.liq || (it.va_oku || 0) >= 1));
  const seg = [["all", "全部", items.length], ["below", "1円下", cnt("below")], ["sbound", "S高が境目", cnt("sbound")], ["edge", "境目", cnt("edge")], ["chain", "S高2〜3回", cnt("chain")]]
    .concat(mine.length ? [["mine", "指定", cnt("mine")]] : []);
  const chips = seg.map(([k, l, n]) => `<a class="chip ${NB.f === k ? "acc" : ""}" href="#/neba" onclick="event.preventDefault();nbFilter('${k}')">${l} ${n}</a>`).join("")
    + `<a class="chip ${NB.liq ? "acc" : ""}" href="#/neba" onclick="event.preventDefault();nbLiq()">代金1億↑${NB.liq ? " ✓" : ""}</a>`;
  const mineNote = mine.length ? (NB.loading ? "読み込み中…" : NB.err ? `⚠️ ${esc(NB.err)}` : NB.all && NB.all.date !== s.date ? "全銘柄の終値の日付が違うので突き合わせない" : "") : "";
  return `<div class="card">${head}<div class="note">${s.n}本（${Number(s.n_all || 0).toLocaleString()}銘柄中） ・ 代金1億↑ ${s.n_liq || 0}本</div>
    <div class="chips" style="margin:6px 0 4px">${chips}</div>
    ${shown.length ? shown.map(nbRow).join("") : `<div class="empty">該当なし</div>`}
    <div style="display:flex;gap:6px;align-items:center;margin-top:12px;flex-wrap:wrap"><span style="font-size:13px">指定の終値</span>
      <input id="nb-mine" type="text" inputmode="numeric" class="calc-in" style="font-size:14px;flex:1;min-width:140px" value="${esc(mine.join(" "))}" placeholder="例: 2100 2400">
      <button class="btn" onclick="event.preventDefault();nbSaveMine(document.getElementById('nb-mine').value)">保存</button></div>
    ${mineNote ? `<div class="note" style="margin-top:4px">${mineNote}</div>` : ""}
    ${nbTable(s.limits)}
    ${vnote("", "区分: 1円下＝値幅の境目（100・200・500・700・1,000・1,500・2,000・3,000・5,000・7,000・10,000円…）の1呼値下（3,000円以下は1円下） ／ S高が境目＝明日のS高（終値＋値幅）が境目ちょうど（420→500 など） ／ 境目＝終値が境目ちょうど ／ S高2〜3回＝S高を続けると境目（260→340→420→500）。境目以外のキリ番のS高（320→400 など）は5年で差が無かったので入れていない。<br>5年（2021/10〜2026/10・代金1億↑）: 翌日にS高へ届いた率 1円下 1.4% ・ S高が境目 0.8% ・ 境目 0.7% ・ S高2〜3回 0.6%（同じ日・同じ値段帯・同じ代金の他の株は 0.4〜0.6%）。翌日の平均（終値→終値）は他の株と差なし（+0.0〜+0.1%）＝S高には少し届きやすいが、全部買っても儲からない。代金1億未満ではS高の差もほぼ無い。権利落ち・分割の日は基準値段が変わる。", "区分と検証の数字")}</div>`;
}
