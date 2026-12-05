// dbdt.js — 📐 ダブルボトム／ダブルトップ（日足・v8.16・2026-12-05 本人「日足のダブルボトムとダブルトップひろってほしい」）
// v8.17（同日夜 本人「もっと終値ベースで仕様を変更して ダブルボトムっぽい日足で終わった日」）: 底・天井・ネックを全部 終値で見る（ヒゲを見ない）。
// データ: latest.json の dbdt（build_data.build_dbdt・調整済み日足の終値・10年の検証 my-first-project/_bt_dbdt_close_1205.py と同じ式）。
//   ダブルボトム: 1つ目の底（前後5日でいちばん安い終値）→ ネック＝2つの底の間の一番高い終値 → 2つ目の底（1つ目と3%以内・1つ目を3%より下回らない）
//     → 底からネックまで10%以上・底と底は10日以上・全部で60日以内・1つ目の底の前20日に10%以上高い終値（下げてきた後）
//     → 今日の終値が初めてネックを上回った＝「完成」。底が2つそろってネックの手前5%以内＝「形成中」。ダブルトップは上下反対。
// 10年の結果は vnote に。売買の判断は書かない。
const DB = { side: "db", liq: false };
const dbYen = v => (v == null || isNaN(v)) ? "—" : "¥" + Number(v).toLocaleString(undefined, { maximumFractionDigits: 1 });
const dbOku = o => o >= 10 ? Math.round(o).toLocaleString() + "億" : o >= 1 ? o.toFixed(1) + "億" : o >= 0.01 ? Math.round(o * 100) + "百万" : "100万未満";
const dbMD = s => { const m = String(s || "").match(/^\d{4}-(\d{2})-(\d{2})$/); return m ? `${+m[1]}/${+m[2]}` : ""; };
function dbSide(k) { DB.side = k === "dt" ? "dt" : "db"; render(); }
function dbLiq() { DB.liq = !DB.liq; render(); }
function dbRow(it) {
  const code = esc(it.code), isDB = it.side === "db", brk = it.state === "break";
  const chip = brk ? `<span class="chip ${isDB ? "up" : "dn"}">完成</span>` : `<span class="chip">形成中</span>`;
  const nk = `ネック ${dbYen(it.neck)}${it.dm ? `（${dbMD(it.dm)}）` : ""}`;
  const f = [];
  if (brk) f.push(`${nk}を${isDB ? "越え" : "割れ"}（${it.gap > 0 ? "+" : ""}${it.gap}%）`);
  else {
    const to = (it.neck / it.close - 1) * 100;   // ボトムは上に +、トップは下に −（0.1%未満は小数2けた）
    f.push(`${nk}まで ${to > 0 ? "+" : ""}${Math.abs(to) < 0.1 ? to.toFixed(2) : to.toFixed(1)}%`);
  }
  f.push(`${isDB ? "底" : "天井"} ${dbYen(it.b1)}（${dbMD(it.d1)}）→ ${dbYen(it.b2)}（${dbMD(it.d2)}）`);
  f.push(`${isDB ? "深さ" : "高さ"} ${it.depth}%`);
  if (it.va_oku != null) f.push(`代金 ${dbOku(it.va_oku)}`);
  if (it.mkt) f.push(it.mkt);
  return `<div class="dbrow" style="padding:7px 0;border-top:1px solid var(--line)">
    <div style="display:flex;align-items:center;gap:6px;flex-wrap:wrap">${chip}
      <a href="#/detail/${code}"><b>${esc(it.name)}</b></a><span class="muted" style="font-size:12px">${code}</span>
      <b>${dbYen(it.close)}</b>${pctTag(it.r1)}</div>
    <div class="muted" style="font-size:12px;margin-top:2px">${esc(f.join(" ・ "))}</div></div>`;
}
function viewDbdt() {
  const s = DATA.dbdt || null;
  const cl = !!(s && s.basis === "close");
  const head = `<h2 style="font-size:15px">📐 ダブルボトム・ダブルトップ（日足${cl ? "・終値ベース" : ""}${s && s.date ? `・${esc(s.date)}` : ""}）</h2>`;
  if (!s) return `<div class="card">${head}<div class="empty">まだ作られていません（夕方の更新から出ます）</div></div>`;
  if (s.error) return `<div class="card">${head}<div class="empty">今回は作れませんでした</div></div>`;
  const isDB = DB.side === "db", all = (s.items || []).filter(it => it.side === DB.side && (!DB.liq || (it.va_oku || 0) >= 1));
  const brk = all.filter(it => it.state === "break"), form = all.filter(it => it.state === "form");
  const fm = s.form_max || 5;
  const seg = [["db", `ダブルボトム ${s.n_db_break || 0}・${s.n_db_form || 0}`], ["dt", `ダブルトップ ${s.n_dt_break || 0}・${s.n_dt_form || 0}`]]
    .map(([k, l]) => `<a class="chip ${DB.side === k ? "acc" : ""}" href="#/dbdt" onclick="event.preventDefault();dbSide('${k}')">${l}</a>`).join("")
    + `<a class="chip ${DB.liq ? "acc" : ""}" href="#/dbdt" onclick="event.preventDefault();dbLiq()">代金1億↑${DB.liq ? " ✓" : ""}</a>`;
  const sec = (title, rows) => `<div style="font-weight:800;font-size:13px;margin-top:10px">${title} <span class="muted" style="font-weight:400">${rows.length}本</span></div>`
    + (rows.length ? rows.map(dbRow).join("") : `<div class="empty" style="padding:8px 0">今日はなし</div>`);
  return `<div class="card">${head}
    <div class="note">完成・形成中（ネックまで${fm}%以内）の本数 ／ ${Number(s.n_scan || 0).toLocaleString()}銘柄から</div>
    <div class="chips" style="margin:6px 0 2px">${seg}</div>
    ${sec(isDB ? "今日の終値でダブルボトム完成（ネック越え）" : "今日の終値でダブルトップ完成（ネック割れ）", brk)}
    ${sec(`形成中（ネックまで${fm}%以内・近い順）`, form)}
    ${vnote("", `形（終値だけで見る・ヒゲは見ない）: ダブルボトム＝1つ目の底（前後5日でいちばん安い終値）→ ネック（2つの底の間の一番高い終値）→ 2つ目の底（1つ目と3%以内・途中で1つ目を3%より下回らない）。底からネックまで10%以上・底と底は10日以上・全部で60日以内・1つ目の底の前20日に10%以上高い終値（下げてきた後）。今日の終値が初めてネックを上回った日＝完成。ダブルトップは上下反対（今日の終値が初めてネック＝2つの天井の間の一番安い終値を下回った日＝完成）。形成中＝底（天井）が2つそろい、まだネックの手前（ネックまで${fm}%以内だけ）。<br>10年（2016/7〜2026/10・代金1億↑・完成の翌日の寄りで入る・往復0.1%）: ダブルボトム完成 → 寄りで買ってその日の引けで売ると −0.18%/回（勝率44%）。10日持つと +0.46%・20日 +0.59% だが、同じ日に全部の株を買ったのとほぼ同じ（差 +0.14%・−0.04%）＝形の分の上乗せは無い。ダブルトップ完成 → 寄りで空売りしてその日の引けで買い戻すと +0.11%/回（勝率51%・前半5年も後半5年も同じくらい・直近2年 +0.16%）。2日以上持つとマイナス（5日 −0.31%・20日 −1.30%）。空売りできない銘柄も入った数字。1日に出るのは平均1.4本（0本の日がボトム35%・トップ47%）。`, "形の決めと10年の数字")}</div>`;
}
