// about.js — ❓使い方・データについて・免責（v8.2・2026-10-19 タブ4本）
function viewAbout() {
  return `
  <h2>モメンタムチンパン v8.4.1 <span class="sub">タブ6本（2026-10-19 本人「見づらい・IR/データ/前夜/資金連動いらない・ランキングが一番欲しい・空売りとモメンタムはタブ分け・作戦は注文だけ」）</span></h2>
  <div class="card">
    <div style="line-height:1.95">
      <div>🐵 <b>ランキング</b>（ホーム） … EODのモメンタムランキング（勢い・5日・代金・値動き）。🚫売り禁だけ小さく印。銘柄名を押すと詳細（日足・指標・🩳空売りの状況）。</div>
      <div>🩳 <b>空売り</b> … 同じ50本の売り禁/貸借/⚠️注意喚起の札と空売り残高（売残÷出来高のゲージ・取組・前週比）。🔥多い一覧・🚫売り禁一覧・絞り込みと📉売残多い順。</div>
      <div>🚩 <b>初動</b> … 初動ブレイク（10年検証・負け筋除外・🆕新高値）に「本命」ボタン → 📝本命の台帳（翌寄り建て・20日/−15%で自動答え合わせ）。🧪C/Dに材料が出た。上の切替で <b>🔥人気テーマ</b>（株探30）。</div>
      <div>📋 <b>作戦</b>（寄り前） … 実弾の注文（🩳フェード／👑極上）の文面と株数、保有の出口。</div>
      <div>🚀 <b>S高</b> … その日にストップ高へ届いた株（引け／一日中／一時・J-Quantsの印で判定）と終値・代金・連続回数・直近の開示。理由は📋の文をAIに貼るか、🤖 Claude にネット検索で調べさせる（情報源つき・売買の判断は書かせない）。</div>
      <div>📏 <b>値幅</b> … 終値が値幅の境目の1円下（99・499・999円…）・明日のS高が境目ちょうど（420→500円）・終値が境目ちょうど・S高2〜3回で境目（260→340→420→500円）の株と、自分で決めた終値（指定）。5年で翌日のS高は少し届きやすいが、翌日の平均は他の株と差なし。
      <div>🧠 <b>AI調教</b> … 🏆静かに上がり続ける株の上位5本（翌営業日の寄りで買い・20営業日後の引けで売り・損切り−10%）、各行から解剖へ。 … 冷徹な順張りトレーダーの人格プロンプト（AIの個人設定に貼る）→ 銘柄の数字＋自分の言い分を1本にしてAIに解剖させる → 言い訳の型は即答。任意でAPIキーを入れると Claude に直接聞ける。発注はしない。</div>
      <div class="note" style="margin-top:6px">タブから外した画面: 📰IR・📊データ・🌙前夜・💴資金・連動（<a href="#/flow" style="color:var(--acc)">#/flow</a>）（上髭・土俵・材料・決算は <a href="#/arena" style="color:var(--acc)">#/arena</a>、🔻売りと🔍銘柄検索は右上の 🔍 から）。</div>
    </div>
  </div>
  <div class="card note" style="line-height:1.9"><b>検証の数字</b>は各画面の1行の結論の横にある「検証の数字」を押すと開きます。どの画面も「上がる/下がる・勝てる」は言いません。勝てる型だけが📋作戦に載ります。</div>
  <h2>データについて</h2>
  <div class="card">
    <div class="chips"><span class="tag">EOD ${DATA.data_date || "—"}（${freshnessText()}）</span><span class="tag">更新 平日 朝7時・8:40・夕18:30・19:45ごろ＋配信完走に連動</span><span class="tag">対象 ${DATA.universe_scored ? DATA.universe_scored.toLocaleString() : "—"}銘柄</span></div>
    <div class="note" style="margin-top:10px">すべて<b>最新営業日の終値</b>ベースで場中は変わりません（J-Quants(JPX)の日足・貸借区分・規制銘柄情報を加工）。生の株価(OHLCV)は再配布せず、計算済みの指標と窓を限定した加工チャートのみ表示。IR は TDnet 直接、分類の基準は brisk のタグ体系（brisk のデータは載せない）。株探の人気テーマは PC から取得。</div>
  </div>
  <h2>アプリとして使う</h2>
  <div class="card note">📱 スマホの<b>「ホーム画面に追加」</b>でアプリのように使えます。右上 ◐ でダーク/ライト切替。旧画面は legacy_v5.html / legacy_v6.html に残置。</div>
  <h2>免責</h2>
  <div class="card"><ul style="margin:0;padding-left:18px;font-size:14px;line-height:1.8;color:var(--mut)">
    <li>本アプリは<b style="color:var(--tx)">参考情報</b>であり、特定銘柄の売買を推奨するものではありません。投資判断は利用者ご自身の責任で。</li>
    <li>候補・水準・倍率は機械的な計算で、将来の値動きや精度を保証しません。</li>
    <li>商用での一般公開にあたっては、J-Quants の利用条件を確認のうえ運用してください（現状は本人専用）。</li></ul></div>
  <p class="disc">${esc(DATA.disclaimer)}<br>生成: ${DATA.generated_at || "—"} / source: ${DATA.source || "—"} / app v${CFG.VERSION}</p>`;
}
