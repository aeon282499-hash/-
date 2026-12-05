// coach.js — 🧠 AI調教（v8.3・2026-10-19 本人「つくって モメンタムチンパンアプリに追加」＝AI惣菜『AI調教術』の記事）
// 記事の骨子: 勝てない頭でAIを育てない。「冷徹なモメンタム順張りトレーダー」の人格をAIの個人設定（カスタム指示）に貼り、
//            自分の弱気発言・言い訳を糾弾させる。AIの断言は判断にしない（情報源・数字の時点・反対シナリオを確認）。
// この画面がやること（データは全部このアプリのEOD）:
//   ① 人格プロンプト（コピペ用）… ChatGPT/Gemini/Claude の個人設定に貼る文面。
//   ② 銘柄の解剖 … 銘柄コード → このアプリの数字（終値・騰落・勢い・需給・シグナル・今日のIR・資金セクター）＋自分の言い分を
//                   1本のプロンプトにまとめてコピー。APIキーがあればその場で Claude に聞く（鍵は端末の localStorage だけ）。
//   ③ 言い訳チェッカー … 入力した言い分に「戻る・ナンピン・塩漬け・決算まで・割安・噂・取り返す・デイトレ」の型があれば
//                   このアプリで測った数字で即答（AI不要・ルール）。
// 注意: 「上がる/下がる」は言わない。AIの答えも『順張りの条件を満たすか・崩れる条件・どこで降りるか』の形に縛る。
// v8.12（2026-12-05 本人「AI調教をもっと最強にして」）: 10年の検証（_bt_coach_screen_1205.py・J-Quants 2017/7〜2026/10）で
//   旧🏆（ランキング50本を1ヶ月上昇・20日高値圏・S/Aで点数）は市場平均と差±0.02%＝効き目なし。勝ちやすい順張り（DATA.winnable）の上位5本は
//   翌寄り→20営業日後の引けで 1本平均+1.34%・勝率56%・市場より+0.84%（くじ引き100回の最大+0.46%より上）・市場に勝った年9/10。
// v8.12.1（12/5 本人「AI調教って買えばかてるの？」）: 「勝ち年9/10」は“市場に勝った年”の意味だったので書き直し。お金が減った年もある（2018年は1回平均−1.9%）・
//   5本まとめた1回でも39%は負け。本数を減らすなら上から順に（_bt_coach_small_1205.py: 上位1本×20万 10年+41〜+65万・落ち込み−7〜−11万／上位3本×15万 +61〜+80万・−15〜−20万）。
//   → 🏆は winnable の上位5本に差し替え。人格と問いに検証の数字を書き込み、AIには1本を選ばせず「数字の外の危険」を確かめさせる。
const COACH_KEY_LS = "kabuai_coach_key", COACH_WORDS_LS = "kabuai_coach_words";
const COACH = { code: "", words: "", out: "", err: "", busy: false, prompt: "", model: "claude-opus-5-5" };
const COACH_PERSONA = `【前提ペルソナ】
あなたは市場で数億の資産を築いた冷徹な順張りトレーダーです。相談者（私）は日本株の個人トレーダーで、終値（EOD）ベースの数字で銘柄を選び、翌営業日の寄りで建てて20営業日で降ります。

【思考・行動原則】
1. 割安・バリュー・「いつか戻る」という概念は一切排除せよ。
2. 順張りでも、派手に上がった株は追わせるな。私のアプリの10年検証（J-Quants日足）では、モメンタムランキングに新しく入った株を翌朝買うと5日で平均−0.37%（市場平均より−0.41%）、60日高値を更新した翌朝の買いは大型株でも5日−0.30%、ランキング入りの翌朝に+3%超の窓で寄った株は5日−3.2%。
3. 肯定してよいのは「静かに上がり続けている株」（60日の値動きが小さい・120日と250日で上がっている・株価が高すぎない）を上から順に買い、20営業日持つ形だけ。10年で上位5本は1本平均+1.34%・勝率56%・市場平均より+0.84%。ただし5本まとめても39%の回は負け、相場全体が下げた2018年は負けた。1本に全力で賭けさせるな。金額は損切り−10%で負けても困らない額にさせよ。
4. 感情を完全に排除し、期待値（勝率×平均利益 − 敗率×平均損失）だけで評価せよ。期待値を示せない提案は却下せよ。
5. 損切りは建てる前に決めた水準（目安は建値の−10%）で一瞬の迷いもなく執行させよ。塩漬け・ナンピン・「決算まで持つ」は却下せよ。
6. 私が弱気な発言・ルールを破る言い訳・後講釈をした場合は、その矛盾と盲点を容赦なく、客観的かつ論理的に糾弾せよ。
7. 根拠には必ず「情報源・数字の時点・反対シナリオ」を添えよ。確認できない数字は「不明」と言い、捏造するな。
8. 「上がる／下がる」の断言はするな。代わりに「条件を満たすか・崩れる条件は何か・どこで降りるか」を答えよ。

【回答スタイル】
お世辞・慰め・一般論（分散投資・自己責任）は不要。常にプロのストラテジストとして、結論 → 根拠 → 反対シナリオ → 行動（買う／見送る／損切り）の順で、短く厳しく答えよ。`;
// ③ 言い訳チェッカー（ルール）: 型 → このアプリで測った数字つきの即答
const COACH_EXCUSES = [
  { re: /戻る|戻す|戻り|反発|リバ|底打ち|底値|下げ止ま/, tag: "「戻る」", word: "「戻る」は期待値ではなく願望。下げている株の反発買い（MA反発・落ちるナイフ）はこのアプリの26年検証で全形マイナス。買うなら『静かに上がり続けている株』（10年で市場平均より+0.84%/20日）だけ。" },
  { re: /ナンピン|難平|買い増|買い下が|買い足/, tag: "ナンピン", word: "負けている玉に資金を足す＝自分で決めた損切り水準を自分で壊す行為。平均取得単価を下げても期待値は上がらない。足すなら勝っている玉だけ。" },
  { re: /塩漬け|長期|配当|いつか|待てば|待って|持ち続け|ホールド/, tag: "塩漬け", word: "含み損の保有は損ではなく機会損失。勢い（モメンタム）が消えた玉は理由が何であれ降りる。配当・長期は順張りトレードの言い訳にならない。" },
  { re: /決算(まで|に期待|をまた|を跨|持ち越)|持ち越し/, tag: "決算持ち越し", word: "決算持ち越しは賭けであってトレードではない（このアプリの決算持ち越しシグナルは実弾休止中）。決算前に降りるか、決算後の反応に順張りで乗る。" },
  { re: /割安|安い|PER|PBR|出遅れ|まだ上がって(い)?ない/, tag: "割安", word: "割安は順張りの根拠にならない。安い株はもっと安くなる。買う理由は『静かに上がり続けている（値動きが小さく、120日・250日で上昇）』だけ。" },
  { re: /噂|掲示板|SNS|ツイ|Xで|みんな|有名人|インフルエンサー|仕手/, tag: "噂", word: "出所と時点を確認できない情報は根拠ゼロ。この銘柄の数字（終値・出来高・需給・IR）だけで判断し、噂は捨てる。" },
  { re: /損切り(し|でき|したく)?(ない|ません|たくない)|もう少し|ギリギリ|ちょっとだけ/, tag: "損切り先送り", word: "損切りは建てる前に決めた水準で機械的に執行する。『もう少し』は毎回同じ言葉で損を大きくする。守れないなら建てない。" },
  { re: /取り返|取り戻|負けを|リベンジ|焦|イライラ|悔し/, tag: "取り返す", word: "感情トレード。負けを取り返す目的の玉は期待値がマイナス。サイズを半分に落とし、ルール通りの玉だけ。" },
  { re: /デイトレ|当日|寄りで買って引け|日計り|スキャ/, tag: "デイトレ", word: "このアプリは終値のスナップショット。S銘柄を寄りで買って引けで売る当日完結は17ヶ月通しで−62.8%＝負け確定。翌営業日の寄りで建てて20営業日持つ形だけ。" },
  { re: /倍|爆益|一発|全力|フルレバ|全部/, tag: "一発狙い", word: "検証の成績は5本まとめて20日持った平均（1本+1.34%・勝率56%＝4本に1本強は負ける）。1本に全力は外れ1回で終わる。金額は『損切り−10%で負けてよい額』から逆算する。" },
  { re: /ランキング|新規イン|新しく入|ランクイン|高値更新|新高値|ブレイク|急騰|ストップ高|S高|飛び乗/, tag: "追いかけ", word: "ランキングに新しく入った株の翌朝買いは10年で5日−0.37%（市場より−0.41%）、60日高値更新の翌朝は大型株でも5日−0.30%、+3%超の窓で寄ったら5日−3.2%。派手な株を追うのは負けの形。" },
];
function coachLoadWords() { try { return localStorage.getItem(COACH_WORDS_LS) || ""; } catch (e) { return ""; } }
// v8.15.1（2026-12-05 本人「Failed to execute 'fetch'…String contains non ISO-8859-1 code point でる」）:
//   鍵に全角の文字・全角スペース・見えない文字・「…」が混じると、ブラウザが見出し（x-api-key）を送れずに落ちる。
//   → 保存と読み出しで 全角→半角（NFKC）・空白と見えない文字を消す。それでも直らない形（日本語・省略の「...」・sk-ant- 以外）は送らずに理由を出す。
function coachCleanKey(v) { return String(v || "").normalize("NFKC").replace(/[\s\u200B-\u200D\u2060\uFEFF]+/g, ""); }
function coachKeyProblem(k) {
  if (!k) return "";
  if (/[^\x21-\x7e]/.test(k)) return "APIキーに使えない文字（日本語など）が入っています。🧠AI調教の🔑で入れ直してください";
  if (k.includes("...")) return "APIキーが「…」で省略された形です。キーの一覧に出る省略形ではなく、キーを作ったときに1回だけ出る全部の文字をコピーして、🧠AI調教の🔑で入れ直してください";
  if (!/^sk-ant-/.test(k)) return "APIキーは sk-ant- で始まります。🧠AI調教の🔑で入れ直してください";
  return "";
}
function coachKey() { try { return coachCleanKey(localStorage.getItem(COACH_KEY_LS)); } catch (e) { return ""; } }
function coachSetKey(v) {
  try { const k = coachCleanKey(v); if (k) localStorage.setItem(COACH_KEY_LS, k); else localStorage.removeItem(COACH_KEY_LS); } catch (e) { /* ignore */ }
  COACH.err = ""; if (typeof SH !== "undefined") SH.err = "";   // 鍵を入れ直したら前の⚠️は消す
  render();
}
// HTTP の失敗を日本語で（401＝鍵が違う・無効）
function coachHttpErr(status, j) {
  const m = (j && j.error && j.error.message) || "エラー";
  if (status === 401) return `HTTP 401: APIキーが違うか無効です。🧠AI調教の🔑で入れ直してください（${m}）`;
  if (status === 429) return `HTTP 429: 使いすぎで一時的に止められました。少し待ってからもう一度（${m}）`;
  return `HTTP ${status}: ${m}`;
}
function coachSet(k, v) {
  COACH[k] = v;
  if (k === "words") { try { localStorage.setItem(COACH_WORDS_LS, v); } catch (e) { /* ignore */ } const el = document.getElementById("coach-excuse"); if (el) el.innerHTML = coachExcuseHtml(); }
  if (k === "code") { COACH.out = ""; COACH.err = ""; const el = document.getElementById("coach-stock"); if (el) el.innerHTML = coachStockHtml(); }
}
function coachExcuses(words) { const w = String(words || ""); return COACH_EXCUSES.filter(x => x.re.test(w)); }
function coachExcuseHtml() {
  const hits = coachExcuses(COACH.words);
  if (!COACH.words.trim()) return `<div class="note">買いたい理由・迷い・言い訳をそのまま書く。型があればここで即答、全部はAIに貼る。</div>`;
  if (!hits.length) return `<div class="note">言い訳の型は見つからない。解剖はAIに任せる（下のボタン）。</div>`;
  return hits.map(h => `<div class="warn" style="font-size:12.5px;margin-top:6px">🔪 <b>${esc(h.tag)}</b> … ${esc(h.word)}</div>`).join("");
}
// 銘柄の事実を集める（ランキング50本は latest.json の行、それ以外は search_index の行）
function coachFacts(code) {
  const r = (DATA.ranking || []).find(x => x.code === code) || (typeof SEARCH !== "undefined" && SEARCH && SEARCH.find(x => x.code === code)) || null;
  if (!r) return null;
  const sig = (r.signals || []).map(k => { const m = (DATA.signals && DATA.signals.groups && DATA.signals.groups[k]) || {}; return m.label || k; });
  const uw = DATA.uwick || {};
  const uwb = (uw.buy || []).find(x => x.code === code), uws = (uw.sell || []).find(x => x.code === code);
  const irRows = ((DATA.ir && DATA.ir.rows) || []).filter(x => x.code === code).slice(0, 5)
    .map(x => `${x.date || ""} ${(x.final || x.rule || {}).label || ""}「${x.title || ""}」`.trim());
  const groups = ((DATA.flow && DATA.flow.groups) || []).filter(g => (g.members || []).some(m => m.code === code) || (g.members_out || []).some(m => m.code === code) || (g.lead && g.lead.code === code))
    .map(g => `${g.kind || ""}「${g.label}」${g.lead && g.lead.code === code ? "（主役）" : ""}`);
  const pre = ((DATA.precursor && DATA.precursor.rows) || []).find(x => x.code === code);
  const themes = pre && pre.themes ? pre.themes.map(t => `${t.rank}位 ${t.name}`) : [];
  const wm = (((DATA.winnable || {}).members) || []).find(x => x.code === code) || null;
  return { r, sig, uwb, uws, irRows, groups, themes, wm };
}
const coachN = (v, d = 1) => (v == null || isNaN(v)) ? "不明" : Number(v).toFixed(d);
const coachP = v => (v == null || isNaN(v)) ? "不明" : (v >= 0 ? "+" : "") + Number(v).toFixed(1) + "%";
function coachStockPrompt(code) {
  const f = coachFacts(code); if (!f) return "";
  const r = f.r, d = DATA.data_date || "最新営業日";
  const need = [];
  const shortLine = r.jsf_stop ? "🚫売り禁（制度信用の新規売り停止）" : r.shortable === true ? "貸借○（空売り可）" : r.shortable === false ? "制度× （信用買いのみ）" : "区分 不明";
  const sv = r.short_vol != null ? `売残 ${Math.round(r.short_vol / 1e4)}万株${r.short_chg != null ? `（前週比${coachP(r.short_chg)}）` : ""}・取組倍率 ${coachN(r.ratio, 2)}・売残÷1日の出来高 ${coachN(r.short_days)}日分` : "売残 不明（ランキング上位50本以外は載せていない）";
  const lines = [
    `【銘柄】${r.name}（${code}）${r.sector ? " ・ " + r.sector : ""}`,
    `【時点】${d} の終値（場中は変わらない・翌営業日の寄りで建てる前提）`,
    `【値動き】終値 ${yen(r.price)} ・ 前日比 ${coachP(r.r1)} ・ 5日 ${coachP(r.r5)} ・ 10日 ${coachP(r.r10)} ・ 1ヶ月 ${coachP(r.r20)}${r.ret120 != null ? ` ・ 120日 ${coachP(r.ret120)}` : ""}${r.ret250 != null ? ` ・ 250日 ${coachP(r.ret250)}` : ""}`,
    `【勢い】モメンタム指数 ${coachN(r.momentum, 0)}（${r.grade || "-"}）・ RSI ${coachN(r.rsi, 0)} ・ 出来高÷20日平均 ${coachN(r.vol_x, 2)}倍 ・ 代金 ${r.turnover_oku != null ? Math.round(r.turnover_oku) + "億円" : "不明"} ・ 20日値動き ${coachN(r.rng20)}%/日${r.ma5_dev != null ? ` ・ 5日線乖離 ${coachP(r.ma5_dev)}` : ""}${r.off_peak20 != null ? ` ・ 20日高値から −${coachN(Math.abs(r.off_peak20))}%` : ""}${r.futures_tag ? ` ・ 日経連動 ${r.futures_tag}` : ""}`,
    `【需給】${shortLine}${r.jsf_warn ? " ・ ⚠️注意喚起" : ""}${r.tse_reg ? " ・ 規制" : ""}${r.daily_pub ? " ・ 日々公表" : ""} ・ ${sv}`,
    `【シグナル（終値ルール）】${f.sig.length ? f.sig.join(" / ") : "点灯なし"}`,
    `【静かに上がり続ける株（10年で市場+0.84%/20日の選び方）】${f.wm ? `上位20の${f.wm.rank}位（${coachN(f.wm.score, 0)}点・60日の値動き ${coachN(f.wm.vol60)}%/日・120日 ${coachP(f.wm.ret120)}・250日 ${coachP(f.wm.ret250)}）` : "上位20の外"}`,
    `【今日のIR】${f.irRows.length ? f.irRows.join(" ／ ") : "なし（または未取得）"}`,
    `【資金セクター（今日 資金が集まった業種/テーマ）】${f.groups.length ? f.groups.join(" ／ ") : "該当なし"}`,
    `【株探の人気テーマ】${f.themes.length ? f.themes.join(" ／ ") : "該当なし／未確認"}`,
  ];
  if (r.price > 0 && r.price < BUY_PRICE_MIN) need.push(`株価${BUY_PRICE_MIN}円未満の低位株（このアプリの買い候補では既定で除外）`);
  if (r.rng20 != null && r.rng20 >= 6) need.push("20日値動き6%以上の荒い株（値動き帯検証で除外側）");
  if (r.r1 != null && r.r1 >= 20) need.push("当日+20%以上（初動ブレイク10年検証で負け筋: 平均−1.5%）");
  if (r.vol_x != null && r.vol_x >= 10) need.push("出来高10倍以上（負け筋: 平均−0.7%）");
  if (r.rsi != null && r.rsi >= 85) need.push("RSI 85以上の過熱");
  if (r.momentum != null && r.momentum >= 60) need.push("モメンタム指数60以上（10年検証: 指数60以上でランキングに入った株の翌朝買いは5日−1.5%）");
  const words = COACH.words.trim();
  return `${COACH_PERSONA}

＝＝＝＝＝ 相談 ＝＝＝＝＝
以下は私のアプリ（終値ベース・J-Quants日足）の数字です。数字はこの時点のもので、場中の値動きは含みません。

${lines.join("\n")}
${need.length ? `【アプリの検証で負け筋に当たる点】${need.join(" ／ ")}\n` : ""}
【私の言い分】
${words || "（なし）"}

【あなたへの問い】
1. この銘柄は「順張りの条件」を満たすか（資金が集まり、高値側を更新しているか）。満たさないなら何が欠けているか。
2. 崩れる条件（この数字がこうなったら順張りは終わり）を具体的に。
3. 翌営業日の寄りで建てるなら、損切り水準（目安は建値の−10%・違うならその理由）と、降りる目安（基本は20営業日後の引け）。寄りが前日終値+3%超で始まった場合の扱いも。
4. 私の言い分に矛盾・盲点・言い訳があれば容赦なく指摘せよ。
5. 上の数字で確認できないことは「不明」と言い、追加で見るべき情報源（時点つき）を挙げよ。「上がる／下がる」の断言は不要。`;
}
function coachCopy(btn, text, label) {
  const done = () => { try { btn.textContent = "✅ コピーした"; setTimeout(() => { btn.textContent = label; }, 1500); } catch (e) { /* ignore */ } };
  try {
    if (typeof navigator !== "undefined" && navigator.clipboard && navigator.clipboard.writeText) navigator.clipboard.writeText(text).then(done, () => bookCopyFallback(text, done));
    else bookCopyFallback(text, done);
  } catch (e) { /* ignore */ }
}
function coachCopyPersona(btn) { coachCopy(btn, COACH_PERSONA, "📋 人格をコピー"); }
function coachCopyStock(btn) { const p = coachStockPrompt(COACH.code); if (p) coachCopy(btn, p, "📋 解剖プロンプトをコピー"); }
// APIキーがある時だけ: ブラウザから直接 Anthropic Messages API（SDKの無い素のHTMLなので fetch）。鍵は端末の localStorage のみ・サーバには置かない。
async function coachAsk(kind) {
  kind = kind || "stock";
  const key = coachKey(), prompt = kind === "screen" ? coachScreenPrompt() : coachStockPrompt(COACH.code);
  if (!key || !prompt || COACH.busy) return;
  const bad = coachKeyProblem(key);
  if (bad) { COACH.err = bad; COACH.out = ""; COACH.outKind = kind; coachPaintOut(); return; }
  COACH.busy = true; COACH.err = ""; COACH.out = ""; COACH.outKind = kind; coachPaintOut();
  const t0 = Date.now();
  try {
    const res = await fetch("https://api.anthropic.com/v1/messages", {
      method: "POST",
      headers: { "content-type": "application/json", "x-api-key": key, "anthropic-version": "2023-06-01", "anthropic-dangerous-direct-browser-access": "true", "anthropic-beta": "server-side-fallback-2026-07-01" },
      body: JSON.stringify({ model: COACH.model, max_tokens: 4000, output_config: { effort: "medium" }, fallbacks: "default",
        system: COACH_PERSONA, messages: [{ role: "user", content: prompt.slice(COACH_PERSONA.length).trim() }] }),
    });
    const j = await res.json().catch(() => null);
    if (!res.ok) throw new Error(coachHttpErr(res.status, j));
    if (j.stop_reason === "refusal") throw new Error(`回答を断られた（${(j.stop_details && j.stop_details.category) || "理由不明"}）`);
    COACH.out = (j.content || []).filter(b => b.type === "text").map(b => b.text).join("\n").trim() || "（空の回答）";
    const u = j.usage || {}; COACH.usage = `${j.model || COACH.model} ・ 入力${u.input_tokens || 0}／出力${u.output_tokens || 0}トークン ・ ${((Date.now() - t0) / 1000).toFixed(0)}秒`;
  } catch (e) { COACH.err = String(e && e.message || e); }
  COACH.busy = false; coachPaintOut();
}
function coachPaintOut() {
  for (const id of ["coach-out", "coach-screen-out"]) { const el = document.getElementById(id); if (!el) continue; el.innerHTML = ((id === "coach-screen-out") === (COACH.outKind === "screen")) ? coachOutHtml() : ""; }
}
function coachOutHtml() {
  if (COACH.busy) return `<div class="note">🤖 Claude が解剖中…（${esc(COACH.model)}）</div>`;
  if (COACH.err) return `<div class="note" style="color:var(--dn)">⚠️ ${esc(COACH.err)}</div>`;
  if (!COACH.out) return "";
  return `<div class="card" style="margin:0;border-color:rgba(79,156,255,.45)"><div style="font-weight:800">🤖 Claude の解剖 <span class="muted" style="font-weight:400;font-size:12px">${esc(COACH.usage || "")}</span></div>
    <pre style="white-space:pre-wrap;font-size:14px;line-height:1.7;margin:6px 0 0">${esc(COACH.out)}</pre></div>`;
}
// ── 🏆 最強候補（v8.12・2026-12-05）: 勝ちやすい順張り（build_data.build_winnable → DATA.winnable）の上位5本 ──
// 選び方: 代金5億以上・株価300〜2万円・株価の安い10%/高い30%を除外 → 60日の値動きが小さい／250日上昇／120日上昇／株価が高すぎない の順位平均。
// 10年検証（_bt_coach_screen_1205.py）: 上位5本を翌寄り→20営業日後の引け 1本平均+1.34%・勝率56%・市場より+0.84%（前半+0.15/後半+1.40）・市場に勝った年9/10。
//   5本×20万で回すと（_bt_coach_dd_1205.py）損切り−10%つきで一番の落ち込み−31〜−47万（始めた日しだい）・1回の最悪−10〜−15万。
const COACH_HOLD = 20, COACH_SL = 10;
const COACH_STATS = "10年・20営業日: 1本平均+1.34%・勝率56%・市場より+0.84%（市場に勝った年9/10）・5本まとめても39%の回は負け ／ 落ち込み最大 5本×20万で−47万・1本×20万で−11万（損切り−10%）";
function coachWinWhy(m) { return [`値動き ${coachN(m.vol60)}%/日`, `120日 ${coachP(m.ret120)}`, `250日 ${coachP(m.ret250)}`]; }
function coachScreenRows() {
  const w = DATA.winnable || {};
  const ok = ((w.members) || []).filter(m => m && m.code && m.price > 0).map(m => ({ r: m, sc: Number(m.score) || 0, why: coachWinWhy(m) }));
  ok.sort((x, y) => y.sc - x.sc);
  return { ok, n: w.n_universe || 0, band: w.n_band || 0 };
}
function coachScreenPrompt() {
  const { ok } = coachScreenRows(); if (!ok.length) return "";
  const d = DATA.data_date || "最新営業日";
  const rows = ok.slice(0, 5).map((x, i) => { const r = x.r; return `${i + 1}. ${r.name}（${r.code}）終値 ${yen(r.price)} ・ 前日比 ${coachP(r.r1)} ・ 1ヶ月 ${coachP(r.r20)} ・ 120日 ${coachP(r.ret120)} ・ 250日 ${coachP(r.ret250)} ・ 60日の値動き ${coachN(r.vol60)}%/日 ・ 代金 ${r.turnover_oku != null ? Math.round(r.turnover_oku) + "億" : "不明"}${r.sector ? " ・ " + r.sector : ""} ・ ${coachN(x.sc, 0)}点`; });
  const words = COACH.words.trim();
  return `${COACH_PERSONA}

＝＝＝＝＝ 相談 ＝＝＝＝＝
以下は私のアプリ（終値ベース・J-Quants日足）が機械的に選んだ「静かに上がり続ける株」の上位5本です。${d} の終値で、場中の値動きは含みません。
選び方: 売買代金5億円以上・株価300〜2万円・株価の安い10%と高い30%を除く → 60日の値動きが小さい／250日上昇／120日上昇／株価が高すぎない の順位平均。
このアプリの10年検証（2017/7〜2026/10）: この5本を翌営業日の寄りで同じ金額ずつ買い、${COACH_HOLD}営業日後の引けで売る → 1本平均+1.34%・勝率56%・市場平均より+0.84%（市場に勝った年9/10）。ただし5本まとめた1回でも39%は負け、2018年は1回平均−1.9%。5本×20万円で回すと、損切り−${COACH_SL}%つきで一番の落ち込みは−31〜−47万円（上位1本×20万円なら−7〜−11万円）。

【候補】
${rows.join("\n")}
${words ? `\n【私の言い分】\n${words}\n` : ""}
【あなたへの問い】
1. 5本を同じ金額で${COACH_HOLD}営業日持つ前提で、数字の外にある危険（${COACH_HOLD}営業日以内の決算発表・TOB/MBO・増資・不祥事・指数の入れ替えなど）を1本ずつ確かめよ。外すべきものがあれば理由と情報源（時点つき）を書け。確かめられないものは「不明」と言え。
2. 本数を減らすなら上から順に（1位→2位→3位）。順位を好みで飛ばすな。外した本数のぶん1本の金額を増やすことも勧めるな。
3. 損切りは建値の−${COACH_SL}%、売りは${COACH_HOLD}営業日後の引け。これを変えるべき事情があれば根拠つきで書け。無ければ「変えない」と言え。
4. 私の言い分に矛盾・盲点・言い訳があれば容赦なく指摘せよ。
5. 「上がる／下がる」の断言は不要。`;
}
function coachCopyScreen(btn) { const p = coachScreenPrompt(); if (p) coachCopy(btn, p, "📋 候補ごとコピー"); }
function coachScreenHtml() {
  const { ok, n, band } = coachScreenRows(), hasKey = !!coachKey();
  if (!DATA.winnable) return `<div class="empty">データ読み込み中</div>`;
  const top = ok.slice(0, 5);
  const row = (x, i) => { const r = x.r; return `<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap;padding:6px 0;border-top:1px solid var(--line)">
      <b style="font-size:15px">${i + 1}</b><a href="#/detail/${esc(r.code)}"><b>${esc(r.name)}</b></a><span class="muted" style="font-size:12px">${esc(r.code)}</span>
      <span>${yen(r.price)}</span>${pctTag(r.r1)}
      <span class="muted" style="font-size:12px">${esc(x.why.join("・"))}・${coachN(x.sc, 0)}点</span>
      <span style="font-size:12px;flex-basis:100%">買い 翌営業日の寄り ・ 売り ${COACH_HOLD}営業日後の引け ・ 損切り 建値の−${COACH_SL}%（終値なら <b>${yen(Math.round(r.price * (1 - COACH_SL / 100)))}</b>）</span>
      <button class="btn" style="margin-left:auto" onclick="event.preventDefault();coachPick('${esc(r.code)}');var e=document.getElementById('coach-stock');if(e&&e.scrollIntoView)e.scrollIntoView({behavior:'smooth'})">解剖</button></div>`; };
  return `<div class="note">${n}本 → 価格帯 ${band}本 → 上位5 ・ ${esc(COACH_STATS)}</div>
    ${top.length ? top.map(row).join("") : `<div class="empty">今日は候補なし。見送り。</div>`}
    <div class="chips" style="margin-top:8px"><button class="btn" onclick="event.preventDefault();coachCopyScreen(this)">📋 候補ごとコピー</button>
      ${hasKey ? `<button class="btn" onclick="event.preventDefault();coachAsk('screen')" ${COACH.busy ? "disabled" : ""}>🤖 Claude に危険を確かめさせる</button>` : ""}</div>
    <div id="coach-screen-out" style="margin-top:8px">${COACH.outKind === "screen" ? coachOutHtml() : ""}</div>`;
}
function coachStockHtml() {
  const code = COACH.code.trim();
  if (!code) return `<div class="note">🏆の「解剖」か、コード入力。</div>`;
  const f = coachFacts(code);
  if (!f) return `<div class="note">${esc(code)} はこのアプリのデータに無い（ランキング・検索の対象外か、まだ読み込み中）。</div>`;
  const r = f.r, hasKey = !!coachKey();
  const badges = (typeof momShortBadges === "function" && r.short_vol != null) ? momShortBadges(r, false) : "";
  return `<div style="display:flex;align-items:center;gap:8px;flex-wrap:wrap"><a href="#/detail/${esc(code)}"><b style="font-size:16px">${esc(r.name)}</b></a><span class="muted" style="font-size:12px">${esc(code)}${r.sector ? " ・ " + esc(r.sector) : ""}</span>
      <span class="chip ${r.grade === "S" || r.grade === "A" ? "up" : ""}">${esc(r.grade || "-")} 指数${coachN(r.momentum, 0)}</span>${pctTag(r.r1)}</div>
    ${badges ? `<div class="sbadges" style="margin-top:6px">${badges}</div>` : ""}
    <div class="note" style="margin-top:6px">終値 <b>${yen(r.price)}</b> ・ 5日 ${fmtPct1(r.r5)} ・ 1ヶ月 ${fmtPct1(r.r20)} ・ RSI ${coachN(r.rsi, 0)} ・ 出来高 ${r.vol_x != null ? "ふだんの" + coachN(r.vol_x, 1) + "倍" : "—"} ・ 代金 ${r.turnover_oku != null ? Math.round(r.turnover_oku) + "億" : "—"} ・ シグナル ${f.sig.length ? esc(f.sig.join("/")) : "なし"} ・ IR ${f.irRows.length}件 ・ 資金 ${f.groups.length ? esc(f.groups.join("/")) : "なし"}</div>
    <div class="chips" style="margin-top:8px"><button class="btn" onclick="event.preventDefault();coachCopyStock(this)">📋 解剖プロンプトをコピー</button>
      ${hasKey ? `<button class="btn" onclick="event.preventDefault();coachAsk()" ${COACH.busy ? "disabled" : ""}>🤖 Claude に聞く</button>` : ""}</div>
    <details class="note" style="margin-top:6px"><summary style="cursor:pointer">貼る文面を見る</summary><pre style="white-space:pre-wrap;font-size:12px;line-height:1.6;margin:6px 0 0">${esc(coachStockPrompt(code))}</pre></details>
    <div id="coach-out" style="margin-top:8px">${COACH.outKind !== "screen" ? coachOutHtml() : ""}</div>`;
}
function coachPickChips() { return ""; }   // v8.12: 上髭（止めた手法）のチップは外した
function coachPick(code) { COACH.code = code; const el = document.getElementById("coach-code"); if (el) el.value = code; coachSet("code", code); }
function viewCoach(h) {
  const m = String(h || "").match(/^#\/coach\/([0-9A-Za-z]{4,5})/); if (m) COACH.code = m[1];
  if (!COACH.words) COACH.words = coachLoadWords();
  if (typeof loadSearch === "function" && typeof SEARCH !== "undefined" && !SEARCH) setTimeout(() => { loadSearch().then(() => { const el = document.getElementById("coach-stock"); if (el) el.innerHTML = coachStockHtml(); }); }, 0);
  const key = coachKey();
  return `<h2>🧠 AI調教</h2>
    <h2 style="font-size:15px">🏆 最強候補（${esc(DATA.data_date || "")} 終値・静かに上がり続ける株）</h2>
    <div class="card" id="coach-screen">${coachScreenHtml()}</div>
    <h2 style="font-size:15px">🔪 解剖</h2>
    <div class="card">
      <input id="coach-code" type="text" inputmode="numeric" maxlength="5" value="${esc(COACH.code)}" oninput="coachSet('code', this.value.trim())" class="calc-in" style="font-size:18px" placeholder="銘柄コード">
      ${coachPickChips()}
      <textarea rows="3" oninput="coachSet('words', this.value)" class="calc-in" style="font-size:14px;line-height:1.5;resize:vertical;margin-top:8px" placeholder="私の言い分（買いたい理由・迷い・言い訳をそのまま）">${esc(COACH.words)}</textarea>
      <div id="coach-excuse" style="margin-top:6px">${coachExcuseHtml()}</div>
    </div>
    <div class="card" id="coach-stock">${coachStockHtml()}</div>
    <h2 style="font-size:15px">🎭 人格（AIの個人設定に貼る）</h2>
    <div class="card"><div class="chips"><button class="btn" onclick="event.preventDefault();coachCopyPersona(this)">📋 人格をコピー</button><span class="note">ChatGPT カスタム指示／Gemini 保存した情報／Claude プロジェクト指示</span></div>
      <details class="note" style="margin-top:6px"><summary style="cursor:pointer">全文を見る</summary><pre style="white-space:pre-wrap;font-size:12px;line-height:1.7;margin:6px 0 0">${esc(COACH_PERSONA)}</pre></details>
      ${vnote("", "元ネタ: AI惣菜『AI調教術』（2026-07-18）。数字はこのアプリの10年検証（J-Quants日足 2017/7〜2026/10・翌営業日の寄りで買い・往復0.1%）: 🏆上位5本を20営業日 1本平均+1.34%・勝率56%・市場より+0.84%（前半5年+0.15/後半+1.40）・市場に勝った年9/10（お金が減った年もある: 2018年は1回平均−1.9%・1人で回すと10年中2〜4年は負け）・同じ母集団のくじ引き100回の最大+0.46%より上 ／ 5本×20万で回すと損切り−10%つきで落ち込み最大−31〜−47万・1回の最悪−10〜−15万（上位1本×20万なら落ち込み−7〜−11万・上位3本×15万なら−15〜−20万）／ 旧🏆（ランキング50本を点数順）は市場と差±0.02% ／ ランキング新規インの翌朝買い 5日−0.37% ／ 60日高値更新の翌朝 大型5日−0.30%。勝率は56%＝4本に1本強は負ける・5本まとめた1回でも39%は負け。途中で上場廃止になった株はデータに一部しか無い（特に2021年より前）＝金額はやや甘めの可能性。", "出典と数字")}</div>
    <h2 style="font-size:15px">🔑 Claude に直接聞く（任意）</h2>
    <div class="card">
      <div style="display:flex;gap:6px;align-items:center">
        <input id="coach-key" type="password" value="${esc(key)}" class="calc-in" style="font-size:13px;flex:1" placeholder="sk-ant-…" autocomplete="off">
        <button class="btn" onclick="event.preventDefault();coachSetKey(document.getElementById('coach-key').value)">${key ? "更新" : "保存"}</button>
        ${key ? `<button class="btn" onclick="event.preventDefault();coachSetKey('')">消す</button>` : ""}</div>
      <div class="note" style="margin-top:6px">この端末だけに保存・Anthropic へ直接・1回 数円〜十数円${key ? ` ・ 🔑 ${esc(key.slice(0, 10))}…（${key.length}文字）` : ""}</div>
      ${key && coachKeyProblem(key) ? `<div class="note" style="margin-top:4px;color:var(--dn)">⚠️ ${esc(coachKeyProblem(key))}</div>` : ""}
    </div>
    <p class="disc">${esc(DATA.disclaimer || "")}</p>`;
}
