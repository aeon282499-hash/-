// boot.js — ルート登録と起動（v7・2026-10-13 再設計）。ROUTESの並び＝前方一致の優先順。最後が既定(🌙前夜の準備)。
// v7 で外したもの: 🔥ライブ(live.js・立花取得停止中)・📐候補/📊紙トレ(フィボ・10/6削除)・✂️上ヒゲ刈り取り(oshime5・10/9停止)・✅チェック(📋作戦に吸収)
// v8.2 (2026-10-19 本人「やっぱりIRいらない」): #/ir のルートとタブを外した（ir.js は 🧪C/D材料の irChip 用に残置）
route("#/flow/hot", "shodo", viewFlowHot);  // v8: 💴資金 → 🔥株探の人気テーマ
route("#/flow", "shodo", viewFlow);    // v8.2: 💴資金は🚩初動の切替に（本人「資金もまとめる」「前夜いらない」）         // v8: 💴資金の流れ→連動株→連動集 は独立タブ
route("#/short", "short", viewShort);   // v8.4: 🩳空売り（本人「この空売りとモメンタムはタブわけて」2026-10-19）
route("#/search", "data", viewSearch);
route("#/detail/", "data", h => viewDetail(decodeURIComponent(h.split("/")[2])));
route("#/plan", "plan", viewPlan);
route("#/sell", "data", viewSell);
route("#/momentum", "momentum", viewMomentum);   // v8.2: 🐵ランキングは独立タブ（本人「あれ一番欲しい」）
// v8.14（2026-12-05 本人「開示もいらない」）: #/news（📢開示・v8.6〜）と news.js を削除。古いブックマークは既定のランキングへ落ちる
route("#/explore/", "shodo", h => viewExploreList(decodeURIComponent(h.split("/")[2])));
route("#/explore", "shodo", viewExplore);   // v8: 🚩初動（探検）は独立タブ
// v8.11（2026-12-05 本人「おすすめで」）: #/calc（🧮電卓）を削除。古いブックマークは既定のランキングへ落ちる
// v8.10（2026-12-05 本人「US連動は削除」）: #/uslink（🇺🇸連動・v8.8〜8.9.4）を削除。古いブックマークは既定のランキングへ落ちる
route("#/sh", "sh", viewStopHigh);   // v8.13: 🚀ストップ高（本人「新しいタブで今日のストップ高」2026-12-05）
route("#/neba", "neba", viewNeba);   // v8.15: 📏値幅（境目の1円下・S高が境目・境目ちょうど・S高2〜3回・指定の終値）
route("#/dbdt", "dbdt", viewDbdt);   // v8.16: 📐日足のダブルボトム／ダブルトップ（今日ネック越え・割れ＋形成中）
route("#/coach", "coach", viewCoach);   // v8.3: 🧠AI調教（人格プロンプト・銘柄の解剖・言い訳チェッカー・任意でClaude直接）
route("#/about", "arena", viewAbout);
route("#/arena", "arena", viewArena);
route("#/", "momentum", viewMomentum);   // v8.2: ホーム＝🐵ランキング（本人「あれ一番欲しい」「前夜いらない」）。🌙前夜は #/arena に残置（タブなし）

window.addEventListener("hashchange", render);
try { if (typeof navigator !== "undefined" && navigator.serviceWorker) navigator.serviceWorker.register("sw.js"); } catch (e) { /* ignore */ }
applyTheme();
load().then(() => {
  const dp = $("#datepill");
  dp.textContent = `EOD ${DATA.data_date || "—"}・${freshnessText()}`;
  if (dp.classList && DATA.data_lag_days != null && DATA.data_lag_days <= 1) dp.classList.add("fresh");
  render();
}).catch(e => { $("#view").innerHTML = `<div class="card">${esc(e.message)}</div>`; });
