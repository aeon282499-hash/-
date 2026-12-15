# -*- coding: utf-8 -*-
"""shadow_exit.py — 出口ボラ正規化の「紙並走」台帳（2026-07-25・本人指示=案2）。

■ 何をするものか
  本番の損切りは今まで通り一律 -3%（配信も帳簿も発注も一切変えない）。
  そのすぐ横で「もし損切りを ATR%×2.0（下限2.0%）にしていたら、この玉はどうなっていたか」
  だけを別台帳に記録し続ける。数ヶ月ぶん貯めてから、実績と突き合わせて採否を決める。

■ 根拠（10年BT・2026-07-25）
  損切りを銘柄の値動きの大きさに比例させると、大100万で10年 +234.5万 → +345.3万、
  最悪3年 -116.2万 → -78.1万。勝ち7/10年。同じ平均幅の「固定%」では逆に現行より悪化する
  ＝効いているのは幅ではなく「銘柄ごとに変えること」自体。検証は _bt_atr_exit_*.py 群。
  ただし2025年は現行の方が良かった（+104.9 vs +87.9万）ため、実物を見てから決める。

■ 非破壊の担保
  ・本ファイルは positions*.json / today_signals*.json を **読むだけ**。書くのは shadow_exit_*.json のみ。
  ・main.py 側は末尾で try/except に包んで呼ぶだけ（例外は握り潰す＝朝の配信を絶対に止めない）。
  ・Discord配信・発注指示・実帳簿には一切関与しない。

■ 限界（結果を読むときの注意）
  記録するのは「本番が実際に採用した玉」だけ。出口が変われば決済日がズレ、空く枠も変わるので
  本来は選ぶ銘柄自体が変わる（10年BTでは2026年で134件→130件）。この台帳が測れるのは
  “同じ玉を違う損切りで持ったらどうだったか”＝**出口単独の効果**であって、BTの差分とは一致しない。

実行:
  python -X utf8 shadow_exit.py --report     # 実績との突き合わせを表示
  python -X utf8 shadow_exit.py --backfill   # 既存 positions から過去分を再構成（初回のみ）
"""
from __future__ import annotations

import json
import os
from datetime import date, datetime, timedelta

import pandas as pd

import close_decisions
import split_guard

# ── 検証で確定したパラメータ（BT: _bt_atr_exit_kt.py の最終形）───────────────
ATR_MULT      = 2.0     # 損切り幅 = ATR% × これ
STOP_FLOOR    = 2.0     # 下限%（これ未満は板の値幅の中でBTが約定を再現できない）
STOP_CEIL     = 15.0    # 暴走防止のサニティ上限（入口ATRキャップ3.0%なので実質6%が最大）
TAKE_PROFIT   = 5.0     # 利確は現行のまま（BTで「TP据置が最良」と確定）
MAX_HOLD      = 3
ATR_PERIOD    = 14
LIVE_STOP     = 3.0     # 一律損切り（通常版と同じ値）
# 買いの損切りにATR連動を使うか（2026-07-29にFalseへ）。理由は shadow_stop_pct の docstring。
# 要点: 採用検証が枠5・株数丸めなしだった／実運用の枠3では一律-3%に負ける（年-6万・勝ち年-2）／
#       機構はATRが損を「減らす」のでなく損切り箱から期限箱へ「移す」だけで円が完全に閉じる。
# Trueに戻す場合は同時に MAX_SLOTS を5以上にすること（枠3のままだと劣化する）。
USE_ATR_STOP  = False

# 同時保有の上限（2026-07-27 本人決定・_bt_kiwami_size.py の10年検証）:
# 3枠が山。100万×3枠(300万)で10年+270万＝資本比+90%・年利+18.0%・勝ち9/10年・DD-93万。
# 通常版の5枠(500万)は資本比+53%・年利+11.2%・勝ち8/10年なので、同じ資金なら3枠が上。
# 2枠に絞ると勝ち7/10年・DD-40%台に劣化＝絞りすぎは崖。4枠以上は資本効率が落ちる。
# 枠が埋まっている日のシグナルは見送る（＝通常版には出るが極みには入らない）。
MAX_SLOTS     = 3

# ── 極みの1玉サイズ（2026-08-25 本人決定・150万→100万へ戻し / 買い売り両方）─────
# 8/24の150万化は現金バッファ80万に対し攻めすぎ（フェード最悪月-45.5万＋極み最悪月-40.5万の
# 同月直撃-85万>80万）なので1日で撤回。150万時代(8/25分のみ)はシグナル0件＝150万玉は実在しない。
# ★復帰ライン: 現金バッファ120万到達で 1_500_000 へ戻す（2026-08-25 本人合意・戻すのはこの1行。
#   期待値どおりなら11月頃。地雷側は現金40万割れでフェード各70万へ一時縮小＝daytrade_paper側）。
# 買いBTは%ベースでサイズに線形（100万=10年+311万/最悪年-37.8万・150万=+466万/-56.7万）。
# 台帳には記帳時の size を刻む。size の無い旧玉は LEGACY_SIZE=100万で円換算。
# 候補集合はサイズ非連動なので選定・銘柄は一切変わらない。
KIWAMI_SIZE = 1_000_000
LEGACY_SIZE = 1_000_000   # size未記録の旧玉（2026-08-23以前）の円換算用

# ── 値がさカット（2026-08-24 実測で追加・BT公式ベースと本番を一致させる）─────────
# BT公式(dc1.2×1万円)は株価1万円超を除外して測られているが、本番には上限が無く、
# しかも株数計算の max(100株) 床が「100株で予算超過」の買い（例: 4.6万円株=469万）を
# 作り得た。150万実構成で実測: BT公式(≤1万円)+478.4万 / ≤1.5万円+467.5万 /
# 上限なし+100株床=+364.7万(-113.7万・前半マイナス転落・予算超過玉46個/10年)。
# ＝1万円カットが正しい。サイズ非連動の明示定数にする（サイズ変更で帯がずれない）。
KIWAMI_PX_CAP = 10_000


def kiwami_px_cap(key: str) -> int:
    """値がさカット＝100株が1玉サイズに収まる上限（大1万円/中5千円/小3千円）。"""
    if key == GOKUJO_KEY:
        return GOKUJO_PX_CAP
    return KIWAMI_PX_CAP if key == "main" else TIER_FILES[key][2] // 100

# ── 極みの売り（2026-07-29 実装・_bt_sell_improve.py の8軸グリッド）─────────────
# 踏み上げ損切りを通常版の+3.0%から+2.5%へ。10年・150万×3枠・業種cap2・スコア降順の
# 円シムで PF1.54→1.60・10年+109.5万→+116.9万・勝ち年5/10→7/10、**両期間とも改善**
# （前半+42.9→+46.5万 / 後半+66.6→+70.5万）。
# ただし面は滑らかでない（+3.5%が谷で+2.5%と+4.0%が両方良い）＝効果は年+0.7万と小さく、
# 「採ってよいが期待しすぎない」水準。他7軸（利確TP×保有日数/前日比/RSI/乖離/ATR上限/
# 売買代金/地合いゲート強度）はすべて棄却＝現行がピンポイントで正しい位置にある。
# 特にATR上限2.5→3.0でPF0.91に転落、ゲート撤廃でPF0.97＝この2つは崖。
# ── 2026-09-22 極み売りの出口を変更（_bt_sell_rules_0922.py 〜 _rules3_0922.py・172セル）──
# 損切2.5→4.0% / 最大保有3→5日 / RSI手仕舞い≤50→≤45（BTでは≤45と「撤廃」が完全に同値＝
# RSI45まで落ちる玉が存在しない。安全弁として閾値は残す）。利確-5%・寄り成行建て・
# 寄りギャップ利確・日経25MAゲート・3枠×100万・業種cap2・現行スコア順は据え置き。
#   26年 玉278→230 勝率45.0→53.0% PF1.17→1.45 +45→+125万 DD-36→-34 最悪年-17→-16
#        4時代すべて改善（+13/-26/+11/+47 → +42/-3/+31/+55）※09-16の負けが-26→-3万
#   20年 勝ち年10/20→14/20 PF1.35→1.41 +102万  10年 PF1.54 +86万  5年 PF1.73 年+11万
#   真のOOS(01-16で決めて17-26で検証): PF1.39→1.49 / +58→+78万
# 面の形: 保有は1→5日で単調に良くなり**5日が天井**（6-12日はガタついて頭打ち・DDは悪化）。
#         損切は3.0(+94)→4.0(+125)→5.0(+115) の山の頂点。8.0が+137だが凸凹でカーブフィット。
# 効かなかったもの: トレーリング(2-4%で壊滅)・建値ストップ・分割利確・時間強制手仕舞い
#                   ・寄りギャップ利確の停止(+96万に悪化)・選定順の変更(ランダムでz+1.59＝噪音)
#                   ・入口の締め(vr>=2はプラセボz+0.69で偽陽性)・ゲートを3日リターンに変更
SELL_STOP_PCT  = 4.0    # 旧2.5。極みだけ。通常版は tracker.STOP_LOSS=3.0 のまま（触らない）
SELL_MAX_HOLD  = 5      # 旧3。⚠ MAX_HOLD(=3)は買いと共有なので別定数にする（買いは3日が最適）
SELL_RSI_EXIT  = 45.0   # 旧50。BTでは45以下＝撤廃と同値
SELL_MAX_SLOTS = 3      # 買いと独立の3枠（BT公式+116.9万は150万×3枠シム＝100万玉は×2/3で年+7.8万）
KIWAMI_SELL_LEDGER = "kiwami_sell.json"
SELL_SIG_FILE      = "today_sell_signals.json"    # 大資金のみ（NOTIFY_KEYS=("main",)と同方針）

# ── 極上（2026-09-05 本人決定「買いシグナル極み 1玉300万・保有は1銘柄」）──────────────
# 極みの入口5条件＋買残1.2に「5日出来高トレンド(直近5日平均÷前20日平均)≤1.09＝出来高が枯れた押し目」を
# 足し、枠1×300万で回す。出口(寄指1.01/TP5/STOP3/H3/RSI50)は極みと完全に同じ。
# 根拠 _bt_kiwami_gokujo_0905.py: 10年(本番同等プール) 1枠×300万=+536万・42玉/年(月3.6件)・勝率57.9%・
# 件+0.45%・PF1.53・最悪月-29万・DD-51万。26年(立花) 01-08 年-5万/09-16 +12/17-21 +55/22-26 +55・最悪年-72万。
# 同じ300万を現行3枠×100万で回すと+257万(勝率52.1%/DD-88万)＝2倍・DD半分。今のレジーム(2024-26型)では現行が上。
# 台帳=shadow_exit_gokujo.json・配信=DISCORD_WEBHOOK_GOKUJO_URL（本人専用ch）。通常版・極みの台帳/配信には触れない。
GOKUJO_KEY        = "gokujo"
GOKUJO_SIG_FILE   = "today_signals_gokujo.json"   # main.py が vt5≤GOKUJO_VT5_MAX で選定して書く
# 2026-09-21 本人決定「ルール通り300万にして」＝買い枠300万を1銘柄に全部入れる。
# 極み(買い)を廃止して買いが極上一本になったので、300万の枠を極上が独占する形。
# BT(1枠×300万・updn_volフィルタ込み・乗せなし): 26年+983万/年利12.6%/DD-95万/勝ち年19/26
#                                                10年+764万/年利25.5%/DD-52万/勝ち年10/10
# 2枠×150万は同じ300万で年利15.2%（2枠目が下位玉になる）＝1枠×サイズが正しい。
# 参加率は中央値0.058%・最大0.148%（代金中央値49.6億）＝板は制約にならない。
# ⚠ DD・最悪月も倍になる: 10年DD -26→-52万 / 最悪月 -12→-25万 / 26年最悪年 -32→-64万。
GOKUJO_SIZE       = 1_000_000   # 2026-11-21 本人「たまは1銘柄100万でいくよ」「100万に変えて」＝11/24分〜100万×1枠。旧: 1_500_000(2026-09-27 本人「縮小モードの間だけコードのサイズを150万に」＝9/24からの縮小モード(現金余力30万台)で本人が手で半分にしていた発注と配信株数をそろえる。
#   ★2026-10-28 本人「これでいく」＝150万で続行（旧メモ「9/30に余力55万以上なら300万へ戻す」は撤回）。旧: 3_000_000(9/21「ルール通り300万」)／1_500_000(9/19 R14)
#   2026-09-19 深夜 R15後 本人「1かな」＝勝ち乗せ復活（1銘柄は本玉150万＋乗せ150万＝最大300万・R14参考行: 10年+378万/PF1.69/最悪年+10/勝年10/10・12か月最悪-32万・-30万割れ起点2%）。
#   R15 B: 追加買いの中で正のエッジがあるのは勝ち乗せだけ（追加玉+0.28%/勝率56.9%・ナンピンは全型エッジなし）。制約内の最良は 2×150万(10年+475万/DD-52/12か月最悪-44万)だが現金50万では受け皿ぎりぎり
#   → 1×150万(10年+300万/DD-25/12か月最悪-23万・-30万割れ0%)で始め、現金余力100万到達で GOKUJO_MAX_SLOTS=2（ラダー: 10年+450万/最悪年+1）。
#   （旧: 9/19朝 200万＋同額乗せ=最大400万(a2 10年+534)・9/14 150万＋乗せ・9/5 300万。過去玉は台帳の size で保持）
GOKUJO_MAX_SLOTS  = 1           # 現金余力100万到達で 2 に切り替える（2枠目=別銘柄150万・R14 b: 2枠目は現金≥100万の時だけ=10年+450万/DD-52/最悪年+1）
# 2026-09-14 本人承認「初日引けの処分」: 保有1日目の終値が建値比 -GOKUJO_DAY1_CUT_PCT% 以下なら翌朝の寄りで処分（日中-3%の損切りは残す）。
# 26年(立花・_bt_buy_untested6_26y.py): 極上1×150万 PF1.24→1.30・+300→+352万・4分割すべて改善・最悪年-37→-34。
# 公式10年(J-Quants・決算除外/NOFILL/買残1.2): PF1.53→1.66・+256→+296万(+16%)・勝ち年10/10維持・勝率57.9→57.0。
# 機構=カット玉の損得はゼロ(持っても翌寄り処分でも-1.5%)。利得は1枠を1〜2日早く空けて次の候補(+0.24%/件)を取る回転。
# 極上(1枠)だけに適用。極み(3枠)は微差なので触らない。
GOKUJO_DAY1_CUT_PCT = 1.0
# 2026-09-14 本人承認「2日目の勝ち乗せ」: 保有1日目の終値が建値×(1+GOKUJO_ADDON_PCT%)より上なら、2日目の寄り成行で
# 同額(GOKUJO_ADDON_FRAC×玉サイズ)を追加。追加玉は本玉と同じ水準(損切/利確/RSI/期限)で同時に手仕舞い。
# 26年(立花・DAY1CUT土台): PF1.30→1.34・+352→+452万・4分割すべて改善・最悪年-34→-28。
# 公式10年(J-Quants): PF1.66→1.76・+296→+386万・勝ち年10/10。追加玉=該当22%・平均+0.34%・勝率58%・最悪-4.5%。
# 台帳: addon_open/addon_date/addon_size を記録し、決済時に addon_pnl_pct を書く。週次/月次は追加玉の円も合算。
GOKUJO_ADDON_PCT  = 1.0
# 2026-09-21 本玉を300万にしたので停止。本玉300万＋同額乗せ＝1銘柄600万となり、
# 本人の「買い300万」の枠を倍に超えてしまうため。乗せを戻すなら本玉を150万に戻すこと。
# （履歴: 2026-09-19 深夜に本人「1かな」で 1.0 に復活 → 同日夜は0.0で停止していた）
GOKUJO_ADDON_FRAC = 0.0   # 旧: 1.0
GOKUJO_PX_CAP     = 10_000                        # BTと同じ値がさカット（300万でも1万円超は買わない）
GOKUJO_VT5_MAX    = 1.09                          # 10年候補の下位20%分位（26年は1.1〜1.6が高原）
# 2026-09-21 R22: 上げ日/下げ日の出来高比（直近20日）が高い＝古典で言う「健全な押し目」の玉を外す。
# 26年候補のp75。26年+333→+469万 / PF1.28→1.47 / DD-88→-47 / 20年 玉勝率52.1→55.4%・勝ち年14→16/20。
# 閾値はp55〜p90の全域で改善（高原）なので±0.05程度のズレは効かない。None にすれば無効化。
# ⚠ 12ヶ月ローリングでマイナスが27ヶ月続いた期間がある（2020後半〜2022）。効かない時期で外さないこと。
GOKUJO_UPDN_MAX   = 1.091
GOKUJO_WEBHOOK_ENV = "DISCORD_WEBHOOK_GOKUJO_URL"

TIER_FILES = {
    "main":  ("today_signals.json",        "positions.json",        1_000_000, "大資金"),
    "mid":   ("today_signals_mid.json",    "positions_mid.json",      500_000, "中資金"),
    "small": ("today_signals_small.json",  "positions_small.json",    300_000, "小資金"),
    # 極上: 本番帳簿は無い（2要素目は存在しないファイル＝_live_closed が {} を返す）
    GOKUJO_KEY: (GOKUJO_SIG_FILE, "_no_live_ledger_gokujo.json", GOKUJO_SIZE, "極上"),
}


def max_slots(key: str) -> int:
    """同時保有の上限。極み=3枠・極上=1枠。"""
    return GOKUJO_MAX_SLOTS if key == GOKUJO_KEY else MAX_SLOTS


def ledger_path(key: str) -> str:
    return f"shadow_exit_{key}.json"


def load_ledger(key: str) -> list[dict]:
    p = ledger_path(key)
    if not os.path.exists(p):
        return []
    try:
        with open(p, encoding="utf-8") as f:
            return json.load(f)
    except Exception:
        return []


def save_ledger(key: str, rows: list[dict]) -> None:
    with open(ledger_path(key), "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=2)


def atr_pct_at(df: pd.DataFrame, upto: str) -> float | None:
    """シグナル日(=エントリー前日)までのデータで ATR(14)/終値×100 を返す。screener.calc_atr と同式。"""
    if df is None or df.empty:
        return None
    d = df[df.index.strftime("%Y-%m-%d") <= upto]
    if len(d) < ATR_PERIOD + 2:
        return None
    high, low, close = d["High"], d["Low"], d["Close"]
    pc = close.shift(1)
    tr = pd.concat([high - low, (high - pc).abs(), (low - pc).abs()], axis=1).max(axis=1)
    atr = float(tr.rolling(ATR_PERIOD).mean().iloc[-1])
    last = float(close.iloc[-1])
    if not (atr > 0) or not (last > 0):
        return None
    return round(atr / last * 100, 3)


def shadow_stop_pct(atr_pct: float | None) -> float:
    """買いの損切り幅%。

    2026-07-29: **ATR連動を取り下げて一律3.0%へ戻した**（USE_ATR_STOP=False）。
    採用時の検証は枠5・株数丸めなしで回っていたが、実運用の枠3・実株数で測り直すと逆転する:
        3枠（実運用）  一律-3% 年+23.5万・勝ち9/10  ／ ATR×2.0 年+17.6万・勝ち7/10
        5枠（検証時）  一律-3% 年+26.9万・勝ち8/10  ／ ATR×2.0 年+33.3万・勝ち8/10
    枠を1〜10で振るとATRの優劣が符号反転する（2勝ち/3負け/4勝ち/5勝ち/6負け…）＝面が高原でない。

    機構も判明した。ATRは損を減らしておらず、**決済の箱を移しているだけ**（10年・3枠×100万）:
        損切り     -771万 → -413万   +358万（改善）
        RSI/期限   +776万 → +345万   -431万（悪化）← 広い損切りで生き延びた負け玉が期限で沈む
        利確       +344万 → +342万     -2万
        寄りギャップ -114万 →  -97万    +17万
                                    ────────
                                       -58万  ← 実測差59万と一致
    さらに損切り幅の分布は最小2.00/中央4.44/最大6.00%で**92%が-3%より深い**＝
    「銘柄ごとに変える」建て付けだが実態はほぼ一律に広げているのと変わらない。

    復活させるなら USE_ATR_STOP=True に戻すだけ（ATR_MULT等の定数はそのまま残してある）。
    その場合は枠5以上で運用すること＝枠3では上記のとおり負ける。
    """
    if not USE_ATR_STOP or atr_pct is None:
        return LIVE_STOP
    return round(min(max(ATR_MULT * atr_pct, STOP_FLOOR), STOP_CEIL), 2)


def _prev_trading_row_date(df: pd.DataFrame, entry_date_str: str) -> str | None:
    """エントリー日の直前の営業日（＝シグナル日）を価格データから引く。"""
    d = df[df.index.strftime("%Y-%m-%d") < entry_date_str]
    return d.index[-1].strftime("%Y-%m-%d") if len(d) else None


KIWAMI_SIG_FILE = "today_signals_kiwami.json"   # 買残回転1.2で選定した極み専用シグナル（2026-08-02）


def short_sale_flags(ticker: str, entry_date_str: str) -> dict:
    """極上の記録専用（売買には使わない・2026-10-28 本人「記録して」）: 大口空売り残高報告(0.5%以上)が
    シグナル日の直近5日/7日(暦日)に「増えた」報告を含むか。10年BT(_gk1028/t_short.py)では該当玉を外すと
    10年+19〜43万だが、2026年と9〜10月の実配信では逆＝数か月記録して判定する。
    定義はBTと同じ: 公表日(DiscDate) が [シグナル日-N日, シグナル日) かつ ShrtPosToSO > PrevRptRatio。
    取れなければ {}（台帳・配信は止めない）。"""
    try:
        from datetime import datetime as _dt
        from zoneinfo import ZoneInfo
        from screener import _jquants_get, _jquants_id_token
        ent = pd.Timestamp(entry_date_str)
        run_d = pd.Timestamp(_dt.now(ZoneInfo("Asia/Tokyo")).date())
        sigd = run_d if run_d < ent else ent - pd.tseries.offsets.BDay(1)    # 前夜配信=実行日がシグナル日
        j = _jquants_get("/markets/short-sale-report", _jquants_id_token(), {"code": str(ticker)[:4]})
        k = [x for x in j if x != "pagination_key"]
        df = pd.DataFrame(j[k[0]]) if k else pd.DataFrame()
        out = {"ss_sigdate": sigd.strftime("%Y-%m-%d")}
        if df.empty:
            out.update(ss_inc5=False, ss_inc7=False, ss_n7=0)
            return out
        dd = pd.to_datetime(df["DiscDate"])
        up = pd.to_numeric(df["ShrtPosToSO"], errors="coerce") - pd.to_numeric(df["PrevRptRatio"], errors="coerce").fillna(0)
        for n in (5, 7):
            w = (dd < sigd) & (dd >= sigd - pd.Timedelta(days=n))
            out[f"ss_inc{n}"] = bool((up[w] > 0).any())
        out["ss_n7"] = int(((dd < sigd) & (dd >= sigd - pd.Timedelta(days=7))).sum())
        return out
    except Exception as e:  # noqa: BLE001
        print(f"[shadow] 空売り報告の記録スキップ {ticker}: {e}")
        return {}


def record_signals(key: str, today: date, all_data: dict) -> int:
    """本番が今朝採用したBUYシグナルを影台帳に取り込む（同一(ticker,signal_date)は再登録しない）。"""
    sig_file = TIER_FILES[key][0]
    # 極み(main)は買残回転1.2の専用ファイルを優先（2026-08-02・10年+194万→+311万の採用）。
    # 当日分が無ければ従来の today_signals.json へフォールバック＝移行期・障害時も取りこぼさない。
    # 2026-08-28: 中/小も極み選定を使う（本人指示）。値がさカットだけ資金別。
    # 極上は専用ファイルだけを読む（無い/古い日付なら当日は何も建てない＝極みへフォールバックしない）。
    if key != GOKUJO_KEY and os.path.exists(KIWAMI_SIG_FILE):
        try:
            with open(KIWAMI_SIG_FILE, encoding="utf-8") as f:
                _kp = json.load(f)
            if _kp.get("date") == today.strftime("%Y-%m-%d"):
                sig_file = KIWAMI_SIG_FILE
        except Exception as e:
            print(f"[shadow-{key}] 極みシグナル読込失敗({e}) → 通常版にフォールバック")
    if not os.path.exists(sig_file):
        return 0
    with open(sig_file, encoding="utf-8") as f:
        payload = json.load(f)
    if payload.get("date") != today.strftime("%Y-%m-%d"):
        return 0                                  # 今日のファイルでなければ何もしない

    rows = load_ledger(key)
    seen = {(r["ticker"], r["signal_date"]) for r in rows}
    # 極みは損切りが広い分だけ通常版より長く持つことがある。通常版が先に決済して同じ銘柄に
    # 再シグナルを出しても、極みがまだ保有中なら二重に建ててはいけない（実弾で回す以上、
    # 同一銘柄の重複建ては通常版と同じく禁止・2026-07-26）。
    still_open = {r["ticker"] for r in rows if r.get("status") in ("pending", "open")}
    slots_used = len(still_open)
    added = 0
    skipped: list[str] = []
    for s in payload.get("signals", []):
        if s.get("direction") != "BUY":           # SELLは対象外（年26件で検出力なし）
            continue
        tk = s["ticker"]
        sig_date = today.strftime("%Y-%m-%d")
        # 値がさカット（極みのみ・2026-08-24）: BT公式は1万円超を除外して測っている。
        # 本番のmax(100株)床は予算超過買い(10年-113.7万の実害)を作るのでBTに合わせて見送る。
        if (s.get("prev_close") or 0) > kiwami_px_cap(key):
            print(f"[shadow-{key}] {tk} は値がさ{s.get('prev_close'):,.0f}円>{kiwami_px_cap(key):,}円 → 1玉に収まらず見送り")
            continue
        if (tk, sig_date) in seen:
            continue
        if tk in still_open:
            print(f"[shadow-{key}] {tk} は極みで保有中 → 重複エントリーを回避")
            continue
        if slots_used >= max_slots(key):
            # 枠が埋まっている＝通常版には出るが極みでは建てない。見送った事実は配信に出す
            skipped.append(s.get("name", tk))
            print(f"[shadow-{key}] {tk} は枠満杯({max_slots(key)})のため見送り")
            continue
        slots_used += 1
        df = all_data.get(tk)
        atr = atr_pct_at(df, sig_date) if df is not None else None
        rows.append({
            "signal_date": sig_date,
            "entry_date":  sig_date,              # 当日寄り付きエントリー（本番と同じ）
            "ticker":      tk,
            "name":        s.get("name", tk),
            "size":        KIWAMI_SIZE if key == "main" else TIER_FILES[key][2],
            "prev_close":  s.get("prev_close", 0),
            "limit_price": s.get("limit_price"),
            "atr_pct":     atr,
            "stop_pct":    shadow_stop_pct(atr),
            "live_stop":   LIVE_STOP,
            "entry_open":  None,
            "status":      "pending",
            "hold_days":   0,
            "pnl_pct":     None,
            "exit_type":   None,
            "exit_date":   None,
            **(short_sale_flags(tk, sig_date) if key == GOKUJO_KEY else {}),
        })
        added += 1
    if added:
        save_ledger(key, rows)
    if skipped:
        with open(f"_shadow_skipped_{key}.json", "w", encoding="utf-8") as f:
            json.dump({"date": today.strftime("%Y-%m-%d"), "names": skipped},
                      f, ensure_ascii=False)
    return added


# ══════════════════════════════════════════════════════════════════════════
#  極みの売り台帳（2026-07-29新設）
#  通常版と入口は完全に同一（同じ today_sell_signals.json を読む）。違うのは
#    ①踏み上げ損切りが +4.0%（通常版+3.0%）・最大保有5日・RSI手仕舞い≤45（2026-09-22変更）
#    ②同時保有3枠まで（通常版は上限なし）
#  の2点だけ。通常版の positions_sell.json は読まないし書かない＝完全に独立。
# ══════════════════════════════════════════════════════════════════════════
def load_sell_ledger() -> list[dict]:
    if not os.path.exists(KIWAMI_SELL_LEDGER):
        return []
    try:
        with open(KIWAMI_SELL_LEDGER, encoding="utf-8") as f:
            rows = json.load(f)
        return rows if isinstance(rows, list) else []
    except Exception as e:
        print(f"[shadow-sell] 台帳読込失敗: {e} → 空で継続")
        return []


def save_sell_ledger(rows: list[dict]) -> None:
    with open(KIWAMI_SELL_LEDGER, "w", encoding="utf-8") as f:
        json.dump(rows, f, ensure_ascii=False, indent=2)


def record_sell_signals(today: date) -> int:
    """本番が今朝出したSELLシグナルを極みの売り台帳へ取り込む。
    SELLは寄指を使わない（tracker側もBUYのみNOFILL判定）ので翌寄り成行エントリー。"""
    if not os.path.exists(SELL_SIG_FILE):
        return 0
    with open(SELL_SIG_FILE, encoding="utf-8") as f:
        payload = json.load(f)
    today_str = today.strftime("%Y-%m-%d")
    if payload.get("date") != today_str:
        return 0

    rows = load_sell_ledger()
    seen = {(r["ticker"], r["signal_date"]) for r in rows}
    still_open = {r["ticker"] for r in rows if r.get("status") in ("pending", "open")}
    slots_used = len(still_open)
    added = 0
    skipped: list[str] = []
    for s in payload.get("signals", []):
        if s.get("direction") != "SELL":
            continue
        tk = s["ticker"]
        if (tk, today_str) in seen:
            continue
        if tk in still_open:
            print(f"[shadow-sell] {tk} は極みで保有中 → 重複エントリーを回避")
            continue
        if slots_used >= SELL_MAX_SLOTS:
            skipped.append(s.get("name", tk))
            print(f"[shadow-sell] {tk} は枠満杯({SELL_MAX_SLOTS})のため見送り")
            continue
        slots_used += 1
        rows.append({
            "signal_date": today_str,
            "entry_date":  today_str,          # 当日寄り付きエントリー（本番と同じ）
            "ticker":      tk,
            "name":        s.get("name", tk),
            "direction":   "SELL",
            "size":        KIWAMI_SIZE,
            "prev_close":  s.get("prev_close", 0),
            "stop_pct":    SELL_STOP_PCT,
            "live_stop":   LIVE_STOP,
            "entry_open":  None,
            "status":      "pending",
            "hold_days":   0,
            "pnl_pct":     None,
            "exit_type":   None,
            "exit_date":   None,
        })
        added += 1
    if added:
        save_sell_ledger(rows)
    if skipped:
        with open("_shadow_skipped_sell.json", "w", encoding="utf-8") as f:
            json.dump({"date": today_str, "names": skipped}, f, ensure_ascii=False)
    return added


def advance_sell(rows: list[dict], today: date, all_data: dict) -> int:
    """極みの売り台帳をその場で進める（保存はしない）。tracker.update_positions の
    SELL分岐と同じ判定順・同じ約定前提で、踏み上げ損切り幅だけ stop_pct を使う。
    週次はdeepcopyに対してこれを呼ぶ＝帳簿を汚さずに当日引けまで反映できる。"""
    from screener import calc_rsi
    _decisions = close_decisions._load()

    today_str = today.strftime("%Y-%m-%d")
    closed = 0
    for pos in rows:
        if pos.get("status") in ("closed", "expired"):
            continue
        df = all_data.get(pos["ticker"])
        if df is None or df.empty:
            continue
        entry_date_str = pos["entry_date"]

        if pos["status"] == "pending":
            # エントリー日が未来なら建てない。all_data に将来の足が混ざっていても
            # 「まだ約定していない玉」を勝手に建玉化しないための防御
            # （entry_date == today は正常＝当日寄りエントリー。週次のドライランで通る）。
            if entry_date_str > today_str:
                continue
            er = df[df.index.strftime("%Y-%m-%d") == entry_date_str]
            if er.empty:
                continue                       # まだエントリー日が来ていない
            # SELLは寄指を使わない＝NOFILL判定は無し（tracker側もBUYのみ）
            pos.update(entry_open=float(er["Open"].iloc[0]), status="open", hold_days=0)

        eo = pos.get("entry_open")
        if not eo or eo <= 0:
            continue
        stop_price = eo * (1 + pos["stop_pct"] / 100)      # 空売りなので上が損切り
        tp_price   = eo * (1 - TAKE_PROFIT / 100)

        post = df[(df.index.strftime("%Y-%m-%d") >= entry_date_str) &
                  (df.index.strftime("%Y-%m-%d") < today_str)]
        pos["hold_days"] = 0
        for dt_idx, row in post.iterrows():
            pos["hold_days"] += 1
            d_str = dt_idx.strftime("%Y-%m-%d")
            hi, lo, cl = float(row["High"]), float(row["Low"]), float(row["Close"])
            op = float(row["Open"]) if "Open" in row and row["Open"] == row["Open"] else 0.0
            # 2日目以降に寄りで損切/利確ラインを飛び越えたら寄り値で約定（OCOは寄りで執行される）。
            # 2026-10-04: 従来は固定%で記帳しており、窓を開けて利確を超えた16玉(実際平均+7.35%)を+5%で
            # 数えていた＝台帳が実際より低く出ていた（26年 台帳式+89万 vs 実約定+120万）。BT(replay)と同じ扱い。
            if d_str > entry_date_str and op > 0 and (op >= stop_price or op <= tp_price):
                pos.update(pnl_pct=round((eo - op) / eo * 100, 3),
                           exit_type="STOP" if op >= stop_price else "TP",
                           exit_date=d_str, status="closed")
                closed += 1
                break
            if hi >= stop_price:                                  # STOP優先（本番と同順）
                pos.update(pnl_pct=-pos["stop_pct"], exit_type="STOP",
                           exit_date=d_str, status="closed")
                closed += 1
                break
            if lo <= tp_price:
                pos.update(pnl_pct=+TAKE_PROFIT, exit_type="TP",
                           exit_date=d_str, status="closed")
                closed += 1
                break
            rsi_now = calc_rsi(df[df.index <= dt_idx]["Close"].dropna())
            rsi_exit = rsi_now is not None and rsi_now <= SELL_RSI_EXIT   # 2026-09-22 50→45
            rsi_exit = close_decisions.apply(rsi_exit, d_str, "kiwami", "SELL",
                                             pos["ticker"], _decisions)   # 14:55判定優先
            if rsi_exit or pos["hold_days"] >= SELL_MAX_HOLD:              # 2026-09-22 3→5日
                pos.update(pnl_pct=round((eo - cl) / eo * 100, 3),
                           exit_type="RSI" if rsi_exit else "MAXHOLD",
                           exit_date=d_str, status="closed")
                closed += 1
                break
    return closed


def update_sell_ledger(today: date, all_data: dict) -> int:
    rows = load_sell_ledger()
    closed = advance_sell(rows, today, all_data)
    save_sell_ledger(rows)
    return closed


def update_ledger(key: str, today: date, all_data: dict) -> tuple[int, int]:
    """極み台帳の未決済を前日までのデータで進めて保存する。戻り値=(決済数, 失効数)。"""
    rows = load_ledger(key)
    # 14:55判定(close_decisions)の記録キーは階層別（2026-09-03監査: 大/中/小が同じキーを上書きしていた）
    closed, expired = advance(rows, today, all_data, scope=decision_scope(key))
    save_ledger(key, rows)
    return closed, expired


def decision_scope(key: str) -> str:
    """close_decisions の scope。大="kiwami"（従来互換）・中/小="kiwami_mid"/"kiwami_small"。"""
    return "kiwami" if key == "main" else f"kiwami_{key}"


def advance(rows: list[dict], today: date, all_data: dict, scope: str = "kiwami") -> tuple[int, int]:
    """渡された台帳リストをその場で進める（保存はしない）。tracker.update_positions と
    同じ判定順・同じ約定前提で、損切り幅だけ銘柄ごとの stop_pct を使う。
    週次レポートは deepcopy に対してこれを呼ぶ＝帳簿を汚さずに当日引けまで反映できる
    （report._send_weekly_reports のドライランと同じ手口）。"""
    from screener import calc_rsi
    _decisions = close_decisions._load()

    today_str = today.strftime("%Y-%m-%d")
    closed = expired = 0

    for pos in rows:
        if pos["status"] in ("closed", "expired"):
            continue
        df = all_data.get(pos["ticker"])
        if df is None or df.empty:
            continue
        entry_date_str = pos["entry_date"]

        if pos["status"] == "pending":
            er = df[df.index.strftime("%Y-%m-%d") == entry_date_str]
            if er.empty:
                continue                          # まだエントリー日が来ていない
            eo = float(er["Open"].iloc[0])
            lp = pos.get("limit_price")
            if lp and eo > lp:                    # 寄指不成立（本番と同じ扱い）
                pos.update(entry_open=eo, status="expired", exit_type="NOFILL",
                           exit_date=entry_date_str)
                expired += 1
                continue
            pos.update(entry_open=eo, status="open", hold_days=0)

        eo = pos["entry_open"]
        if not eo or eo <= 0:
            continue
        # 保有中の分割/併合: 日足は調整済み・台帳の建値は生の値段 → 建値を今の基準にそろえて判定（損益率は不変・2026-10-28 日本ハム）
        eo = split_guard.adjusted_entry(df, entry_date_str, eo)
        stop_price = eo * (1 - pos["stop_pct"] / 100)
        tp_price   = eo * (1 + TAKE_PROFIT / 100)

        post = df[(df.index.strftime("%Y-%m-%d") >= entry_date_str) &
                  (df.index.strftime("%Y-%m-%d") < today_str)]
        pos["hold_days"] = 0
        day1_cut = False          # 極上: 初日引け≤-1%で立つ → 翌営業日の寄りで処分（2026-09-14）
        prev_close = None
        is_gokujo = scope == f"kiwami_{GOKUJO_KEY}"
        for dt_idx, row in post.iterrows():
            pos["hold_days"] += 1
            d_str = dt_idx.strftime("%Y-%m-%d")
            lo, hi, cl = float(row["Low"]), float(row["High"]), float(row["Close"])
            op = float(row["Open"]) if row.get("Open") == row.get("Open") else None   # NaN→None
            if day1_cut and op and op > 0:                         # 翌朝の寄り成行（OCOより先・寄りで決着）
                pos.update(pnl_pct=round((op - eo) / eo * 100, 3), exit_type="DAY1CUT",
                           exit_date=d_str, status="closed")
                closed += 1
                break
            # 極上だけ: 初日終値が建値×(1+1%)より上 → 2日目の寄り成行で同額追加（2026-09-14 本人承認・勝ち乗せ）
            if (is_gokujo and GOKUJO_ADDON_FRAC > 0 and pos["hold_days"] == 2 and prev_close is not None and op and op > 0
                    and prev_close > eo * (1 + GOKUJO_ADDON_PCT / 100)):
                pos["addon_open"] = op
                pos["addon_date"] = d_str
                pos["addon_size"] = round((pos.get("size") or GOKUJO_SIZE) * GOKUJO_ADDON_FRAC)
            prev_close = cl
            # 2026-09-03監査: 翌日以降に寄りで水準を飛び越えた玉は逆指値が寄り値で約定する。帳簿の pnl_pct は
            # BTと同じ「水準ちょうど」のまま（パリティ維持）、実約定見込みだけ gap_pnl_pct に併記する。
            gap_dn = gap_up = None
            if pos["hold_days"] > 1 and op and op > 0:
                if op < stop_price: gap_dn = round((op - eo) / eo * 100, 3)
                elif op > tp_price: gap_up = round((op - eo) / eo * 100, 3)
            if lo <= stop_price:                                  # STOP優先（本番と同順）
                pos.update(pnl_pct=-pos["stop_pct"], exit_type="STOP",
                           exit_date=d_str, status="closed", gap_pnl_pct=gap_dn)
                closed += 1
                break
            if hi >= tp_price:
                pos.update(pnl_pct=+TAKE_PROFIT, exit_type="TP", gap_pnl_pct=gap_up,
                           exit_date=d_str, status="closed")
                closed += 1
                break
            rsi_now = calc_rsi(df[df.index <= dt_idx]["Close"].dropna())
            rsi_exit = rsi_now is not None and rsi_now >= 50
            rsi_exit = close_decisions.apply(rsi_exit, d_str, scope, "BUY",
                                             pos["ticker"], _decisions)   # 14:55判定優先
            if rsi_exit or pos["hold_days"] >= MAX_HOLD:
                pos.update(pnl_pct=round((cl - eo) / eo * 100, 3),
                           exit_type="RSI" if rsi_exit else "MAXHOLD",
                           exit_date=d_str, status="closed")
                closed += 1
                break
            # 極上だけ: 初日の引けが建値比 -GOKUJO_DAY1_CUT_PCT% 以下 → 翌営業日の寄りで処分（2026-09-14 本人承認）
            if is_gokujo and pos["hold_days"] == 1 and cl <= eo * (1 - GOKUJO_DAY1_CUT_PCT / 100):
                day1_cut = True
                pos["day1_cut_pending"] = True    # 15時通知/翌朝の目印（決済時に残っていても無害）
        # 勝ち乗せの追加玉: 本玉の決済価格(帳簿はBT水準パリティ=建値×(1+pnl_pct))で同時に手仕舞い
        if pos.get("addon_open") and pos.get("status") == "closed" and pos.get("pnl_pct") is not None:
            xp = eo * (1 + pos["pnl_pct"] / 100)
            pos["addon_pnl_pct"] = round((xp - pos["addon_open"]) / pos["addon_open"] * 100, 3)

    return closed, expired


def run_shadow(tiers, today: date, get_data) -> bool:
    """main.py 末尾から呼ぶ唯一の入口。例外は呼び出し側で握り潰される前提。
    戻り値=Discord送信が全部通ったか（False なら main.py が kiwami_sent.json で再送を予約する・2026-09-03監査）。"""
    global _POST_FAILED
    _POST_FAILED = False
    keys = [t["key"] for t in tiers if t["key"] in TIER_FILES]
    if not keys:
        return
    if GOKUJO_KEY not in keys:       # 極上は TIERS に無い（通常版の階層ではない）ので常に足す
        keys.append(GOKUJO_KEY)
    if not any(os.path.exists(TIER_FILES[k][0]) or load_ledger(k) for k in keys):
        return
    all_data = get_data() if callable(get_data) else get_data
    if not all_data:
        # 2026-09-09 監査: ここで黙って抜けると kiwami_sent.json が前日のまま残り、翌朝の保険ランは
        # 「送信済み」で全部スキップ＝その日の極み/極上が台帳にも配信にも永久に載らない。
        # マーカーを sent=False(台帳未処理)で残し、main.py の保険ランが run_shadow をやり直す。
        print("[shadow] 価格データなし → スキップ（kiwami_sent.json に未処理を記録）")
        write_sent_marker(today, False, ledger_done=False)
        return False
    for k in keys:
        c, e = update_ledger(k, today, all_data)
        a = record_signals(k, today, all_data)
        print(f"[shadow-{TIER_FILES[k][3]}] 新規{a}件 / 影決済{c}件 / 影失効{e}件")

    # 極みの売り台帳（2026-07-29新設・損切り+2.5%／3枠）。買いと同じく更新→記帳の順。
    # ここが落ちても買いの台帳は上で保存済み＝独立。
    try:
        sc = update_sell_ledger(today, all_data)
        sa = record_sell_signals(today)
        print(f"[shadow-売り] 新規{sa}件 / 決済{sc}件")
    except Exception as e:
        print(f"[shadow] 極み売り台帳の更新スキップ（買いと通常版に影響なし）: {e}")

    # 専用チャンネルへの配信。ここが失敗しても台帳は既に保存済みで、本番配信にも影響しない。
    # 2026-09-09: 失敗した ch だけを kiwami_sent.json に残し、再送はその ch に限る（1ch の失敗で
    # 7ch 全部を二重投稿しない）。
    failed = _post_signals(today)
    signals_ok = not failed            # 再送の対象は買い/売りシグナルだけ。月次の失敗で再送はしない（2026-09-04）
    try:
        from main import is_month_first_trading_day
        if is_month_first_trading_day(today):    # 月初営業日だけ（通常版と同じタイミング）
            monthly_report(today)
    except Exception as e:
        print(f"[shadow] 極み月次の配信スキップ（通常版に影響なし）: {e}")
    write_sent_marker(today, signals_ok, failed=failed)
    return signals_ok


def _post_signals(today: date, only: set[str] | None = None) -> list[str]:
    """極み買い(大/中/小/極上)＋極み売り(大/中/小)を送り、失敗した ch の一覧("buy:main" 等)を返す。
    only を渡すとその ch だけ送る（再送用）。送信前の例外も未達として数える（2026-09-04）。"""
    global _POST_FAILED
    failed: list[str] = []
    for _k in BUY_NOTIFY_KEYS:       # 極み・買い（大/中/小・2026-08-28から3階層）＋極上（2026-09-05）
        tag = f"buy:{_k}"
        if only is not None and tag not in only:
            continue
        _POST_FAILED = False
        try:
            send_discord(today, _k)
        except Exception as e:
            _POST_FAILED = True      # 送る前に落ちた＝未達（2026-09-04）
            print(f"[shadow-{_k}] 極み買いの配信スキップ（台帳は保存済み・通常版に影響なし）: {e}")
        if _POST_FAILED:
            failed.append(tag)
    for _k in NOTIFY_KEYS:           # 極み・売り（大/中/小・2026-08-28から3階層）
        tag = f"sell:{_k}"
        if only is not None and tag not in only:
            continue
        _POST_FAILED = False
        try:
            send_discord_sell(today, _k)
        except Exception as e:
            _POST_FAILED = True
            print(f"[shadow-{_k}] 極み売りの配信スキップ（通常版に影響なし）: {e}")
        if _POST_FAILED:
            failed.append(tag)
    _POST_FAILED = bool(failed)
    return failed


def write_sent_marker(today: date, sent: bool, failed: list[str] | None = None,
                      ledger_done: bool = True) -> None:
    """極み配信の成否を kiwami_sent.json に残す（2026-09-03 監査: ガードは送信前に書かれるため、
    Discord側の障害で配信が消えると保険ランが全部スキップしていた）。
    2026-09-09: failed=未達の ch 一覧（再送はこの ch だけ）・ledger_done=False は台帳処理自体が
    未了（価格データ無し等）＝保険ランは配信だけでなく run_shadow をやり直す。"""
    try:
        with open(KIWAMI_SENT_FILE, "w", encoding="utf-8") as f:
            json.dump({"date": today.strftime("%Y-%m-%d"), "sent": bool(sent),
                       "failed": sorted(failed or []), "ledger_done": bool(ledger_done)},
                      f, ensure_ascii=False)
        if not sent:
            print(f"[shadow] ⚠️ 極み配信が失敗 → {KIWAMI_SENT_FILE} に sent=False"
                  f"（次の保険ランが{'極みだけ再送' if ledger_done else '台帳更新から再実行'}）")
    except Exception as e:
        print(f"[shadow] 送信マーカー書込失敗: {e}")


def marker_state(today: date) -> str:
    """kiwami_sent.json と today の関係。
    "ok"     = 当日分を送信済み（何もしない）
    "resend" = 当日分の台帳は処理済みだが配信が未達（failed の ch だけ再送）
    "full"   = 当日分の台帳処理が走っていない（マーカー無し／前日のまま／ledger_done=False）
               → 2026-09-09 監査: run_shadow が送信前に例外で抜けた夜はこの状態になり、
                 旧 needs_resend(date==today and not sent) では拾えず極み/極上が永久に欠落した。"""
    today_str = today.strftime("%Y-%m-%d")
    if not os.path.exists(KIWAMI_SENT_FILE):
        return "full"
    try:
        with open(KIWAMI_SENT_FILE, encoding="utf-8") as f:
            m = json.load(f)
    except Exception:
        return "full"
    if m.get("date") != today_str or not m.get("ledger_done", True):
        return "full"
    return "ok" if m.get("sent", True) else "resend"


def needs_resend(today: date) -> bool:
    """送信済みガードが立っているのに極みの当日処理が終わっていない日か（resend / full の両方）。"""
    return marker_state(today) != "ok"


def resend_only(today: date) -> bool:
    """台帳は触らず、当日分の極み買い/売りを再送するだけ（保険ランのフォールバック）。
    kiwami_sent.json に failed の一覧があればその ch だけ、無ければ全 ch。"""
    only: set[str] | None = None
    try:
        with open(KIWAMI_SENT_FILE, encoding="utf-8") as f:
            _m = json.load(f)
        if _m.get("date") == today.strftime("%Y-%m-%d") and _m.get("failed"):
            only = set(_m["failed"])
    except Exception:
        pass
    failed = _post_signals(today, only)
    write_sent_marker(today, not failed, failed=failed)
    return not failed


# ────────────────────────────── レポート ──────────────────────────────
def _live_closed(key: str) -> dict:
    """本番帳簿の決済済みを {(ticker, signal_date): pos} で返す。"""
    path = TIER_FILES[key][1]
    if not os.path.exists(path):
        return {}
    with open(path, encoding="utf-8") as f:
        rows = json.load(f)
    return {(p["ticker"], p["signal_date"]): p for p in rows
            if p.get("direction", "BUY") == "BUY" and p["status"] in ("closed", "expired")}


def _pairs(key: str) -> list[tuple]:
    """影と本番の両方で決着した玉を突き合わせて [(影row, 本番row, 本番%, 影%)] を返す。"""
    rows = load_ledger(key)
    if not rows:
        return []
    live = _live_closed(key)
    out = []
    for r in rows:
        lp = live.get((r["ticker"], r["signal_date"]))
        if lp is None or r["status"] not in ("closed", "expired"):
            continue
        lv = 0.0 if lp["status"] == "expired" else (lp.get("pnl_pct") or 0.0)
        sv = 0.0 if r["status"] == "expired" else (r.get("pnl_pct") or 0.0)
        out.append((r, lp, lv, sv))
    return out


def report() -> None:
    print("=" * 96)
    print("出口ボラ正規化 紙並走レポート  ─ 本番(一律-3%) vs 影(ATR%×2.0・下限2.0%)")
    print("  ※記録は本番が実際に採用した玉のみ。銘柄選定の違い(枠の空き方)は含まない＝出口単独の効果")
    print("=" * 96)
    grand = 0.0
    for key, (_, _, size, label) in TIER_FILES.items():
        rows = load_ledger(key)
        if not rows:
            continue
        pairs = _pairs(key)
        openn = sum(1 for r in rows if r["status"] in ("pending", "open"))
        if not pairs:
            print(f"\n  ---- {label} ---- 突き合わせ可能な決済 0件 / 影で保有中 {openn}件")
            continue
        dl = sum(p[2] for p in pairs) / 100 * size
        dsh = sum(p[3] for p in pairs) / 100 * size
        grand += dsh - dl
        print(f"\n  ---- {label}（1件{size//10_000}万）----")
        print(f"    決済 {len(pairs)}件 / 影で保有中 {openn}件")
        print(f"    本番 {sum(p[2] for p in pairs):+7.2f}% = {dl/10_000:+7.2f}万 "
              f"（勝率{sum(1 for p in pairs if p[2] > 0)/len(pairs)*100:4.1f}%）")
        print(f"    影   {sum(p[3] for p in pairs):+7.2f}% = {dsh/10_000:+7.2f}万 "
              f"（勝率{sum(1 for p in pairs if p[3] > 0)/len(pairs)*100:4.1f}%）")
        print(f"    差   {dsh/10_000 - dl/10_000:+7.2f}万")
        diff = sorted([p for p in pairs if abs(p[3] - p[2]) > 0.01],
                      key=lambda p: p[3] - p[2], reverse=True)
        if diff:
            print(f"    判定が割れた玉 {len(diff)}件:")
            for r, lp, lv, sv in diff[:10]:
                print(f"      {r['signal_date']} {r['name'][:14]:<14s} 影の損切り幅{r['stop_pct']:.1f}% | "
                      f"本番 {lv:+6.2f}%({lp.get('exit_type')}) → 影 {sv:+6.2f}%({r['exit_type']}) "
                      f"差{(sv-lv)/100*size/10_000:+.2f}万")
    print(f"\n  === 3階層合計の差: {grand/10_000:+.2f}万 ===")
    print("  ※判断は数ヶ月ぶん貯めてから。10年BTの根拠は memory/project_trading_signal.md 参照")


# ────────────────────────── Discord配信（専用チャンネル）──────────────────────────
# 本番チャンネルとは別のwebhookにだけ送る。ここが落ちても本番配信には一切影響しない
# （run_shadow 内で try/except、さらに main.py 側でも try/except に包まれている）。
# ── 「売買シグナル極み」＝本人専用の改善先行版（2026-07-26 命名）─────────────
#  極み  : 検証を通った改善を先に入れる本人専用版。買い=ATR連動の損切り／売り=通常と同一
#          （SELLのATR連動は2026-07-26に10年検証でt=-0.19＝効果ゼロと確定したため入れない）。
#  通常  : 友達用の安定版。従来のチャンネルへ従来のまま配信（この配信は一切変更しない）。
SHADOW_WEBHOOK_ENV = "DISCORD_WEBHOOK_SHADOW_URL"           # 極み・買い（大資金）
# 中/小資金の極み買い（2026-08-28 本人「中小資金も極みシグナルと同じようにして」）
SHADOW_TIER_WEBHOOK_ENV = {
    "main":  SHADOW_WEBHOOK_ENV,
    # 2026-09-21 本人「中と小は誰も見てない・裏で紙だけ」→ 存在しないenv名にして配信だけ止める。
    # ※ dictから消すと .get(key, SHADOW_WEBHOOK_ENV) で大資金chへ誤爆するので消してはいけない。
    "mid":   "_DISABLED_SHADOW_MID",
    "small": "_DISABLED_SHADOW_SMALL",
    GOKUJO_KEY: GOKUJO_WEBHOOK_ENV,          # 極上・買い（2026-09-05・本人専用ch）
}
# 2026-09-21 本人「極みにも極上を流してあげて」: 極み"買い"を廃止したので（26年PF1.00・年利0.2%・
# DSR0.02＝試行10回でもノイズで説明できる水準／極上は26年PF1.47・DSR0.997）、
# 極み買いのch(大/中/小)が無音にならないよう、極上の配信を同じ内容でミラーする。
# ⚠ 極上は「1枠×150万」の単一ルール。極み買いのような資金別サイズ(大100/中50/小30万)は無い。
#    株数は150万基準のままなので、ミラー側には注記を1枚足して誤解を防ぐ（_GOKUJO_MIRROR_NOTE）。
# ⚠ ミラーの送信失敗が本体の再送ガード(_POST_FAILED)を立てないようにする。立てると main.py が
#    「未送信」と誤認して全体を再送し、極上ch側が二重投稿になる。
GOKUJO_MIRROR_ENV = ()   # 2026-09-27 極み廃止でミラーも止めた（9/21〜9/27は ("DISCORD_WEBHOOK_SHADOW_URL",) ＝大資金chへ）
# 2026-09-27 本人「売買シグナル極みは廃止でいいよ・極上だけでいいや」→ 極みのch（DISCORD_WEBHOOK_SHADOW_*＝
# 買い/売り/週次/月次・大中小）への送信を _shadow_post の入口で全部止める。極上（DISCORD_WEBHOOK_GOKUJO_URL）の
# 配信・週次・月次（極上の分だけ極上chへ）・台帳の記録（紙）はそのまま。戻すなら False に（ミラーは上を戻す）。
KIWAMI_DELIVERY_OFF = True


def _is_kiwami_env(env: str) -> bool:
    return str(env).startswith("DISCORD_WEBHOOK_SHADOW")
_GOKUJO_MIRROR_NOTE = {
    "description": ("ℹ️ これは**極上**（1枠×150万）の配信です。2026-09-21 に極み（買い）を廃止し、"
                    "買いは極上へ一本化しました。**株数は150万基準**なので、資金に応じて調整してください。"),
    "color": 0x95A5A6,
}

SHADOW_SELL_WEBHOOK_ENV = "DISCORD_WEBHOOK_SHADOW_SELL_URL" # 極み・売り（大資金）
# 中/小資金の極み売り（2026-08-28 本人「売りもチャンネルを統合」）。台帳(kiwami_sell.json)は1本のまま、
# 配信だけ資金別に株数を付けて各chへ。
SHADOW_SELL_TIER_WEBHOOK_ENV = {
    "main":  SHADOW_SELL_WEBHOOK_ENV,
    "mid":   "_DISABLED_SHADOW_SELL_MID",     # 2026-09-21 中/小は紙だけ（配信停止）
    "small": "_DISABLED_SHADOW_SELL_SMALL",
}
# 週次/月次レポートの専用チャンネル（2026-08-09 本人がwebhook新設・secretsに登録済み）。
# 未設定なら従来どおり買いチャンネルへフォールバック（ローカル等でも壊れない）。
SHADOW_WEEKLY_WEBHOOK_ENV  = "DISCORD_WEBHOOK_SHADOW_WEEKLY_URL"
SHADOW_MONTHLY_WEBHOOK_ENV = "DISCORD_WEBHOOK_SHADOW_MONTHLY_URL"


def _report_env(preferred: str) -> str:
    """専用webhookが設定されていればそれを、無ければ買いチャンネルを使う。"""
    return preferred if os.getenv(preferred, "").strip() else SHADOW_WEBHOOK_ENV
# 配信する階層（2026-07-26 本人指示「資金は大のみ」）。台帳は3階層とも記録し続けるので、
# 後から中/小を出したくなったらこのタプルに足すだけで過去分ごと表示できる。
NOTIFY_KEYS = ("main", "mid", "small")   # 2026-08-28 中/小も極み配信（売り配信はこの3階層）
BUY_NOTIFY_KEYS = NOTIFY_KEYS + (GOKUJO_KEY,)   # 買い配信・月次だけ極上を足す（売りは極上に無い・2026-09-05）
_POST_FAILED = False                     # 2026-09-03 監査: Discord送信失敗をrun_shadowへ伝える
KIWAMI_SENT_FILE = "kiwami_sent.json"    # {"date","sent"}: sent=False なら保険ランが極みだけ再送する
_COLOR_BUY, _COLOR_WIN, _COLOR_LOSE, _COLOR_INFO = 0x9B59B6, 0x2ECC71, 0xE74C3C, 0x95A5A6


# 2026-10-04 本人「売りスイングも配信 大資金だけ」→ 極み廃止(KIWAMI_DELIVERY_OFF)中でも、大資金の売り
# （DISCORD_WEBHOOK_SHADOW_SELL_URL 宛て＝前夜の売りシグナル・15時の売り判定・売り週次）だけは
# Secret DISCORD_WEBHOOK_SWING_SELL_URLS（カンマ区切り）へ送る。旧SHADOW_SELL_URLのwebhookは削除済み(10015)。
# 中/小の売り・極み買いは止めたまま。Secret未設定なら従来どおり送らない。
SWING_SELL_ENV = "DISCORD_WEBHOOK_SWING_SELL_URLS"
# 2026-10-31 本人「売りスイングは廃止・売りフェードと極上だけでええやろ」→ 売りスイング(大)の配信も停止。
# True なら swing_sell_urls() が空を返す＝shadow_exit(前夜・週次)/kiwami_close(15時) の送信が全部止まり、
# 極み廃止(KIWAMI_DELIVERY_OFF)と同じ「送らない・失敗扱いにしない」経路へ落ちる。台帳 kiwami_sell.json の記帳は続く。
# 26年BT +121万(100万×3枠・年4.7万)のうち+70万が2022年以降・入口48通り/出口500セルで現行超えなし＝伸びしろなし。
SWING_SELL_DELIVERY_OFF = True


def swing_sell_urls() -> list[str]:
    if SWING_SELL_DELIVERY_OFF:
        return []
    return [u.strip() for u in os.getenv(SWING_SELL_ENV, "").split(",") if u.strip()]


def post_swing_sell(embeds: list[dict], tag: str = "shadow") -> bool:
    """売りスイング(大)の送信。1か所でも届けばTrue（全滅だけFalse）。例外は投げない。"""
    import requests
    verify = os.getenv("DISCORD_VERIFY_SSL", "true").lower() != "false"
    sent = 0
    urls = swing_sell_urls()
    for url in urls:
        for attempt, wait in enumerate((0, 2, 4)):
            if wait:
                import time
                time.sleep(wait)
            try:
                r = requests.post(url, json={"embeds": embeds}, timeout=10, verify=verify)
                if r.status_code in (200, 204):
                    sent += 1
                    break
                print(f"[{tag}] 売りスイング HTTP {r.status_code} {r.text[:150]}（試行{attempt + 1}）")
            except Exception as e:
                print(f"[{tag}] 売りスイング 送信失敗: {e}（試行{attempt + 1}）")
    print(f"[{tag}] 売りスイング(大)を {sent}/{len(urls)} 件送信")
    return sent > 0


def _shadow_post(embeds: list[dict], env: str = SHADOW_WEBHOOK_ENV) -> bool:
    """極みチャンネルへ送信。未設定/失敗でも例外を投げない（戻り値で成否だけ返す）。"""
    import requests
    global _POST_FAILED

    if KIWAMI_DELIVERY_OFF and env == SHADOW_SELL_WEBHOOK_ENV and swing_sell_urls():
        sent = post_swing_sell(embeds)                    # 売りスイング(大)だけ再開（2026-10-04）
        if not sent:
            _POST_FAILED = True                           # 未達＝sell:main だけ再送される
        return sent
    if KIWAMI_DELIVERY_OFF and _is_kiwami_env(env):     # 極みは廃止（2026-09-27）＝送らない・失敗扱いにもしない（再送を誘発しない）
        print(f"[shadow] {env} は極み廃止(2026-09-27)で送らない（台帳の記録は継続）")
        return False
    if GOKUJO_MAIN_CH_OFF and env == GOKUJO_WEBHOOK_ENV:  # 極上は追加先だけへ（2026-12-16）
        if not os.getenv(GOKUJO_EXTRA_ENV, "").strip():
            print(f"[shadow] {GOKUJO_EXTRA_ENV} 未設定 → 配信スキップ（台帳の記録は継続）")
            return False
        sent = gokujo_extra_post(embeds) > 0
        if not sent:
            _POST_FAILED = True                           # 追加先が唯一の宛先＝全滅なら未達（保険ランが再送する）
        return sent
    url = os.getenv(env, "").strip()
    if not url:
        print(f"[shadow] {env} 未設定 → 配信スキップ（台帳の記録は継続）")
        return False
    verify = os.getenv("DISCORD_VERIFY_SSL", "true").lower() != "false"
    for attempt, wait in enumerate((0, 2, 4)):
        if wait:
            import time
            time.sleep(wait)
        try:
            r = requests.post(url, json={"embeds": embeds}, timeout=10, verify=verify)
            if r.status_code in (200, 204):
                if env == GOKUJO_WEBHOOK_ENV:
                    gokujo_extra_post(embeds)
                return True
            print(f"[shadow] Discord HTTP {r.status_code} {r.text[:150]}（試行{attempt + 1}）")
        except Exception as e:
            print(f"[shadow] Discord送信失敗: {e}（試行{attempt + 1}）")
    _POST_FAILED = True   # 3回とも失敗＝main.py が送信済みガードを立てないようにする（2026-09-03監査）
    return False


# 2026-10-03 本人「売買シグナルスイング銘柄極上 ここにも配信して」「友達も極上がいいって・全く同じ内容で」:
# 極上chへの送信が成功した時だけ、Secret DISCORD_WEBHOOK_GOKUJO_EXTRA_URLS（カンマ区切り複数可）へ同じembedを転送。
# 失敗しても _POST_FAILED は立てない（本体の再送ランで極上chが二重投稿になるのを防ぐ）。
GOKUJO_EXTRA_ENV = "DISCORD_WEBHOOK_GOKUJO_EXTRA_URLS"
# 2026-12-16 本人「ここに配信だけいらない ほかに配信してるもんね」（ここ＝BB売りch＝12/3から GOKUJO_URL が指している先）
# → 極上（前夜・15時の判定・週次・月次）は GOKUJO_URL へ送らず、上の追加先だけへ送る。Secret は消さない
# （消すと「本体が成功した時だけ転送」の作りで追加先まで止まるため、送る側で外す）。戻すなら False に。
GOKUJO_MAIN_CH_OFF = True


def gokujo_extra_post(embeds: list[dict], tag: str = "shadow") -> int:
    """極上の配信を追加先へそのまま転送する。戻り値=送れた件数（未設定なら0）。例外は投げない。"""
    urls = [u.strip() for u in os.getenv(GOKUJO_EXTRA_ENV, "").split(",") if u.strip()]
    if not urls:
        return 0
    import requests
    verify = os.getenv("DISCORD_VERIFY_SSL", "true").lower() != "false"
    sent = 0
    for url in urls:
        for attempt, wait in enumerate((0, 2)):
            if wait:
                import time
                time.sleep(wait)
            try:
                r = requests.post(url, json={"embeds": embeds}, timeout=10, verify=verify)
                if r.status_code in (200, 204):
                    sent += 1
                    break
                print(f"[{tag}] 極上追加先 HTTP {r.status_code} {r.text[:150]}（試行{attempt + 1}）")
            except Exception as e:
                print(f"[{tag}] 極上追加先 送信失敗: {e}（試行{attempt + 1}）")
    print(f"[{tag}] 極上追加先へ {sent}/{len(urls)} 件送信")
    return sent


def _mirror_post(embeds: list[dict], envs=GOKUJO_MIRROR_ENV) -> int:
    """極上の配信を極みchへミラーする（2026-09-21）。
    未設定のenvはスキップ。**失敗しても _POST_FAILED を立てない**（本体の再送＝二重投稿を誘発しないため）。
    戻り値=実際に送れたch数。"""
    global _POST_FAILED
    saved = _POST_FAILED
    sent = 0
    for env in envs:
        if not os.getenv(env, "").strip():
            continue
        if _shadow_post(embeds + [_GOKUJO_MIRROR_NOTE], env):
            sent += 1
    _POST_FAILED = saved
    return sent


def _price_str(v: float | None) -> str:
    return f"{v:,.1f}".rstrip("0").rstrip(".") if v else "—"


def send_discord(today: date, key: str = "main") -> bool:
    """今朝の極みシグナル・決済・通算スコアを専用チャンネルへ1通で送る。
    送るものが何も無い日は送信しない（ハートビートは本番チャンネル側にあるため不要）。

    【2026-08-04 形式刷新・本人指示】①通常版(notifier._build_buy_embed)と同じ形式に
    ②枠満杯でもシグナルは全部出す（🟢=枠内・台帳が追う ／ ⚪=枠外・建てるなら小玉で自己管理）。
    台帳(答え合わせ)は従来どおり3枠のみ＝⚪を実際に建てた分は台帳に載らない。"""
    today_str = today.strftime("%Y-%m-%d")
    embeds: list[dict] = []

    # ① 今朝の極みシグナル（today_signals_kiwami.json の全件・通常版と同形式）
    sigs: list[dict] = []
    _sig_src = GOKUJO_SIG_FILE if key == GOKUJO_KEY else KIWAMI_SIG_FILE   # 極上は専用ファイル
    if os.path.exists(_sig_src):
        try:
            with open(_sig_src, encoding="utf-8") as f:
                _kp = json.load(f)
            if _kp.get("date") == today_str:
                sigs = [s for s in _kp.get("signals", []) if s.get("direction") == "BUY"]
        except Exception as e:
            print(f"[shadow] 極みシグナル読込失敗: {e}")
    rows_main = load_ledger(key)
    recorded = {r["ticker"] for r in rows_main if r.get("signal_date") == today_str}
    n_open = sum(1 for r in rows_main if r.get("status") in ("pending", "open"))
    # 昨日以前から保有中の銘柄が今日また候補に入った場合＝再エントリー不可（📌表示）。
    # ⚪(枠外・小玉で建ててよい)と混ざると二重建てを誘発するので分ける（2026-08-04）。
    holding = {r["ticker"] for r in rows_main
               if r.get("status") in ("pending", "open") and r.get("signal_date") != today_str}
    if not sigs:      # フォールバック: ファイル無し/古い日付なら台帳の当日分だけでも出す
        sigs = [{"ticker": r["ticker"], "name": r.get("name", r["ticker"]),
                 "prev_close": r.get("prev_close", 0), "limit_price": r.get("limit_price")}
                for r in rows_main if r.get("signal_date") == today_str]

    # 【2026-08-12 本人指示で全銘柄表示に再変更】8/4の「極みだけの銘柄」差分表示は、
    # 「通常版に出て極みに出ない夜どうするの？」の混乱を生んだ（極みch単体で完結しない）。
    # → 通常版と共通の銘柄も含む「極みの完全な買いリスト」を出す。台帳が枠内に取った玉を
    #   先頭に並べ、ヘッダで「#1〜#Nが枠内」と明示＝このチャンネルだけ見れば発注できる。
    #   8/4に嫌われた🟢⚪📌の行内マークは復活させない（並び順+ヘッダ1行で表現）。
    shown = [s for s in sigs if s["ticker"] not in holding]   # 保有中の再候補は二重建て防止で非表示
    # 【2026-09-02 本人指示「3銘柄まで出せばいい」】台帳が今日枠内に記帳した玉（＝実際に買う分・
    # 最大MAX_SLOTS）だけを出す。枠あふれ分・値がさ見送り分は文面に出さない（順位に1件あたりの
    # 予測力が無いこと＝どれを取っても期待値同じ、を10年で再確認した上での簡素化・9/2 7軸追試も全棄却）。
    # 判定・台帳・JSONは無変更＝BTパリティ維持。枠満杯の夜は「新規なし」だけを1行で出す。
    extras = [s for s in shown if s["ticker"] in recorded]
    n_in = len(extras)
    slot_full = bool(shown) and n_in == 0

    if slot_full:
        embeds.append({
            "title": f"{_brand(key)}{today.strftime('%Y年%m月%d日')} — 枠満杯",
            "description": "📦 **枠満杯＝今夜の新規なし**（決済で枠が空いたら次回から）",
            "color": _COLOR_INFO,
        })
    elif extras:
        size = TIER_FILES[key][2]
        try:
            from notifier import _nth_trading_day
            exit_str = _nth_trading_day(today, 2).strftime("%m/%d")
        except Exception:
            exit_str = "3営業日後"
        waku = f"📦 **#1〜#{n_in} を買う**（{n_in}銘柄・枠内）" if n_in > 1 else "📦 **#1 を買う**（枠内）"
        if key == GOKUJO_KEY:     # 極上は枠数を明示（2026-09-19: 1枠・現金余力100万到達で2枠へ）
            waku = (f"📦 **#1〜#{n_in} を買う**（{n_in}銘柄・最大保有{max_slots(key)}）" if n_in > 1
                    else f"📦 **#1 を買う**（1銘柄・最大保有{max_slots(key)}）")
        # 【2026-09-02 本人指示「銘柄と値段くらいで・ロジックばれたくない」】文面から
        # 指標値(RSI/乖離/出来高/代金)・🔥極み帯マーク・保有ルール行・
        # 前日終値(寄指÷前日で寄指係数が割れる)を撤去。判定・台帳・JSONは無変更＝表示のみ。
        # 損切/利確の行だけは同日の本人指示で復活（OCO発注に毎晩使う数字のため）。
        lines = [
            f"🎯 **寄指（寄付限定指値）**で発注・1件{size//10000}万円",
            "　 各銘柄の指値↓を指定。寄りがそれ以下なら寄り値で約定／超えたら失効＝その日は見送り",
        ]
        if key == GOKUJO_KEY:
            # 2026-10-31 本人「出口の表をちゃんと配信に入れて・1%割ったら次の日成売り処分も」＝出口5つを毎晩そのまま出す
            lines += [
                "**出口（建値＝寄りで買った値段）**",
                f"🛑 損切　建値×0.97（-{LIVE_STOP:.0f}%）に触れたら → ザラ場で即（OCOの逆指値）",
                f"✅ 利確　建値×1.05（+{TAKE_PROFIT:.0f}%）に触れたら → ザラ場で即（OCOの指値）",
                f"⛔ 初日　1日目の引けが建値-{GOKUJO_DAY1_CUT_PCT:.0f}%以下 → **翌朝 寄成で処分**（3日待たない・夜に⛔で知らせる）",
                "📈 RSI　終値RSIが50以上に戻ったら → 14:55に知らせる → その日の大引け成行",
                f"📅 満期　{MAX_HOLD}営業日目（**{exit_str}**）の大引け成行",
            ]
        else:
            lines += [
                f"🛑 損切 寄値×0.97 (-{LIVE_STOP:.0f}%)  ✅ 利確 寄値×1.05 (+{TAKE_PROFIT:.0f}%)",
                f"📅 処分期限 **{exit_str}**",
            ]
        lines += [waku, "─" * 24]
        for i, s in enumerate(extras, 1):
            tk = str(s["ticker"]).replace(".T", "")
            pc = s.get("prev_close", 0) or 0
            lp = s.get("limit_price") or 0
            if pc > kiwami_px_cap(key):
                # 値がさ玉は発注情報を出さない（100株でも1玉に収まらない＝買わない）
                head = f"#{i}（対象外・1玉に収まらない・買わない） {s.get('name', tk)} ({tk})"
            elif pc > 0:
                shares = max(100, int(size / pc / 100) * 100)
                head = (f"**#{i} {s.get('name', tk)}** ({tk}) "
                        f"**寄指 {lp:,.0f}円** {shares:,}株/約{shares*lp/1e4:.0f}万")
            else:
                head = f"**#{i} {s.get('name', tk)}** ({tk})"
            lines.append(head)
            lines.append("")
        embeds.append({
            "title": f"{_brand(key)}{today.strftime('%Y年%m月%d日')} — 買い{len(extras)}銘柄",
            "description": "\n".join(lines).rstrip(),
            "color": _COLOR_BUY,
        })
    sigs = extras or (shown if slot_full else [])   # 後段の0件判定（枠満杯の夜は「シグナルなし」にしない）

    # ② 影台帳で今日決済された玉（本番と判定が割れたものを明示）
    settled = []
    for _k in (key,):
        # 判定割れの差額円は階層サイズ換算（サイズ差と判定差を混ぜない・2026-08-24）
        _, _, size, label = TIER_FILES[_k]
        live = _live_closed(_k)
        for r in load_ledger(_k):
            if r.get("exit_date") != today_str or r["status"] not in ("closed", "expired"):
                continue
            lp = live.get((r["ticker"], r["signal_date"]))
            sv = 0.0 if r["status"] == "expired" else (r.get("pnl_pct") or 0.0)
            if lp is None:
                if _k == GOKUJO_KEY:     # 極上に本番帳簿は無い＝比較せず結果だけ
                    settled.append(f"{label}｜**{r['name']}** {sv:+.2f}%（{_EXIT_LABEL.get(r['exit_type'], r['exit_type'])}）")
                else:
                    settled.append(f"{label}｜{r['name']} 影 {sv:+.2f}%（{r['exit_type']}）※本番は未決済")
                continue
            lv = 0.0 if lp["status"] == "expired" else (lp.get("pnl_pct") or 0.0)
            mark = "⚠️割れた" if abs(sv - lv) > 0.01 else "一致"
            settled.append(
                f"{label}｜**{r['name']}** {mark}\n"
                f"　本番 {lv:+.2f}%（{lp.get('exit_type')}） → 影 {sv:+.2f}%（{r['exit_type']}）"
                f" 差 **{(sv - lv) / 100 * size / 10_000:+.2f}万**")
    # ②' 極上: 1日目の公式引けが建値-1%以下（day1_cut_pending）の保有玉 → 明朝 寄成で売り（2026-10-28 本人「翌日成売りしろって配信して」）
    if key == GOKUJO_KEY:
        cut = [r for r in load_ledger(key) if r.get("status") == "open" and r.get("day1_cut_pending")]
        if cut:
            cl = []
            for r in cut:
                tk = str(r["ticker"]).replace(".T", "")
                eo = r.get("entry_open") or 0
                cl.append(f"⛔ **{r.get('name', tk)}** ({tk}) 建値{eo:,.1f}円・1日目の引けが建値-{GOKUJO_DAY1_CUT_PCT:.0f}%以下"
                          f" → **明朝 寄成で売り**（OCOは取消）")
            embeds.append({"title": f"⛔【極上 明朝の売り】{today.strftime('%m/%d')} 寄成",
                           "description": "\n".join(cl), "color": _COLOR_LOSE})
    if settled:
        embeds.append({
            "title": "📕 極上の決済" if key == GOKUJO_KEY else "📕 極みの決済（紙の再現・通常版の帳簿とは別)",
            "description": "\n".join(settled[:12]),
            "color": _COLOR_INFO,
        })

    # ③ 通算スコアボード（📊 通常vs極みの合計差）は 2026-08-09 本人指示
    # 「合計差とかの案内いらない」で廃止。差の記録自体は _pairs() で常に再計算できる。

    # 枠満杯の見送りは 2026-08-04 から ⚪ 印で①に直接表示（skip_noteの別枠表示は廃止）

    if not sigs:
        # 実弾で回すので「無音＝故障」と区別できるようシグナル0件の日も必ず出す（通常版と同じ思想）
        embeds.insert(0, {
            "title": f"{_brand(key)}{today.strftime('%Y年%m月%d日')} — シグナルなし",
            "description": ("**本日の極上の買いシグナルはありません。**（0銘柄＝見送り・月3〜4件の系統）"
                            if key == GOKUJO_KEY else
                            "**本日の極みの買いシグナルはありません。**（0銘柄＝見送り）"),
            "color": _COLOR_INFO,
        })
    if not embeds:
        print(f"[shadow-{key}] 配信対象なし → 送信しない")
        return False
    ok = _shadow_post(embeds, SHADOW_TIER_WEBHOOK_ENV.get(key, SHADOW_WEBHOOK_ENV))
    if key == GOKUJO_KEY:                       # 極上 → 極みch(大/中/小)へミラー（2026-09-21）
        n_mirror = _mirror_post(embeds)
        if n_mirror:
            print(f"[shadow-{key}] 極みchへミラー配信 {n_mirror}件")
    return ok


def _tier_sfx(key: str) -> str:
    return "" if key in ("main", GOKUJO_KEY) else "・" + TIER_FILES[key][3]


def _brand(key: str) -> str:
    """配信タイトルの冠。極み=⚡【スイング極み(・階層)】／極上=👑【スイング極上】"""
    return "👑【スイング極上】" if key == GOKUJO_KEY else f"⚡【スイング極み{_tier_sfx(key)}】"


def send_discord_sell(today: date, key: str = "main") -> bool:
    """極みの売りを専用チャンネルへ。銘柄選定は通常版と同一、**出口だけ違う**。

    2026-07-29: 踏み上げ損切りを +3.0% → **+2.5%** に変更（極みのみ）。
    _bt_sell_improve.py の8軸グリッド（10年・150万×3枠・業種cap2）で
    PF1.54→1.60 / 10年+109.5万→+116.9万 / 勝ち年5/10→7/10、両期間とも改善。
    同時に枠を3に制限（通常版は上限なし）。台帳は kiwami_sell.json で完全に独立。

    ATR連動の損切りは2026-07-26の10年検証で棄却済み（同一232件のreplayで t=-0.19＝効果ゼロ。
    SELL候補のATR%が1.48〜2.50に均質で正規化の余地が無い）ため入れていない。
    """
    today_str = today.strftime("%Y-%m-%d")
    sig_file = "today_sell_signals.json"          # 大資金のみ（NOTIFY_KEYS=("main",)と同方針）
    if not os.path.exists(sig_file):
        return False
    with open(sig_file, encoding="utf-8") as f:
        payload = json.load(f)
    if payload.get("date") != today_str:
        return False
    sigs = [s for s in payload.get("signals", []) if s.get("direction") == "SELL"]
    size = TIER_FILES[key][2]
    env  = SHADOW_SELL_TIER_WEBHOOK_ENV.get(key, SHADOW_SELL_WEBHOOK_ENV)
    if not sigs:
        return _shadow_post([{
            "title": f"⚡ 売買シグナル極み{_tier_sfx(key)}（売り）— {today_str}",
            "description": "**本日の空売りシグナルはありません。**",
            "color": _COLOR_INFO,
        }], env=env)

    # 極みは3枠まで。すでに保有中の玉があれば、その分だけ今日は建てられない。
    # 【2026-09-02 本人指示「銘柄と値段くらいで・ロジックばれたくない」】損切/利確の%と換算値・
    # 発生条件(日経25MA)・BT成績・枠総数を文面から撤去。判定・台帳は無変更＝表示のみ。
    # 【2026-09-02 本人指示「3銘柄まで出せばいい・売りも同じく」】台帳(kiwami_sell.json)が今日枠内に
    # 記帳した玉だけを出す（＝実際に建てる分・最大SELL_MAX_SLOTS）。枠満杯で見送った玉は文面に出さない。
    sell_rows = load_sell_ledger()
    open_now = [r for r in sell_rows if r.get("status") in ("pending", "open")]
    recorded = {r["ticker"] for r in sell_rows if r.get("signal_date") == today_str}
    shown = [s for s in sigs if s["ticker"] in recorded]
    if not shown:
        return _shadow_post([{
            "title": f"⚡ 売買シグナル極み{_tier_sfx(key)}（売り）— {today_str}",
            "description": "📦 **枠満杯＝今夜の新規なし**（決済で枠が空いたら次回から）",
            "color": _COLOR_INFO,
        }], env=env)
    free = max(SELL_MAX_SLOTS - len(open_now), 0)
    lines = []
    for s in shown:
        pc = s.get("prev_close") or 0
        if pc > kiwami_px_cap(key):
            lines.append(f"**{s.get('name', s['ticker'])}**（{s['ticker'][:4]}）前日終値 {_price_str(pc)}"
                         f"　❌ 1玉に収まらない・建てない")
            continue
        shares = max(100, int(size / pc / 100) * 100) if pc > 0 else 100
        lines.append(
            f"**{s.get('name', s['ticker'])}**（{s['ticker'][:4]}）前日終値 {_price_str(pc)}"
            f"　**{shares:,}株**/約{shares * pc / 1e4:.0f}万\n"
            f"　翌寄り成行で空売り")
    slot_note = f"\n\n📊 **あと{free}枠**" if free < SELL_MAX_SLOTS else ""
    return _shadow_post([{
        "title": f"⚡ 売買シグナル極み{_tier_sfx(key)}（売り）— {today_str}",
        "description": (f"**1件{size//10000}万円**。" + slot_note + "\n\n"
                        + "\n\n".join(lines[:10])),
        "color": _COLOR_LOSE,
        "footer": {"text": "貸借区分・在庫はSBIの発注画面で最終確認すること"},
    }], env=env)


_EXIT_LABEL = {"TP": "利確", "STOP": "損切", "RSI": "RSI回復", "MAXHOLD": "期限", "NOFILL": "寄指不成立", "DAY1CUT": "初日引け処分"}


def _md(d: str | None) -> str:
    return f"{d[5:7]}/{d[8:10]}" if d and len(d) >= 10 else "?"


def weekly_report(today: date, all_data: dict | None, sell_positions: list[dict] | None = None,
                  key: str = "main") -> bool:
    """金曜引け後の極み週次。**通常版 notifier.send_weekly_report と同一の表示形式**
    （2026-08-09改装・本人「通常版の方が見やすい・売りの損切りが合計に入らない」）。
    明細行＝株数/建値/決済値/損益円。

    【2026-08-28 本人指示「週次は大は大・中は中・小で流して・売りも同じように」】
    階層 key ごとに呼び、買いの週次はその階層の買いch・空売りの週次は売りchへ**別々に**送る。
    買い台帳は階層別(shadow_exit_{key}.json)、売り台帳は1本(kiwami_sell.json)なので
    売りの株数は階層サイズで換算する。

    帳簿は翌朝 run_shadow が確定するため、金曜15:40時点では当日決済分が open のまま。
    通常版と同じくコピーに対して当日引けまでドライランしてから集計する（保存はしない）。
    sell_positions には極みの売り台帳(kiwami_sell.json・損切り+4%)を渡す。
    """
    import copy
    from datetime import timedelta
    from notifier import _pf_str

    tier_size = TIER_FILES[key][2]
    size = LEGACY_SIZE if key == "main" else tier_size   # size未記録の旧玉の既定
    rows = copy.deepcopy(load_ledger(key))
    if all_data:
        advance(rows, today + timedelta(days=1), all_data, scope=decision_scope(key))   # 当日引けまで反映（非破壊・scopeは台帳と同じ 2026-09-04）

    week_start = today - timedelta(days=today.weekday())
    ws, ts = week_start.strftime("%Y-%m-%d"), today.strftime("%Y-%m-%d")

    buy_week = [r for r in rows if r.get("status") == "closed" and r.get("pnl_pct") is not None
                and ws <= (r.get("exit_date") or "") <= ts]
    sell_week = [p for p in (sell_positions or []) if p.get("status") == "closed"
                 and p.get("pnl_pct") is not None and p.get("direction") == "SELL"
                 and ws <= (p.get("exit_date") or "") <= ts]
    # 金曜夜の前夜配信で記帳済みの「来週分(signal_date>今日)」は持ち越しではないので除く
    buy_holds = [r for r in rows if r.get("status") in ("pending", "open")
                 and (r.get("signal_date") or "") <= ts]
    sell_holds = [p for p in (sell_positions or []) if p.get("status") in ("pending", "open")
                  and (p.get("signal_date") or "") <= ts]

    def _shares(p, force=None):
        base = p.get("prev_close") or p.get("entry_open") or 0
        sz = force or p.get("size") or size
        return max(100, int(sz / base / 100) * 100) if base > 0 else 100

    def block(week: list[dict], label: str, emoji: str, *, sell: bool) -> tuple[str, int]:
        if not week:
            return f"{emoji} {label}: 今週は決済なし", 0
        pnls = [p["pnl_pct"] for p in week]
        wins = sum(1 for x in pnls if x > 0)
        head = (f"{emoji} {label}: {len(week)}件決済 勝率{wins}/{len(week)}"
                f"（{round(wins / len(week) * 100)}%）・PF {_pf_str(pnls)}")
        in_label, out_label = ("売建", "買戻") if sell else ("買", "売")
        out_rows, entry_total, exit_total, pnl_total = [], 0, 0, 0
        force = tier_size if (sell and key != "main") else None
        for p in sorted(week, key=lambda x: (x.get("exit_date") or "", x["ticker"])):
            sh = _shares(p, force)
            ep = p.get("entry_open") or 0
            xp = ep * (1 - p["pnl_pct"] / 100 if sell else 1 + p["pnl_pct"] / 100)
            entry_amt = round(sh * ep)
            pnl_yen = round(entry_amt * p["pnl_pct"] / 100)
            exit_amt = entry_amt - pnl_yen if sell else entry_amt + pnl_yen
            entry_total += entry_amt
            exit_total += exit_amt
            pnl_total += pnl_yen
            mark = "✅" if p["pnl_pct"] > 0 else "❌"
            el = _EXIT_LABEL.get(p.get("exit_type") or "", p.get("exit_type") or "?")
            out_rows.append(
                f"{mark} {p['name']} {_md(p.get('entry_date'))}→{_md(p.get('exit_date'))}"
                f" {sh:,}株｜{in_label} {ep:,.0f}円 → {out_label} {xp:,.0f}円"
                f"｜**{pnl_yen:+,}円**（{p['pnl_pct']:+.1f}% {el}）")
            # 極上の勝ち乗せ（2026-09-14）: 追加玉の円も合算して1行添える
            if p.get("addon_open") and p.get("addon_pnl_pct") is not None and not sell:
                ao = float(p["addon_open"]); a_sh = max(100, int((p.get("addon_size") or GOKUJO_SIZE) / ao / 100) * 100)
                a_amt = round(a_sh * ao); a_yen = round(a_amt * p["addon_pnl_pct"] / 100)
                entry_total += a_amt; exit_total += a_amt + a_yen; pnl_total += a_yen
                out_rows.append(f"　↳ 勝ち乗せ {_md(p.get('addon_date'))} {a_sh:,}株｜買 {ao:,.0f}円｜**{a_yen:+,}円**（{p['addon_pnl_pct']:+.1f}%）")
        in_total, out_total = ("売建合計", "買戻合計") if sell else ("買付合計", "売却合計")
        total_line = (f"💰 {in_total} {entry_total:,}円 → {out_total} {exit_total:,}円"
                      f" ＝ **{pnl_total:+,}円**")
        return "\n".join([head, *out_rows, total_line]), pnl_total

    def _hold_line(holds: list[dict]) -> str:
        if not holds:
            return "💼 保有中（持ち越し）: なし"

        def _hold_str(p: dict) -> str:
            if p.get("status") == "pending":
                return f"{p['name']}（約定未確認）"
            return f"{p['name']}（損切り{'+' if p.get('direction') == 'SELL' else '-'}{p.get('stop_pct', LIVE_STOP):.1f}%）"
        names = "、".join(_hold_str(p) for p in holds[:5])
        more = f" ほか{len(holds) - 5}件" if len(holds) > 5 else ""
        return f"💼 保有中（持ち越し）: {len(holds)}件 — {names}{more}"

    rng = f"{week_start.strftime('%m/%d')}–{today.strftime('%m/%d')}"
    sfx = _tier_sfx(key)

    buy_txt, buy_yen = block(buy_week, "BUY", "📈", sell=False)
    brand = "売買シグナル極上" if key == GOKUJO_KEY else f"売買シグナル極み{sfx}"
    ok_buy = _shadow_post([{
        "title": f"📅【週次レポート】{brand}｜買い｜{rng}",
        "description": "\n".join([buy_txt, _hold_line(buy_holds),
                                  f"\n📊 週間合計（買い）: **{buy_yen:+,}円**"]),
        "color": _COLOR_WIN if buy_yen >= 0 else _COLOR_LOSE,
        "footer": {"text": f"1件{tier_size // 10000}万・{max_slots(key)}枠・損切り-3%(通常版と同じ)・利確+5%・RSI≥50/3日で決済"},
    }], env=SHADOW_TIER_WEBHOOK_ENV.get(key, SHADOW_WEBHOOK_ENV))
    if key == GOKUJO_KEY:            # 極上に売りは無い（売り週次は大/中/小のchへ既に出ている）
        return ok_buy

    sell_txt, sell_yen = block(sell_week, "空売り", "📉", sell=True)
    ok_sell = _shadow_post([{
        "title": f"📅【週次レポート】売買シグナル極み{sfx}｜空売り｜{rng}",
        "description": "\n".join([sell_txt, _hold_line(sell_holds),
                                  f"\n📊 週間合計（空売り）: **{sell_yen:+,}円**"]),
        "color": _COLOR_WIN if sell_yen >= 0 else _COLOR_LOSE,
        "footer": {"text": f"1件{tier_size // 10000}万・3枠・踏み上げ損切り+4%・利確-5%・RSI≤45/最大5日で決済"},
    }], env=SHADOW_SELL_TIER_WEBHOOK_ENV.get(key, SHADOW_SELL_WEBHOOK_ENV))
    return ok_buy and ok_sell


def monthly_report(today: date) -> bool:
    """月初営業日に出す極みの月別・年間損益。**通常版 _build_monthly_embed と同一の表示形式**で
    買い・売りを別embedにして1通で送る（2026-08-09改装・本人「通常版の表示に合わせて」）。

    枠は極みの実構成＝買い3枠・売り3枠で集計する（旧版は通常版比較用に
    5枠換算だったが、本人の実弾と一致しない金額になるため実構成へ変更）。
    円は玉単位で正確（台帳のsize・旧玉は100万）。月利%は3枠×KIWAMI_SIZE基準の概算
    （150万時代は8/25の1日だけでシグナル0件＝時代分け不要・全期間100万）。
    台帳は記帳時に3枠制限済みだが、7/25以前のbackfill分は無制限で入っているので
    買いだけ _slot_funded(3枠) で資金枠を再適用する。
    """
    from collections import defaultdict
    from notifier import _slot_funded

    slots = 3
    year = str((today.replace(day=1) - timedelta(days=1)).year)   # 1月は前年(12月＋年間)を出す（2026-09-03監査）

    def _embed(rows: list[dict], *, sell: bool, funded: set | None,
               key: str = "main") -> dict | None:
        tier_size = TIER_FILES[key][2]
        slots = max_slots(key) if key == GOKUJO_KEY else 3   # 極上は GOKUJO_MAX_SLOTS 枠×GOKUJO_SIZE（2026-09-19: 1枠×150万・現金100万到達で2枠）
        # 月次だけは大資金にもラベルを付ける（2026-09-01 本人「大資金中資金小資金わかりやすく」。
        # シグナル/週次は従来どおり _tier_sfx＝大資金無印のまま）。
        sfx = "・" + TIER_FILES[key][3]

        def _cap_month(ym: str) -> int:
            return slots * tier_size

        monthly = defaultdict(list)
        for r in rows:
            if r.get("status") != "closed" or r.get("pnl_pct") is None:
                continue
            if funded is not None and id(r) not in funded:
                continue
            ym = (r.get("exit_date") or "")[:7]
            if ym:
                monthly[ym].append((r["pnl_pct"], r.get("size") or (LEGACY_SIZE if key == "main" else tier_size)))
                if r.get("addon_open") and r.get("addon_pnl_pct") is not None:   # 極上の勝ち乗せ（2026-09-14）
                    monthly[ym].append((r["addon_pnl_pct"], r.get("addon_size") or GOKUJO_SIZE))
        ym_year = {k: v for k, v in monthly.items() if k.startswith(year)}
        if not ym_year:
            return None
        lines = []
        ann_yen, ann = 0.0, 0.0
        for ym in sorted(ym_year):
            p = ym_year[ym]
            yen = sum(pct / 100 * sz for pct, sz in p)
            mr = yen / _cap_month(ym) * 100
            ann_yen += yen
            ann += mr
            wins = sum(1 for pct, _ in p if pct > 0)
            sign = "+" if mr >= 0 else ""
            lines.append(f"`{ym}` {len(p)}件 勝率{wins}/{len(p)} "
                         f"**月利{sign}{mr:.1f}%**（{sign}{yen / 10000:.1f}万円）")
        a_sign = "+" if ann >= 0 else ""
        desc = "\n".join(lines)
        desc += f"\n\n**{year}年合計: {a_sign}{ann:.1f}%（{a_sign}{ann_yen / 10000:.1f}万円）**"
        kind = "空売り" if sell else "スイング"
        head = "極上" if key == GOKUJO_KEY else f"極み{sfx}"
        return {
            "title": f"📉 {year}年 月別・年間損益（{head}・{kind}）" if sell
                     else f"📈 {year}年 月別・年間損益（{head}・{kind}）",
            "description": desc,
            "color": _COLOR_WIN if ann >= 0 else _COLOR_LOSE,
            "footer": {"text": f"※{slots}枠×1件{tier_size // 10000}万・"
                               f"年間%は月利の和・資金枠に収まる分のみ集計・"
                               f"損切り{'+4%' if sell else '-3%(通常版と同じ)'}"},
        }

    # 2026-08-28 本人指示: 月次chは1本＝大/中/小の買い＋売り(大)をまとめて1通で送る
    embeds = []
    # 2026-09-27 極み廃止 → 極上の分だけを極上chへ（極みの買い・売り・反発指標は出さない）
    for _k in ((GOKUJO_KEY,) if KIWAMI_DELIVERY_OFF else BUY_NOTIFY_KEYS):   # 大/中/小＋極上（極上は1枠で資金枠を再適用）
        rows_k = load_ledger(_k)
        e = _embed(rows_k, sell=False, funded=_slot_funded(rows_k, 1 if _k == GOKUJO_KEY else slots), key=_k)
        if e:
            embeds.append(e)
    if not KIWAMI_DELIVERY_OFF:
        sell_embed = _embed(load_sell_ledger(), sell=True, funded=None)   # 売り台帳は記帳時3枠制限済み
        if sell_embed:
            embeds.append(sell_embed)

    if not embeds:
        print("[shadow] 月次: 今年の確定分なし → 送信しない")
        return False

    # 通常版との差の併記（📊通算 通常vs極み）は 2026-08-09 本人指示
    # 「合計差とかの案内いらない」で廃止。必要になれば _pairs("main") から再計算できる。

    # 反発指標（止め時の合図・表示専用・2026-09-03）。失敗しても月次本体は送る。極み廃止後は出さない。
    if not KIWAMI_DELIVERY_OFF:
        try:
            from kiwami_rebound_gauge import compute_live, gauge_embed
            g = compute_live(today)
            if g:
                embeds.append(gauge_embed(g))
                print(f"[shadow] 反発指標 {g['date']}: {g['value']:+.3f}")
        except Exception as e:
            print(f"[shadow] 反発指標の計算スキップ: {e}")
    return _shadow_post(embeds, env=GOKUJO_WEBHOOK_ENV if KIWAMI_DELIVERY_OFF else _report_env(SHADOW_MONTHLY_WEBHOOK_ENV))


def backfill(days: int = 120) -> None:
    """既存 positions*.json の過去BUYから影台帳を再構成（初回のみ・以後は毎朝の増分）。"""
    from screener import batch_download_jquants, _jquants_id_token, RSI_WARMUP_CAL_DAYS
    today = date.today()
    start = (today - timedelta(days=days + RSI_WARMUP_CAL_DAYS)).strftime("%Y-%m-%d")
    print(f"[backfill] {start}〜{today} の価格データ取得中...")
    all_data = batch_download_jquants(_jquants_id_token(), start=start, end=today.strftime("%Y-%m-%d"))
    if not all_data:
        print("[backfill] データ取得失敗")
        return
    cutoff = (today - timedelta(days=days)).strftime("%Y-%m-%d")
    for key, (_, pos_file, _, label) in TIER_FILES.items():
        if not os.path.exists(pos_file):
            continue
        with open(pos_file, encoding="utf-8") as f:
            live = json.load(f)
        rows = load_ledger(key)
        seen = {(r["ticker"], r["signal_date"]) for r in rows}
        added = 0
        for p in live:
            if p.get("direction", "BUY") != "BUY" or p["signal_date"] < cutoff:
                continue
            k = (p["ticker"], p["signal_date"])
            if k in seen:
                continue
            df = all_data.get(p["ticker"])
            sd = _prev_trading_row_date(df, p["entry_date"]) if df is not None else None
            atr = atr_pct_at(df, sd) if (df is not None and sd) else None
            rows.append({
                "signal_date": p["signal_date"], "entry_date": p["entry_date"],
                "ticker": p["ticker"], "name": p.get("name", p["ticker"]),
                "prev_close": p.get("prev_close", 0), "limit_price": p.get("limit_price"),
                "atr_pct": atr, "stop_pct": shadow_stop_pct(atr), "live_stop": LIVE_STOP,
                "entry_open": None, "status": "pending", "hold_days": 0,
                "pnl_pct": None, "exit_type": None, "exit_date": None,
            })
            added += 1
        save_ledger(key, rows)
        c, e = update_ledger(key, today, all_data)
        print(f"[backfill-{label}] 取込{added}件 → 影決済{c}件 / 影失効{e}件")


if __name__ == "__main__":
    import sys

    from dotenv import load_dotenv   # 単体実行時のみ（main.py経由では既に読み込み済み）
    load_dotenv()

    if "--backfill" in sys.argv:
        n = 120
        for a in sys.argv:
            if a.startswith("--days="):
                n = int(a.split("=")[1])
        backfill(n)
    if "--send" in sys.argv:          # 影チャンネルへ実配信（疎通確認・手動レポート用）
        ok = send_discord(date.today())
        print(f"[shadow] Discord配信: {'成功' if ok else '未送信'}")
        if "--report" not in sys.argv:
            sys.exit(0)
    report()
