"""fade_notify.py — 友達の「売りフェード戦略」の銘柄選定だけを Discord に通知する（発注機能なし）。

元になった検証: fade_handover_20261023.zip / backtest/fade_rank_bt.py（2017-01〜2026-08・9.6年）。
このモジュールはその候補条件・採点・順位・除外を同じ式で再現し、翌営業日の候補を出すだけ。
売買の判断・発注は本人の手動（kabu API / 立花 API の注文コードは一切書かない）。

候補（基準日 D＝直近の営業日の日足）:
  終値 100 円以上・売買代金 3 億円以上・前日比(ret1=AdjC/前日AdjC−1) +8% 以上・普通株（S17≠99・5桁目=0）
採点: ret1 / vol20(日次リターン20日σ) / dev25(25日線乖離) / rng((高−安)/前日終値) の
      同日候補内の百分位(rank pct)の平均×4（最大4）→ score 降順で全体順位 rank_all（同点は ret1 降順）
除外: 決算起因（D 当日の開示、または D−1 の 15 時以降の開示＝J-Quants /fins/summary）
      日証金の申込停止（J-Quants /markets/margin-alert RestrictedByJSF）。注意喚起(PrecautionByJSF)は表示のみ
      ※ fade_rank_bt.py は順位を付けた後に除外行を落とす＝1位が除外なら「ルールAなし」（2位を繰り上げない）
1〜3位: 全体 1〜3 位のそれぞれ 前日比 +17% 以上・除外に当たらない・100株で50万以内 → 各50万（繰り上げない）
        2026-11-02 本人「1位から3位を50万打つから2段階でくれ」: 寄成をやめて 前日終値+3%に25万＋+12%に25万の当日中指値（今日の3本と同じ）
        （旧: ルールA＝1位 かつ +17%以上 の1本・寄成。台帳の古い plan もこの形で読める）
1〜5位（v2・2026-11-10分から・本人 11/9）: 1〜5位のそれぞれ +17%以上・100株で50万以内 → 各50万を 前日終値+7%に2/3・+12%に1/3
        決算起因・日証金の停止/注意喚起は見送りにしない（小字に出すだけ）。FRIEND_V2_FROM で日付を切り替え（答え合わせも配信どおり）

通知（Discord・環境変数 DISCORD_WEBHOOK_FADE_URL。URL はコード/ログに出さない）:
  ※2026-12-09〜 友達chへの送信は停止（FRIEND_CH_STOP=True・本人「配信いらないとめて」）。本人chはそのまま。
  evening（毎営業日 18:45・2026-10-29 本人「18:45にかならず」）: 翌営業日の候補（コード/銘柄名/市場/終値/前日比/売買代金/順位/スコア/翌日の値幅上限/
                             制度信用で売れるか(貸借銘柄か)/日証金の規制）＋執行の一文
  score  （翌営業日 15:40）: 候補の 寄値→引値 の紙の損益（% と 50 万円換算の円）。売ったかどうかに関係なく毎日貯める

台帳: kabuai/fade_notify_ledger.json（plans[取引日] / scores[取引日]）

使い方:
  python -X utf8 kabuai/fade_notify.py --mode evening               # 今日の日足 → 翌営業日の計画
  python -X utf8 kabuai/fade_notify.py --mode score                 # 今日の寄値→引値 で採点
  python -X utf8 kabuai/fade_notify.py --mode auto                  # JST 17時前=score / 以降=evening（cron 用）
  python -X utf8 kabuai/fade_notify.py --mode evening --date 2026-10-23 --dry-run   # リプレイ（送らず表示）

環境変数:
  JQUANTS_API_KEY            必須（親の .env も読む。FADE_NOTIFY_DOTENV=<path> で別の .env を指せる）
  DISCORD_WEBHOOK_FADE_URL   通知先。未設定なら標準出力だけ（非致命）
  FADE_NOTIFY_BARS_PKL       日足を API でなくこの pkl（_bars_daily_5y_1024.pkl 形式）から読む（リプレイ・PC検証用）
  FADE_NOTIFY_CACHE_DIR      日足の日別 JSON キャッシュ（任意）
  FADE_NOTIFY_LOOKBACK       日足の取得営業日数（既定 45 ＝ 25日線＋20日σに十分）
  JQUANTS_VERIFY_SSL=false   PC の AV SSL 傍受対策
"""
from __future__ import annotations

import argparse
import json
import os
import re
import sys
import time
import unicodedata
import urllib.error
import urllib.request
from datetime import date, datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd

JST = timezone(timedelta(hours=9))
HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
JQUANTS_BASE = "https://api.jquants.com/v2"
LEDGER = HERE / "fade_notify_ledger.json"
JSF_LIST_URL = "http://www.taisyaku.jp/data/seigenichiran.csv"   # 日証金 制限措置等一覧（当日・cp932）

# ── 候補条件（fade_rank_bt.py と同じ） ──
PRICE_MIN = 100.0
VA_MIN = 3e8
RET_MIN = 0.08
STRONG_RET = 0.17
SIZE_YEN = 500_000
SCORE_COLS = ("ret1", "vol20", "dev25", "rng")
TOP_SHOW = 5
# 日証金の「注意喚起」も除外するか。依頼文は「除外：…日証金の申込停止・注意喚起」＝両方除外。
# 友達の fade_trade_v1.16 は申込停止だけ除外・注意喚起は表示のみ（日計りなら逆日歩は付かない）。False でそちらに揃う。
EXCLUDE_JSF_WARN = os.getenv("FADE_NOTIFY_EXCLUDE_JSF_WARN", "1") not in ("0", "false", "False")
LOOKBACK = int(os.getenv("FADE_NOTIFY_LOOKBACK", "45"))

RULE_LINE = ("前日終値+3%に25万＋+12%に25万の当日中指値で空売り → 約定した分は引け成行で買い戻し。損切り・利確なし。"
             "届かなかった段は引けで消える。寄りがS高張り付き（寄値＝値幅上限）なら取消。"
             "1本50万（2段に分けられない値段は+3%に50万一発）。+17%未満・決算起因・日証金停止は見送り（繰り上げない）")
# 検証: uwick_bt/fade5y 友達の1〜3位(各+17%以上・決算/売り禁/寄りS高/100株50万超は見送り) 寄成50万 vs 2段指値（2026-11-02）
#  5年: 寄成 1,803本 PF1.83 +2,295万 DD49万 最悪月-39万 → 2段 1,342本 PF2.46 +2,169万 DD31万 最悪月-8万
#  前半〜2023 PF1.97→2.58・後半2024〜 1.76→2.41・2026 1.80→2.29・順位別 1位2.06→2.66 2位1.76→2.31 3位1.50→2.28
BT_LINE = ("検証(J-Quants 2021-11〜2026-10・上場廃止込み・滑り0.1%・料なし): 1〜3位 2段指値 1,342本 勝率68% PF2.46 "
           "+2,169万 最大DD31万 最悪月-8万（同じ銘柄を寄成なら PF1.83 +2,295万 DD49万 最悪月-39万）"
           "／在庫・売建規制は未反映＝実際はこれより悪い")
FRIEND_RANKS = 3
# 友達ch v2（2026-11-09 本人「5位まで入れた方がいいよね儲かるよね じゃあ指値 +7%に2/3、+12%に1/3へとともに実装して もう一回配信して 明日以降はこれで行こう」）
#  11/10分から: 1〜5位・1本50万を 前日終値+7%に2/3・+12%に1/3（2段に分けられない値段は+7%に50万一発）。
#  見送りは +17%未満 と 100株で50万超 だけ。決算起因・日証金の停止/注意喚起は見送りにしない（小字に出す・売れるかは在庫しだい）。
#  検証(scratchpad friend_grid_1109/friend_count_1109/friend_v2_20y_1109・料0.3%・滑り0.1%・全部売れた場合・中間/悲観):
#   J-Q 5年 1〜5位 3,007本 約定57% 1年あたり+529/+415万 PF1.97/1.62 DD59/91万（今の1〜3位 +3%と+12%半分ずつは +413/+322万 DD74/108万）
#   立花20年 1〜5位 1年あたり+306/+249万 負けた年0/26 DD60/97万・順位別PF(5年中間) 1位2.13 2位1.93 3位1.88 4位1.65 5位2.07
#   +17%未満を足しても PF1.07/0.87 で儲からない。停止の玉 PF3.35/2.65・決算の玉 PF2.92/2.52（+12%1段で）
FRIEND_V2_FROM = "2026-11-10"
FRIEND_RANKS_V2 = 5
FRIEND_LEGS_V2 = ((0.07, 2 / 3), (0.12, 1 / 3))
# 11/11分から（本人 11/9「+12%の段が100株に届かない この場合は100株ずつ打つからそうして」）: 2段に分けて100株に届かない段も100株は入れる。
#  検証(scratchpad friend_each_1109・1〜5位・5,000円以下・料0.3%・中間/悲観): 形が変わる玉 5年187本/年
#   5年 1年あたり +529/+415万 → +569/+446万・PF1.97→2.02・減った幅 59/91→60/89万・最悪月 -36/-67→-40/-75万・建玉 最大54→110万
#   20年 +306/+249万 → +327/+266万・減った幅 60/97→65/108万・最悪月 -37/-70→-49/-92万・負けた年 0/26 のまま
FRIEND_EACH_FROM = "2026-11-11"
# 11/11分から（本人 11/9「終値9,345円までは+7%に100株を入れて、それより高い銘柄は見送りのままにする形 この形にして」）:
#  100株で50万を超える銘柄（終値5,000円超）は +7%に100株だけ。100株で100万を超える（終値9,346円以上）なら見送り。
#  検証(scratchpad friend_high_1109/friend_final_1109・5年J-Q・料0.3%・中間/悲観): 足す玉 5年68本 1年あたり+23.9/+18.5万 PF2.62/1.92 最悪1本-17/-26万
#   11/11分からの形の全体: 5年 3,075本 約定57% 1年あたり+592/+465万 PF2.04/1.66 減った幅60/89万 最悪月-33/-67万 建玉最大110万
#   20年(分割調整済みの値段なので5,000円の線は目安) +335/+272万 減った幅80/124万 負けた年0/26
FRIEND_HIGH_FROM = "2026-11-11"
# 2026-11-17 本人「ともだちのも外して」: 11/18分から 貸借で売り禁でない玉は見送り（繰り上げなし）。売り禁・貸借でない玉は残す。
#  検証(友達chの今の形・5年・悲観・張り付き込み): 貸借・売り禁でない 284本 年+11万 勝ち÷負け1.08 最悪−183万（ビューティ花壇）／
#  外すと 年+417万→+406万 最大DD185万→115万 1銘柄の最悪−183万→−55万 負けた年0/6
FRIEND_TAI_OUT_FROM = "2026-11-18"
# 2026-12-09 本人（12/09分の友達版を貼って）「配信いらないとめて」: 友達ch(DISCORD_WEBHOOK_FADE_URL)には何も送らない（計画・答え合わせ・🚨とも）。
#  計画と答え合わせの計算・台帳はそのまま（本人chの「友達chの銘柄」も今までどおり）。送信済みの印は本人chが届いたかで立てる（二重送信を防ぐ）。
#  🚨（日足が無くて計画を作れない）は本人chへ。戻すときは False。
FRIEND_CH_STOP = True
RULE_LINE_V2 = ("前日終値+7%に約33万＋+12%に約17万の当日中指値で空売り → 約定した分は引け成行で買い戻し。損切り・利確なし。"
                "届かなかった段は引けで消える。寄りがS高張り付き（寄値＝値幅上限）なら取消。"
                "1本50万（2段に分けられない値段は+7%に50万一発）。1〜5位のうち+17%未満・100株で50万超は見送り（繰り上げない）。"
                "決算起因・日証金の停止や注意喚起は見送りにしない（売れるかは在庫しだい）")
RULE_LINE_V2B = ("前日終値+7%に約33万＋+12%に約17万の当日中指値で空売り → 約定した分は引け成行で買い戻し。損切り・利確なし。"
                 "届かなかった段は引けで消える。寄りがS高張り付き（寄値＝値幅上限）なら取消。"
                 "1本50万（100株に届かない段も100株は入れるので、高い銘柄は50万を超える）。終値5,000円超は+7%に100株だけ。"
                 "1〜5位のうち+17%未満と100株で100万超は見送り（繰り上げない）。"
                 "決算起因・日証金の停止や注意喚起は見送りにしない（売れるかは在庫しだい）")
BT_LINE_V2B = ("検証(J-Quants 2021-11〜2026-10・上場廃止込み・料0.3%・滑り0.1%・全部売れた場合): 1〜5位 3,075本 約定57% "
               "1年あたり+592万 PF2.04 最大DD60万（S高引けを翌朝に買い戻すと+465万）"
               "／立花20年(2001〜2026/9・現存銘柄): 1年あたり+335万・負けた年0/26"
               "／在庫・売建規制は未反映＝実際はこれより悪い")
BT_LINE_V2 = ("検証(J-Quants 2021-11〜2026-10・上場廃止込み・料0.3%・滑り0.1%・全部売れた場合): 1〜5位 3,007本 約定57% "
              "1年あたり+529万 PF1.97 最大DD59万（S高引けを翌朝に買い戻すと+415万）"
              "／立花20年(2001〜2026/9・現存銘柄): 1年あたり+306万・負けた年0/26"
              "／在庫・売建規制は未反映＝実際はこれより悪い")


def log(msg: str) -> None:
    print(f"[fade_notify] {msg}", flush=True)


# ───────────────────────── 営業日 ─────────────────────────
_CAL: dict | None = None


def _calendar() -> dict:
    global _CAL
    if _CAL is None:
        p = PARENT / "market_calendar.csv"
        _CAL = {}
        if p.exists():
            df = pd.read_csv(p, dtype={"Date": str})
            _CAL = dict(zip(df["Date"], df["HolDiv"].astype(int)))
    return _CAL


def is_trading_day(d: date) -> bool:
    cal = _calendar()
    ds = d.strftime("%Y-%m-%d")
    if ds in cal:
        return cal[ds] in (1, 2)          # 1=営業日 2=半日 3=祝日取引(現物休場) 0=休場
    import jpholiday
    if d.weekday() >= 5 or jpholiday.is_holiday(d):
        return False
    return not ((d.month == 12 and d.day == 31) or (d.month == 1 and d.day <= 3))


def prev_trading_day(d: date) -> date:
    cur = d - timedelta(days=1)
    for _ in range(20):
        if is_trading_day(cur):
            return cur
        cur -= timedelta(days=1)
    return cur


def next_trading_day(d: date) -> date:
    cur = d + timedelta(days=1)
    for _ in range(20):
        if is_trading_day(cur):
            return cur
        cur += timedelta(days=1)
    return cur


def trading_days_upto(d: date, n: int) -> list[str]:
    """d を含む直近 n 営業日（昇順・YYYY-MM-DD）。"""
    out = []
    cur = d
    while len(out) < n:
        if is_trading_day(cur):
            out.append(cur.strftime("%Y-%m-%d"))
        cur -= timedelta(days=1)
    return out[::-1]


# ───────────────────────── J-Quants ─────────────────────────
def _jq_key() -> str:
    key = (os.getenv("JQUANTS_API_KEY", "") or "").strip()
    if not key:
        raise ValueError("JQUANTS_API_KEY が未設定")
    return key


def _jq_get(path: str, params: dict | None = None) -> dict:
    import requests
    verify = os.getenv("JQUANTS_VERIFY_SSL", "true").lower() not in ("0", "false", "no")
    for attempt in range(4):
        r = requests.get(f"{JQUANTS_BASE}{path}", headers={"x-api-key": _jq_key()},
                         params=params or {}, timeout=(10, 60), verify=verify)
        if r.status_code == 429:
            log("429 → 60秒待機")
            time.sleep(60)
            continue
        r.raise_for_status()
        return r.json()
    raise RuntimeError(f"J-Quants {path}: 429 が続く")


def _jq_pages(path: str, params: dict) -> list[dict]:
    out: list[dict] = []
    pk = None
    while True:
        p = dict(params)
        if pk:
            p["pagination_key"] = pk
        d = _jq_get(path, p)
        out.extend(d.get("data", []))
        pk = d.get("pagination_key")
        if not pk:
            return out
        time.sleep(1.1)


def is_common(code) -> bool:
    c = str(code).strip()
    return len(c) < 5 or c[4] == "0"


def code4(code) -> str:
    c = str(code).strip()
    return c[:4] if len(c) == 5 and c.endswith("0") else c


def load_master() -> pd.DataFrame:
    """/equities/master → DataFrame[Code, CoName, MktNm, S17]（全上場・ETF 含む）。"""
    m = _jq_get("/equities/master")
    df = pd.DataFrame(m.get("data", []))
    keep = [c for c in ("Code", "CoName", "MktNm", "S17", "Mrgn") if c in df.columns]
    return df[keep].astype(str)


def fetch_bars_api(days: list[str]) -> pd.DataFrame:
    """/equities/bars/daily を日付ごとに取得 → DataFrame[Date, Code, O, H, L, C, Va, AdjFactor]。"""
    cache_dir = os.getenv("FADE_NOTIFY_CACHE_DIR", "").strip()
    recs: list[dict] = []
    for i, ds in enumerate(days):
        cp = Path(cache_dir) / f"daily_{ds}.json" if cache_dir else None
        if cp and cp.exists():
            rows = json.loads(cp.read_text(encoding="utf-8"))
        else:
            try:
                rows = _jq_pages("/equities/bars/daily", {"date": ds})
            except Exception as e:  # noqa: BLE001
                log(f"{ds} 取得失敗: {e}")
                rows = []
            if cp and rows:
                cp.parent.mkdir(parents=True, exist_ok=True)
                cp.write_text(json.dumps(rows, ensure_ascii=False), encoding="utf-8")
            time.sleep(1.1)
        recs.extend(rows)
        if (i + 1) % 10 == 0:
            log(f"日足 {i + 1}/{len(days)} 日")
    if not recs:
        raise RuntimeError("J-Quants から日足 0 件")
    df = pd.DataFrame(recs)
    return _normalize_bars(df)


def _normalize_bars(df: pd.DataFrame) -> pd.DataFrame:
    need = ["Date", "Code", "O", "H", "L", "C", "Va"]
    miss = [c for c in need if c not in df.columns]
    if miss:
        raise RuntimeError(f"日足のカラム不足: {miss}")
    if "AdjFactor" not in df.columns:
        df["AdjFactor"] = 1.0
    out = df[need + ["AdjFactor"]].copy()
    out["Date"] = pd.to_datetime(out["Date"])
    out["Code"] = out["Code"].astype(str)
    for c in ("O", "H", "L", "C", "Va", "AdjFactor"):
        out[c] = pd.to_numeric(out[c], errors="coerce")
    out["AdjFactor"] = out["AdjFactor"].fillna(1.0)
    return out.drop_duplicates(["Date", "Code"]).sort_values(["Code", "Date"]).reset_index(drop=True)


def load_bars_pkl(path: str, days: list[str]) -> pd.DataFrame:
    df = pd.read_pickle(path)
    df = df[df["Date"].isin(pd.to_datetime(days))]
    return _normalize_bars(df)


def load_bars(asof: date) -> pd.DataFrame:
    days = trading_days_upto(asof, LOOKBACK)
    pkl = os.getenv("FADE_NOTIFY_BARS_PKL", "").strip()
    if pkl:
        log(f"日足を pkl から読む: {Path(pkl).name}")
        return load_bars_pkl(pkl, days)
    log(f"日足 {days[0]} 〜 {days[-1]}（{len(days)} 営業日）を J-Quants から取得")
    return fetch_bars_api(days)


EARN_TITLE_RE = re.compile(r"決算短信|業績予想|配当予想|業績.{0,6}修正|予想.{0,6}修正")
_TDNET_CACHE: dict = {}


def _tdnet_rows(d: date) -> list[dict] | None:
    """TDnet の1日分（表題の一覧）。同じ日は1回だけ取りに行く。取れなければ None。"""
    k = d.isoformat()
    if k not in _TDNET_CACHE:
        try:
            sys.path.insert(0, str(HERE))
            from ir_builder import fetch_tdnet_day
        except Exception as e:  # noqa: BLE001
            log(f"TDnet モジュール読込失敗: {e}")
            return None
        _TDNET_CACHE[k] = fetch_tdnet_day(d.strftime("%Y%m%d"))
    return _TDNET_CACHE[k]


# TOB/MBO（2026-11-17 本人「TOBやMBOは除外して 負けるから」）: 買付価格に張り付く・上の値段の対抗TOBや引き上げで踏まれる。
#  D を含む直近 TOB_LOOKBACK 営業日の TDnet 表題に買収系の語があれば、全部の配信から外す
#  （2日続けてS高で買付価格に寄せる銘柄もあるので D と D−1 だけでなく少し遡る。表題に「公開買付」等が無い一部報道は拾えない）。
#  拾うのは「買われる側」だけ。買う側・自社株TOB・子会社が別の会社を買う話は外さない
#  （10/24〜11/16 の照合: ブロードメディア・昭文社・ワタミ＝買われる側／トヨタ(自社株TOB)・フェローテック(買う側)・フォスター電機(子会社の買付)・BBS(持分法会社)＝外さない）。
TOB_WORD_RE = re.compile(r"公開買付|公開買い付け|TOB")
TOB_SURE_RE = re.compile(r"MBO|マネジメント・?バイアウト|株式売渡請求|スクイーズ|当社の完全子会社化|当社を完全子会社")
TOB_TARGET_RE = re.compile(r"当社(?:の)?(?:普通)?株|当社が発行|意見表明|賛同|応募(?:の)?推奨")
TOB_LOOKBACK = 5


def is_tob_target(title: str, c4: str) -> bool:
    """TDnet の表題が「この銘柄が買われる側の TOB/MBO」か。"""
    t = unicodedata.normalize("NFKC", title or "")
    if TOB_SURE_RE.search(t):
        return True
    if not TOB_WORD_RE.search(t):
        return False
    if TOB_TARGET_RE.search(t):
        return True
    return c4 in re.findall(r"証券コード[:：]?\s*([0-9A-Z]{4})", t)


def fetch_tob_codes(asof: date) -> set[str] | None:
    """TOB/MBO がらみの {code5}（D と その前 TOB_LOOKBACK−1 営業日の TDnet 表題・時刻は問わない）。D の分が取れなければ None。"""
    s: set[str] = set()
    d = asof
    for i in range(TOB_LOOKBACK):
        rows = _tdnet_rows(d)
        if rows is None:
            if i == 0:
                log("TOB/MBO の判定: TDnet が取れず未確認")
                return None
        else:
            s |= {str(r.get("code5", "")) for r in rows if is_tob_target(r.get("title", ""), str(r.get("code5", ""))[:4])}
        d = prev_trading_day(d)
    log(f"TOB/MBO の開示（直近{TOB_LOOKBACK}営業日）: {len(s)}銘柄")
    return s


def _tdnet_earn_codes(asof: date, prev: date) -> set[str] | None:
    """TDnet の一覧（表題）から決算系の開示を拾う。D 当日全部 ＋ D−1 の 15 時以降。{code5}。取れなければ None。
    /fins/summary の当日分が 18:45にまだ無い日の保険（fade_rank_bt.py の定義は fins/summary）。"""
    s: set[str] = set()
    for d, after15 in ((asof, False), (prev, True)):
        rows = _tdnet_rows(d)
        if rows is None:
            return None
        for r in rows:
            if not EARN_TITLE_RE.search(r.get("title", "")):
                continue
            if after15 and not (str(r.get("time", "00:00"))[:2].isdigit() and int(str(r.get("time"))[:2]) >= 15):
                continue
            s.add(str(r.get("code5", "")))
    return s


def fetch_earn_codes(asof: date) -> set[str] | None:
    """決算起因の判定: D 当日の開示 ＋ D−1 の 15 時以降の開示。{code5}。
    主: J-Quants /fins/summary（fade_rank_bt.py と同じ定義）／ 補: TDnet 表題（当日分が未公開の時の保険・和集合）。
    両方取れなければ None（除外せず・通知に⚠️）。"""
    prev = prev_trading_day(asof)
    s: set[str] | None = None
    try:
        cur = _jq_pages("/fins/summary", {"date": asof.strftime("%Y-%m-%d")})
        pre = _jq_pages("/fins/summary", {"date": prev.strftime("%Y-%m-%d")})
        s = {str(r.get("Code", "")) for r in cur}
        n_pre = 0
        for r in pre:
            hh = str(r.get("DiscTime") or "")[:2]
            if hh.isdigit() and int(hh) >= 15:
                s.add(str(r.get("Code", "")))
                n_pre += 1
        log(f"決算開示(J-Quants): {asof} {len(cur)}件 / {prev} 15時以降 {n_pre}件")
    except Exception as e:  # noqa: BLE001
        log(f"決算開示(J-Quants)の取得失敗: {e}")
    t = _tdnet_earn_codes(asof, prev)
    if t is not None:
        log(f"決算開示(TDnet表題): {len(t)}件")
        s = (s or set()) | t
    return s


# 2026-11-18 本人「場中は消して」: 売る日（取引日）の場中に決算が出る銘柄は見送り（繰り上げなし・本人chと友達ch）。
#  予定日は JPX の決算発表予定日一覧（毎週更新の xlsx）＋ J-Quants /equities/earnings-calendar（翌営業日分・保険）。
#  時刻は予定に無いので、J-Quants /fins/summary の前回の開示時刻で決める（前回と同じ時刻が約8割）。15:30 より前＝場中、
#  前回が無い銘柄は場中とみなして見送る。検証(5年・張り付き込み・悲観): 売る日に決算 本人ch 8回 年+2万／友達ch 10回 年−0.1万
#  （278A 2026/5/1 −26万）＝儲けはほぼ同じで、決算でS高まで行く一発を避ける保険。
EARN_MKT_FROM = "2026-11-19"
JPX_KESSAN_URL = "https://www.jpx.co.jp/listing/event-schedules/financial-announcement/index.html"


def _jpx_kessan_codes(day: date) -> set[str] | None:
    """JPX の決算発表予定日一覧から day に発表予定の {code4}。取れなければ None。"""
    import io
    import re as _re
    import requests
    verify = os.getenv("JQUANTS_VERIFY_SSL", "true").lower() not in ("0", "false", "no")
    try:
        h = requests.get(JPX_KESSAN_URL, timeout=(10, 30), verify=verify)
        h.raise_for_status()
        links = sorted(set(_re.findall(r'href="([^"]+\.xlsx?)"', h.text)))
        if not links:
            return None
        out: set[str] = set()
        for u in links:
            b = requests.get(u if u.startswith("http") else "https://www.jpx.co.jp" + u, timeout=(10, 60), verify=verify).content
            x = pd.read_excel(io.BytesIO(b), header=None)
            dts = pd.to_datetime(x.iloc[:, 0], errors="coerce")
            for c in x.loc[dts.dt.date == day, 1]:
                c = str(c).strip()
                if c.endswith(".0"):
                    c = c[:-2]
                if c:
                    out.add(c)
        return out
    except Exception as e:  # noqa: BLE001
        log(f"JPX 決算発表予定の取得失敗: {type(e).__name__}: {e}")
        return None


def _last_disc_time(c5: str) -> str | None:
    """その銘柄の前回の決算開示時刻 'HH:MM'（J-Quants /fins/summary の一番新しい開示）。無ければ None。"""
    rows = _jq_pages("/fins/summary", {"code": c5})
    rows = [r for r in rows if r.get("DiscDate") and r.get("DiscTime")]
    if not rows:
        return None
    r = max(rows, key=lambda r: (r["DiscDate"], r["DiscTime"]))
    return str(r["DiscTime"])[:5]


def fetch_mkt_earn(trade_day: date, codes5: set[str]) -> dict | None:
    """取引日の場中（15:30より前）に決算が出そうな銘柄 {code4: '前回13:00' など}。予定表が取れなければ None。"""
    sched = _jpx_kessan_codes(trade_day)
    try:
        cal = _jq_pages("/equities/earnings-calendar", {})
        jq = {code4(r.get("Code", "")) for r in cal if str(r.get("Date")) == trade_day.isoformat()}
    except Exception as e:  # noqa: BLE001
        log(f"決算予定(J-Quants)の取得失敗: {e}")
        jq = None
    if sched is None and jq is None:
        return None
    on = (sched or set()) | (jq or set())
    log(f"{trade_day} の決算予定: JPX {len(sched) if sched is not None else '取れず'}件・J-Quants {len(jq) if jq is not None else '取れず'}件")
    out = {}
    for c5 in sorted(codes5):
        c4 = code4(c5)
        if c4 not in on:
            continue
        try:
            t = _last_disc_time(c5)
        except Exception as e:  # noqa: BLE001
            log(f"{c4} の前回の開示時刻が取れず（場中とみなす）: {e}")
            t = None
        if t is None or t < "15:30":
            out[c4] = f"前回{t}" if t else "前回の時刻なし"
        log(f"{c4} は {trade_day} に決算予定・前回 {t or 'なし'} → " + ("場中とみなし見送り" if c4 in out else "引け後なので残す"))
    return out


# 2026-11-24 本人「いれて」（資金調達の日を外す）: 本人ch（今日の3本・友達の銘柄）で、上げた日 D の開示（時刻は問わない）か
#  D−1 の15時以降の開示の表題に資金調達の語があれば見送り（繰り上げなし）。友達chは変えない。
#  検証(f2ededeb…/irfull.py・excl_fund.py・BRiSK表題・v7・張り付き込み・悲観): 資金調達の日だけ両期間で負け
#  （上げ理由 勝÷負 5年0.93/17〜21年0.62・引け後 0.71/0.55・翌日もS高32%）。外すと 5年 年+361→+369万・17/1〜21/10 +148→+154万・最悪日は同じ。
#  語は検証と同じ（新株予約権の行使状況・売出も含む）。
FUND_OUT_FROM = "2026-11-26"
FUND_TITLE_RE = re.compile(r"新株|増資|新株予約権|第三者割当|募集|売出|行使")


def fetch_fund_titles(asof: date) -> dict | None:
    """{code4: 表題}（D の全部＋D−1 の15時以降で資金調達の語がある開示）。D の分が取れなければ None。"""
    out: dict = {}
    for d, after15 in ((asof, False), (prev_trading_day(asof), True)):
        rows = _tdnet_rows(d)
        if rows is None:
            if not after15:
                log("資金調達の判定: TDnet が取れず未確認")
                return None
            continue
        for r in rows:
            t = unicodedata.normalize("NFKC", r.get("title", "") or "")
            if not FUND_TITLE_RE.search(t):
                continue
            tm = str(r.get("time", "00:00"))
            if after15 and not (tm[:2].isdigit() and int(tm[:2]) >= 15):
                continue
            out.setdefault(str(r.get("code5", ""))[:4], t[:40])
    log(f"資金調達の開示（{asof} と前日15時以降）: {len(out)}銘柄")
    return out


def _fund_why(plan: dict, code: str) -> str:
    if plan["trade_day"] < FUND_OUT_FROM:
        return ""
    return "資金調達の開示" if code4(code) in (plan.get("fund") or {}) else ""


# 2026-12-25 本人「売りフェードも上方修正はださないで」: 本人ch（上位5本・友達の銘柄）で、上げた日 D の開示（時刻は問わない）か
#  D−1 の15時以降の開示の表題が業績予想の修正なら見送り（繰り上げなし）。表題に向きが書かれない「業績予想の修正」も、
#  +15%以上上げた銘柄なので上方とみなす。「下方修正」と書いてある物・配当予想だけの修正・実績との差異だけの物は外さない。
#  検証(今のルール5年・張り付き込み・悲観・予想の数字が前より上がった物): 20本 +7.9万 PF2.75＝負けてはいない。
#  外すと 年+137→+135万・へこみ29万は同じ（成績のためでなく本人の決め）。
UP_OUT_FROM = "2026-12-28"
UP_TITLE_RE = re.compile(r"上方修正|(?:業績|通期|連結|個別|利益|収益)[^、。]{0,15}予想[^、。]{0,25}修正")


def is_up_title(title: str) -> bool:
    t = unicodedata.normalize("NFKC", title or "")
    return bool(UP_TITLE_RE.search(t)) and not ("下方修正" in t and "上方修正" not in t)


def fetch_up_titles(asof: date) -> dict | None:
    """{code4: 表題}（D の全部＋D−1 の15時以降で業績予想の修正の開示）。どちらかの日が取れなければ None。"""
    out: dict = {}
    for d, after15 in ((asof, False), (prev_trading_day(asof), True)):
        rows = _tdnet_rows(d)
        if rows is None:
            log(f"上方修正の判定: TDnet（{d}）が取れず未確認")
            return None
        for r in rows:
            if not is_up_title(r.get("title", "")):
                continue
            tm = str(r.get("time", "00:00"))
            if after15 and not (tm[:2].isdigit() and int(tm[:2]) >= 15):
                continue
            out.setdefault(str(r.get("code5", ""))[:4], unicodedata.normalize("NFKC", r.get("title", ""))[:40])
    log(f"業績予想の修正の開示（{asof} と前日15時以降）: {len(out)}銘柄")
    return out


def _up_why(plan: dict, code: str) -> str:
    if plan["trade_day"] < UP_OUT_FROM:
        return ""
    return "上方修正の開示" if code4(code) in (plan.get("up") or {}) else ""


def _mkt_earn_why(plan: dict, code: str) -> str:
    if plan["trade_day"] < EARN_MKT_FROM:
        return ""
    t = (plan.get("earn_mkt") or {}).get(code)
    return f"売る日の場中に決算（{t}）" if t else ""


def fetch_iss_map() -> dict:
    """{code4: IssType}（"2"=貸借銘柄＝制度信用で空売り可）。直近公表週の /markets/margin-interest。"""
    try:
        cur = datetime.now(JST).date() - timedelta(days=4)
        for _ in range(14):
            if cur.weekday() < 5:
                rows = _jq_pages("/markets/margin-interest", {"date": cur.strftime("%Y-%m-%d")})
                if rows:
                    log(f"貸借区分: {cur} 公表分 {len(rows)}件")
                    return {code4(r.get("Code", "")): str(r.get("IssType", "")) for r in rows if is_common(r.get("Code", ""))}
            cur -= timedelta(days=1)
    except Exception as e:  # noqa: BLE001
        log(f"貸借区分の取得失敗: {e}")
    return {}


def fetch_alert_map() -> dict:
    """{code4: {jsf_stop, jsf_warn, tse_reg, daily_pub}} 直近公表日の /markets/margin-alert。"""
    try:
        cur = datetime.now(JST).date()
        for _ in range(8):
            if cur.weekday() < 5:
                rows = _jq_pages("/markets/margin-alert", {"date": cur.strftime("%Y-%m-%d")})
                if rows:
                    out = {}
                    for r in rows:
                        if not is_common(r.get("Code", "")):
                            continue
                        pr = r.get("PubReason") or {}
                        out[code4(r.get("Code", ""))] = {
                            "jsf_stop": pr.get("RestrictedByJSF") == "1",
                            "jsf_warn": pr.get("PrecautionByJSF") == "1",
                            "tse_reg": pr.get("Restricted") == "1",
                            "daily_pub": pr.get("DailyPublication") == "1",
                        }
                    log(f"規制銘柄: {cur} 公表分 {len(out)}銘柄（売り禁 {sum(v['jsf_stop'] for v in out.values())}）")
                    return out
            cur -= timedelta(days=1)
    except Exception as e:  # noqa: BLE001
        log(f"規制銘柄の取得失敗: {e}")
    return {}


def fetch_jsf_list() -> dict:
    """日証金 制限措置等一覧（当日 CSV）→ {code4: 措置の文字列}。取れなければ {}（表示の補助。判定の正は margin-alert）。"""
    try:
        req = urllib.request.Request(JSF_LIST_URL, headers={"User-Agent": "Mozilla/5.0"})
        raw = urllib.request.urlopen(req, timeout=15).read().decode("cp932", errors="replace")
    except Exception as e:  # noqa: BLE001
        log(f"日証金一覧の取得失敗: {e}")
        return {}
    out: dict = {}
    for line in raw.splitlines():
        cells = [c.strip('" \t') for c in line.split(",")]
        code = next((c for c in cells if re.fullmatch(r"\d{4}|\d{3}[A-Z]", c)), None)
        if not code:
            continue
        txt = " ".join(c for c in cells if c and c != code and not re.fullmatch(r"[\d/.\-:]+", c))
        out[code] = (out.get(code, "") + " " + txt).strip()[:80]
    log(f"日証金一覧: {len(out)}銘柄")
    return out


# ───────────────────────── 値幅制限 ─────────────────────────
def band(p: float) -> float:
    """東証の制限値幅（基準値段 p → 値幅）。fade_rank_bt.py の band() と同じ表。"""
    for lim, w in ((100, 30), (200, 50), (500, 80), (700, 100), (1000, 150), (1500, 300), (2000, 400), (3000, 500),
                   (5000, 700), (7000, 1000), (10000, 1500), (15000, 3000), (20000, 4000), (30000, 5000),
                   (50000, 7000), (70000, 10000), (100000, 15000), (150000, 30000), (200000, 40000),
                   (300000, 50000), (500000, 70000), (700000, 100000), (1000000, 150000)):
        if p < lim:
            return float(w)
    return p * 0.15


# ───────────────────────── 候補・採点（fade_rank_bt.py と同じ式） ─────────────────────────
def add_features(b: pd.DataFrame) -> pd.DataFrame:
    """銘柄ごとに AdjC・ret1・vol20・ma25・dev25・prevC・rng を付ける。b は Code/Date 昇順。"""
    # 出来ずの日（J-Quants は四本値 null の行を返す）は落とす。残すと ret1 が NaN になり 20日σ/25日線が
    # 以後20〜25日 NaN のまま＝百分位の分母から外れて順位が狂う（2026-05-28 6977 で実測・友達の表は値あり）
    b = b.dropna(subset=["C"]).sort_values(["Code", "Date"]).reset_index(drop=True)
    # 調整後終値: AdjC_t = C_t × Π_{s>t} AdjFactor_s（分割日の係数はその日以降の価格に対して、前の価格を直す）
    af = b["AdjFactor"].astype(float)
    cum = af.iloc[::-1].groupby(b["Code"].iloc[::-1]).cumprod().iloc[::-1]
    b["AdjC"] = b["C"] * cum / af
    g = b.groupby("Code", sort=False)
    b["ret1"] = g["AdjC"].pct_change(fill_method=None)
    b["vol20"] = g["ret1"].transform(lambda s: s.rolling(20).std())
    b["ma25"] = g["AdjC"].transform(lambda s: s.rolling(25).mean())
    b["dev25"] = b["AdjC"] / b["ma25"] - 1
    b["prevC"] = g["C"].shift(1)
    b["rng"] = (b["H"] - b["L"]) / b["prevC"]
    return b


def score_rank(cand: pd.DataFrame) -> pd.DataFrame:
    """同日候補内の百分位の平均×4 → score、降順で rank_all（同点は ret1 降順）。"""
    cand = cand.copy()
    if cand.empty:
        cand["score"] = []
        cand["rank_all"] = []
        return cand
    cols = [c for c in SCORE_COLS if c in cand.columns]
    pct = cand[cols].rank(pct=True)
    cand["score"] = pct.mean(axis=1, skipna=True) * 4
    # 同点の順: fade_rank_bt.py は Code 昇順に並んだ表に rank(method="first") ＝ 同点はコード昇順が上。
    # （友達の fade_trade_v1.16 の夜の計画は ret1 降順で同点を切る＝BT と違う。ここは BT に合わせる。
    #   同点は百分位が 1/n 刻みなので候補が少ない日に起きる＝2026-05〜08 の 65 日で 2 日）
    if "Code" in cand.columns:
        cand = cand.sort_values(["score", "Code"], ascending=[False, True], kind="mergesort")
    else:
        cand = cand.sort_index().sort_values("score", ascending=False, kind="mergesort")
    cand["rank_all"] = np.arange(1, len(cand) + 1)
    return cand


def candidates_for_day(bars: pd.DataFrame, asof, universe: set[str] | None) -> pd.DataFrame:
    """基準日 asof の候補（特徴量・score・rank_all・UL1 付き）。universe は 5桁 Code の集合（None=全部）。"""
    b = bars
    if universe is not None:
        b = b[b["Code"].isin(universe)]
    b = b[b["Code"].map(is_common)]
    f = add_features(b)
    f = f.assign(nbars=f.groupby("Code")["C"].transform("size"))
    last = f[f["Date"] == pd.Timestamp(asof)]
    cand = last[(last["C"] >= PRICE_MIN) & (last["Va"] >= VA_MIN) & (last["ret1"] >= RET_MIN)].copy()
    cand = score_rank(cand)
    cand["UL1"] = cand["C"] + cand["C"].map(band)        # 翌日の値幅上限 = D 終値 + 値幅
    cand["strong"] = cand["ret1"] >= STRONG_RET
    return cand


# ───────────────────────── 計画（evening） ─────────────────────────
def build_plan(asof: date, trade_day: date, cand: pd.DataFrame, master: pd.DataFrame,
               earn: set[str] | None, iss: dict, alert: dict, jsf_list: dict, tob: set[str] | None = None) -> dict:
    tob = tob or set()
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    mkts = dict(zip(master["Code"], master["MktNm"])) if not master.empty else {}
    rows = []
    if "Code" in cand.columns:
        cand = cand.set_index("Code")
    for c5, r in cand.head(TOP_SHOW + 3).iterrows():
        c4 = code4(c5)
        al = alert.get(c4) or {}
        reasons = []
        if c5 in tob:
            reasons.append("TOB/MBO")
        if earn is not None and (c5 in earn):
            reasons.append("決算起因")
        if al.get("jsf_stop"):
            reasons.append("日証金停止")
        jsf_txt = jsf_list.get(c4, "")
        if "停止" in jsf_txt and "日証金停止" not in reasons:
            reasons.append("日証金停止")
        if EXCLUDE_JSF_WARN and (al.get("jsf_warn") or "注意喚起" in jsf_txt):
            reasons.append("日証金注意喚起")
        it = iss.get(c4)
        rows.append(dict(
            code=c4, code5=str(c5), name=str(names.get(str(c5), ""))[:12], mkt=str(mkts.get(str(c5), ""))[:6],
            close=float(r["C"]), ret1=float(r["ret1"]), va=float(r["Va"]), rank_all=int(r["rank_all"]),
            score=round(float(r["score"]), 2), ul1=float(r["UL1"]), strong=bool(r["strong"]),
            vol20=None if pd.isna(r["vol20"]) else round(float(r["vol20"]), 4),
            dev25=None if pd.isna(r["dev25"]) else round(float(r["dev25"]), 4),
            rng=None if pd.isna(r["rng"]) else round(float(r["rng"]), 4),
            seido="○" if it == "2" else ("×" if it else "?"),
            jsf_stop=bool(al.get("jsf_stop")), jsf_warn=bool(al.get("jsf_warn")), tse_reg=bool(al.get("tse_reg")),
            daily_pub=bool(al.get("daily_pub")), jsf_txt=jsf_txt[:40], reasons=reasons, tob=c5 in tob,
        ))
    rule_a = None
    rule_a_why = ""
    top = next((x for x in rows if x["rank_all"] == 1), None)
    if top is None:
        rule_a_why = "候補なし"
    elif not top["strong"]:
        rule_a_why = f"1位 {top['code']} は前日比{top['ret1']*100:+.2f}%（+17%未満）"
    elif top["reasons"]:
        rule_a_why = f"1位 {top['code']} は除外（{'・'.join(top['reasons'])}）"
    else:
        rule_a = top
    return dict(
        asof=asof.isoformat(), trade_day=trade_day.isoformat(), made=datetime.now(JST).strftime("%Y-%m-%d %H:%M"),
        n_cand=int(len(cand)), rule_a=rule_a, rule_a_why=rule_a_why,
        rows=[x for x in rows if x["rank_all"] <= TOP_SHOW],
        earn_checked=earn is not None, iss_checked=bool(iss), alert_checked=bool(alert), sent=False,
    )


def _friend_tags(x: dict) -> str:
    """友達chの小さい字の行: 制度信用と日証金の規制。"""
    seido = {"○": "制度信用○(貸借銘柄)", "×": "制度信用×(一般信用の在庫次第)", "?": "貸借区分なし"}[x["seido"]]
    reg = []
    if x["jsf_stop"]:
        reg.append("🚫日証金 申込停止")
    if x["jsf_warn"]:
        reg.append("⚠️日証金 注意喚起")
    if x["tse_reg"]:
        reg.append("取引所規制(増担保等)")
    if x["daily_pub"]:
        reg.append("日々公表")
    if x["jsf_txt"] and not (x["jsf_stop"] or x["jsf_warn"]):
        reg.append(f"日証金一覧: {x['jsf_txt']}")
    return seido + "・" + ("・".join(reg) if reg else "日証金の規制なし")


def friend_picks(plan: dict) -> list[dict]:
    """全体1〜3位（v2=11/10分からは1〜5位）それぞれの 撃つ/見送り（理由）。台帳の古い plan（rule_a 形式）からも同じ判定ができるよう rows から出す。"""
    v2 = plan["trade_day"] >= FRIEND_V2_FROM
    out = []
    for x in sorted((r for r in plan["rows"] if r["rank_all"] <= (FRIEND_RANKS_V2 if v2 else FRIEND_RANKS)), key=lambda r: r["rank_all"]):
        if v2 and plan["trade_day"] >= FRIEND_HIGH_FROM:   # 5,000円超も+7%に100株（100株で100万まで）
            why = ("+17%未満" if not x["strong"]
                   else "100株で100万超" if _lim(x["close"], FRIEND_LEGS_V2[0][0]) * 100 > TOP3_MAX_100SH else "")
        elif v2:   # 決算起因・日証金の停止/注意喚起は見送りにしない（小字に出す）
            why = "+17%未満" if not x["strong"] else "100株で50万超" if x["close"] * 100 > SIZE_YEN else ""
        else:
            why = ("+17%未満" if not x["strong"] else "・".join(x["reasons"]) if x["reasons"]
                   else "100株で50万超" if x["close"] * 100 > SIZE_YEN else "")
        if not why and plan["trade_day"] >= FRIEND_TAI_OUT_FROM and _tai_not_banned(x):   # 11/18〜 本人「ともだちのも外して」
            why = "貸借で売り禁でない"
        if not why and _mkt_earn_why(plan, x["code"]):   # 11/19〜 本人「場中は消して」
            why = _mkt_earn_why(plan, x["code"])
        if x.get("tob"):   # 2026-11-17〜 TOB/MBO は順位・前日比に関係なく見送り（繰り上げない）
            why = "TOB/MBO"
        out.append(dict(x, skip=why))
    return out


# ───────────────────────── 配信の文面（2026-11-04 本人「いくらで売るのか見送りなのかが分かりにくい」） ─────────────────────────
# 1行目に本数、1銘柄1行に「売り 値段×株数」か「見送り 理由」だけ。寄りで取り消すS高の値段を1行。細かい情報は下に小さく。中身のルールは変えない。
_WD = "月火水木金土日"
_CIRC = "①②③④⑤⑥⑦⑧⑨⑩⑪⑫"
BUYBACK_LINE = "買い戻し: 約定した分は引成。届かなかった指値は引けで消える"


def _md(d: datetime) -> str:
    return f"{d:%m/%d}({_WD[d.weekday()]})"


def _order_txt(lad: list) -> str:
    """[(指値, 株数), ...] → 『売り 800円 × 300株 ＋ 870円 × 200株』"""
    return "売り " + " ＋ ".join(f"{lim:,.0f}円 × {sh:,}株" for lim, sh in lad)


def _cancel_line(items: list) -> str:
    """items: [(銘柄名, その日のS高の値段), ...]"""
    return "取消: 寄りがS高なら出さない　" + "／".join(f"{n} {s:,.0f}円" for n, s in items)


def plan_payload(plan: dict) -> dict:
    """友達ch: 全体1〜3位（11/10分からは1〜5位）を1行ずつ『売り 値段×株数』か『見送り 理由』。"""
    td = datetime.fromisoformat(plan["trade_day"])
    asof = datetime.fromisoformat(plan["asof"])
    picks = friend_picks(plan)
    go = [x for x in picks if not x["skip"]]
    lines = []
    if not plan["earn_checked"]:
        lines.append("⚠️ 決算開示が取れず「決算起因」の見送りは未確認")
    if not plan["iss_checked"]:
        lines.append("⚠️ 貸借区分が取れず「制度信用で売れるか」は未確認")
    if not plan["alert_checked"]:
        lines.append("⚠️ 規制銘柄情報が取れず「日証金の規制」は未確認")
    if plan.get("tob_checked") is False:
        lines.append("⚠️ 適時開示が取れず「TOB/MBO」の見送りは未確認")
    if plan["trade_day"] >= EARN_MKT_FROM and plan.get("earn_mkt") is None:
        lines.append("⚠️ 決算の予定が取れず「売る日の場中に決算」の見送りは未確認")
    for x in picks:
        head = f"{x['rank_all']}位 `{x['code']}` {x['name']}"
        lines.append(f"{head}　見送り　{x['skip']}" if x["skip"] else f"{head}　{_order_txt(friend_ladder(x['close'], plan['trade_day']))}")
    if not picks:
        lines.append("候補なし")
    if go:
        lines.append(_cancel_line([(x["name"], x["ul1"]) for x in go]))
        lines.append(BUYBACK_LINE)
    lines.append("")
    for x in go:
        lines.append(f"-# {x['name']}　前日比 {x['ret1']*100:+.1f}%・代金 {x['va']/1e8:,.1f}億・スコア {x['score']:.2f}/4・{_friend_tags(x)}"
                     + ("・決算起因" if "決算起因" in (x.get("reasons") or []) else ""))
    sk = [x for x in picks if x["skip"]]
    if sk:
        lines.append("-# 見送りの前日比: " + "／".join(f"{x['name']} {x['ret1']*100:+.1f}%" for x in sk))
    lines.append(f"-# 基準日 {asof:%m/%d} の日足・候補 {plan['n_cand']}銘柄（終値100円以上・代金3億以上・前日比+8%以上）")
    v2 = plan["trade_day"] >= FRIEND_V2_FROM
    v2b = plan["trade_day"] >= FRIEND_EACH_FROM
    lines.append(f"-# 📌 {RULE_LINE_V2B if v2b else RULE_LINE_V2 if v2 else RULE_LINE}"
                 + ("。貸借で売り禁でない銘柄は見送り（繰り上げなし）" if plan["trade_day"] >= FRIEND_TAI_OUT_FROM else "")
                 + ("。売る日の場中に決算が出る銘柄も見送り" if plan["trade_day"] >= EARN_MKT_FROM else ""))
    lines.append(f"-# {BT_LINE_V2B if v2b else BT_LINE_V2 if v2 else BT_LINE}")
    lines.append("-# 銘柄の選定だけ。発注はしない。投資判断は自己責任。")
    title = f"🩳 {_md(td)} 友達版　" + (f"注文 {len(go)}本" if go else ("候補なし" if not picks else "今日は全部見送り"))
    return {"embeds": [{"title": title, "description": "\n".join(lines)[:4000], "color": 0xFF8787 if go else 0x868E96}]}


# ───────────────────────── 本人ch 向け 1行（2026-10-29 本人「やって」） ─────────────────────────
# 20年(2001〜2026)の検証で 友達の①は 寄成 PF1.92 より 前日終値+2%の当日中指値 PF2.21 のほうが良かった
# （寄りで約定48%・日中に届いて約定30%・届かず22%。日中は1ティック抜けで約定とする厳しめでも PF2.19）。
# 本人の売りフェードch(既定 DISCORD_WEBHOOK_DAY_URL)へ、銘柄と値段だけ送る。友達chの文面は変えない。
OWN_LIMIT_PCT = 0.02
OWN_WEBHOOK_ENV = os.getenv("FADE_NOTIFY_OWN_ENV", "DISCORD_WEBHOOK_OWN_FADE_URL")   # 10/29 本人提示の新ch（旧 DAY_URL は .env 側が404）


def _tick(p: float) -> float:
    return 1.0 if p <= 3000 else 5.0 if p <= 5000 else 10.0 if p <= 30000 else 50.0 if p <= 50000 else 100.0


def _lim(close: float, pct: float) -> float:
    """前日終値+pct% を『指値の水準の呼値』で切り上げ（2026-10-31 監査: 終値の呼値で丸めると 2,950→3,039円 のような出せない値段になる）。"""
    # 2026-11-09: 100×1.12 は浮動小数で 112.00000000000001 になり、切り上げると113円（+13%）になっていた → 丸めてから切り上げる
    x = round(close * (1 + pct), 6)
    t = _tick(close); L = float(np.ceil(round(x / t, 6)) * t)
    t2 = _tick(L)
    if t2 != t:
        L = float(np.ceil(round(x / t2, 6)) * t2)
    return L


OWN_RANKS = 3   # 2026-10-29 本人「1〜3位にして」（20年: 1〜3位 PF2.14・4位からは負け年あり）


NEW1_MIN, NEW1_LIMIT_PCT, NEW1_RANKS = 0.17, 0.03, 3


def new1_plan(cand, master, iss, alert, jsf_list) -> dict | None:
    """新①（2026-10-29 本人「17%でやって」）: 貸借銘柄(IssType=2)で前日比+17%以上を 前日比の大きい順に1〜3位 →
    前日終値+3%の当日中指値で空売り→引成。売り禁・決算は除外しない（売り禁は一般信用の在庫が要ると表示）。
    J-Q 5年(1本50万): 1,003本 PF1.96 +1,102万 最大DD27万・1位PF2.04/2位1.64/3位2.30・前半1.69/後半2.08。"""
    if not iss or cand.empty:
        return None
    c = cand.reset_index() if "Code" not in cand.columns else cand
    sub = c[c["Code"].map(lambda x: iss.get(code4(x)) == "2") & (c["ret1"] >= NEW1_MIN)]
    sub = sub.sort_values(["ret1", "Code"], ascending=[False, True]).head(NEW1_RANKS)
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    rows = []
    for i, r in enumerate(sub.itertuples(), 1):
        c4 = code4(r.Code); al = alert.get(c4) or {}; jt = jsf_list.get(c4, "")
        rows.append(dict(rank=i, code=c4, name=str(names.get(str(r.Code), ""))[:12], close=float(r.C), ret1=float(r.ret1),
                         jsf_stop=bool(al.get("jsf_stop")) or "停止" in jt, jsf_warn=bool(al.get("jsf_warn")) or "注意喚起" in jt))
    return dict(rows=rows, n_loan17=int(len(c[c["Code"].map(lambda x: iss.get(code4(x)) == "2") & (c["ret1"] >= NEW1_MIN)])))


def _new1_lines(npl: dict | None, dup: set[str]) -> tuple[list[str], int]:
    if npl is None:
        return ["【新①】貸借区分が取れず判定できません"], 0
    if not npl["rows"]:
        return ["【新①】なし（貸借で前日比+17%以上が無い）"], 0
    out, n = [f"【新①】貸借・前日比+17%以上の大きい順（{npl['n_loan17']}銘柄中）"], 0
    for x in npl["rows"]:
        if x["code"] in dup:
            out.append(f"{x['rank']}位 `{x['code']}` {x['name']}（上と同じ銘柄・重ねない）")
            continue
        t = _tick(x["close"]); lim = float(np.ceil(x["close"] * (1 + NEW1_LIMIT_PCT) / t) * t)
        sh = int(SIZE_YEN / lim // 100 * 100)
        tag = "🚫売り禁（一般信用の在庫が要る）" if x["jsf_stop"] else ("制度信用○・⚠️注意喚起" if x["jsf_warn"] else "制度信用○")
        out.append(f"{x['rank']}位 `{x['code']}` {x['name']}　前日終値 ¥{x['close']:,.0f}（{x['ret1']*100:+.1f}%）\n"
                   f"　🔴 当日中指値 ¥{lim:,.0f}（+{NEW1_LIMIT_PCT*100:.0f}%）で空売り → 引成で買戻し\n"
                   f"　50万: {sh:,}株" + ("（100株で50万超）" if sh == 0 else "") + f"　{tag}")
        n += 1
    return out, n


def loan_plan(asof, trade_day, cand, master, earn, iss, alert, jsf_list) -> dict | None:
    """貸借版（2026-10-29 本人「貸借版も通知して」）: 候補を貸借銘柄(IssType=2)だけにして、その中で4指標の順位を付け直す。
    1位 かつ +17%以上 かつ 除外なし → 前日終値+2%の当日中指値。J-Q 5年(貸借だけ): 468本 PF1.97 +638万@50万
    （今の①の再現 632本 PF1.80 +548万 より上・売り禁でない日 +263万 vs +189万）。"""
    if not iss or cand.empty:
        return None
    c = cand.reset_index() if "Code" not in cand.columns else cand
    sub = c[c["Code"].map(lambda x: iss.get(code4(x)) == "2").astype(bool)].drop(columns=["score", "rank_all"], errors="ignore")
    if sub.empty:
        return dict(rule_a=None, rule_a_why="貸借の候補なし", top=None)
    p = build_plan(asof, trade_day, score_rank(sub), master, earn, iss, alert, jsf_list)
    top = next((x for x in p["rows"] if x["rank_all"] == 1), None)
    return dict(rule_a=p["rule_a"], rule_a_why=p["rule_a_why"].replace("1位", "貸借1位"), top=top, n_cand=int(len(sub)))


def _loan_lines(lp: dict | None) -> list[str]:
    if lp is None:
        return ["【貸借版】貸借区分が取れず判定できません"]
    a = lp["rule_a"]
    if not a:
        return [f"【貸借版】なし（{lp['rule_a_why']}）"]
    lim = float(np.ceil(a["close"] * (1 + OWN_LIMIT_PCT) / _tick(a["close"])) * _tick(a["close"]))
    sh = int(SIZE_YEN / lim // 100 * 100)
    warn = "　⚠️日証金 注意喚起" if a["jsf_warn"] else ""
    return ["【貸借版】制度信用で売れる銘柄の中の1位",
            f"`{a['code']}` {a['name']}　前日終値 ¥{a['close']:,.0f}\n"
            f"　🔴 当日中指値 ¥{lim:,.0f}（+{OWN_LIMIT_PCT*100:.0f}%）で空売り → 引成で買戻し\n"
            f"　50万: {sh:,}株" + ("（100株で50万超）" if sh == 0 else "") + f"　制度信用○{warn}"]


TOP3_LIMIT_PCT = 0.03
TOP3_RET_MIN = 0.12          # 2026-10-29 本人「12%にあげて」: +8〜12%は5年PF0.82(27本)・20年PF1.25で弱い
# 2026-11-19 本人「15パにして」: 11/20分から 今日の3本は前日比+15%以上（2桁は+12%のまま・遊びは同日やめた）。
#  検証(今のルール v5・悲観・張り付き込み・5年): +12〜15% 33本 年−3.8万 勝ち÷負け0.60（20年 年+1.9万 1.14・負け年14/26）。
#  本人ch全体 下限+12% 年+337万 → +15% 年+341万（20年 +195→+193万）・最大DDは同じ65万。3本は上げ幅順なので繰り上がりはない
TOP3_RET_MIN_V6 = 0.15
TOP3_FLOOR15_FROM = "2026-11-20"
ASOBI_RET_MIN = 0.12         # 遊び・2桁の下限（今日の3本とは別）
TOP3_MAX_100SH = 1_000_000
TOP3_MIN_BARS = 20           # 2026-10-31: 45営業日の窓に20本未満＝上場直後は撃てないので外す（遊びも同じ）   # 50万で100株買えない銘柄は 100株で100万円までなら100株だけ
# 2段指値（2026-10-29 本人「OK」→同日「+12%にしよ」）: +3%で25万＋+12%で25万。どちらかの段で100株買えない銘柄は+3%で50万一発。
#  検証(fade5y/ladder_bt.py): 5年 +3,563万/DD53万 → +3,155万/DD40万・20年 +1億2,816万/DD59万 → +1億1,359万/DD43万
#  2段目は高いほどDD↓・儲け微減の一本調子(fade5y/ladder_k2.py): +12%=5年 +3,100万/DD36万/最悪月-7万・20年 +1億845万/DD39万。+15%はS高(約+14%)を超える値段がある
TOP3_LADDER_PCT2 = 0.12


def top3_shares(lim: float) -> int:
    sh = int(SIZE_YEN / lim // 100 * 100)
    return sh if sh >= 100 else (100 if lim * 100 <= TOP3_MAX_100SH else 0)


def top3_ladder(close: float) -> list:
    """[(指値, 株数), ...] 2段に分けられれば2つ、無理なら+3%一発の1つ。"""
    l1 = _lim(close, TOP3_LIMIT_PCT)
    l2 = _lim(close, TOP3_LADDER_PCT2)
    h1, h2 = int(SIZE_YEN / 2 / l1 // 100 * 100), int(SIZE_YEN / 2 / l2 // 100 * 100)
    return [(l1, h1), (l2, h2)] if h1 >= 100 and h2 >= 100 else [(l1, top3_shares(l1))]


def friend_ladder(close: float, trade_day: str) -> list:
    """友達chの [(指値, 株数), ...]。v2（11/10分から）= 1本50万を +7%に2/3・+12%に1/3、
    どちらかの段が100株に届かない値段は 11/10分だけ +7%に50万一発（50万で100株に届かなければ100株・100万まで）、
    11/11分からは 各段100株は必ず（FRIEND_EACH_FROM）。それより前は top3_ladder。"""
    if trade_day < FRIEND_V2_FROM:
        return top3_ladder(close)
    S = close + band(close)
    if trade_day >= FRIEND_HIGH_FROM and close * 100 > SIZE_YEN:   # 終値5,000円超: +7%に100株だけ（100株で100万まで）
        L7 = _lim(close, FRIEND_LEGS_V2[0][0])
        return [(L7, 100)] if L7 * 100 <= TOP3_MAX_100SH and L7 < S else []
    Ls = [(_lim(close, k), w) for k, w in FRIEND_LEGS_V2]
    Ls = [(L, w) for L, w in Ls if L < S]
    if not Ls:
        return []
    sh = [int(SIZE_YEN * w / L // 100 * 100) for L, w in Ls]
    if min(sh) >= 100:
        return [(L, s) for (L, w), s in zip(Ls, sh)]
    if trade_day >= FRIEND_EACH_FROM:   # 11/11分から: 100株に届かない段も100株は入れる
        return [(L, max(100, s)) for (L, w), s in zip(Ls, sh)]
    L0 = Ls[0][0]; s0 = top3_shares(L0)
    return [(L0, s0)] if s0 else []


# 2026-11-30 本人「売ってもうかる銘柄全部だせばいい」「5本でいい」: 12/1分から 今日の3本→上位5本（4位・5位は3位と同じ +7%1/3・+12%2/3）。
#  検証(f2ededeb…/rank_grid.py・+15%下限・代金3億・貸借売り禁でない見送り・張り付き込み・悲観・1銘柄50万/損5万): 5年 本人ch全体 3本 年+355万 DD62万 最悪日−28万
#  → 5本 +373万 DD61万 −28万（4位だけ 年+54万 負け年0/6・5位だけ +23万 2/6）｜20年 +190→+202万 DD163万のまま。6本以上は最悪日−41〜46万で出さない
# 2026-12-08: 本線への反映が遅れ、12/8分までは3本・50万で配信・発注した → 12/9分から（本人「いれて」）。答え合わせは送った文面と揃う
OWN_TOP5_FROM = "2026-12-09"
OWN_TOP_N_V8 = 5


def _top_n(trade_day: str) -> int:
    return OWN_TOP_N_V8 if trade_day >= OWN_TOP5_FROM else 3


def _top3_min(trade_day: str) -> float:
    return TOP3_RET_MIN_V6 if trade_day >= TOP3_FLOOR15_FROM else TOP3_RET_MIN


def top3_plan(cand, master, iss, alert, jsf_list, earn, ret_min: float = TOP3_RET_MIN, n: int = 3) -> dict:
    """毎日の3本（2026-10-29 本人「とにかく毎日儲かる順に3つ」）: 候補(終値100円以上・代金3億以上・前日比+12%以上)を
    前日比の大きい順に3本 → 前日終値+3%の当日中指値で空売り→引成・各50万。貸借/売り禁/決算は表示だけ(除外しない)。
    検証: J-Q 5年 2,344本 PF2.07 +3,638万 DD52万(1位2.37/2位2.09/3位1.69)・立花20年 26/26年プラス・各時代1〜3位ともPF1.46以上。"""
    c = cand.reset_index() if "Code" not in cand.columns else cand
    # 100株で100万円以下の銘柄だけ（2026-10-29 本人「50万超〜100万は100株のみOK」・20年: PF1.96・DD70万・マイナス月15/309）
    c = c[c["ret1"] >= ret_min]
    c = c[c["C"].map(lambda p: _lim(p, TOP3_LIMIT_PCT) * 100 <= TOP3_MAX_100SH).astype(bool)]   # astype: 0行だとmapがfloatになり列ごと消える（2026-11-25 配信失敗）
    # 上場20営業日未満は外す（2026-10-31 監査: 新規上場は貸借選定前で一般信用の在庫も無い＝撃てない。5年BTで125本・合計の4%）
    if "nbars" in c.columns:
        c = c[c["nbars"] >= TOP3_MIN_BARS]
    c = c.sort_values(["ret1", "Code"], ascending=[False, True]).head(n)
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    rows = []
    for i, r in enumerate(c.itertuples(), 1):
        c4 = code4(r.Code); al = alert.get(c4) or {}; jt = jsf_list.get(c4, "")
        rows.append(dict(rank=i, code=c4, name=str(names.get(str(r.Code), ""))[:12], close=float(r.C), ret1=float(r.ret1),
                         seido="○" if iss.get(c4) == "2" else ("×" if iss.get(c4) else "?"),
                         jsf_stop=bool(al.get("jsf_stop")) or "停止" in jt, jsf_warn=bool(al.get("jsf_warn")) or "注意喚起" in jt,
                         earn=bool(earn is not None and str(r.Code) in earn)))
    return dict(rows=rows, n_cand=int(len(cand)))


# 遊び1本（2026-10-30 本人「遊びがある日は遊び1本配信たのむね」）: 3本の外の代金1〜3億・前日比+12%以上の1位に +12%指値だけ・25万。
#  検証(uwick_bt/fade5y/RESULTS_play12_strict.md・1tick抜け): 5年 338本 PF2.48 +285万 DD10万・20年 PF2.77 DD21万・前後半とも2.5前後。
#  2位以下は5年 PF1.45/1.07 で弱い＝1位だけ（繰り上げなし）。100株で50万超の銘柄は見送り
# 2026-11-19 本人「遊びはやめる・消して」: 11/20分から遊びは出さない（計算もしない・本人chの文面からも消す）。2桁は続ける
ASOBI_STOP_FROM = "2026-11-20"
ASOBI_VA = (1e8, 3e8)
ASOBI_LIMIT_PCT = 0.12
ASOBI_SIZE = 250_000


def asobi_plan(bars: pd.DataFrame, asof, universe: set[str] | None, master, iss, alert, jsf_list, earn) -> dict | None:
    b = bars if universe is None else bars[bars["Code"].isin(universe)]
    b = b[b["Code"].map(is_common)]
    f = add_features(b)
    f = f.assign(nbars=f.groupby("Code")["C"].transform("size"))
    d = f[(f["Date"] == pd.Timestamp(asof)) & (f["C"] >= PRICE_MIN) & (f["Va"] >= ASOBI_VA[0]) & (f["Va"] < ASOBI_VA[1])
          & (f["ret1"] >= ASOBI_RET_MIN) & (f["nbars"] >= TOP3_MIN_BARS)].sort_values(["ret1", "Code"], ascending=[False, True])
    if d.empty:
        return None
    r = d.iloc[0]
    c5, c4 = str(r["Code"]), code4(r["Code"])
    lim = _lim(float(r["C"]), ASOBI_LIMIT_PCT)
    sh = int(ASOBI_SIZE / lim // 100 * 100) or (100 if lim * 100 <= 2 * ASOBI_SIZE else 0)
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    al = alert.get(c4) or {}; jt = jsf_list.get(c4, "")
    return dict(code=c4, name=str(names.get(c5, ""))[:12], close=float(r["C"]), ret1=float(r["ret1"]), va=float(r["Va"]),
                lim=lim, shares=sh, n=int(len(d)), seido="○" if iss.get(c4) == "2" else ("×" if iss.get(c4) else "?"),
                jsf_stop=bool(al.get("jsf_stop")) or "停止" in jt, jsf_warn=bool(al.get("jsf_warn")) or "注意喚起" in jt,
                earn=bool(earn is not None and c5 in earn))


# おまけ2桁（2026-11-07 本人「これをおまけにすればいいのでは？」・11/6 シンバイオ4582 を81円＋90円で実弾）:
#  終値30〜99円で、ストップ高で引けて、売買代金10億以上 → 翌日 +15% と +25% に半分ずつ指値（損切りなし・引成）。
#  株数は本人chと同じ「ストップ高で引けても損が7万以内」（建玉は最大75万）。遊び・今日の3本は終値100円以上なので重ならない。
#  検証(scratchpad sub100c.py・J-Q 5年・料0.3%・S高引けの買い戻しは引けと翌寄りの平均/悲観は翌寄り): 23本中19回約定 勝率79%
#  PF6.20/悲観4.46・年平均+23.7/+21.9万・年別すべてプラス・代金3億以上(33本)に広げても同じ形が最良。
#  指値をもっと上げると約定が減って合計は減る（+30%だけ 年+14万）。年に4〜5本しか出ない＝数字はぶれる。
KETA2_PX = (30.0, 100.0)
KETA2_VA_MIN = 1e9
KETA2_LEGS = ((0.15, 0.5), (0.25, 0.5))
KETA2_MAX = 2
# 2026-11-20 本人「2桁はやめる　今日から」: 年+7〜15万と小さく、担がれると1回−17.7万（25万の枠に重い）。
#  11/20分から2桁は出さない・注文にも入れない（11/20分の答え合わせからも外す）。
KETA2_STOP_FROM = "2026-11-20"


def keta2_plan(bars: pd.DataFrame, asof, universe: set[str] | None, master, iss, alert, jsf_list, earn,
               limits: tuple | None = None) -> list:
    """2桁株のストップ高引け（代金10億以上）。[{code, name, close, ret1, va, lad, ...}]。無ければ []。"""
    b = bars if universe is None else bars[bars["Code"].isin(universe)]
    b = b[b["Code"].map(is_common)]
    f = add_features(b)
    f = f.assign(nbars=f.groupby("Code")["C"].transform("size"))
    d = f[(f["Date"] == pd.Timestamp(asof)) & (f["C"] >= KETA2_PX[0]) & (f["C"] < KETA2_PX[1]) & (f["Va"] >= KETA2_VA_MIN)
          & (f["ret1"] >= ASOBI_RET_MIN) & (f["nbars"] >= TOP3_MIN_BARS) & f["prevC"].notna()]
    sclose = np.array([c >= p + band(p) - 1e-9 for c, p in zip(d["C"], d["prevC"])], dtype=bool)
    d = d[sclose].sort_values(["Va", "Code"], ascending=[False, True])
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    out = []
    for r in d.head(KETA2_MAX).itertuples():
        c5, c4 = str(r.Code), code4(r.Code)
        al = alert.get(c4) or {}; jt = jsf_list.get(c4, "")
        out.append(dict(code=c4, name=str(names.get(c5, ""))[:12], close=float(r.C), ret1=float(r.ret1), va=float(r.Va),
                        lad=[[L, s] for L, s in own_ladder(float(r.C), KETA2_LEGS, risk=(limits or (None, None))[0], cap=(limits or (None, None))[1])], n=int(len(d)),
                        seido="○" if iss.get(c4) == "2" else ("×" if iss.get(c4) else "?"),
                        jsf_stop=bool(al.get("jsf_stop")) or "停止" in jt, jsf_warn=bool(al.get("jsf_warn")) or "注意喚起" in jt,
                        earn=bool(earn is not None and c5 in earn)))
    return out


def _own_tags(x: dict) -> str:
    tags = [{"○": "制度信用○", "×": "制度信用×（一般信用の在庫次第）", "?": "貸借区分なし"}[x["seido"]]]
    if x["jsf_stop"]: tags.append("🚫売り禁（一般信用の在庫が要る）")
    elif x["jsf_warn"]: tags.append("⚠️注意喚起")
    if x["earn"]: tags.append("📄決算がらみ")
    return "・".join(tags)


# 本人chの入れ方 v2（2026-11-04 本人「両方を見て同じ銘柄は1回だけ、入れ方は+3%を残す案にする形。これがいいね」）
#  今日の3本＋友達chの1〜3位（今日の3本に無い銘柄）を、同じ銘柄は1回だけ。金額の1/3を+3%・2/3を+12%。
#  株数は「売った日にストップ高で引けても損が7万以内」から逆算（建玉は最大75万）。+3%の段で100株に届かない値段は+12%に一発。
#  検証(uwick_bt/fade5y・J-Q 5年・料0.3%): 年平均 中間+578万/悲観+431万・DD48/78万・最悪月-14/-48万（今の3本だけ 50万2段: +441/+314万・64/103万・-42/-72万）
#  11/7 に決めた「一発100株の値段は100株ずつ2段」(11/10分から・cd58a67) は v3 に置き換わったので、一度も使わずに外した。
# 本人chの入れ方 v3（2026-11-08 本人「2段 +7%と+15%にしたら これだこれにして もし金額50万こえても100株は必ずうつから レイ7000円なら7パ100 15パ100で」）
#  11/10分から。金額の1/3を+7%・2/3を+15%。株数の決め方（S高で引けても損7万以内・建玉は最大75万）は v2 と同じ。
#  どこかの段が100株に届かない値段は、各段100株は必ず入れる（7,000円なら 7,490円×100株＋8,050円×100株）。
#   このときS高引けの損は7万を、建玉は75万を超えることがある。
#  OWN_V3_HIGH="one" にすると、その値段は+15%に一発（100株は必ず）。11/8 の比較でのおすすめ案・本人の返事待ち。
#  検証(scratchpad grid1108/v3_1108/v4_1108・J-Q 5年・料0.3%・全部売れた場合・中間/悲観):
#   各段100株は必ず: 月平均+54.6万・DD 74/115万・最悪月 -53/-88万・10/1〜11/6 +59.4/+43.8万
#   +15%に一発:      月平均+54.2万・DD 44/80万・最悪月 -14/-64万・10/1〜11/6 +70.0/+56.2万
OWN_V2_FROM = "2026-11-06"        # この取引日から v2（11/05分は旧ルールで配信済み）
OWN_V3_FROM = "2026-11-10"        # この取引日から v3（11/09分までは v2 で配信済み＝答え合わせも配信どおり）
OWN_LEGS = ((0.03, 1 / 3), (0.12, 2 / 3))
OWN_LEGS_V3 = ((0.07, 1 / 3), (0.15, 2 / 3))
OWN_V3_HIGH = "each"              # 100株に届かない段がある値段: "each"=各段100株は必ず（本人 11/8）/ "one"=+15%に一発・100株は必ず
OWN_RISK_YEN = 70_000
OWN_CAP_YEN = 750_000
# 本人ch v4（2026-11-09 本人「今の分け方のまま、高い銘柄は+15%に一発にして、上限を損10万・100万までに広げる形で これでいいや」）: 11/11分から。
#  +7%に1/3・+15%に2/3 は同じ。どちらかの段が100株に届かない値段は +15%に一発（100株は必ず）。株数の上限を S高引け損10万・建玉100万に。
#  おまけ2桁は今までどおり 7万・75万（KETA2）。
#  検証(scratchpad own_size2_1109・本人chの母集団＝今日の3本＋友達ch v2 の上乗せ・料0.3%・全部売れた場合・中間/悲観):
#   5年  1年あたり +749/+547万 → +1,024/+769万・減った幅 78/122 → 62/119万・最悪日 -66/-106 → -35/-59万・1日の建玉 最大 556 → 614万
#   20年 1年あたり +412/+316万 → +551/+426万・減った幅 97/147 → 97/155万・負けた年 0/26 のまま
OWN_V4_FROM = "2026-11-11"
OWN_V4_HIGH = "one"
OWN_RISK_YEN_V4 = 100_000
OWN_CAP_YEN_V4 = 1_000_000
# 本人ch v5（2026-11-17 本人「おれのも50万で分配」）: 11/18分から 株数の上限を半分（S高引け損5万・建玉50万）。
#  指値（+7%に1/3・+15%に2/3・高い銘柄は+15%に一発・100株は必ず）は v4 のまま。おまけ2桁も 5万・50万。遊びは25万のまま。
OWN_V5_FROM = "2026-11-18"
OWN_RISK_YEN_V5 = 50_000
OWN_CAP_YEN_V5 = 500_000
# 同日 本人「見送りで」: 2段にできない値段は+15%に一発（枠に収まる株数）、それでも100株で損5万か建玉50万を超える銘柄は見送り。
#  検証(悲観・5年): 100株は必ず 年+370万 最大DD64万 最悪日−50万 → 見送り 年+370万 最大DD61万 最悪日−24万（見送り約5%・約定47→45%）
OWN_V5_HIGH = ""
# 本人ch v6（2026-11-19 本人「１銘柄５０万　１位も２位も　それを指値で株数指定して」）: 11/20分から「S高引け損5万」の上限をやめ、
#  1銘柄50万を +7%に1/3・+15%に2/3 の指値で割った株数（100株単位）。2段にできない値段は+15%に一発・100株で50万超は見送りは v5 のまま。
#  検証(+15%下限・張り付き込み・悲観・5年): v5 年+341万 DD65万 最悪日−29万 −25万超の日4回 → v6 年+368万 DD107万 最悪日−55万 −25万超の日14回
#  （20年 +193→+226万・DD162万で同じ）。おまけ2桁は 5万・50万のまま
OWN_V6_FROM = "2026-11-20"
# 同日 本人「そうしよか」: S高まで遠い安い株(100〜200円台)だけ株数が倍になり DD65→107万・最悪−28→−55万だった（差は全部 S高まで+25%以上の帯）
#  → 損5万の上限は戻す。残るのは「+15%の段がS高より上で置けない値段は50万を+7%に回す」だけ（ショーケース680円 200株→600株）
OWN_RISK_YEN_V6 = 50_000
OWN_CAP_YEN_V6 = 500_000
# 本人ch v7（2026-11-19 本人「それにして」）: 11/20分から 今日の3本の3位と友達chの銘柄だけ 2段目を+15%→+12%（+7%に1/3・+12%に2/3）。1位・2位は v6 のまま。
#  検証(f2ededeb…/kaizen*.py・+15%下限・貸借売り禁でない見送り・張り付き込み・悲観・損5万/50万): 5年 年+345→+361万 DD65→62万 最悪日−29→−28万 −25万超4回のまま 約定52→53%
#  ｜20年 +211→+224万 DD163万のまま。年ごとに今より下は5年1/6・20年8/26（−2〜−16万）。1位・2位を変える形はどれも落ち込みか最悪日が悪くなる
OWN_V7_FROM = "2026-11-20"
OWN_LEGS_V7_LOW = ((0.07, 1 / 3), (0.12, 2 / 3))


def _own_legs(trade_day: str, kind: str, pos: int = 0):
    """本人chの段。v7 から 今日の3本の3位(pos>=3)と友達chの銘柄は +7%1/3・+12%2/3、ほかは +7%1/3・+15%2/3。"""
    if trade_day >= OWN_V7_FROM and (kind == "友達" or pos >= 3):
        return OWN_LEGS_V7_LOW
    return OWN_LEGS_V3
# 同日 本人「じゃあはずして」: 11/18分から 今日の3本・友達の銘柄のうち「貸借で売り禁でない」玉は見送り（繰り上げなし）。売り禁と貸借でない玉は残す。
#  検証(悲観・張り付き込み・5年): 貸借・売り禁でない 323本 年+6万 勝ち÷負け1.06 最悪−163万（ビューティ花壇）／外すと 年+341万→+334万 最大DD162万→65万 最悪−28万
OWN_TAI_OUT_FROM = "2026-11-18"


def _tai_not_banned(x: dict) -> bool:
    """貸借銘柄（制度信用で売れる）で、売り禁（日証金停止）でない玉。"""
    return x.get("seido") == "○" and not (x.get("jsf_stop") or "停止" in (x.get("jsf_txt") or ""))


# 2026-12-01 本人「いま怖いのはビューティー花壇みたいにくらう事」「半分にして」: 12/2分から 1銘柄25万・S高引け損2.5万まで（半分）。
#  検証(f2ededeb…/stop_half.py・stick_size.py・5本・張り付き込み・悲観・5年): 今 年+373万 へこみ61万 最悪の1本−28万 ｜ 半分 +144万 29万 −13万。
#  張り付きはどの逆指値でも買えないので、効く守りは株数だけ（3日張り付いても損15万までの株数 +144万 42万 −13万 より半分が上）。戻すときは OWN_HALF_FROM を先の日付に。
OWN_HALF_FROM = "2026-12-09"   # 2026-12-08: 反映が遅れたので12/9分から（12/8分までは50万・損5万で配信どおり採点）
OWN_RISK_YEN_HALF = 25_000
OWN_CAP_YEN_HALF = 250_000


def _man(y: float) -> str:
    """円→「2.5」「5」（万の前の数字）。"""
    return f"{y / 10000:.1f}".rstrip("0").rstrip(".")


def _own_limits(trade_day: str) -> tuple[int, int]:
    """本人chの株数の上限（S高引け損・建玉）。v4 は 10万・100万、v5 は 5万・50万、12/2分からは 2.5万・25万。"""
    if trade_day >= OWN_HALF_FROM:
        return OWN_RISK_YEN_HALF, OWN_CAP_YEN_HALF
    if trade_day >= OWN_V6_FROM:
        return OWN_RISK_YEN_V6, OWN_CAP_YEN_V6
    if trade_day >= OWN_V5_FROM:
        return OWN_RISK_YEN_V5, OWN_CAP_YEN_V5
    return (OWN_RISK_YEN_V4, OWN_CAP_YEN_V4) if trade_day >= OWN_V4_FROM else (OWN_RISK_YEN, OWN_CAP_YEN)


def _keta2_limits(trade_day: str) -> tuple[int, int]:
    """おまけ2桁の上限。v5 から本人chと同じ 5万・50万、それまでは 7万・75万。"""
    return (OWN_RISK_YEN_V5, OWN_CAP_YEN_V5) if trade_day >= OWN_V5_FROM else (OWN_RISK_YEN, OWN_CAP_YEN)


def own_ladder(close: float, legs=OWN_LEGS, high: str = "", risk: float | None = None, cap: float | None = None,
               renorm: bool = False) -> list:
    """[(指値, 株数), ...]。ストップ高で引けたときの損が OWN_RISK_YEN 以内に収まる株数。収まらなければ []。legs はおまけ2桁と v3 が差し替える。
    どこかの段が100株に届かない値段は high で決める:
      ""     重い段（2/3の段）に一発。その一発も100株に届かなければ見送り（v2・おまけ2桁）
      "each" 各段100株は必ず（v3 本人 11/8）。S高引けの損と建玉が OWN_RISK_YEN・OWN_CAP_YEN を超えることがある
      "one"  重い段に一発・100株は必ず。建玉が OWN_CAP_YEN を超えることがある（v4 本人 11/9）
    risk・cap を渡すとその上限で（v4 は 10万・100万）。省略は OWN_RISK_YEN・OWN_CAP_YEN"""
    risk = OWN_RISK_YEN if risk is None else risk
    cap = OWN_CAP_YEN if cap is None else cap
    S = close + band(close)
    Ls = [(_lim(close, k), w) for k, w in legs]
    Ls = [(L, w) for L, w in Ls if L < S]
    if not Ls:
        return []
    if renorm:   # v6: S高より上で消えた段の分も残った段に回す（1銘柄50万を使い切る）
        tw = sum(w for _, w in Ls); Ls = [(L, w / tw) for L, w in Ls]
    size = min(cap, risk / sum(w * (S - L) / L for L, w in Ls))
    sh = [int(size * w / L // 100 * 100) for L, w in Ls]
    if min(sh) >= 100:
        return [(L, s) for (L, w), s in zip(Ls, sh)]
    if high == "each":
        return [(L, max(100, s)) for (L, w), s in zip(Ls, sh)]
    L0 = max(Ls, key=lambda t: t[1])[0]
    s0 = int(min(cap, risk / ((S - L0) / L0)) / L0 // 100 * 100)
    if high == "one":
        return [(L0, max(100, s0))]
    return [(L0, s0)] if s0 >= 100 else []


def own_orders(plan: dict) -> list:
    """本人chの注文の一覧（配信と答え合わせで同じものを使う）。[{x, lad, kind(3本/友達/遊び), same}]"""
    v2 = plan["trade_day"] >= OWN_V2_FROM
    v3 = plan["trade_day"] >= OWN_V3_FROM
    v4 = plan["trade_day"] >= OWN_V4_FROM
    rk, cp = _own_limits(plan["trade_day"])
    hi = OWN_V5_HIGH if plan["trade_day"] >= OWN_V5_FROM else OWN_V4_HIGH
    v6 = plan["trade_day"] >= OWN_V6_FROM
    td = plan["trade_day"]
    lad = ((lambda c, kind="3本", pos=0: own_ladder(c, _own_legs(td, kind, pos), hi, rk, cp, renorm=v6)) if v4
           else (lambda c, kind="3本", pos=0: own_ladder(c, OWN_LEGS_V3, OWN_V3_HIGH)) if v3
           else (lambda c, kind="3本", pos=0: own_ladder(c)) if v2 else (lambda c, kind="3本", pos=0: top3_ladder(c)))
    top = (plan.get("top3") or {}).get("rows", [])
    fgo = [x for x in friend_picks(plan) if not x["skip"]] if plan.get("rows") else []
    fcodes, tcodes = {x["code"] for x in fgo}, {x["code"] for x in top}
    out = [dict(x=x, lad=lad(x["close"], "3本", j), kind="3本", same=x["code"] in fcodes) for j, x in enumerate(top, 1)]
    if v2:
        out += [dict(x=x, lad=lad(x["close"], "友達"), kind="友達", same=False) for x in fgo if x["code"] not in tcodes]
    if plan["trade_day"] >= OWN_TAI_OUT_FROM:
        for o in out:
            if _tai_not_banned(o["x"]):
                o["lad"] = []; o["why"] = "貸借で売り禁でない"
    for o in out:
        w = _mkt_earn_why(plan, o["x"]["code"])
        if w:
            o["lad"] = []; o["why"] = w
    for o in out:
        w = _fund_why(plan, o["x"]["code"])
        if w and o["kind"] in ("3本", "友達"):
            o["lad"] = []; o["why"] = w
    for o in out:
        w = _up_why(plan, o["x"]["code"])
        if w and o["kind"] in ("3本", "友達"):
            o["lad"] = []; o["why"] = w
    a = plan.get("asobi")
    if a and a.get("shares"):
        out.append(dict(x=a, lad=[(a["lim"], a["shares"])], kind="遊び", same=False))
    for k in (plan.get("keta2") or []) if plan["trade_day"] < KETA2_STOP_FROM else []:
        if k.get("lad"):
            out.append(dict(x=k, lad=[(L, s) for L, s in k["lad"]], kind="2桁", same=False))
    return out


def _own_rule_txt(trade_day: str) -> str:
    """本人chの小字に書く段の置き方（v2/v3）。"""
    if trade_day < OWN_V3_FROM:
        return "金額の3分の1を+3%、3分の2を+12%に置く（+3%の段で100株に届かない値段は+12%に一発）。"
    a, b = (f"+{k * 100:.0f}%" for k, w in OWN_LEGS_V3)
    if trade_day >= OWN_V7_FROM:
        rk, cp = _own_limits(trade_day)
        c = f"+{OWN_LEGS_V7_LOW[1][0] * 100:.0f}%"
        return (f"1銘柄{_man(cp)}万を、3分の1を{a}、3分の2を{b}（{'3位以下' if trade_day >= OWN_TOP5_FROM else '3位'}と友達chの銘柄は{c}）の指値で割った株数。ただし売った日にS高で引けても損が{_man(rk)}万以内まで"
                f"（2段目がS高より上の値段は{a}に全部。どちらかの段が100株に届かない値段は2段目に一発。それでも100株で損{_man(rk)}万か{_man(cp)}万を超える銘柄は見送り）。")
    if trade_day >= OWN_V6_FROM:
        rk, cp = _own_limits(trade_day)
        return (f"1銘柄{_man(cp)}万を、3分の1を{a}、3分の2を{b}の指値で割った株数。ただし売った日にS高で引けても損が{_man(rk)}万以内まで"
                f"（{b}がS高より上の値段は{a}に全部。どちらかの段が100株に届かない値段は{b}に一発。それでも100株で損{_man(rk)}万か{_man(cp)}万を超える銘柄は見送り）。")
    if trade_day >= OWN_V5_FROM:
        rk, cp = _own_limits(trade_day)
        return (f"金額の3分の1を{a}、3分の2を{b}に置く（どちらかの段が100株に届かない値段は{b}に一発。"
                f"それでも100株で損{_man(rk)}万か建玉{_man(cp)}万を超える銘柄は見送り）。")
    if trade_day >= OWN_V4_FROM:
        return (f"金額の3分の1を{a}、3分の2を{b}に置く（どちらかの段が100株に届かない値段は{b}に一発。"
                f"100株は必ず入れるので建玉が{_own_limits(trade_day)[1] // 10000}万を超えることがある）。")
    if OWN_V3_HIGH == "each":
        return (f"金額の3分の1を{a}、3分の2を{b}に置く（100株に届かない段も100株は入れる。"
                f"その銘柄はS高で引けると損が{OWN_RISK_YEN // 10000}万を超えることがある）。")
    return (f"金額の3分の1を{a}、3分の2を{b}に置く（{a}の段で100株に届かない値段は{b}に一発。"
            f"100株は必ず入れるので建玉が{OWN_CAP_YEN // 10000}万を超えることがある）。")


def own_payload(plan: dict) -> dict:
    """本人ch: 今日の3本＋（v2から）友達chの銘柄＋遊び1本を1つの embed に。1銘柄1行で『売り 値段×株数』だけ。"""
    td = datetime.fromisoformat(plan["trade_day"])
    v2 = plan["trade_day"] >= OWN_V2_FROM
    risk_y, cap_y = _own_limits(plan["trade_day"])
    v6 = plan["trade_day"] >= OWN_V6_FROM
    orders = own_orders(plan)
    lines, cancel, notes = [], [], []
    i = 0; n = 0
    for o in orders:
        x = o["x"]
        if o["kind"] in ("遊び", "2桁"):
            continue
        head = f"{_CIRC[i]} `{x['code']}` {x['name']}"; i += 1
        if not o["lad"]:
            lines.append(f"{head}　見送り　" + (o.get("why") or f"100株で損{_man(risk_y)}万か{_man(cap_y)}万超")); continue
        tail = "　※友達chと同じ銘柄・入れるのは1回だけ" if o["same"] else ("　※友達chの銘柄" if o["kind"] == "友達" else "")
        lines.append(f"{head}　{_order_txt(o['lad'])}{tail}"); n += 1
        cancel.append((x["name"], x["close"] + band(x["close"])))
        worst = sum((x["close"] + band(x["close"]) - L) * s for L, s in o["lad"])
        over = f"・S高で引けたら損{worst / 1e4:.1f}万" if (v6 and o["kind"] != "2桁") or (v2 and worst > risk_y) else ""
        notes.append(f"-# {x['name']}　前日終値 {x['close']:,.0f}円（{x['ret1']*100:+.1f}%）・" + (_own_tags(x) if o["kind"] == "3本" else _friend_tags(x)) + over)
    if not (plan.get("top3") or {}).get("rows"):
        lines.insert(0, f"今日の{_top_n(plan['trade_day'])}本　候補なし（前日比+{_top3_min(plan['trade_day'])*100:.0f}%以上・代金3億以上が無い）")
    a = plan.get("asobi")
    if plan["trade_day"] >= ASOBI_STOP_FROM:
        pass
    elif a and a["shares"]:
        lines.append(f"🎲 遊び `{a['code']}` {a['name']}　売り {a['lim']:,.0f}円 × {a['shares']:,}株")
        cancel.append((a["name"], a["close"] + band(a["close"])))
        notes.append(f"-# {a['name']}（遊び）　前日終値 {a['close']:,.0f}円（{a['ret1']*100:+.1f}%・代金{a['va']/1e8:.1f}億）・{_own_tags(a)}")
        n += 1
    elif a:
        lines.append(f"🎲 遊び `{a['code']}` {a['name']}　見送り　100株で50万超")
    else:
        lines.append("🎲 遊び　なし")
    for k in plan.get("keta2") or []:      # おまけ2桁（出た日だけ1行）
        if k.get("lad"):
            lines.append(f"🎲 2桁 `{k['code']}` {k['name']}　{_order_txt(k['lad'])}")
            cancel.append((k["name"], k["close"] + band(k["close"])))
            notes.append(f"-# {k['name']}（2桁）　前日終値 {k['close']:,.0f}円（{k['ret1']*100:+.1f}%・S高引け・代金{k['va']/1e8:.0f}億）・{_own_tags(k)}")
            n += 1
        else:
            lines.append(f"🎲 2桁 `{k['code']}` {k['name']}　見送り　100株で損{_keta2_limits(plan['trade_day'])[0] // 10000}万超")
    if cancel:
        lines.append(_cancel_line(cancel))
        lines.append(BUYBACK_LINE)
    lines.append("")
    lines += notes
    if plan.get("tob_out"):
        lines.append("-# TOB/MBOで外した: " + "／".join(f"{x['name']} {x['ret1']*100:+.1f}%" for x in plan["tob_out"]))
    if plan.get("tob_checked") is False:
        lines.append("-# ⚠️ 適時開示が取れず TOB/MBO は未確認")
    if plan["trade_day"] >= OWN_TAI_OUT_FROM:
        if not plan.get("iss_checked", True):
            lines.append("-# ⚠️ 貸借区分が取れず「貸借で売り禁でない」の見送りは未確認")
        if not plan.get("alert_checked", True):
            lines.append("-# ⚠️ 規制銘柄情報が取れず、売り禁の銘柄を貸借として見送ったかもしれない")
    if plan["trade_day"] >= EARN_MKT_FROM and plan.get("earn_mkt") is None:
        lines.append("-# ⚠️ 決算の予定が取れず「売る日の場中に決算」の見送りは未確認")
    if plan["trade_day"] >= FUND_OUT_FROM and plan.get("fund") is None:
        lines.append("-# ⚠️ 適時開示が取れず「資金調達の開示」の見送りは未確認")
    if plan["trade_day"] >= UP_OUT_FROM and plan.get("up") is None:
        lines.append("-# ⚠️ 適時開示が取れず「上方修正の開示」の見送りは未確認")
    if v2:
        lines.append(("-# " if v6 else f"-# 1銘柄ごとに、売った日にストップ高で引けても損が{_man(risk_y)}万以内の株数（建玉は最大{_man(cap_y)}万）。")
                     + _own_rule_txt(plan["trade_day"]) +
                     f"今日の{_top_n(plan['trade_day'])}本＝前日比+{_top3_min(plan['trade_day'])*100:.0f}%以上・代金3億以上を大きい順に{_top_n(plan['trade_day'])}本。"
                     f"友達chの1〜{FRIEND_RANKS_V2 if plan['trade_day'] >= FRIEND_V2_FROM else FRIEND_RANKS}位で今日の{_top_n(plan['trade_day'])}本に無い銘柄も同じ入れ方で載せる。"
                     + ("貸借で売り禁でない銘柄は見送り（繰り上げなし）。" if plan["trade_day"] >= OWN_TAI_OUT_FROM else "")
                     + ("売る日の場中（15:30前）に決算が出る銘柄も見送り。" if plan["trade_day"] >= EARN_MKT_FROM else "")
                     + ("上げた日か前日15時以降に資金調達（新株・増資・第三者割当など）の開示がある銘柄も見送り。" if plan["trade_day"] >= FUND_OUT_FROM else "")
                     + ("同じ時間帯に業績予想の修正（下方と書いてある物は除く）がある銘柄も見送り。" if plan["trade_day"] >= UP_OUT_FROM else "")
                     + ("" if plan["trade_day"] >= ASOBI_STOP_FROM else
                        f"遊び＝代金1〜3億で+{ASOBI_RET_MIN*100:.0f}%以上の1位に+{ASOBI_LIMIT_PCT*100:.0f}%指値だけ25万。") + "損切りなし")
        if plan.get("keta2"):
            lines.append(f"-# 2桁＝終値100円未満でストップ高で引けて代金{KETA2_VA_MIN / 1e8:.0f}億以上の銘柄を、"
                         f"+{KETA2_LEGS[0][0]*100:.0f}%と+{KETA2_LEGS[1][0]*100:.0f}%に半分ずつ。"
                         + ("株数の決め方は上と同じ。" if plan["trade_day"] < OWN_V4_FROM else
                            f"株数はS高で引けても損{_keta2_limits(plan['trade_day'])[0] // 10000}万以内（建玉は最大{_keta2_limits(plan['trade_day'])[1] // 10000}万）。")
                         + "年に4〜5本しか出ない。損切りなし")
    else:
        lines.append(f"-# 今日の3本＝前日比+{TOP3_RET_MIN*100:.0f}%以上・代金3億以上を大きい順に3本。1本50万を+{TOP3_LIMIT_PCT*100:.0f}%と+{TOP3_LADDER_PCT2*100:.0f}%の2段"
                     f"（2段に分けられない値段は+{TOP3_LIMIT_PCT*100:.0f}%に一発・100株で50万超は100株だけ・最大100万）。"
                     f"遊び＝代金1〜3億で+{ASOBI_RET_MIN*100:.0f}%以上の1位に+{ASOBI_LIMIT_PCT*100:.0f}%指値だけ25万。損切りなし")
    title = f"🩳 {_md(td)} 今日の注文 {n}本" if n else f"🩳 {_md(td)} 今日の注文なし"
    return {"embeds": [{"title": title, "description": chr(10).join(lines)[:4000], "color": 0xFF8787 if n else 0x868E96}]}


def _own_payload_friend_new1(plan: dict) -> dict:   # 旧: 友達版1〜3位＋新①（10/29 毎日の3本に置き換え・数字の比較用に残す）
    """全体1〜3位のうち 前日比+17%以上 を1本50万で（除外に当たる順位は見送りと表示・繰り上げない）＋ 貸借版の1本。"""
    td = datetime.fromisoformat(plan["trade_day"])
    lines, n_go = [], 0
    for x in sorted(plan["rows"], key=lambda r: r["rank_all"]):
        if x["rank_all"] > OWN_RANKS:
            break
        if not x["strong"]:
            lines.append(f"{x['rank_all']}位 `{x['code']}` {x['name']}　前日比{x['ret1']*100:+.2f}%（+17%未満）→ 見送り")
            continue
        if x["reasons"]:
            lines.append(f"{x['rank_all']}位 `{x['code']}` {x['name']}　見送り（{'・'.join(x['reasons'])}）")
            continue
        lim = float(np.ceil(x["close"] * (1 + OWN_LIMIT_PCT) / _tick(x["close"])) * _tick(x["close"]))
        sh = int(SIZE_YEN / lim // 100 * 100)
        seido = {"○": "制度信用○", "×": "制度信用×（一般信用の在庫次第）", "?": "貸借区分なし"}[x["seido"]]
        warn = "　⚠️日証金 注意喚起" if x["jsf_warn"] else ""
        lines.append(f"{x['rank_all']}位 `{x['code']}` {x['name']}　前日終値 ¥{x['close']:,.0f}\n"
                     f"　🔴 当日中指値 ¥{lim:,.0f}（+{OWN_LIMIT_PCT*100:.0f}%）で空売り → 引成で買戻し\n"
                     f"　50万: {sh:,}株" + ("（100株で50万超）" if sh == 0 else "") + f"　{seido}{warn}")
        n_go += 1
    if not lines:
        lines.append("候補なし")
    if not n_go:
        lines.append("→ 撃つ玉なし")
    # 新①（上の1〜3位と同じ銘柄なら重ねて撃たない）
    go = {x["code"] for x in plan["rows"] if x["rank_all"] <= OWN_RANKS and x["strong"] and not x["reasons"]}
    lines.append("")
    nl, n_loan = _new1_lines(plan.get("new1"), go)
    lines += nl
    n_all = n_go + n_loan
    if n_all:
        lines.append(f"\n-# 寄りがS高張り付き（寄値＝値幅上限）なら取消。1本50万・最大{n_all * 50}万")
    return {"embeds": [{"title": f"🩳 {td:%m/%d(%a)} 友達版 {n_go}本＋新① {n_loan}本",
                        "description": "\n".join(lines), "color": 0xFF8787 if n_all else 0x868E96}]}


def post_own(plan: dict, dry_run: bool) -> bool:
    hook = os.getenv(OWN_WEBHOOK_ENV, "").strip()
    payload = own_payload(plan)
    if dry_run or not hook:
        print(f"---- 本人ch（{OWN_WEBHOOK_ENV}・dry-run / 未設定なら送らない）----")
        for e in payload["embeds"]:
            print(f"## {e['title']}\n{e['description']}\n")
        return False
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(hook, data=body, headers={"Content-Type": "application/json", "User-Agent": "kabuai-fade-notify/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            log(f"本人ch 送信OK status={r.status}")
            return True
    except Exception as e:  # noqa: BLE001  URL はログに出さない
        log(f"本人ch 送信失敗: {type(e).__name__}")
        return False


# ───────────────────────── 採点（score） ─────────────────────────
def fetch_day_bars_for(codes5: list[str], d: date) -> dict:
    """取引日 d の {code5: (O, C, H)}。pkl が指定されていればそこから、無ければ API の日付一括。"""
    pkl = os.getenv("FADE_NOTIFY_BARS_PKL", "").strip()
    if pkl:
        df = pd.read_pickle(pkl)
        df = df[(df["Date"] == pd.Timestamp(d)) & (df["Code"].astype(str).isin(codes5))]
        return {str(r.Code): (float(r.O), float(r.C), float(r.H)) for r in df.itertuples()}
    rows = _jq_pages("/equities/bars/daily", {"date": d.strftime("%Y-%m-%d")})
    out = {}
    want = set(codes5)
    for r in rows:
        c = str(r.get("Code", ""))
        if c in want:
            try:
                out[c] = (float(r["O"]), float(r["C"]), float(r["H"]))
            except (KeyError, TypeError, ValueError):
                continue
    return out


def build_score(plan: dict, bars: dict) -> dict:
    """友達ch の答え合わせ: 1〜3位（11/10分からは1〜5位）を 2段指値（今日の3本と同じ約定判定）で。見送りの順位は 寄→引 を参考に出すだけ。"""
    items = []
    for x in friend_picks(plan):
        oc = bars.get(x["code5"])
        rec = dict(f3=True, v2=plan["trade_day"] >= FRIEND_V2_FROM, code=x["code"], name=x["name"], rank_all=x["rank_all"], skip=x["skip"], legs=[])
        if not oc:
            rec.update(status="日足なし", yen=None); items.append(rec); continue
        o, c, h = oc
        rec.update(open=o, close=c, high=h)
        if x["skip"]:
            rec.update(status="見送り", yen=None); items.append(rec); continue
        if o >= x["ul1"] - 1e-9:
            rec.update(status="寄りS高張り付き→取消", yen=0); items.append(rec); continue
        yen = 0.0; got = False
        for L, sh in friend_ladder(x["close"], plan["trade_day"]):
            sell = _own_fill(o, h, L)
            rec["legs"].append(dict(lim=L, shares=sh, sell=sell))
            if sell is not None:
                got = True; yen += (sell - c) * sh
        rec.update(status="約定" if got else "届かず", yen=round(yen) if got else 0, sclose=bool(c >= x["ul1"] - 1e-9))
        items.append(rec)
    return dict(trade_day=plan["trade_day"], asof=plan["asof"], made=datetime.now(JST).strftime("%Y-%m-%d %H:%M"), items=items, sent=False)


def _own_fill(o: float, h: float, L: float):
    """BTと同じ約定判定（厳しめ）: 寄り≥指値なら寄り値・高値が指値を1ティック以上抜けたら指値・それ以外は不成立。"""
    if o >= L:
        return o
    return L if h >= L + _tick(L) else None


def build_own_score(plan: dict, bars: dict) -> dict:
    """本人chの答え合わせ（配信と同じ own_orders）。料・滑りなし・引け値で買い戻し。引けS高の日は印（比例配分で引成が付かない可能性）。"""
    items = []
    for od in own_orders(plan):
        x, lad, kind = od["x"], od["lad"], od["kind"]
        if not lad:
            continue
        c5 = x["code"] + "0"; oc = bars.get(c5)
        rec = dict(kind=kind, code=x["code"], name=x["name"], close_prev=x["close"], legs=[])
        if not oc:
            rec.update(status="日足なし", yen=None); items.append(rec); continue
        o, c, h = oc; ul = x["close"] + band(x["close"])
        if o >= ul - 1e-9:
            rec.update(status="寄りS高張り付き→取消", open=o, close=c, yen=0); items.append(rec); continue
        yen = 0.0; got = False
        for L, sh in lad:
            sell = _own_fill(o, h, L)
            if sell is None:
                rec["legs"].append(dict(lim=L, shares=sh, sell=None)); continue
            got = True; yen += (sell - c) * sh
            rec["legs"].append(dict(lim=L, shares=sh, sell=sell, pct=(sell - c) / sell * 100))
        rec.update(status="約定" if got else "届かず", open=o, close=c, high=h, yen=round(yen) if got else 0,
                   sclose=bool(c >= ul - 1e-9))
        items.append(rec)
    return dict(trade_day=plan["trade_day"], items=items)


def own_score_payload(own: dict, ledger: dict) -> dict:
    td = datetime.fromisoformat(own["trade_day"])
    lines = []
    for it in own["items"]:
        mark = "🎲" if it["kind"] in ("遊び", "2桁") else "🩳"
        head = f"{mark} `{it['code']}` {it['name']}"
        if it["status"] in ("日足なし", "寄りS高張り付き→取消", "届かず"):
            extra = ""
            if it.get("open") is not None:
                extra = f"　寄 {it['open']:,.0f} / 引 {it['close']:,.0f}"
            if it["status"] == "届かず" and it.get("high") is not None:
                lims = "・".join(f"{l['lim']:,.0f}" for l in it["legs"])
                extra += f" / 高 {it['high']:,.0f}（指値 {lims}）"
            lines.append(f"{head}: {it['status']}{extra}"); continue
        parts = [f"{l['sell']:,.0f}円×{l['shares']:,}株" for l in it["legs"] if l["sell"] is not None]
        miss = [f"{l['lim']:,.0f}円は届かず" for l in it["legs"] if l["sell"] is None]
        flag = "　⚠️引けS高（引成が付かなかった可能性・付かなければ翌朝寄りで買い戻し）" if it.get("sclose") else ""
        tail = f"（{'・'.join(miss)}）" if miss else ""
        lines.append(f"{head}: {' ＋ '.join(parts)} で売り → 引 {it['close']:,.0f}　**{it['yen']:+,}円**{tail}{flag}")
    if not lines:
        lines.append("対象なし")
    tot = {"3本": [], "遊び": []}
    for d, sc in sorted(ledger.get("scores", {}).items()):
        for it in (sc.get("own") or {}).get("items", []):
            if it.get("status") == "約定" and it.get("yen") is not None:
                tot.setdefault(it["kind"], []).append(it["yen"])
    for k, v in tot.items():
        if v:
            arr = np.array(v, dtype=float); w = arr[arr > 0].sum(); l = -arr[arr < 0].sum()
            pf = (w / l) if l > 0 else float("inf")
            lines.append(f"-# 通算 {k}: {len(arr)}本 勝ち{int((arr > 0).sum())} 合計 {arr.sum():+,.0f}円 PF {pf:.2f}")
    lines.append("-# 紙の答え合わせ（料・滑りなし・引け値で買い戻し・高値が指値を1ティック抜けた時だけ約定扱い）。実際の約定とは別。")
    return {"embeds": [{"title": f"📝 {_md(td)} 本人ch 答え合わせ", "description": chr(10).join(lines)[:4000], "color": 0x4DABF7}]}


def _post_hook(env: str, payload: dict, dry_run: bool, tag: str) -> bool:
    hook = os.getenv(env, "").strip()
    if dry_run or not hook:
        print(f"---- {tag}（{env}・dry-run / 未設定なら送らない）----")
        for e in payload["embeds"]:
            print(f"## {e['title']}")
            print(e["description"])
            print()
        return False
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(hook, data=body, headers={"Content-Type": "application/json", "User-Agent": "kabuai-fade-notify/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            log(f"{tag} 送信OK status={r.status}")
            return True
    except Exception as e:  # noqa: BLE001
        log(f"{tag} 送信失敗: {type(e).__name__}")
        return False


def score_payload(score: dict, ledger: dict) -> dict:
    td = datetime.fromisoformat(score["trade_day"])
    lines = []
    for it in score["items"]:
        head = f"{it['rank_all']}位 `{it['code']}` {it['name']}"
        oc = f"寄 {it['open']:,.0f} / 引 {it['close']:,.0f}" if it.get("open") is not None else ""
        if it["status"] == "日足なし":
            lines.append(f"{head}: 日足なし")
        elif it["status"] == "見送り":
            lines.append(f"{head}: 見送り（{it['skip']}）　{oc}")
        elif it["status"] in ("寄りS高張り付き→取消", "届かず"):
            lims = "・".join(f"{l['lim']:,.0f}" for l in it["legs"])
            lines.append(f"🩳 {head}: {it['status']}　{oc} / 高 {it['high']:,.0f}" + (f"（指値 {lims}）" if lims else ""))
        else:
            parts = [f"{l['sell']:,.0f}円×{l['shares']:,}株" for l in it["legs"] if l["sell"] is not None]
            miss = [f"{l['lim']:,.0f}円は届かず" for l in it["legs"] if l["sell"] is None]
            flag = "　⚠️引けS高（引成が付かなかった可能性）" if it.get("sclose") else ""
            lines.append(f"🩳 {head}: {' ＋ '.join(parts)} で売り → 引 {it['close']:,.0f}　**{it['yen']:+,}円**"
                         + (f"（{'・'.join(miss)}）" if miss else "") + flag)
    if not lines:
        lines.append("対象なし")
    # 通算（2段指値の形になってから＝f3 の約定分だけ）
    v = [it["yen"] for s in ledger.get("scores", {}).values() for it in s.get("items", [])
         if it.get("f3") and it.get("status") == "約定" and it.get("yen") is not None]
    if v:
        arr = np.array(v, dtype=float); w = arr[arr > 0].sum(); l = -arr[arr < 0].sum()
        pf = (w / l) if l > 0 else float("inf")
        lines += ["", f"通算（2段指値）{len(arr)}本: 勝ち{int((arr > 0).sum())}　合計 {arr.sum():+,.0f}円　PF {pf:.2f}"]
        v2s = [it["yen"] for s in ledger.get("scores", {}).values() for it in s.get("items", [])
               if it.get("v2") and it.get("status") == "約定" and it.get("yen") is not None]
        if v2s:
            a2 = np.array(v2s, dtype=float); w2 = a2[a2 > 0].sum(); l2 = -a2[a2 < 0].sum()
            lines.append(f"うち11/10からの新ルール（1〜5位・+7%と+12%）{len(a2)}本: 勝ち{int((a2 > 0).sum())}　合計 {a2.sum():+,.0f}円　"
                         f"PF {(w2 / l2) if l2 > 0 else float('inf'):.2f}")
    lines.append("-# 紙の答え合わせ（料・滑りなし・引け値で買い戻し・高値が指値を1ティック抜けた時だけ約定扱い）。実際の約定・在庫は反映していない。")
    return {"embeds": [{"title": f"📝 {_md(td)} 売りフェード（友達版）答え合わせ", "description": "\n".join(lines)[:4000], "color": 0x4DABF7}]}


# ───────────────────────── Discord / 台帳 ─────────────────────────
def post_discord(payload: dict, dry_run: bool) -> bool:
    if FRIEND_CH_STOP:   # 2026-12-09 本人「配信いらないとめて」＝友達chには何も送らない
        log("友達chは停止中（FRIEND_CH_STOP）→ 送らない")
        return False
    hook = os.getenv("DISCORD_WEBHOOK_FADE_URL", "").strip()
    if dry_run or not hook:
        print("---- 送信内容（dry-run / webhook未設定）----")
        for e in payload.get("embeds", []):
            print(f"## {e['title']}\n{e['description']}\n")
        return False
    body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(hook, data=body, headers={"Content-Type": "application/json",
                                                          "User-Agent": "kabuai-fade-notify/1.0"})
    try:
        with urllib.request.urlopen(req, timeout=30) as r:
            log(f"discord 送信OK status={r.status}")
            return True
    except urllib.error.HTTPError as e:
        log(f"discord 送信失敗 status={e.code}")     # URL はログに出さない
        return False
    except Exception as e:  # noqa: BLE001
        log(f"discord 送信失敗: {type(e).__name__}")
        return False


def load_ledger() -> dict:
    if LEDGER.exists():
        return json.loads(LEDGER.read_text(encoding="utf-8"))
    return {"plans": {}, "scores": {}}


def save_ledger(led: dict) -> None:
    tmp = LEDGER.with_suffix(".tmp")
    tmp.write_text(json.dumps(led, ensure_ascii=False, indent=1), encoding="utf-8")
    os.replace(tmp, LEDGER)


# ───────────────────────── モード ─────────────────────────
def run_evening(day: date, dry_run: bool, force: bool) -> int:
    """day = 基準日 D（その日の日足で翌営業日の計画）。"""
    if not is_trading_day(day) and not force:
        log(f"{day} は休場日 → 何もしない")
        return 0
    trade_day = next_trading_day(day)
    led = load_ledger()
    prev = led["plans"].get(trade_day.isoformat())
    if prev and prev.get("sent") and not force and not dry_run:
        log(f"{trade_day} の計画は送信済み → skip")
        return 0
    bars = load_bars(day)
    last = bars["Date"].max().date()
    if last != day:
        msg = f"🚨 日足が {last:%m/%d} までしか無く {day:%m/%d} 分がありません（J-Quants 未公開か取得失敗）。{trade_day:%m/%d} の計画は作りません"
        log(msg)
        if not dry_run:
            if FRIEND_CH_STOP:   # 2026-12-09〜 友達chは止めたので本人chへ
                _post_hook(OWN_WEBHOOK_ENV, {"embeds": [{"title": "🚨 売りフェード 計画なし", "description": msg, "color": 0xE03131}]},
                           dry_run, "本人ch 🚨")
            else:
                post_discord({"content": msg}, dry_run)
        return 1
    try:
        master = load_master()
    except Exception as e:  # noqa: BLE001
        log(f"master 取得失敗（市場区分・社名なしで続行）: {e}")
        master = pd.DataFrame(columns=["Code", "CoName", "MktNm", "S17"])
    universe = set(master.loc[master["S17"] != "99", "Code"]) if not master.empty else None
    cand = candidates_for_day(bars, day, universe)
    log(f"候補 {len(cand)} 銘柄")
    earn = fetch_earn_codes(day)
    iss = fetch_iss_map()
    alert = fetch_alert_map()
    jsf_list = fetch_jsf_list()
    tob = fetch_tob_codes(day)
    tob_set = tob or set()
    plan = build_plan(day, trade_day, cand, master, earn, iss, alert, jsf_list, tob_set)
    plan["tob_checked"] = tob is not None
    # 本人chの3本・遊び・2桁・新①は TOB/MBO を選ぶ前に外す（次の銘柄が繰り上がる）。友達chは順位はそのままで見送り。
    cand_nt = cand[~cand["Code"].isin(tob_set)] if "Code" in cand.columns else cand
    bars_nt = bars[~bars["Code"].isin(tob_set)]
    plan["new1"] = new1_plan(cand_nt, master, iss, alert, jsf_list)
    plan["top3"] = top3_plan(cand_nt, master, iss, alert, jsf_list, earn, _top3_min(trade_day.isoformat()), _top_n(trade_day.isoformat()))
    plan["asobi"] = (asobi_plan(bars_nt, day, universe, master, iss, alert, jsf_list, earn)
                     if trade_day.isoformat() < ASOBI_STOP_FROM else None)
    try:
        plan["keta2"] = [] if trade_day.isoformat() >= KETA2_STOP_FROM else keta2_plan(bars_nt, day, universe, master, iss, alert, jsf_list, earn, _keta2_limits(trade_day.isoformat()))
    except Exception as e:  # noqa: BLE001  おまけの失敗で本線の配信を止めない
        log(f"おまけ2桁の計算失敗（本線は続行）: {type(e).__name__}: {e}")
        plan["keta2"] = []
    if trade_day.isoformat() >= EARN_MKT_FROM:
        c5s = {x["code5"] for x in plan["rows"]} | {str(x.get("code5") or "") for x in (plan["top3"] or {}).get("rows", [])}
        c5s |= {code4(c) + "0" if len(str(c)) == 4 else str(c) for c in {x["code"] for x in (plan["top3"] or {}).get("rows", [])}}
        try:
            plan["earn_mkt"] = fetch_mkt_earn(trade_day, {c for c in c5s if c})
        except Exception as e:  # noqa: BLE001  取れなくても配信は止めない（⚠️を出す）
            log(f"場中決算の判定に失敗: {type(e).__name__}: {e}")
            plan["earn_mkt"] = None
    if trade_day.isoformat() >= FUND_OUT_FROM:
        try:
            plan["fund"] = fetch_fund_titles(day)
        except Exception as e:  # noqa: BLE001  取れなくても配信は止めない（⚠️を出す）
            log(f"資金調達の判定に失敗: {type(e).__name__}: {e}")
            plan["fund"] = None
        hit = [x["code"] for x in (plan["top3"] or {}).get("rows", []) if code4(x["code"]) in (plan["fund"] or {})]
        if hit:
            log("資金調達で見送り: " + " ".join(f"{c}({plan['fund'][code4(c)]})" for c in hit))
    if trade_day.isoformat() >= UP_OUT_FROM:
        try:
            plan["up"] = fetch_up_titles(day)
        except Exception as e:  # noqa: BLE001  取れなくても配信は止めない（⚠️を出す）
            log(f"上方修正の判定に失敗: {type(e).__name__}: {e}")
            plan["up"] = None
        hit = [x["code"] for x in (plan["top3"] or {}).get("rows", []) if code4(x["code"]) in (plan["up"] or {})]
        if hit:
            log("上方修正で見送り: " + " ".join(f"{c}({plan['up'][code4(c)]})" for c in hit))
    names = dict(zip(master["Code"], master["CoName"])) if not master.empty else {}
    out_rows = cand[cand["Code"].isin(tob_set)] if "Code" in cand.columns else cand.iloc[0:0]
    plan["tob_out"] = [dict(code=code4(r.Code), name=str(names.get(str(r.Code), ""))[:12], ret1=float(r.ret1))
                       for r in out_rows.sort_values("ret1", ascending=False).itertuples()]
    if plan["tob_out"]:
        log("TOB/MBO で外した: " + " ".join(f"{x['code']}({x['ret1']*100:+.1f}%)" for x in plan["tob_out"]))
    payload = plan_payload(plan)
    hold = os.getenv("FADE_NOTIFY_HOLD_UNTIL", "").strip()   # クラウド: 計算は先に済ませ、送るのは定刻（例 18:45 JST）
    if hold and not dry_run:
        hh, mm = map(int, hold.split(":"))
        now = datetime.now(JST)
        at = now.replace(hour=hh, minute=mm, second=0, microsecond=0)
        if now < at:
            log(f"{hold} まで待ってから送信")
            time.sleep((at - now).total_seconds())
    sent = post_discord(payload, dry_run)          # FRIEND_CH_STOP なら送らない
    plan["own_sent"] = post_own(plan, dry_run)
    # 送信済みの印（次の回・PC予備の skip に使う）: 友達chを止めている間は本人chが届いたかで立てる
    plan["sent"] = bool(plan["own_sent"]) if FRIEND_CH_STOP else bool(sent)
    if FRIEND_CH_STOP:
        plan["friend_stop"] = True
    if not dry_run:
        led["plans"][trade_day.isoformat()] = plan
        save_ledger(led)
    return 0


def run_score(day: date, dry_run: bool, force: bool) -> int:
    """day = 取引日（寄値→引値 を採点）。"""
    led = load_ledger()
    plan = led["plans"].get(day.isoformat())
    if not plan:
        log(f"{day} の計画が台帳に無い → 採点なし")
        return 0
    prev = led["scores"].get(day.isoformat())
    if prev and prev.get("sent") and not force and not dry_run:
        log(f"{day} の採点は送信済み → skip")
        return 0
    codes5 = [x["code5"] for x in plan["rows"]]
    codes5 += [x["code"] + "0" for x in (plan.get("top3") or {}).get("rows", [])]
    if plan.get("asobi"):
        codes5.append(plan["asobi"]["code"] + "0")
    codes5 += [k["code"] + "0" for k in plan.get("keta2") or []]
    try:
        bars = fetch_day_bars_for(codes5, day)
    except Exception as e:  # noqa: BLE001
        log(f"当日日足の取得失敗: {e}")
        bars = {}
    if not bars:
        # 15:40 は J-Quants の当日日足がまだ無いのが普通。通知はせず、18:45 の evening の頭（catch_up）で採点する
        log(f"{day:%m/%d} の日足がまだ無い → 18:45 の evening でまとめて採点")
        return 1
    score = build_score(plan, bars)
    if plan.get("top3") or plan.get("asobi") or plan.get("keta2"):
        score["own"] = build_own_score(plan, bars)    # 本人ch（今日の3本＋遊び）の答え合わせ（2026-10-31）
    if not dry_run:
        led["scores"][day.isoformat()] = score      # 通算に今日を含めてから本文を作る
    led_view = led if not dry_run else {**led, "scores": {**led.get("scores", {}), day.isoformat(): score}}
    payload = score_payload(score, led_view)
    sent = post_discord(payload, dry_run)          # FRIEND_CH_STOP なら送らない
    score["sent"] = bool(sent)
    if score.get("own"):
        score["own"]["sent"] = _post_hook(OWN_WEBHOOK_ENV, own_score_payload(score["own"], led_view), dry_run, "本人ch答え合わせ")
    if FRIEND_CH_STOP:
        # 送信済みの印（catch_up が毎晩やり直さないように）: 本人chの答え合わせが届いたか・本人chの分が無い日は済み
        score["sent"] = bool(score["own"]["sent"]) if score.get("own") else True
        score["friend_stop"] = True
    if not dry_run:
        led["scores"][day.isoformat()] = score
        save_ledger(led)
    return 0


def catch_up(day: date, dry_run: bool) -> None:
    """取引日が day 以前で、まだ採点を送っていない計画をまとめて採点する（2026-10-29: 15:40 は日足が未公開で毎回空振りしていた）。"""
    led = load_ledger()
    todo = [d for d, p in sorted(led["plans"].items())
            if d <= day.isoformat() and not (led["scores"].get(d) or {}).get("sent")]
    for d in todo:
        log(f"未採点の {d} を採点")
        run_score(date.fromisoformat(d), dry_run, force=False)


def main() -> int:
    try:
        from dotenv import load_dotenv
        load_dotenv(os.getenv("FADE_NOTIFY_DOTENV", "") or (PARENT / ".env"))   # ワークツリーから動かす時は本体の .env を指す
    except Exception:  # noqa: BLE001
        pass
    ap = argparse.ArgumentParser()
    ap.add_argument("--mode", choices=["evening", "score", "auto", "catchup"], default="auto")
    ap.add_argument("--date", help="evening: 基準日 D（既定=JST今日） / score: 取引日（既定=JST今日）")
    ap.add_argument("--dry-run", action="store_true", help="Discord に送らず表示だけ・台帳も書かない")
    ap.add_argument("--force", action="store_true", help="休場日ガード・送信済みガードを無視")
    a = ap.parse_args()
    now = datetime.now(JST)
    day = datetime.strptime(a.date, "%Y-%m-%d").date() if a.date else now.date()
    mode = a.mode
    if mode == "auto":
        mode = "score" if now.hour < 17 else "evening"
    if mode == "evening" and not a.date and now.hour < 17:
        # 18:45 に PC が落ちていて、翌朝などに起動後の取りこぼし実行になった時: 今日の日足はまだ無いので前の営業日を基準日にする
        day = now.date() - timedelta(days=1)
        while not is_trading_day(day):
            day -= timedelta(days=1)
        log(f"17時前の evening → 取りこぼし分として基準日を {day} に")
    log(f"mode={mode} date={day} dry_run={a.dry_run}")
    if mode == "evening":
        catch_up(day, a.dry_run)          # 今日の取引日の分と、取りこぼした日の採点を先に
        return run_evening(day, a.dry_run, a.force)
    if mode == "catchup":
        catch_up(day, a.dry_run)
        return 0
    return run_score(day, a.dry_run, a.force)


if __name__ == "__main__":
    sys.exit(main())
