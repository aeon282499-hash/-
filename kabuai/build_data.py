"""
build_data.py — KabuAI クローン フェーズ1 ドライバ

SPEC.md §6 の (1)データ取得層 + (2)指標計算 + (3)静的JSON生成 の最小版。
既定データソースは親プロジェクトの jquants_cache.pkl を再利用（API 不要・高速）。

  python build_data.py            # 既定ソースで latest.json + data/<日付>.json を生成
  KABUAI_DATA_SOURCE=jquants_api  # （将来）都度取得

出力は「計算済み指標のみ」。生 OHLCV は JSON に載せない（SPEC §1 ライセンス方針）。
"""
from __future__ import annotations

import json
import os
import sys
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path

import numpy as np
import pandas as pd
from dotenv import load_dotenv

try:
    sys.stdout.reconfigure(encoding="utf-8")
except Exception:
    pass

JST = timezone(timedelta(hours=9))  # runner は UTC のため、取得対象日は JST 基準で決める

HERE = Path(__file__).resolve().parent
PARENT = HERE.parent
DATA_DIR = HERE / "data"
DATA_DIR.mkdir(exist_ok=True)
load_dotenv(HERE / ".env")
load_dotenv(PARENT / ".env")  # 親のキーも拾う

from momentum import indicators, chart_series, SR_COEF, SR_WINDOW, GRADE_BANDS  # noqa: E402
import signals as sig  # noqa: E402
import signal_track  # noqa: E402
import ai_summary  # noqa: E402
import correlation  # noqa: E402  先物連動度タグ（yfinance は使用時にのみ import）

# ── 仮パラメータ ────────────────────────────────────────────
MIN_TURNOVER = 1e8     # 採点・シグナル検出・リバウンド判定の土台（全銘柄・不変）
# v3(2026-07-07): ✅買い候補として「表示」する床＝10億。板の厚い銘柄だけ推奨する。
# 採点/シグナル検出/全面リバウンド日の判定は MIN_TURNOVER(1億)の全銘柄のまま＝decouple。
# 根拠: _edge_by_turnover.py で反発・買い集めの勝率/PFは10億がピーク(小型偏重でない)、
#       _turnover_check.py で10億でも候補68件/日・毎日≥5件と枯れない。フロントが
#       各候補の turnover_oku で ≥ pick_min_oku を絞る。
PICK_MIN_TURNOVER = 1e9
# 値動き天井(2026-07-09): _edge_by_volatility.py(2023以降・買い系4.8万件・出口8日/-12%)で
# 20日平均日中値幅 3〜4%がPF1.60と最良、≥6%は勝率34%・2023-2026全年PF≤1.05の宝くじゾーン
# (勝てば+19%だが-12%損切り連発で期待値ゼロ)。ピック床と同じくフロントの「表示」だけ絞る。
PICK_MAX_RNG = 6.0
TOP_N = 50             # ランキング掲載件数
EXPORT_TOP = 120       # 詳細チャートJSONを書き出す上位件数（＋シグナル点灯銘柄）
CHART_DAYS = 60        # 詳細チャートの営業日数（≒3ヶ月）
SEG_MIN_NAMES = 8      # 区分別地合いプロキシを出す最低銘柄数（これ未満の区分は省略）
SOURCE = os.getenv("KABUAI_DATA_SOURCE", "jquants_cache")

# ── J-Quants V2 直接取得（CI 用。親 jquants_cache.pkl は 217MB/gitignore のため CI からは読めない） ──
JQUANTS_BASE = "https://api.jquants.com/v2"
API_LOOKBACK_DAYS = int(os.getenv("KABUAI_API_LOOKBACK", "140"))  # 60日チャートに指数ラインを満たすには≈120営業日必要


def load_jquants_cache() -> tuple[dict, dict, str]:
    """親 my-first-project/jquants_cache.pkl を再利用。"""
    import pickle

    path = PARENT / "jquants_cache.pkl"
    if not path.exists():
        raise FileNotFoundError(f"{path} が無い。親プロジェクトで cache 生成済みのはず。")
    with open(path, "rb") as f:
        c = pickle.load(f)
    data = c["all_data"]
    name_map = c.get("name_map", {}) or {}
    data_date = str(c.get("end", "") or "")
    if not data_date:
        mx = max(df.index.max() for df in data.values() if df is not None and len(df))
        data_date = mx.strftime("%Y-%m-%d")
    # キャッシュには市場区分が無いので best-effort で master から補完（キー無し/オフライン時は空）
    seg_map: dict = {}
    try:
        seg_map = _segment_map_from_master(_jquants_get("/equities/master", _jquants_key()))
    except Exception as e:
        print(f"[jquants_cache] 区分マップ取得スキップ（地合いは全体プロキシのみ）: {e}")
    return data, name_map, data_date, seg_map


def _jquants_key() -> str:
    key = (os.getenv("JQUANTS_API_KEY", "") or os.getenv("JQUANTS_REFRESH_TOKEN", "")).strip()
    if not key:
        raise ValueError("JQUANTS_API_KEY が未設定（CI Secrets / .env を確認）")
    return key


def _jquants_get(path: str, token: str, params: dict | None = None) -> dict:
    import requests
    verify = os.getenv("JQUANTS_VERIFY_SSL", "true").lower() not in ("0", "false", "no")
    resp = requests.get(f"{JQUANTS_BASE}{path}", headers={"x-api-key": token},
                        params=params or {}, timeout=60, verify=verify)
    resp.raise_for_status()
    return resp.json()


def _is_common_stock(code) -> bool:
    """J-Quants 5桁コードが普通株式か（5桁目='0'）。優先株式(94345等)は4桁切り詰めで
    本体(94340)と衝突し後勝ちで上書きするため、切り詰め前に必ずこれで弾く（2026-08-02）。"""
    c = str(code).strip()
    return len(c) < 5 or c[4] == "0"


SCALE_OF: dict = {}   # code4 → TOPIX規模区分(ScaleCategory)。🎯上髭の呼値(TOPIX500は細かい刻み)用・master読込時に埋める（2026-10-13）
RAW_SH: dict = {}     # code4 → 生値の日足(O/H/L/C/UL/Vo/Va)。🚀ストップ高（v8.13）用。CI の J-Quants 直取得の時だけ埋まる（UL＝その日の高値が上限に届いた印）


def _segment_map_from_master(master: dict) -> dict:
    """master(/equities/master) から code(4桁) → 市場区分(プライム/スタンダード/グロース)。"""
    seg: dict = {}
    for item in master.get("data", []):
        mkt = item.get("MktNm", "")
        code = str(item.get("Code", ""))[:4]
        if _is_common_stock(item.get("Code", "")):
            SCALE_OF[code] = str(item.get("ScaleCat") or item.get("ScaleCategory") or "")
        if "プライム" in mkt:
            seg[code] = "プライム"
        elif "スタンダード" in mkt:
            seg[code] = "スタンダード"
        elif "グロース" in mkt:
            seg[code] = "グロース"
    return seg


def _recent_trading_days(n: int) -> list[str]:
    import jpholiday
    days: list[str] = []
    # JST 基準の当日を起点に含める。当日 EOD が未公開なら J-Quants が 0 件を返すだけで、
    # data_date は実際にレコードが返った最新日（= 前営業日）に自動で下がる（無害）。
    # 公開され次第その日を拾えるので、朝/夕どちらのビルドでも最新を取りこぼさない。
    cur = datetime.now(JST).date()
    while len(days) < n:
        if cur.weekday() < 5 and not jpholiday.is_holiday(cur):
            days.append(cur.strftime("%Y-%m-%d"))
        cur -= timedelta(days=1)
    days.reverse()
    return days


def load_jquants_api() -> tuple[dict, dict, str]:
    """J-Quants V2 から日足を直接取得（screener.py と同方式）。CI 専用パス。
    返り値は load_jquants_cache と同形 (data, name_map, data_date)。"""
    token = _jquants_key()

    name_map: dict = {}
    seg_map: dict = {}
    try:
        master = _jquants_get("/equities/master", token)
        seg_map = _segment_map_from_master(master)
        for item in master.get("data", []):
            mkt = item.get("MktNm", "")
            if any(k in mkt for k in ("プライム", "スタンダード", "グロース")):
                if not _is_common_stock(item.get("Code", "")):
                    continue   # 優先株式（名前「〜（優先株式）」で本体を上書きしていた）
                code = str(item.get("Code", ""))[:4]
                name_map[code] = item.get("CoName", code)
        print(f"[jquants_api] master: {len(name_map)} 銘柄名ロード"
              f"（区分 P{sum(v=='プライム' for v in seg_map.values())}"
              f"/S{sum(v=='スタンダード' for v in seg_map.values())}"
              f"/G{sum(v=='グロース' for v in seg_map.values())}）")
    except Exception as e:
        print(f"[jquants_api] master 取得失敗: {e}（銘柄名なしで継続）")

    tdays = _recent_trading_days(API_LOOKBACK_DAYS)
    print(f"[jquants_api] {tdays[0]} 〜 {tdays[-1]}（{len(tdays)} 営業日）取得開始 …")
    records: list[dict] = []
    for i, ds in enumerate(tdays):
        pk = None
        while True:
            params = {"date": ds}
            if pk:
                params["pagination_key"] = pk
            try:
                d = _jquants_get("/equities/bars/daily", token, params)
                records.extend(d.get("data", []))
                pk = d.get("pagination_key")
                if not pk:
                    break
                time.sleep(1.2)
            except Exception as e:
                if "429" in str(e):
                    print("  [jquants_api] レート制限 → 60秒待機してリトライ")
                    time.sleep(60)
                    continue
                print(f"  [jquants_api] {ds} 取得失敗: {e}")
                break
        if (i + 1) % 10 == 0:
            print(f"  [jquants_api] {i + 1}/{len(tdays)} 日完了 …")
        time.sleep(1.2)  # 60req/分制限

    if not records:
        raise RuntimeError("J-Quants から 0 レコード。APIキー・契約プラン・日付を確認。")

    df_all = pd.DataFrame(records)
    required = {"Code", "Date", "AdjO", "AdjH", "AdjL", "AdjC", "AdjVo"}
    if not required.issubset(df_all.columns):
        raise RuntimeError(f"J-Quants カラム不足: {required - set(df_all.columns)}")
    df_all["Date"] = pd.to_datetime(df_all["Date"])
    df_all = df_all.rename(columns={"AdjO": "Open", "AdjH": "High", "AdjL": "Low",
                                    "AdjC": "Close", "AdjVo": "Volume"})
    # 株式ユニバース（プライム/スタンダード/グロース）に限定。bars/daily は ETF・REIT 等も
    # 返すため、master に無い銘柄を除外しないと指数や派生ファンドが上位に紛れ込む。
    allowed = set(name_map.keys())
    data: dict = {}
    n_drop_nonequity = 0
    for code, grp in df_all.groupby("Code"):
        if not _is_common_stock(code):      # 優先株式が本体の価格データを上書きするのを防ぐ
            continue
        c4 = str(code)[:4]
        if allowed and c4 not in allowed:   # master 取得失敗時(allowed空)はフィルタしない
            n_drop_nonequity += 1
            continue
        ticker = c4 + ".T"
        sub = grp[["Date", "Open", "High", "Low", "Close", "Volume"]].set_index("Date").sort_index()
        sub = sub.apply(pd.to_numeric, errors="coerce").dropna(subset=["Close"])
        if not sub.empty:
            data[ticker] = sub
            # 🚀S高（v8.13）: 調整前の生値と UL を残す（上限値＝その日の高値。終値が同じなら引けS高）
            if {"O", "H", "L", "C", "UL"}.issubset(grp.columns):
                try:
                    cols = ["Date", "O", "H", "L", "C", "UL"] + [k for k in ("Vo", "Va") if k in grp.columns]
                    rw = grp[cols].set_index("Date").sort_index()
                    RAW_SH[c4] = rw.apply(pd.to_numeric, errors="coerce")
                except Exception:
                    pass
    data_date = max(df.index.max() for df in data.values()).strftime("%Y-%m-%d")
    print(f"[jquants_api] {len(data)} 銘柄・最新日 {data_date}"
          f"（非株式 {n_drop_nonequity} 件を除外）")
    return data, name_map, data_date, seg_map


def _name(name_map: dict, ticker: str) -> str:
    for k in (ticker, ticker.replace(".T", ""), ticker[:4]):
        if k in name_map:
            return str(name_map[k])
    return ticker


def _grade_of(m: float) -> str:
    for thr, g in GRADE_BANDS:
        if m >= thr:
            return g
    return "D"


def export_stocks(data: dict, rows: list[dict], data_date: str, disclaimer: str) -> int:
    """ランキング上位＋シグナル点灯銘柄について、詳細チャートJSONを個別ファイルで書き出す。
    生OHLCVの一括配信ではなく『表示用に窓を限定した加工済みデータ』(SPEC §1)。"""
    sdir = DATA_DIR / "stocks"
    sdir.mkdir(exist_ok=True)
    targets = [r for r in rows if r["rank"] <= EXPORT_TOP or r.get("signals") or r.get("sell_end") or r.get("fade_pick")]
    keep = {"price", "momentum", "grade", "sr", "power", "rsi", "stab",
            "r1", "r5", "r10", "r20", "vr"}
    written = 0
    for r in targets:
        df = data.get(r["code"] + ".T")
        if df is None:
            continue
        payload = {
            "code": r["code"], "name": r["name"], "data_date": data_date, "rank": r["rank"],
            "indicators": {k: r[k] for k in keep},
            "signals": r.get("signals", []),
            "futures": ({"corr": r.get("futures_corr"), "tag": r["futures_tag"]}
                        if r.get("futures_tag") else None),
            "ai": r.get("ai"),
            "chart": chart_series(df, days=CHART_DAYS),
            "disclaimer": disclaimer,
            "chart_note": "日足は約3ヶ月・表示用に加工した参考データ（生データ配信ではありません）",
        }
        with open(sdir / f"{r['code']}.json", "w", encoding="utf-8") as f:
            json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        written += 1
    return written


def export_search_index(rows: list[dict], data_date: str, rows_illiq: list[dict] | None = None) -> int:
    """検索用の軽量インデックスを書き出す（latest.json はTOP50のみのため）。
    気になる銘柄をコード/名前で引いて、シグナルが点灯しているかを確認できるようにする。
    生OHLCVは載せず計算済み指標だけ（SPEC §1）。フロントが遅延fetchする独立ファイル。
    2026-06-12: 低流動銘柄(売買代金1億円未満)も illiq=1 フラグつきで収録（検索/詳細は全銘柄
    対応・ランキング/シグナルは従来どおり流動性フィルタ後のみ＝フロント側でilliqを除外）。"""
    keep = ("code", "name", "price", "momentum", "grade", "sr", "power", "rsi",
            "stab", "r1", "r5", "r10", "r20", "rank", "turnover_oku", "rng20", "sector")
    stocks = []
    for r in rows:
        o = {k: r[k] for k in keep}
        if r.get("signals"):          # 非点灯は省略（[]）してサイズ削減。フロントは signals||[] で受ける
            o["signals"] = r["signals"]
        if r.get("futures_tag"):      # 先物連動タグ（付与済み銘柄のみ・データ不足は省略=非表示）
            o["futures_corr"] = r.get("futures_corr")
            o["futures_tag"] = r["futures_tag"]
        stocks.append(o)
    for r in (rows_illiq or []):
        o = {k: r.get(k) for k in keep}
        o["illiq"] = 1                # 低流動＝採点・シグナル対象外（執行困難の正直表示）
        stocks.append(o)
    payload = {"schema": "kabuai-search-1", "data_date": data_date,
               "count": len(stocks), "stocks": stocks}
    with open(DATA_DIR / "search_index.json", "w", encoding="utf-8") as f:
        json.dump(payload, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    return len(stocks)


def _gauge_from_closes(closes: list, rows_for_breadth: list[dict], label: str, note: str) -> dict:
    """等加重プロキシ系列から地合いゲージ（0〜100＋ランク＋レジーム）を計算する純関数。"""
    if not closes:
        return {"available": False}
    mat = pd.concat(closes, axis=1, sort=True)
    daily = mat.pct_change().mean(axis=1)            # 等加重・日次リターン
    proxy = (1 + daily.fillna(0)).cumprod()
    win = daily.tail(SR_WINDOW).dropna()
    sd = float(win.std())
    if sd <= 0 or np.isnan(sd):
        return {"available": False}
    ma25 = float(proxy.tail(25).mean())
    ma_dev = float(proxy.iloc[-1] / ma25 - 1.0)                                   # 25日線乖離
    trail20 = float(proxy.iloc[-1] / proxy.iloc[-21] - 1.0) if len(proxy) > 21 else 0.0
    breadth = float(np.mean([1.0 if r["r5"] > 0 else 0.0 for r in rows_for_breadth])) if rows_for_breadth else 0.5

    # 地合いは 50 を中立とする回帰ゲージ（個別株の SR×18 とは別スケール）
    score = 50.0 + ma_dev * 100 * 1.5 + trail20 * 100 * 1.0 + (breadth - 0.5) * 100 * 0.6
    score = max(0.0, min(100.0, score))
    if proxy.iloc[-1] >= ma25 and trail20 >= 0:
        regime = "上げ"
    elif proxy.iloc[-1] < ma25 and trail20 < -0.03:
        regime = "強い下げ"
    else:
        regime = "下げ／もみ合い"
    sr_proxy = float((proxy.iloc[-1] / proxy.iloc[-min(SR_WINDOW, len(proxy) - 1)] - 1.0)
                     / (sd * np.sqrt(min(SR_WINDOW, len(win)))))
    return {
        "available": True,
        "label": label,
        "score": round(score, 1),
        "grade": _grade_of(score),
        "regime": regime,
        "breadth_pct": round(breadth * 100, 1),
        "ma_dev_pct": round(ma_dev * 100, 2),
        "trail20_pct": round(trail20 * 100, 2),
        "sr": round(sr_proxy, 2),
        "count": len(closes),
        "note": note,
    }


def _seg_closes(data: dict, rows_subset: list[dict]) -> list:
    out = []
    for r in rows_subset:
        df = data.get(r["code"] + ".T")
        if df is None or len(df) < SR_WINDOW + 2:
            continue
        out.append(df["Close"].astype(float).tail(70).rename(r["code"]))
    return out


def build_market(data: dict, scored_tickers: list[str], rows: list[dict],
                 seg_map: dict | None = None) -> dict:
    """流動性銘柄の等加重プロキシで地合いを 0〜100 + ランクで出す。
    公式指数（日経225/TOPIX等）は API プラン対象外のため使えない。代わりに保有株価から
    『市場全体』＋『プライム/スタンダード/グロース 区分別』の等加重プロキシを自前算出する
    （画面で“等加重プロキシ”である旨を明示）。日経225は J-Quants に存在しないため不可。"""
    overall = _gauge_from_closes(
        _seg_closes(data, rows), rows, "市場全体（東証・等加重プロキシ）",
        "公式指数（日経225/TOPIX等）はAPIプラン対象外。全銘柄の等加重プロキシで代替")
    if not overall.get("available"):
        return overall

    # 区分別（master の市場区分が取れているときのみ）
    if seg_map:
        segments = {}
        for key, jp in (("prime", "プライム"), ("standard", "スタンダード"), ("growth", "グロース")):
            sub = [r for r in rows if seg_map.get(r["code"]) == jp]
            cl = _seg_closes(data, sub)
            if len(cl) < SEG_MIN_NAMES:
                continue
            g = _gauge_from_closes(cl, sub, f"{jp}市場（等加重プロキシ）", "")
            if g.get("available"):
                segments[key] = g
        if segments:
            overall["segments"] = segments
            overall["segments_note"] = "東証3市場の区分別・等加重プロキシ（公式の市場指数ではありません）"
    return overall


def _edge_signal_keys(track: dict) -> set:
    """フロントの sigHasEdge と同じゲート＝出口エッジのある買いシグナル
    （いずれかの保有期間で勝率52%以上＆平均プラス）。業種の✅買い候補数の集計に使う。"""
    keys: set = set()
    if not track or not track.get("available"):
        return keys
    hs = track.get("horizons", [5, 10, 20])
    for k, g in (track.get("groups") or {}).items():
        best = None
        for h in hs:
            x = (g.get("h") or {}).get(str(h))
            if x and x.get("n"):
                if best is None or x["win"] > best["win"]:
                    best = x
        if best and best["win"] >= 52 and best["avg"] > 0:
            keys.add(k)
    return keys


def build_sector_heat(rows: list[dict], track: dict,
                      min_members: int = 5, top_n: int = 12) -> dict | None:
    """33業種ごとに 熱(=所属銘柄の指数の中央値)・広がり(=1ヶ月プラス率)・✅買い候補数 を集計し、
    熱の高い順にランキング。各業種に上位 top_n 銘柄を同梱（タップで展開＝ドリルダウン用）。
    熱い=今その業種に資金が来ている/過熱の記述子であって買い推奨ではない（買いは✅印を参照）。"""
    try:
        with open(PARENT / "sector33_map.json", encoding="utf-8") as f:
            raw = json.load(f)
    except Exception as e:
        print(f"[build] 業種マップ読込スキップ（業種熱なし）: {e}")
        return None
    sec_of = {str(k)[:4]: v for k, v in raw.items()}
    edge = _edge_signal_keys(track)
    from collections import defaultdict
    buckets: dict[str, list] = defaultdict(list)
    for r in rows:                       # rows=流動性ユニバース（採点・シグナル対象）
        sec = sec_of.get(r["code"])
        if sec:
            buckets[sec].append(r)
    sectors = []
    for sec, mem in buckets.items():
        if len(mem) < min_members:
            continue
        heat = sum(x["momentum"] for x in mem) / len(mem)   # 平均指数（業種の勢い）
        strong = sum(1 for x in mem if x["grade"] in ("S", "A"))  # 強い銘柄(指数60↑)
        breadth = round(100.0 * sum(1 for x in mem if x["r20"] > 0) / len(mem))
        buycand = sum(1 for x in mem if any(s in edge for s in (x.get("signals") or [])))
        mem.sort(key=lambda x: x["momentum"], reverse=True)
        top = [{"code": x["code"], "name": x["name"], "momentum": x["momentum"],
                "grade": x["grade"], "price": x["price"], "r1": x["r1"], "r5": x["r5"],
                "signals": x.get("signals") or []} for x in mem[:top_n]]
        sectors.append({"sector": sec, "n": len(mem), "heat": round(heat, 1),
                        "strong": strong, "breadth": breadth, "buycand": buycand, "top": top})
    # ✅検証済み買い候補の多い順（同数は平均指数=勢いで）。33業種は大箱で平均指数は団子に
    # なりがちなので、アプリのエッジ優先思想に合わせ「今いちばん買える業種」を上に出す。
    sectors.sort(key=lambda s: (s["buycand"], s["heat"]), reverse=True)
    return {
        "sectors": sectors,
        "top_n": top_n,
        "note": ("各業種の『熱（勢い）』＝所属銘柄の指数（勢いスコア）の平均。広がり＝1ヶ月プラスの銘柄割合。"
                 "✅＝検証済み買い候補の数。熱い業種＝いまその業種に資金が来ている/過熱の目安であって"
                 "買い推奨ではありません（買いは各銘柄の✅検証済み買い候補を参照）。"),
    }

# ── 🏆 勝ちやすい順張り（2026-09-09 本人「モメンタムをさらに良くして・買いの持ち越し・順張り」）──
# 検証: 立花26年(2001-26)+J-Quants(2022-26)・_bt_trend_rank_0909.py / _log_trend_composite2_0909.txt
#   現行mom指数の上位20＝翌日寄り→20日で市場比-0.56%/件・4時代すべてマイナス（勢いの強い順は買いの並び順にならない）
#   効くのは「低ボラ×120/250日の上昇×高すぎない株価」＝日内順位の和。最安10%と高い30%を除外した中で
#   上位20＝市場比+0.38%/20日・生+0.84%・勝ち年19/25・4時代全プラス(+0.41/+0.24/+0.32/+0.64)・40日+0.72。
#   J-Quants別ソース2022-26でも+0.58・5年全プラス。3枠×100万の単独システムとしては噪音床の上端＝
#   「単独で稼ぐ道具」ではなく「並び順の質」の改善。地合いが下がる時は一緒に下がる（市場比の性質）。
WIN_TURNOVER = 5e8          # 代金≥5億（BTと同じ）
WIN_PX_LO, WIN_PX_HI = 300, 20000
WIN_PRICE_BAND = (0.10, 0.70)   # 価格順位の下10%（生存者バイアスで水増し）と上30%（26年で最も負ける帯）を除外
WIN_TOP_N = 20
WIN_VOL_FLOOR = 0.5         # 60日ボラ%/日の下限。TOB・上場廃止待ちで値が動かない銘柄を弾く


def _pct_rank(vals: list[float]) -> list[float]:
    """0〜1 の百分位順位（平均法・小さいほど0側）。"""
    s = pd.Series(vals, dtype=float)
    return (s.rank(method="average", pct=True)).tolist()


def build_stophigh(data: dict, name_map: dict, data_date: str, seg_map: dict | None = None, sec_of: dict | None = None) -> dict:
    """🚀 今日のストップ高（v8.13・2026-12-05 本人「新しいタブで今日のストップ高」）。
    J-Quants の UL（その日の高値が値幅の上限＝ストップ高に届いた印）で決める。推定の上限値は使わない
    （explorer の近似は 網屋 7,700円＝上限7,710円の10円手前を S高 と数えていた）。
    区分: 終値＝高値 → 引け（始値・安値も同じなら 一日中＝寄らずの比例配分を含む）／終値＜高値 → 一時。
    株式だけ（master のプライム/スタンダード/グロース。ETF・REIT は入らない）。開示は ir_builder が取った直近の TDnet から。"""
    if not RAW_SH:
        return {"error": "ストップ高の印(UL)が無いデータ源（CI の J-Quants 直取得の時だけ作る）"}
    seg_map = seg_map or {}
    sec_of = sec_of or {}
    d = pd.Timestamp(data_date)
    eps = 1e-6
    items: list[dict] = []
    hist: dict = {}
    for c4, rw in RAW_SH.items():
        try:
            rw = rw[rw.index <= d]
            if rw.empty:
                continue
            tail = rw.tail(10)
            for ts, x in tail.iterrows():
                if x.get("UL") == 1:
                    h = hist.setdefault(ts.strftime("%Y-%m-%d"), [0, 0])
                    h[0] += 1
                    h[1] += int(x["C"] >= x["H"] - eps)
            if rw.index[-1] != d or rw["UL"].iloc[-1] != 1:
                continue
            o, hi, lo, c = (float(rw[k].iloc[-1]) for k in ("O", "H", "L", "C"))
            if not all(v == v and v > 0 for v in (o, hi, lo, c)):
                continue
            kind = "touch"
            if c >= hi - eps:
                kind = "allday" if (o >= hi - eps and lo >= hi - eps) else "close"
            prev = float(rw["C"].iloc[-2]) if len(rw) >= 2 else float("nan")
            r1 = None
            df = data.get(c4 + ".T")
            if df is not None and len(df) >= 2 and df.index[-1] == d and float(df["Close"].iloc[-2]) > 0:
                r1 = round((float(df["Close"].iloc[-1]) / float(df["Close"].iloc[-2]) - 1) * 100, 2)
            elif prev == prev and prev > 0:
                r1 = round((c / prev - 1) * 100, 2)
            streak, i = 0, len(rw) - 1
            while i >= 0 and rw["UL"].iloc[i] == 1 and rw["C"].iloc[i] >= rw["H"].iloc[i] - eps:
                streak += 1
                i -= 1
            n20 = int((rw["UL"].tail(20) == 1).sum())
            va = float(rw["Va"].iloc[-1]) if "Va" in rw else float("nan")
            volx = None
            if "Vo" in rw and len(rw) >= 6:
                base = float(rw["Vo"].iloc[-21:-1].mean())
                if base > 0:
                    volx = round(float(rw["Vo"].iloc[-1]) / base, 1)
            items.append({"code": c4, "name": str(name_map.get(c4, c4)), "mkt": seg_map.get(c4, ""), "sector": sec_of.get(c4, "") or "",
                          "kind": kind, "close": round(c, 1), "high": round(hi, 1), "open": round(o, 1),
                          "prev": round(prev, 1) if prev == prev else None, "r1": r1,
                          "va_oku": round(va / 1e8, 1) if va == va else None, "volx": volx, "streak": streak, "n20": n20,
                          "first": prev != prev})
        except Exception:
            continue
    # 直近の開示（ir_builder が取った TDnet・15営業日ぶん）を銘柄ごとに新しい順で4件まで
    by_code: dict = {}
    try:
        import ir_builder
        for r in (getattr(ir_builder, "LAST_ROWS_ALL", None) or []):
            if r.get("date") and r["date"] <= data_date:
                by_code.setdefault(str(r.get("code")), []).append(r)
    except Exception:
        pass
    for it in items:
        lst = sorted(by_code.get(it["code"], []), key=lambda r: (r["date"], r.get("time") or ""), reverse=True)[:4]
        it["ir"] = [{"date": r["date"], "time": r.get("time") or "", "title": str(r.get("title") or "")[:100], "pdf": r.get("pdf") or ""} for r in lst]
    order = {"allday": 0, "close": 0, "touch": 1}
    items.sort(key=lambda x: (order[x["kind"]], -(x["r1"] if x["r1"] is not None else -999)))
    days = sorted(hist.keys())[-10:]
    return {"date": data_date, "n": len(items), "n_close": sum(1 for x in items if x["kind"] in ("close", "allday")),
            "n_allday": sum(1 for x in items if x["kind"] == "allday"), "n_touch": sum(1 for x in items if x["kind"] == "touch"),
            "ir_days": len({r["date"] for v in by_code.values() for r in v}),
            "items": items, "history": [{"date": k, "n": hist[k][0], "n_close": hist[k][1]} for k in reversed(days)]}


NEBA_TICK = [(3000, 1), (5000, 5), (30000, 10), (50000, 50), (300000, 100), (500000, 500), (3000000, 1000), (30000000, 5000), (float("inf"), 10000)]


def build_neba(data: dict, name_map: dict, data_date: str, seg_map: dict | None = None) -> dict:
    """📏 値幅（v8.15・2026-12-05 本人「値幅スクリーニングタブも・終わり値が境目の1円下（99円とか）・
    ストップ高の切りのいい数字を意識させる終値（420円とか）」）。生の終値（RAW_SH）で4つに分ける:
      below ＝値幅の境目（100・200・500・700・1,000・1,500・2,000・3,000・5,000…円）の1呼値下（3,000円以下は1円下＝99・499・999…）
      sbound＝明日のS高（終値＋値幅）が境目ちょうど（70→100・420→500・850→1,000・1,600→2,000…）
      edge  ＝終値が境目ちょうど（明日の値幅が広がった直後）
      chain ＝S高を2〜3回続けると境目（260→340→420→500 など・境目ちょうどの株は除く）
    境目以外のキリ番のS高（320→400 等）は5年で差が無かったので入れない（_bt_neba_1205.py）。
    値幅は explorer_signals.PRICE_LIMITS（東証の表）。株式だけ・その日に売買のあった銘柄だけ。
    自分で決めた終値（指定）はフロントで data/neba_all.json（全銘柄の終値）と突き合わせる。"""
    if not RAW_SH:
        return {"error": "生の終値が無いデータ源（CI の J-Quants 直取得の時だけ作る）"}
    from explorer_signals import PRICE_LIMITS, limit_width
    seg_map = seg_map or {}
    bounds = [float(b) for b, _ in PRICE_LIMITS if b != float("inf")]
    bset = set(bounds)

    def tick_below(b: float) -> float:
        for lim, t in NEBA_TICK:
            if b <= lim:
                return float(t)
        return 10000.0

    d = pd.Timestamp(data_date)
    items: list[dict] = []
    allrows: list[list] = []
    for c4, rw in RAW_SH.items():
        try:
            if rw.empty or d not in rw.index:
                continue
            x = rw.loc[d]
            c = float(x["C"])
            if not (c == c and c > 0) or ("Vo" in rw and not (float(x["Vo"]) > 0)):
                continue
            r1 = prev = None
            df = data.get(c4 + ".T")
            if df is not None and len(df) >= 2 and df.index[-1] == d and float(df["Close"].iloc[-2]) > 0:
                prev = float(df["Close"].iloc[-2])          # 分割を直した前日終値＝今日の基準値段
                r1 = round((c / prev - 1) * 100, 2)
            va = float(x["Va"]) if "Va" in rw else float("nan")
            va_oku = round(va / 1e8, 2) if va == va else None
            name = str(name_map.get(c4, c4))
            allrows.append([c4, name, round(c, 1), r1, va_oku, round(c - prev, 1) if prev else None])   # [コード, 名前, 終値, 前日比%, 代金億, 前日比円]
            nb = next((b for b in bounds if b > c), None)
            w = float(limit_width(c))
            s1 = c + w
            tags, path = [], [s1]
            if nb is not None and c >= nb - tick_below(nb) - 1e-9:
                tags.append("below")
            if s1 in bset:
                tags.append("sbound")
            if c in bset:
                tags.append("edge")
            if s1 not in bset and c not in bset:     # 境目ちょうど（edge）は別の区分なので重ねない
                s2 = s1 + float(limit_width(s1)); path.append(s2)
                if s2 not in bset:
                    s3 = s2 + float(limit_width(s2)); path.append(s3)
                if path[-1] in bset:
                    tags.append("chain")
            if not tags:
                continue
            items.append({"code": c4, "name": name, "mkt": seg_map.get(c4, ""), "close": round(c, 1),
                          "diff": round(c - prev, 1) if prev else None, "r1": r1, "va_oku": va_oku, "tags": tags,
                          "nb": nb if "below" in tags else None, "w": w, "s_high": round(s1, 1), "s_pct": round(w / c * 100, 1),
                          "path": [round(v, 1) for v in path] if "chain" in tags else None,
                          "w_up": float(limit_width(nb)) if "below" in tags else None})
        except Exception:
            continue
    items.sort(key=lambda it: (it["close"], it["code"]))
    allrows.sort(key=lambda r: (r[2], r[0]))
    try:
        DATA_DIR.mkdir(parents=True, exist_ok=True)
        with open(DATA_DIR / "neba_all.json", "w", encoding="utf-8") as f:
            json.dump({"date": data_date, "rows": allrows}, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
    except Exception as e:
        print(f"[build] 📏値幅: neba_all.json を書けず（非致命）: {e}")
    cnt = lambda k: sum(1 for it in items if k in it["tags"])
    return {"date": data_date, "n_all": len(allrows), "n": len(items), "n_below": cnt("below"), "n_sbound": cnt("sbound"),
            "n_edge": cnt("edge"), "n_chain": cnt("chain"), "n_liq": sum(1 for it in items if (it["va_oku"] or 0) >= 1),
            "items": items, "limits": [[b, w] for b, w in PRICE_LIMITS[:15]]}


DBDT_P = dict(n=5, tol=0.03, dmin=0.10, minsep=10, maxlook=60, pre=20)   # _bt_dbdt_daily_1205.py の★アプリ設定（結果を見る前に固定）。終値ベース版 _bt_dbdt_close_1205.py も同じ設定
DBDT_BASIS = "close"     # v8.17（2026-12-05 夜 本人「もっと終値ベースで」）: 底・天井・ネックを全部 終値で見る（ヒゲを見ない）。"hl" で v8.16 の高値・安値版
DBDT_FORM_MAX = 0.05     # 形成中はネックまで5%以内だけ（5%以内で1日 片側6〜45本）


def _dbdt_find(o, h, l, c, t: int, side: int, form: bool, n=5, tol=0.03, dmin=0.10, minsep=10, maxlook=60, pre=20):
    """日足のダブルボトム(side=1)／ダブルトップ(side=-1)。my-first-project/_bt_dbdt_daily_1205.py の scan と同じ判定を t の1日だけ（未来を見ない）。
    form=False: t の終値が初めてネックを越えた（DB）／割った（DT）＝合図の日。
    form=True : t の時点で底（天井）が2つそろい、まだネックを越えていない形（＝明日の終値がネックを越えたら合図。2つ目は2日以上前）。
    h と l に終値を渡すと終値ベース（v8.17: 底＝終値の谷・ネック＝2つの底の間の一番高い終値・合図＝終値が初めてネックを上回った日＝終値でW完成）。"""
    N = len(c)
    if t < n + 2 or t >= N:
        return None
    end = t + 1 if form else t          # 形を見る窓は i+1 .. end-1（合図は前日まで・形成中は今日まで）
    if not form:
        if side == 1 and not (c[t] > h[t - 1]):
            return None
        if side == -1 and not (c[t] < l[t - 1]):
            return None
    lo = max(0, end - maxlook)
    for i in range(max(lo + n, n), end - n):
        if side == 1:
            if not all(l[i] < l[i - k] and l[i] <= l[i + k] for k in range(1, n + 1)):
                continue
            L1 = l[i]
            hi = i + 1 + int(np.argmax(h[i + 1:end])); Hn = h[hi]
            if hi >= end - 1:
                continue
            j = hi + 1 + int(np.argmin(l[hi + 1:end])); L2 = l[j]
            if j - i < minsep:
                continue
            if l[i:end].min() < L1 * (1 - tol) or abs(L2 - L1) / L1 > tol:
                continue
            if (Hn - max(L1, L2)) / Hn < dmin:
                continue
            if form:
                if not (c[t] <= Hn and c[t] > L2 and j <= t - 2):
                    continue
            elif not (c[t] > Hn):
                continue
            pm = h[max(0, i - pre):i]
            if pre > 0 and (len(pm) == 0 or pm.max() < L1 * (1 + dmin)):
                continue
            return {"i": i, "m": hi, "j": j, "b1": float(L1), "b2": float(L2), "neck": float(Hn)}
        else:
            if not all(h[i] > h[i - k] and h[i] >= h[i + k] for k in range(1, n + 1)):
                continue
            H1 = h[i]
            li = i + 1 + int(np.argmin(l[i + 1:end])); Lw = l[li]
            if li >= end - 1:
                continue
            j = li + 1 + int(np.argmax(h[li + 1:end])); H2 = h[j]
            if j - i < minsep:
                continue
            if h[i:end].max() > H1 * (1 + tol) or abs(H2 - H1) / H1 > tol:
                continue
            if (min(H1, H2) - Lw) / Lw < dmin:
                continue
            if form:
                if not (c[t] >= Lw and c[t] < H2 and j <= t - 2):
                    continue
            elif not (c[t] < Lw):
                continue
            pm = l[max(0, i - pre):i]
            if pre > 0 and (len(pm) == 0 or pm.min() > H1 * (1 - dmin)):
                continue
            return {"i": i, "m": li, "j": j, "b1": float(H1), "b2": float(H2), "neck": float(Lw)}
    return None


def build_dbdt(data: dict, name_map: dict, data_date: str, seg_map: dict | None = None) -> dict:
    """📐 ダブルボトム／ダブルトップ（日足・v8.16・2026-12-05 本人「日足のダブルボトムとダブルトップひろってほしい」）。
    調整済み日足（data）で、今日ネックを越えた（割った）株と、底（天井）が2つそろってネックの手前にいる株（形成中）。
    判定は _dbdt_find（10年の検証 _bt_dbdt_daily_1205.py と同じ式・同じ設定 DBDT_P）。代金は生の売買代金（RAW_SH）。
    v8.17（同日夜 本人「もっと終値ベースで仕様を変更して ダブルボトムっぽい日足で終わった日」）: DBDT_BASIS="close" で
    底・天井・ネックを全部 終値で見る＝今日の終値でW（M）が完成した株。10年の検証は _bt_dbdt_close_1205.py（同じ式に終値を渡す）。"""
    seg_map = seg_map or {}
    d = pd.Timestamp(data_date)
    items: list[dict] = []
    n_scan = 0
    n_form_all = {"db": 0, "dt": 0}
    ds = lambda ix: ix.strftime("%Y-%m-%d")
    for tk, df in data.items():
        try:
            if df is None or len(df) < 40 or df.index[-1] != d:
                continue
            x = df[["Open", "High", "Low", "Close"]].apply(pd.to_numeric, errors="coerce").dropna()
            if len(x) < 40 or x.index[-1] != d or not (x["Close"].iloc[-1] > 0):
                continue
            o, h, l, c = (x[k].to_numpy(float) for k in ("Open", "High", "Low", "Close"))
            n_scan += 1
            T = len(c) - 1
            c4 = tk.split(".")[0]
            for side in (1, -1):
                for form in (False, True):
                    r = _dbdt_find(o, c, c, c, T, side, form, **DBDT_P) if DBDT_BASIS == "close" else _dbdt_find(o, h, l, c, T, side, form, **DBDT_P)
                    if not r:
                        continue
                    if form:
                        n_form_all["db" if side == 1 else "dt"] += 1
                        if abs(r["neck"] / float(c[T]) - 1) > DBDT_FORM_MAX:   # 形成中は毎日150〜450本ある → ネックまで5%以内だけ載せる（v8.16.1: 画面の「ネックまで」と同じ ネック÷終値 で測る）
                            break
                    va = None
                    rw = RAW_SH.get(c4)
                    if rw is not None and d in rw.index and "Va" in rw:
                        v = float(rw.loc[d, "Va"]); va = v if v == v else None
                    if va is None and "Volume" in df:
                        v = float(df["Volume"].iloc[-1]) * float(c[T]); va = v if v == v else None
                    cl, nk = float(c[T]), r["neck"]
                    ext = min(r["b1"], r["b2"]) if side == 1 else max(r["b1"], r["b2"])
                    items.append({"code": c4, "name": str(name_map.get(c4, c4)), "mkt": seg_map.get(c4, ""),
                                  "side": "db" if side == 1 else "dt", "state": "form" if form else "break",
                                  "close": round(cl, 1), "r1": round((cl / float(c[T - 1]) - 1) * 100, 2) if c[T - 1] > 0 else None,
                                  "va_oku": round(va / 1e8, 2) if va is not None else None,
                                  "neck": round(nk, 1), "b1": round(r["b1"], 1), "b2": round(r["b2"], 1),
                                  "d1": ds(x.index[r["i"]]), "dm": ds(x.index[r["m"]]), "d2": ds(x.index[r["j"]]),
                                  "depth": round((nk / ext - 1) * 100 if side == 1 else (ext / nk - 1) * 100, 1),
                                  "gap": round((cl / nk - 1) * 100, 1)})
                    break          # 合図（今日越えた）があれば形成中は出さない
        except Exception:
            continue
    key = {("db", "break"): 0, ("db", "form"): 1, ("dt", "break"): 2, ("dt", "form"): 3}
    items.sort(key=lambda it: (key[(it["side"], it["state"])], abs(it["neck"] / it["close"] - 1) if it["state"] == "form" else -(it["va_oku"] or 0)))   # 形成中は画面の「ネックまで」と同じ物差しで近い順
    cnt = lambda s, st, liq=False: sum(1 for it in items if it["side"] == s and it["state"] == st and (not liq or (it["va_oku"] or 0) >= 1))
    return {"date": data_date, "basis": DBDT_BASIS, "n_scan": n_scan, "n": len(items), "form_max": DBDT_FORM_MAX * 100, "n_form_all": n_form_all,
            "n_db_break": cnt("db", "break"), "n_db_form": cnt("db", "form"), "n_dt_break": cnt("dt", "break"), "n_dt_form": cnt("dt", "form"),
            "n_liq": {k: cnt(*k.split("_"), True) for k in ("db_break", "db_form", "dt_break", "dt_form")},
            "p": DBDT_P, "items": items}


def build_winnable(rows: list[dict], data_date: str) -> dict:
    uni = [r for r in rows
           if r.get("vol60") is not None and r.get("ret120") is not None and r.get("ret250") is not None
           and r.get("turnover_oku") is not None and r["turnover_oku"] * 1e8 >= WIN_TURNOVER
           and WIN_PX_LO <= (r.get("price") or 0) <= WIN_PX_HI
           and r["vol60"] >= WIN_VOL_FLOOR                       # TOB等で値が張り付いた銘柄(ボラ≈0)は除外
           and r.get("name") and r["name"] != r["code"] and not r["name"].endswith(".T")]   # 名前無し(上場廃止予定・新規)は除外
    n_uni = len(uni)
    if n_uni < 30:
        return {"date": data_date, "n_universe": n_uni, "members": [], "note": "母集団不足"}
    pr = _pct_rank([r["price"] for r in uni])
    band = [r for r, p in zip(uni, pr) if WIN_PRICE_BAND[0] <= p <= WIN_PRICE_BAND[1]]
    r_lv = [1 - x for x in _pct_rank([r["vol60"] for r in band])]
    r_250 = _pct_rank([r["ret250"] for r in band])
    r_120 = _pct_rank([r["ret120"] for r in band])
    r_px = [1 - x for x in _pct_rank([r["price"] for r in band])]
    scored = []
    for r, a, b, c, d in zip(band, r_lv, r_250, r_120, r_px):
        sc = (a + b + c + d) / 4 * 100
        scored.append((sc, r, a, b, c, d))
    scored.sort(key=lambda z: -z[0])
    members = []
    for i, (sc, r, a, b, c, d) in enumerate(scored[:WIN_TOP_N], 1):
        members.append({
            "rank": i, "code": r["code"], "name": r["name"], "price": r["price"], "r1": r["r1"], "r20": r["r20"],
            "score": round(sc, 1), "vol60": r["vol60"], "ret120": r["ret120"], "ret250": r["ret250"],
            "turnover_oku": r["turnover_oku"], "sector": r.get("sector"), "grade": r.get("grade"),
            "momentum": r.get("momentum"),
            "why": (f"ボラ{r['vol60']:.1f}%/日(静か{a*100:.0f}点)・250日{r['ret250']:+.0f}%({b*100:.0f}点)"
                    f"・120日{r['ret120']:+.0f}%({c*100:.0f}点)・株価帯({d*100:.0f}点)"),
        })
    return {
        "date": data_date, "n_universe": n_uni, "n_band": len(band), "top_n": WIN_TOP_N, "members": members,
        "rule": "代金5億以上・株価300〜2万円・価格帯の下10%と上30%を除外 → 60日ボラが低い／250日上昇／120日上昇／株価が高すぎない の順位平均",
        "stats": {"period": "2001-2026(立花26年)+2022-26(J-Quants)", "vs_market_20d": "+0.38%", "raw_20d": "+0.84%",
                  "win_years": "19/25", "eras": "01-08 +0.41 / 09-16 +0.24 / 17-21 +0.32 / 22-26 +0.64", "fwd40": "+0.72%",
                  "mom_top20_vs_market_20d": "-0.56%"},
    }


def build() -> dict:
    if SOURCE == "jquants_cache":
        data, name_map, data_date, seg_map = load_jquants_cache()
    elif SOURCE == "jquants_api":
        data, name_map, data_date, seg_map = load_jquants_api()
    else:
        raise NotImplementedError(f"KABUAI_DATA_SOURCE={SOURCE} は未実装（jquants_cache / jquants_api）")

    t0 = time.time()
    # 業種マップ（33業種）を先読み。買い候補の分散キャップ＋「なぜ買い」表示用に各rowへ付与。
    try:
        with open(PARENT / "sector33_map.json", encoding="utf-8") as _sf:
            _sec_raw = json.load(_sf)
        SEC_OF = {str(k)[:4]: v for k, v in _sec_raw.items()}
    except Exception as _e:
        print(f"[build] 業種マップ先読みスキップ（分散キャップは無効化）: {_e}")
        SEC_OF = {}
    rows: list[dict] = []
    rows_illiq: list[dict] = []       # 低流動（検索/詳細にのみ載せる・採点/シグナル対象外）
    scored_tickers: list[str] = []
    n_skip = 0
    for ticker, df in data.items():
        ind = indicators(df)
        if ind is None:
            n_skip += 1
            continue
        target = rows
        if ind["turnover"] < MIN_TURNOVER:
            target = rows_illiq
        else:
            scored_tickers.append(ticker)
        target.append({
            "code": ticker.replace(".T", ""),
            "name": _name(name_map, ticker),
            "price": ind["price"],
            "momentum": ind["momentum"],
            "grade": ind["grade"],
            "sr": ind["sr"],
            "power": ind["power"],
            "rsi": ind["rsi"],
            "stab": ind["stab"],
            "r1": ind["r1"],
            "r5": ind["r5"],
            "r10": ind["r10"],
            "r20": ind["r20"],
            "vr": ind["vr"],
            "turnover_oku": round(ind["turnover"] / 1e8, 1),  # 売買代金(億円/日)。ピック床の絞りに使う
            "rng20": ind["rng20"],                            # 値動き%/日。ピック天井(宝くじ株除外)に使う
            "sector": SEC_OF.get(ticker.replace(".T", "")),   # 33業種（買い候補の分散キャップ用）
            "mom_hist": ind["mom_hist"],
            # 🔻売り（モメンタム終了）判定用（v4・2026-07-18）
            "ma5_dev": ind["ma5_dev"],
            "below5": ind["below5"],
            "down_candle": ind["down_candle"],
            "vol_x": ind["vol_x"],
            "off_peak20": ind["off_peak20"],
            "runup20": ind["runup20"],
            # 🏆勝ちやすい順張り（2026-09-09）用
            "vol60": ind["vol60"],
            "ret120": ind["ret120"],
            "ret250": ind["ret250"],
        })

    rows.sort(key=lambda x: x["momentum"], reverse=True)
    for i, r in enumerate(rows, 1):
        r["rank"] = i
    for r in rows_illiq:
        r["rank"] = None              # 低流動はランキング対象外（順位なし）

    grade_counts: dict[str, int] = {}
    for r in rows:
        grade_counts[r["grade"]] = grade_counts.get(r["grade"], 0) + 1

    # ── フェーズ3: シグナル判定（全 scored を走査） ──
    signals = sig.detect(rows)
    sig_counts = {k: signals["groups"][k]["count"] for k in signals["order"]}

    # ── 先物連動度タグ（2026-07-02 追加仕様・correlation.py） ──
    # 買い系シグナル点灯銘柄に、先物(既定=日経レバ 1570.T)との5分足リターン相関を付与。
    # 高連動=先物依存(押し目→反発の型が壊れやすい・注意) / 自力=自分の需給で動く(型が
    # 出やすい・狙い目)。yfinance が落ちていてもビルドは止めない（タグ無し=フロント非表示）。
    FUTURES_SIGNALS = ("strong_accum", "accum", "strong_reversal", "reversal")
    futures_meta = None
    try:
        f_codes = [r["code"] for r in rows
                   if any(k in FUTURES_SIGNALS for k in (r.get("signals") or []))]
        f_tags = correlation.tag_codes(f_codes) if f_codes else {}
        for r in rows:
            t = f_tags.get(r["code"])
            if t:
                r["futures_corr"] = t["futures_corr"]
                r["futures_tag"] = t["futures_tag"]
        for g in signals["groups"].values():   # members は detect 時のコピーなので別途反映
            for m in g["members"]:
                t = f_tags.get(m["code"])
                if t:
                    m["futures_corr"] = t["futures_corr"]
                    m["futures_tag"] = t["futures_tag"]
        futures_meta = {"bench": correlation.BENCHMARK_CODE,
                        "th_high": correlation.TH_HIGH, "th_mid": correlation.TH_MID,
                        "window": correlation.WINDOW,
                        "targets": len(f_codes), "tagged": len(f_tags)}
        print(f"[build] 先物連動タグ: 対象{len(f_codes)}銘柄 → 付与{len(f_tags)} "
              f"(bench={correlation.BENCHMARK_CODE})")
    except Exception as e:
        print(f"[build] 先物連動タグはスキップ（非致命）: {e}")

    # ── フェーズ11: 全面リバウンド判定（強反転の「広がり」ゲート） ──
    # bt_best_pick.py (2026-06-10・2021-2026・4636銘柄54万発動・翌朝寄りentry・出口8日/-12%・
    # 流動性1億円) で確定: 強反転のエッジは「その日の強反転点灯数」に強く依存する。
    #   点灯10件以上の日(全面リバウンド・年45-55日): 勝率62.5% 平均+2.16%/件 中央+2.00% 陽性年5/5
    #   点灯1-9件の日(散発・銘柄固有の下落):          勝率42.2% 平均-0.61%/件 2022-2025全year負け
    # 閾値感度は単調(5件+1.64%→10件+2.16%→20件+2.65%→30件+3.00%)でナイフエッジなし。
    # 広がり日は他の買い候補も持ち上げる(反転+0.90% vs 通常日+0.06% / accum系+0.71% vs +0.09%)。
    # 広がり日内ではK絞り(本命1点)より全件分散が有利(K=3で+1.33% vs 全件+2.16%)。
    REBOUND_B = 10
    sr_count = sig_counts.get("strong_reversal", 0)
    rebound = {
        "sr_count": sr_count,
        "threshold": REBOUND_B,
        "mode": "broad" if sr_count >= REBOUND_B else ("sparse" if sr_count >= 1 else "none"),
        "stats": {  # 上記BTの実測値(理論値・手数料/スリッページ未考慮)
            "broad": {"win": 62.5, "avg": 2.16, "med": 2.00, "n": 7737, "pos_years": "5/5"},
            "sparse": {"win": 42.2, "avg": -0.61, "n": 2707},
            "lift": {"reversal": [0.90, 0.06], "accum": [0.71, 0.09]},  # [広がり日, 通常日] 平均%
        },
        "note": ("強反転は『市場全体が深い下落から反発する日』にだけ強いエッジを持つ。"
                 "点灯が散発の日は銘柄固有の下落で、過去実績では強反転でも平均マイナス。"),
    }
    # 広がり日の実績ヒストリー（make_rebound_history.py で手元pklから月1事前計算・コミット）。
    # 無ければ単に出ない（CI単独でも壊れない・track_longterm と同じ運用）。
    rh_path = HERE / "rebound_history.json"
    if rh_path.exists():
        try:
            with open(rh_path, encoding="utf-8") as f:
                rh = json.load(f)
            if rh.get("threshold") == REBOUND_B and rh.get("recent"):
                rebound["history"] = rh
                print(f"[build] リバウンド履歴を注入: 広がり日{rh['summary']['days']}日 ({rh['generated']}時点)")
        except Exception as e:
            print(f"[build] リバウンド履歴読込スキップ: {e}")

    # ── フェーズ12: テーマ爆益（blast）セクション ──
    # 親リポのテーマトラッカーが毎朝コミットする dashboard_data.json から blast スコアを
    # 取り込む。検証(bt_exit/bt_exit_regime 2026-06-01): blast>=70 ×「翌寄り買い→8営業日
    # 保有・利確なし・SL-12%」= +2.36%/件・PF1.62(損切りなし理論値 +3.03%/PF1.84・n1481)。
    # バーベル型(勝率53.7%)・検証期間2025-04〜2026-05(1.1年)・下げ相場ではシグナル自然沈黙。
    # 朝ビルド(7時)はダッシュボード生成(8時台)より早いため、テーマ日付は1営業日古いことが
    # ある=セクションに日付を明示して正直に出す。無ければ非表示(非致命)。
    theme_blast = None
    tb_path = HERE.parent / "dashboard_data.json"
    if tb_path.exists():
        try:
            with open(tb_path, encoding="utf-8") as f:
                tb = json.load(f)
            members = []
            for s in tb.get("stocks", []):
                bl = s.get("blast")
                if bl is None or bl < 50:        # 50未満は載せない(本命70+/参考50-69)
                    continue
                members.append({
                    "code": str(s.get("ticker", "")).replace(".T", ""),
                    "name": s.get("name", ""),
                    "theme": s.get("theme", ""),
                    "blast": round(float(bl), 1),
                    "heat": s.get("theme_heat"),
                    "dev": s.get("dev"),
                    "r20": round(float(s.get("r20", 0)) * 100, 1) if s.get("r20") is not None else None,
                    "vr": s.get("vr"),
                    "price": s.get("close"),
                    "overext": bool(s.get("overextended")),
                })
            members.sort(key=lambda x: x["blast"], reverse=True)
            theme_blast = {
                "date": tb.get("date"),
                "threshold": 70,
                "plan": {"hold": 8, "sl": 12, "tp": None,
                         "text": "翌寄り買い → 約8営業日保有・利確なし(勝ち馬は走らせる)・損切り-12%(保険)"},
                "stats": {"win": 53.7, "avg": 2.36, "pf": 1.62, "stop_rate": 22,
                          "avg_nostop": 3.03, "pf_nostop": 1.84, "n": 1481,
                          "period": "2025-04〜2026-05"},
                "members": members[:24],
                "n_hot": sum(1 for m in members if m["blast"] >= 70),
                "note": ("テーマ銘柄(約140)のうち「もう走っている×超ホットなテーマ×大商い」の継続型スコア。"
                         "勝率53%で裾の大化けを取りに行くバーベル型＝損切り-12%の厳守が前提。"
                         "下げ相場では条件が同時成立しにくくシグナルが自然に減る(内蔵プロテクション)。"),
            }
            print(f"[build] テーマ爆益: {tb.get('date')} 時点 blast50+={len(members)} / 70+={theme_blast['n_hot']}")
        except Exception as e:
            print(f"[build] テーマ爆益読込スキップ: {e}")

    # ── フェーズ13: 今日のセクターローテ（当日寄りで執行するシグナルの取り込み） ──
    # 親リポの main_sector_theme.py が毎朝8:25頃にコミットする today_signals_sector_theme.json
    # を表示する（Discord配信は停止済み=アプリ集約）。朝8:40の追加ビルドで当日分を寄り前に公開。
    # 7時ビルド時点では前営業日の断面になるため is_today フラグで正直に区別する。
    # BT実績: BUY=スイング条件×(セクター上位50% OR テーマ語) PF1.31/+459%、
    #         SELL=最弱セクター急騰売り PF1.37/+45.9%/全5年プラス(1日1件上限)。
    sector_today = None
    st_path = HERE.parent / "today_signals_sector_theme.json"
    if st_path.exists():
        try:
            with open(st_path, encoding="utf-8") as f:
                stj = json.load(f)
            today_jst_str = datetime.now(JST).strftime("%Y-%m-%d")
            def _st_row(s, sell=False):
                r = {"code": str(s.get("ticker", "")).replace(".T", ""),
                     "name": s.get("name", ""), "rsi": s.get("rsi"),
                     "dev": s.get("deviation"), "price": s.get("prev_close"),
                     "turnover_oku": round(float(s.get("turnover_oku", 0)), 0),
                     "sector": s.get("sector", "")}
                if sell:
                    r["day_change"] = s.get("day_change")
                else:
                    r["in_theme"] = bool(s.get("in_theme"))
                return r
            sector_today = {
                "date": stj.get("date"),
                "is_today": stj.get("date") == today_jst_str,
                "buy": [_st_row(s) for s in stj.get("signals", [])],
                "sell": [_st_row(s, sell=True) for s in stj.get("sell_signals", [])],
                "plan_buy": "当日9:00 寄り成行で買い → 損切り-3%/利確+5%のOCO・RSI50回復か3日目の大引けで手仕舞い",
                "plan_sell": "当日9:00 寄り成行で空売り → 損切り+3%/利確-5%・RSI50か3日目大引けで買い戻し",
                "stats": {"buy": {"pf": 1.31, "cum": 459}, "sell": {"pf": 1.37, "cum": 45.9, "pos_years": "5/5"}},
            }
            print(f"[build] セクターローテ: {stj.get('date')} 分 BUY{len(sector_today['buy'])}/SELL{len(sector_today['sell'])} "
                  f"(is_today={sector_today['is_today']})")
        except Exception as e:
            print(f"[build] セクターローテ読込スキップ: {e}")

    # ── 👑極み（売買シグナル極み=スイング実弾版の当日銘柄・2026-08-28本人依頼でタブ化）──
    # 親リポの main.py(前夜/朝ラン)がコミットする today_signals_kiwami.json（買い・買残回転1.2選定・
    # 寄指上限つき）と shadow_exit.py の kiwami_sell.json（売り台帳・損切り+2.5%/独立3枠）から
    # 「最新断面のentry分」を取り込む。前夜18:35頃の配信コミット→19:45保険ビルドで同夜反映・
    # 朝7:00/8:40ビルドで当日分を維持。dateは「執行する寄りの日」なので is_today でなく
    # fresh(=date>=今日＝これから執行する分か)で正直に区別する。執行・OCO・手仕舞いの正はDiscord配信。
    kiwami = None
    kb_path = HERE.parent / "today_signals_kiwami.json"
    ks_path = HERE.parent / "kiwami_sell.json"
    try:
        today_jst_str = datetime.now(JST).strftime("%Y-%m-%d")
        k_date, k_buy = None, []
        if kb_path.exists():
            with open(kb_path, encoding="utf-8") as f:
                kj = json.load(f)
            k_date = kj.get("date")
            for s in kj.get("signals", []):
                k_buy.append({"code": str(s.get("ticker", "")).replace(".T", ""),
                              "name": s.get("name", ""), "price": s.get("prev_close"),
                              "limit": s.get("limit_price"), "rsi": s.get("rsi"),
                              "dev": s.get("deviation"),
                              "turnover_oku": round(float(s.get("turnover", 0) or 0) / 1e8, 1)})
        k_sell = []
        if ks_path.exists():
            with open(ks_path, encoding="utf-8") as f:
                srows = json.load(f)
            sdates = [r.get("entry_date", "") for r in srows if r.get("entry_date")]
            sel_date = k_date or (max(sdates) if sdates else None)
            k_sell = [{"code": str(r.get("ticker", "")).replace(".T", ""),
                       "name": r.get("name", ""), "price": r.get("prev_close"),
                       "status": r.get("status")}
                      for r in srows if r.get("entry_date") == sel_date]
            k_date = k_date or sel_date
        if k_date:
            kiwami = {"date": k_date, "fresh": k_date >= today_jst_str,
                      "buy": k_buy, "sell": k_sell,
                      "plan_buy": "寄指（上限=表内の指値・寄りがそれ以下なら寄り値で約定/超えたら見送り）で買い → 以降はDiscord配信のOCO・15時判定どおり",
                      "plan_sell": "寄り成行で空売り → 損切り+2.5%・買いと独立の3枠 → 手仕舞いはDiscord配信どおり"}
            print(f"[build] 極み: {k_date} 分 BUY{len(k_buy)}/SELL{len(k_sell)} (fresh={kiwami['fresh']})")
    except Exception as e:
        print(f"[build] 極み読込スキップ: {e}")

    # 🎯 土俵（デイトレの銘柄選定・方向なし・2026-09-07本人依頼）: 親リポの arena_watchlist.py が
    # 前夜配信で生成・コミットする arena_watchlist.json をそのまま注入。上がる/下がるは付けない
    # （前夜データで翌日日中の上昇は選べない＝26年BT+AI OOSで確定）。人と注文が集まる順の一覧。
    arena = None
    ar_path = HERE.parent / "arena_watchlist.json"
    try:
        if ar_path.exists():
            with open(ar_path, encoding="utf-8") as f:
                arena = json.load(f)
            today_jst_str = datetime.now(JST).strftime("%Y-%m-%d")
            arena["fresh"] = str(arena.get("target_date", "")) >= today_jst_str
            print(f"[build] 土俵: {arena.get('target_date')} 分 {len(arena.get('rows', []))}本 (fresh={arena['fresh']})")
    except Exception as e:
        print(f"[build] 土俵読込スキップ: {e}")

    # ✂️ 上ヒゲ刈り取り候補（2026-10-04本人依頼）: 親リポの oshime5_candidates.py が前夜配信で生成・コミットする
    # oshime5_candidates.json をそのまま注入（TOPIX500×5日−5%以下×代金上位10・陰線高値+1ティック買いの監視リスト）。
    # 2026-10-09 本人「もういらない」で停止（前夜ステップ if: false・Windowsタスク Oshime5Live 削除・コードは残置）。
    # OSHIME5_STOPPED を None に戻せば再開。止まっている間は画面に「停止」だけ出し、古い候補を出さない。
    OSHIME5_STOPPED = "2026-10-09"
    oshime5 = None
    o5_path = HERE.parent / "oshime5_candidates.json"
    try:
        if OSHIME5_STOPPED:
            oshime5 = {"stopped": OSHIME5_STOPPED, "rows": [], "fresh": False}
            with open(DATA_DIR / "oshime5.json", "w", encoding="utf-8") as f:
                json.dump(oshime5, f, ensure_ascii=False, separators=(",", ":"))
            print(f"[build] 上ヒゲ刈り取り: {OSHIME5_STOPPED} で停止（候補は出さない）")
        elif o5_path.exists():
            with open(o5_path, encoding="utf-8") as f:
                oshime5 = json.load(f)
            oshime5["fresh"] = str(oshime5.get("target_date", "")) >= datetime.now(JST).strftime("%Y-%m-%d")
            with open(DATA_DIR / "oshime5.json", "w", encoding="utf-8") as f:      # v6画面（day.js）はこの小さいファイルだけ読む
                json.dump(oshime5, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
            print(f"[build] 上ヒゲ刈り取り: {oshime5.get('target_date')} 分 {len(oshime5.get('rows', []))}本 (fresh={oshime5['fresh']})")
    except Exception as e:
        oshime5 = None          # 壊れたJSON（NaN等）で latest.json ごと落とさない
        print(f"[build] 上ヒゲ刈り取り読込スキップ: {e}")

    # ── v4(2026-07-18): 🔻売り・モメンタム終了検出 ──
    # 「直近1ヶ月走った銘柄の上昇が終わった」をEODで検出する情報タブ（空売り推奨ではない・
    # デイトレ化しない=本人確定指示）。実データ検証: 高速7504/ベクトル6058は7/16夕方時点で
    # 検出→翌7/17も続落。条件: runup20≥+15%（モメンタム銘柄だった）× 終値5MA割れ ×
    # （陰線 or 前日比-2%以下）× 出来高が20日平均の1.3倍以上（=下げで商い増・資金抜け）。
    SELL_RUNUP_MIN = 15.0
    SELL_VOLX_MIN = 1.3
    SELL_TURNOVER_MIN_OKU = 5.0   # 売買代金5億以上（板の薄い銘柄のノイズ排除）
    sell_members = []
    for r in rows:
        try:
            if (r.get("runup20") is not None and r["runup20"] >= SELL_RUNUP_MIN
                    and r.get("ma5_dev") is not None and r["ma5_dev"] < 0
                    and (r.get("down_candle") or (r.get("r1") is not None and r["r1"] <= -2.0))
                    and r.get("vol_x") is not None and r["vol_x"] >= SELL_VOLX_MIN
                    and (r.get("turnover_oku") or 0) >= SELL_TURNOVER_MIN_OKU
                    and (r.get("price") or 0) >= 100):
                sell_members.append({
                    "code": r["code"], "name": r["name"], "price": r["price"],
                    "r1": r["r1"], "off_peak20": r["off_peak20"], "ma5_dev": r["ma5_dev"],
                    "vol_x": r["vol_x"], "below5": r["below5"], "runup20": r["runup20"],
                    "turnover_oku": r["turnover_oku"], "sector": r.get("sector"),
                })
        except Exception:
            continue
    # 初日(below5==1)を先頭に、次いで出来高倍率順＝「今日崩れた」が一番上
    sell_members.sort(key=lambda m: (0 if m["below5"] <= 1 else 1, -(m["vol_x"] or 0)))
    sell_members = sell_members[:30]
    # 掲載銘柄は詳細チャート(日足+5MA)を必ず見られるようにエクスポート対象へフラグ
    # （崩れ銘柄はランキング上位でもシグナル点灯でもないことが多く、素通しだとチャートなしになる）
    _sell_codes = {m["code"] for m in sell_members}
    for r in rows:
        if r["code"] in _sell_codes:
            r["sell_end"] = True

    # ── 信用データバッジ（スタンダードプラン2026-07-18開通・非致命） ──
    # 買残急増=イナゴ玉滞留・日々公表指定=規制近接は、どちらもモメンタム終焉の
    # 定番サイン。掲載30銘柄だけAPIで引く(≤60コール)。失敗/プラン外は無言スキップ。
    try:
        _tok = _jquants_key()
        _m_from = (datetime.now(JST) - timedelta(days=45)).strftime("%Y-%m-%d")
        _a_from = (datetime.now(JST) - timedelta(days=10)).strftime("%Y-%m-%d")
        for m in sell_members:
            try:
                mi = _jquants_get("/markets/margin-interest", _tok,
                                  {"code": m["code"], "from": _m_from}).get("data", [])
                if len(mi) >= 2:
                    mi = sorted(mi, key=lambda r: r["Date"])
                    last, prev = mi[-1], mi[0]
                    lv, pv = float(last.get("LongVol") or 0), float(prev.get("LongVol") or 0)
                    if pv > 0:
                        m["margin_chg"] = round((lv / pv - 1) * 100, 1)   # 買残の約4-6週変化率%
                al = _jquants_get("/markets/margin-alert", _tok,
                                  {"code": m["code"], "from": _a_from}).get("data", [])
                m["margin_alert"] = bool(al)                              # 日々公表銘柄に指定中か
                time.sleep(0.15)
            except Exception:
                continue
        n_badge = sum(1 for m in sell_members if m.get("margin_chg") is not None or m.get("margin_alert"))
        print(f"[build] 信用バッジ: {n_badge}/{len(sell_members)}銘柄に付与")
    except Exception as _e:
        print(f"[build] 信用バッジはスキップ（非致命）: {_e}")

    # ── 🪶信用軽バッジ（🐵ランキング・2026-07-20・_bt_margin_momentum.py 全銘柄10年BT） ──
    # 実証された構造は「買残が重いと悪い」ではなく「信用買残がほぼ無い(買残回転<0.25日)
    # 銘柄だけが上昇継続しやすい」: 両期間(2017-21/2022-26)×代金3分位の全6セルで軽い側が
    # プラス差・2019年以降は8年中7年プラス。重い側への警告は符号不安定=根拠なしなので
    # バッジは軽い側にだけ付ける。週次残高スナップショット1本で全銘柄分を引ける・非致命。
    DC_LIGHT_MAX = 0.25
    _snap = None; _snap_date = None     # v8: 🐵ランキングの空売り残高でも使う
    try:
        _tok = _jquants_key()
        for _back in range(3, 16):     # 直近の週次残高(金曜キー・翌週火曜公表)を遡って探す
            _ds = (datetime.now(JST) - timedelta(days=_back)).strftime("%Y-%m-%d")
            _mi = _jquants_get("/markets/margin-interest", _tok, {"date": _ds}).get("data", [])
            if _mi:
                _snap = {str(_r.get("Code", ""))[:4]: _r for _r in _mi
                         if _is_common_stock(_r.get("Code", ""))}
                print(f"[build] 🪶信用軽: 週次残高 {_ds} ({len(_snap)}銘柄)")
                _snap_date = _ds
                break
            time.sleep(0.2)
        if _snap:
            _n_light = 0
            for r in rows[:TOP_N]:
                if (r.get("momentum") or 0) < 60:      # BTの実証範囲=モメンタム点灯(S/A)のみ
                    continue
                _rec = _snap.get(r["code"])
                if _rec is None:
                    continue                           # 残高データなし→バッジ判定しない(fail-safe)
                _lv = _rec.get("LongVol")
                _adv = (r.get("turnover_oku") or 0) * 1e8
                _px = r.get("price") or 0
                if _lv is None or _adv <= 0 or _px <= 0:
                    continue
                _dc = float(_lv) * _px / _adv
                r["days_cover"] = round(_dc, 2)
                if _dc < DC_LIGHT_MAX:
                    _n_light += 1
            print(f"[build] 🪶信用軽: ランキング{TOP_N}銘柄中 {_n_light}件 (回転<{DC_LIGHT_MAX}日)")
    except Exception as _e:
        print(f"[build] 🪶信用軽はスキップ（非致命）: {_e}")
    sell_watch = {
        "date": data_date,
        "members": sell_members,
        "count": len(sell_members),
        "cond": {"runup20": SELL_RUNUP_MIN, "vol_x": SELL_VOLX_MIN,
                 "turnover_oku": SELL_TURNOVER_MIN_OKU},
        "note": ("直近1ヶ月で+15%以上走った銘柄が「終値5MA割れ×陰線×出来高増」で崩れた日を検出。"
                 "上昇モメンタムの終わりサイン＝保有者の出口検討・高値づかみ回避の参考情報。"
                 "空売りの推奨ではありません。"),
    }
    print(f"[build] 🔻売り(モメンタム終了): {len(sell_members)}件 (掲載{min(len(sell_members),30)})")

    # ── 🩳 デイトレ売り（フェード）・2026-07-23 本人指示でアプリ掲載 ──
    # Discord配信(daytrade_paper.daily_top_fades)と同一ロジックを直接import＝判定のズレなし
    # （建玉サイズ・値がさカットもCAPITAL_PER_TRADEに自動連動）。
    # 現行確定形(2026-08-01全軸検証完了): 前日+7% × 貸借○ × ATR5%↑ × 乖離12%↑ × 出来高6倍未満
    # × 張り付き除外(レンジ>5%) × 株価下限なし・並び順=25MA乖離とATR%の順位平均・上位2本。
    # 2026-08-05 1玉50万→100万（本人決定・8月は1番だけ建てる→8月末在庫実測で2本目判断）。
    # 売り禁(margin-alert)は除外せず🚫バッジ=本人指示「ハイカラで売れた」(制度✕でも
    # SBI一日信用HYPER/一般信用は別枠在庫)。利益の62%は売り禁玉=在庫が生命線(2026-08-05定量化)。
    fade: dict = {"date": data_date, "picks": [], "banned": 0, "go": 0}
    _iss, _alert = {}, {}          # 裁量デイトレ・ウォッチでも再利用
    try:
        if str(PARENT) not in sys.path:
            sys.path.insert(0, str(PARENT))
        import daytrade_paper as _dp
        _tok2 = _jquants_key()
        _iss = _dp.fetch_iss_map(_tok2)
        _ratio = _dp.fetch_ratio_map(_tok2)
        _alert = _dp.fetch_alert_map(_tok2)
        # ── 🐵ランキングの売り印と空売り残高（v8.0・2026-10-17 本人「売り金マークと空売り残高多いやつをわかりやすく・ランキングで銘柄選定するから」）
        #    貸借(空売り可)/🚫売り禁/⚠️注意喚起/規制/日々公表 ＋ 週次の売残(ShrtVol)・買残(LongVol)・取組倍率・売残の前週比・売残÷1日の出来高(日分)。非致命。
        try:
            _prev_snap = None
            if _snap_date:
                _d0 = datetime.strptime(_snap_date, "%Y-%m-%d")
                for _back in range(7, 12):
                    _pd = (_d0 - timedelta(days=_back)).strftime("%Y-%m-%d")
                    _pm = _jquants_get("/markets/margin-interest", _tok2, {"date": _pd}).get("data", [])
                    if _pm:
                        _prev_snap = {str(_r.get("Code", ""))[:4]: _r for _r in _pm}
                        break
                    time.sleep(0.2)
            _n_heavy = 0
            for r in rows[:TOP_N]:
                c4 = r["code"]
                it = _iss.get(c4) or _iss.get(c4 + ".T")
                r["shortable"] = (it == "2") if it is not None else None
                al = _alert.get(c4) or {}
                r["jsf_stop"] = bool(al.get("jsf_stop")); r["jsf_warn"] = bool(al.get("jsf_warn")); r["tse_reg"] = bool(al.get("tse_reg")); r["daily_pub"] = bool(al.get("daily_pub"))
                rec = (_snap or {}).get(c4)
                if rec is None:
                    continue
                sv = float(rec.get("ShrtVol") or 0); lv = float(rec.get("LongVol") or 0)
                r["short_vol"] = int(sv); r["long_vol"] = int(lv); r["margin_date"] = _snap_date
                r["ratio"] = round(lv / sv, 2) if sv > 0 else None
                adv_sh = ((r.get("turnover_oku") or 0) * 1e8) / (r.get("price") or 1) if (r.get("price") or 0) > 0 else 0
                r["short_days"] = round(sv / adv_sh, 2) if adv_sh > 0 else None
                pv = (_prev_snap or {}).get(c4)
                if pv is not None and float(pv.get("ShrtVol") or 0) > 0:
                    r["short_chg"] = round((sv / float(pv.get("ShrtVol")) - 1) * 100, 1)
                if (r["short_days"] is not None and r["short_days"] >= 1.0) or (r["ratio"] is not None and r["ratio"] <= 1.0):
                    _n_heavy += 1
            print(f"[build] 🐵売り印: 貸借○{sum(1 for r in rows[:TOP_N] if r.get('shortable'))}・売り禁{sum(1 for r in rows[:TOP_N] if r.get('jsf_stop'))}・空売り多{_n_heavy}（残高 {_snap_date}／前週 {'あり' if _prev_snap else '無し'}）")
        except Exception as _e:
            print(f"[build] 🐵売り印はスキップ（非致命）: {_e}")
        _banned: list = []
        # data_date終値を「信号日」にする（<比較なので+1日。朝build=今日の寄り用/夜build=翌営業日用）
        _fade_today = (datetime.strptime(data_date, "%Y-%m-%d") + timedelta(days=1)).date()
        _mcap = _dp.fetch_mcap_map(_tok2, _dp._prev_trading_day(_fade_today)) if _iss else {}   # 急騰前の時価総額（2026-09-19）
        _picks = (_dp.daily_top_fades(data, _fade_today, _iss, ratio_map=_ratio,
                                      alert_map=_alert, excluded_out=_banned,
                                      mcap_map=_mcap) if _iss else [])
        for p in _picks:
            _c4 = str(p["ticker"]).replace(".T", "")[:4]
            _nm = name_map.get(p["ticker"]) or name_map.get(_c4) or p.get("name") or _c4
            fade["picks"].append({
                "code": _c4, "name": _nm, "gain": p.get("daily_gain"),
                "vol_ratio": p.get("vol_ratio"), "range_pct": p.get("range_pct"),
                # 選定に使う2軸（なぜこの銘柄が1番なのかを画面で見せるため）
                "dev25": p.get("dev25"), "atr_pct": p.get("atr_pct"),
                "min_entry": p.get("min_entry_price"),
                "short_mark": (p.get("short") or {}).get("mark", "?"),
                "borrow": p.get("borrow", ""), "reg_note": p.get("reg_note", ""),
                "jsf_stop": bool(p.get("jsf_stop")),
                "verdict": p.get("verdict"), "nogo_reason": p.get("nogo_reason", ""),
                # 時価総額(億・急騰前)と🏢大型(≥1000億)。10年で大型は件あたり≤0（2026-09-19・表示のみ）
                "mcap_oku": p.get("mcap_oku"), "big_cap": bool(p.get("big_cap")),
            })
            for r in rows:                      # 詳細チャートを必ず出せるよう export 対象化
                if r["code"] == _c4:
                    r["fade_pick"] = True
                    break
        fade["banned"] = len(_banned)
        fade["go"] = sum(1 for p in fade["picks"] if p.get("verdict") == "GO")
        fade["go_min"] = _dp.DAILY_PICK_GAIN_MIN
        # 10年検証（現行確定形・上位2本・1玉100万・2026-08-05 _bt_fade_100man_monthly.py）
        fade["stats"] = {"n": 1805, "win": 59.1, "avg": 0.99, "pf": 1.49,
                         "period": "2016-2026/07", "y2026_avg": 0.76,
                         "yearly": "勝ち11/11年（1玉100万・最悪月-45.5万）", "annual": 153.4}
        print(f"[build] 🩳デイトレ売り(フェード): picks{len(fade['picks'])} "
              f"GO{fade['go']} 売り禁🚫{sum(1 for p in fade['picks'] if p.get('jsf_stop'))}")
    except Exception as _e:
        print(f"[build] 🩳フェードはスキップ（非致命）: {_e}")
        fade = {"date": data_date, "picks": [], "banned": 0, "go": 0, "error": True}
    sell_watch["fade"] = fade

    # ── 💥 崩壊ショート（2026-08-01 本人指示でアプリ掲載）──
    # 🔻売りタブの検出（急騰+15%×5MA割れ×陰線×出来高1.3倍）は «情報» としては広いが、
    # 10年BTで測ると PF1.09 とほぼエッジが無い。条件を締めると別物になる:
    #   急騰+30% × 出来高2.0倍 × 当日-5%以下 × 5MA割れ初日 × 貸借○ × 代金5億
    #   → 425件/10年（年43件）平均+0.78% 勝率57.6% PF1.47 前半+0.95%/後半+0.61%
    #   （_bt_crashshort_10y.py。株式分割の疑い2件を除いた数字）
    # 面は単調（急騰・出来高を締めるほど良化）で針ではない。
    # 撃ち方は「翌日の寄りで空売り → その日の大引けで買い戻す」＝当日完結でSTOPが置ける。
    # ⚠ 逆日歩は未測定。年+0.78%は逆日歩0.8%で丸ごと消えるので、実弾前に要実測。
    #   アプリ上は «BT合格の該当日» を示すだけで推奨ではない（＝既存の情報タブと同じ扱い）。
    CRASH_RUNUP_MIN, CRASH_VOLX_MIN, CRASH_R1_MAX = 30.0, 2.0, -5.0
    n_crash = 0
    for m in sell_members:
        try:
            hit = ((m.get("runup20") or 0) >= CRASH_RUNUP_MIN
                   and (m.get("vol_x") or 0) >= CRASH_VOLX_MIN
                   and (m.get("r1") if m.get("r1") is not None else 0) <= CRASH_R1_MAX
                   and (m.get("below5") or 99) <= 1)          # 5MA割れ «初日» だけ
            # 貸借○（制度信用で空売り可）。区分が取れない銘柄は hit にしない＝安全側。
            iss = (_iss or {}).get(m["code"]) or (_iss or {}).get(m["code"] + ".T")
            m["shortable"] = (iss == "2") if iss is not None else None
            m["crash"] = bool(hit and m["shortable"] is True)
            if m["crash"]:
                n_crash += 1
                # 2026-09-17 本人指示「資金に余裕があったらいい銘柄だけ・寄指で」:
                #  寄指の下限＝前日終値-3%（26年で寄りGD-3%以下はPF0.66・見送りが正解＝crash_short_watch GAP_SKIP_PCT）
                #  ◎＝代金20億以上（2017-26 貸借○: 20億+ PF1.44/+0.83% vs 5〜20億 PF1.07/+0.12%・_bt_kuzure_loose_26y.py）
                m["entry_min"] = int(round(float(m["price"]) * 0.97))
                m["strong"] = bool((m.get("turnover_oku") or 0) >= 20)
        except Exception:
            m["crash"] = False
            m["shortable"] = None
    sell_watch["crash"] = {
        "count": n_crash,
        "cond": {"runup20": CRASH_RUNUP_MIN, "vol_x": CRASH_VOLX_MIN,
                 "r1": CRASH_R1_MAX, "first_day": True, "shortable": True},
        # 2026-09-17 数字を26年プール(貸借○・2017-26)に更新: _bt_kuzure_loose_26y.py
        "stats": {"n": 457, "per_year": 18, "avg": 0.51, "win": 55.1, "pf": 1.28,
                  "era1": 0.28, "era2": 0.71, "period": "2017-2026(貸借○)", "strong_pf": 1.44},
        "how": "📄紙の観測のみ（実弾では撃たない）。紙の撃ち方＝翌営業日の寄指（表示の値段以上＝前日終値-3%より下で寄ったら撃たない）で空売り → 大引け成行で買い戻す（当日完結）",
        "caveat": "📄紙のみ（2026-09-22 本人決定で実弾から外した）。26年BT(本番条件・1日1本・50万): 玉2,160/年87本・勝率52.3%・PF1.15・26年+199万＝年+8.0万・DD-112万・最悪年-26.4万・勝ち年14/26・年率SR0.41。時代別 01-08 PF0.77 / 09-16 1.12 / 17-21 1.39 / 22-26 1.23。DSR(N=10)0.754＝多重検定を通らない。実弾はフェード・極上・極み売りの3系統だけ。",
    }
    print(f"[build] 💥崩壊ショート(BT合格): {n_crash}件 / 🔻検出{len(sell_members)}件中")

    # ── ⚡ 裁量デイトレ・ウォッチ（15分足MA5継続・2026-07-24 本人指示） ──
    # フェード（前日+12%を寄り売り=日足）とは別物。前日±4%動いた銘柄を「その方向」に
    # 15分足MA5の押し目/戻り×VWAPでついていく裁量トレードの毎朝ウォッチ（各トップ5）。
    # BT(yahoo 60日15分足・過学習前後半突破): 売り=前日-4%以下 PF4.20 / 買い=前日+4%以上 PF1.84。
    # 予測でなく「見る5銘柄」の提示＝銘柄探しの手間をゼロにする。非致命。
    DT_MOVE_MIN = 4.0
    DT_TOV_OKU = 10.0        # 代金10億以上（デイトレ向き流動性）
    def _dt_row(r, sell):
        c4 = r["code"]
        e = {"code": c4, "name": r.get("name", c4), "r1": r.get("r1"),
             "price": r.get("price"), "turnover_oku": r.get("turnover_oku"),
             "sector": r.get("sector")}
        if sell:                                  # 売りは信用売り可否バッジ
            al = (_alert or {}).get(c4) or {}
            it = (_iss or {}).get(c4)
            e["short_mark"] = "○" if it == "2" else ("×" if it else "?")
            e["jsf_stop"] = bool(al.get("jsf_stop"))
        return e
    DT_LIST_CAP = 40         # 「全部見る」の上限（±4%は1日最大数十件・払い過ぎ防止）
    try:
        _liq = [r for r in rows if (r.get("turnover_oku") or 0) >= DT_TOV_OKU
                and (r.get("price") or 0) >= 300 and r.get("r1") is not None]
        _buy = sorted([r for r in _liq if r["r1"] >= DT_MOVE_MIN], key=lambda r: -r["r1"])[:DT_LIST_CAP]
        _sell = sorted([r for r in _liq if r["r1"] <= -DT_MOVE_MIN], key=lambda r: r["r1"])[:DT_LIST_CAP]
        daytrade_watch = {
            "date": data_date, "move_min": DT_MOVE_MIN, "top": 5,   # top5=本命/残りは「全部見る」
            "buy": [_dt_row(r, False) for r in _buy],
            "sell": [_dt_row(r, True) for r in _sell],
            "buy_total": len(_buy), "sell_total": len(_sell),
            # 【2026-07-26 訂正】旧 buy_pf1.84 / sell_pf4.20 は look-ahead バグ（当日の騰落率で
            # 当日の銘柄を選んでいた）の産物。銘柄を39→1,165に拡大し shift(1) で直した実測値に差替。
            # 詳細: _bt_intraday_wide.py / memory: project_discretionary_daytrade.md
            "stats": {"buy_pf": 0.50, "sell_pf": 1.14, "tf": "15分足", "ma": 5,
                      "buy_avg": -0.95, "sell_h1": 0.87, "sell_h2": 1.37,
                      "verdict": "invalidated"},
        }
        for r in (_buy[:12] + _sell[:12]):        # 上位12銘柄は詳細チャートを出せるようにexport対象化
            r["fade_pick"] = True
        print(f"[build] ⚡裁量デイトレ・ウォッチ: 買い{len(_buy)}/売り{len(_sell)} (前日±{DT_MOVE_MIN}%・top5+全部見る)")
    except Exception as _e:
        print(f"[build] ⚡裁量デイトレ・ウォッチはスキップ（非致命）: {_e}")
        daytrade_watch = {"date": data_date, "buy": [], "sell": [], "error": True}

    # ── フェーズ3/9: 地合い（全体＋区分別プロキシ） ──
    market = build_market(data, scored_tickers, rows, seg_map)

    # ── フェーズ10: シグナル別トラックレコード（過去シミュレーション） ──
    t_trk = time.time()
    try:
        track = signal_track.build_track(data, scored_tickers, horizons=(5, 10, 20))
    except Exception as e:
        print(f"[build] トラックレコード生成スキップ: {e}")
        track = {"available": False}

    # 長期版（手元pklで事前計算しコミットした track_longterm.json）があれば優先採用。
    # CIは直近140営業日しか取得できず実績窓が薄いので、存在すれば数年窓に差し替える。
    lt_path = HERE / "track_longterm.json"
    if lt_path.exists():
        try:
            with open(lt_path, encoding="utf-8") as f:
                lt = json.load(f)
            if lt.get("available"):
                track = lt
                print(f"[build] 長期トラックレコードを採用: "
                      f"{lt['period']['from']}〜{lt['period']['to']} ({lt.get('window','')})")
        except Exception as e:
            print(f"[build] 長期トラックレコード読込スキップ（短期版を使用）: {e}")

    # ── フェーズ6: AI要約（警戒メモ）。export対象（上位＋シグナル点灯）のみ付与 ──
    ai_targets = [r for r in rows if r["rank"] <= EXPORT_TOP or r.get("signals") or r.get("sell_end") or r.get("fade_pick")]
    ai_meta = ai_summary.annotate(ai_targets)

    # ── 銘柄探検（探索用スクリーナー・2026-07-02追加） ──
    # ストップ高/初動/上昇中/押し目/短期反発をカテゴリ化して data/explorer.json に出力。
    # ロジックは explorer_signals.py 1ファイル・閾値は explorer_config.json。
    # ✅買い候補（BT検証済み）とは独立の探索機能なので、失敗してもビルドは止めない。
    try:
        import explorer_signals
        exp = explorer_signals.build_explorer(data, name_map, data_date)
        with open(DATA_DIR / "explorer.json", "w", encoding="utf-8") as f:
            json.dump(exp, f, ensure_ascii=False, separators=(",", ":"), allow_nan=False)
        print(f"[build] 銘柄探検: counts={exp['counts']} / ランキング{len(exp['ranking']['items'])}件 "
              f"/ 長期イベント={'あり' if exp['ranking']['longterm']['available'] else 'なし'}")
    except Exception as e:
        print(f"[build] 銘柄探検はスキップ（非致命）: {e}")

    disclaimer = "価格・指標はAI等で整理・加工した参考表示です。リアルタイム配信ではありません。投資判断は自己責任。"
    # ── フェーズ5: 詳細チャートJSON書き出し ──
    n_charts = export_stocks(data, rows, data_date, disclaimer)
    # ── 銘柄検索インデックス（全scored・遅延fetch用） ──
    n_search = export_search_index(rows, data_date, rows_illiq)
    print(f"[build] 検索インデックス: 採点{len(rows)} + 低流動{len(rows_illiq)} 銘柄（低流動は検索/詳細のみ）")

    try:
        data_lag_days = (datetime.now(JST).date() - datetime.strptime(data_date, "%Y-%m-%d").date()).days
    except Exception:
        data_lag_days = None

    # ── 業種別の熱（33業種ブラウズ: 熱ランキング→タップで銘柄ドリルダウン） ──
    sector_heat = build_sector_heat(rows, track)
    if sector_heat:
        print(f"[build] 業種熱: {len(sector_heat['sectors'])}業種 "
              f"(1位 {sector_heat['sectors'][0]['sector']} 熱{sector_heat['sectors'][0]['heat']})")

    # ④ 買い候補の「最近の調子」メーター。CIで毎日 fresh 計算する（毎日更新＝冷え/回復を
    # リアルタイム反映）。load_jquants_api は master でETF除外済みなので skip=None でよい。
    # 失敗時はコミット済 picks_scoreboard.json（make_picks_scoreboard.pyの手元長期版）へフォールバック。
    picks_scoreboard = None
    try:
        import picks_scoreboard as _psb
        picks_scoreboard = _psb.compute(data, name_map, SEC_OF, data_date)
        if picks_scoreboard:
            rc = picks_scoreboard.get("recent", {})
            print(f"[build] 調子メーター(毎日fresh計算): regime={picks_scoreboard.get('regime')} "
                  f"直近{picks_scoreboard.get('recent_weeks')}週 勝率{rc.get('win')}%/平均{rc.get('avg')}%")
    except Exception as e:
        print(f"[build] 調子メーターfresh計算スキップ→コミット済JSONへ: {e}")
    if not picks_scoreboard:
        ps_path = HERE / "picks_scoreboard.json"
        if ps_path.exists():
            try:
                with open(ps_path, encoding="utf-8") as f:
                    picks_scoreboard = json.load(f)
                print(f"[build] 調子メーター(コミット済JSON fallback): regime={picks_scoreboard.get('regime')}")
            except Exception as e:
                print(f"[build] スコアボードJSON読込も失敗: {e}")

    # ── 📋作戦（2026-09-17 本人依頼「デイトレ用に特化・ニュースを拾って明日狙う銘柄」）──
    # 実弾4系統の明日の注文＋TDnet当日開示の材料＋明日の決算予定＋資金ラダー。plan_builder.py。非致命。
    plan = None
    try:
        import plan_builder
        plan = plan_builder.build_plan(rows, sell_watch, arena, data_date, _iss, name_map)
    except Exception as _e:
        print(f"[build] 📋作戦はスキップ（非致命）: {_e}")

    # ── 🎯上髭逆指値の明日の銘柄（2026-10-13 チンパン v7 の核・本人決定「買いと売りの両方」）。uwick_builder.py。非致命。
    uwick = None
    try:
        import uwick_builder
        uwick = uwick_builder.build_uwick(data, name_map, data_date, _iss, _alert, SEC_OF, SCALE_OF)
        print(f"[build] 🎯上髭: 当日足{uwick['n_day']} 該当{uwick['matched']} 買い{len(uwick['buy'])} 売り{len(uwick['sell'])}"
              f"（貸借{'有' if uwick['iss_known'] else '無'}・売り禁{'有' if uwick['alert_known'] else '無'}・規模{'有' if uwick['scale_known'] else '無'}）→ {uwick['target_date']} 分")
    except Exception as _e:
        print(f"[build] 🎯上髭はスキップ（非致命）: {_e}")
        uwick = {"error": str(_e)}

    # ── 💴資金セクター→🔗連動株→🌙PTS（2026-10-14 本人依頼「毎日PTSや資金の入ってるセクター・連動株をチンパンに配信・連動を中心に」）。flow_builder.py。非致命。
    flow = None
    try:
        import flow_builder
        flow = flow_builder.build_flow(data, name_map, data_date, _iss, _alert, SEC_OF)
        if flow.get("error"):
            print(f"[build] 💴資金/連動: 作れず（{flow['error']}）")
        else:
            _p = flow.get("pts") or {}
            print(f"[build] 💴資金/連動: 母集団{flow['n_universe']} しきい値{flow['floor']} 候補{flow['n_groups_cand']}→{len(flow['groups'])}グループ "
                  f"主役{len(flow['movers'])} PTS {_p.get('ok')}/{_p.get('tried')}{'（' + str(_p.get('err')) + '）' if _p.get('err') else ''} / {flow['elapsed_s']}s → {flow['target_date']} 分")
    except Exception as _e:
        print(f"[build] 💴資金/連動はスキップ（非致命）: {_e}")
        flow = {"error": str(_e)}

    # ── 📚おすすめの連動銘柄集（2026-10-15 本人「おすすめの連動銘柄集作りたい」）。link_collection.py。非致命。
    linkbook = None
    try:
        import link_collection
        linkbook = link_collection.build_collection(data, name_map, data_date, _iss, _alert, SEC_OF)
        if linkbook.get("error"):
            print(f"[build] 📚連動集: 作れず（{linkbook['error']}）")
        else:
            print(f"[build] 📚連動集: 母集団{linkbook['n_universe']} {linkbook['n_days']}日({linkbook['period']}) しきい値{linkbook['floor']}/{linkbook['floor_half']} "
                  f"辺{linkbook['n_edges']} グループ{linkbook['n_groups']}→表示{len(linkbook['groups'])} / {linkbook['elapsed_s']}s")
    except Exception as _e:
        print(f"[build] 📚連動集はスキップ（非致命）: {_e}")
        linkbook = {"error": str(_e)}

    # ── 📰 IRの好材料・悪材料（2026-10-17 本人「brisk基準のIRの取得＋内容の精査→上がる/下がるを君が判断・既出も含めて」）。ir_builder.py。非致命。
    ir = None
    try:
        import ir_builder
        ir = ir_builder.build_ir(data, name_map, data_date, SEC_OF)
    except Exception as _e:
        print(f"[build] 📰IRはスキップ（非致命）: {_e}")
        ir = {"error": str(_e)}

    # ── 🚀 今日のストップ高（v8.13・2026-12-05 本人「新しいタブで今日のストップ高」）。IR の後（直近の開示を使う）。非致命。
    stophigh = None
    try:
        stophigh = build_stophigh(data, name_map, data_date, seg_map, SEC_OF)
        if stophigh.get("error"):
            print(f"[build] 🚀S高: 作れず（{stophigh['error']}）")
        else:
            print(f"[build] 🚀S高: {stophigh['n']}本（引け{stophigh['n_close']}・うち一日中{stophigh['n_allday']}・一時{stophigh['n_touch']}）")
    except Exception as _e:
        print(f"[build] 🚀S高はスキップ（非致命）: {_e}")
        stophigh = {"error": str(_e)}

    # ── 📏 値幅（v8.15・2026-12-05 本人「値幅スクリーニングタブも・99円とか420円とか」）。非致命。
    neba = None
    try:
        neba = build_neba(data, name_map, data_date, seg_map)
        if neba.get("error"):
            print(f"[build] 📏値幅: 作れず（{neba['error']}）")
        else:
            print(f"[build] 📏値幅: {neba['n']}本／{neba['n_all']}（1円下{neba['n_below']}・S高が境目{neba['n_sbound']}・境目ちょうど{neba['n_edge']}・S高2〜3回{neba['n_chain']}）")
    except Exception as _e:
        print(f"[build] 📏値幅はスキップ（非致命）: {_e}")
        neba = {"error": str(_e)}

    # ── 📐 ダブルボトム／ダブルトップ（日足・v8.16・2026-12-05 本人「日足のダブルボトムとダブルトップひろってほしい」）。非致命。
    dbdt = None
    try:
        dbdt = build_dbdt(data, name_map, data_date, seg_map)
        print(f"[build] 📐ダブル: {dbdt['n']}本／{dbdt['n_scan']}（DB 越え{dbdt['n_db_break']}・形成中{dbdt['n_db_form']} ／ DT 割れ{dbdt['n_dt_break']}・形成中{dbdt['n_dt_form']}）")
    except Exception as _e:
        print(f"[build] 📐ダブルはスキップ（非致命）: {_e}")
        dbdt = {"error": str(_e)}

    # ── 🧪 C/Dに材料が出た（2026-10-17 本人「新規にDやCの銘柄にセクターやIRがでたとか」）。precursor_builder.py。非致命。
    precursor = None
    try:
        import precursor_builder
        precursor = precursor_builder.build(rows, ir if isinstance(ir, dict) and not ir.get("error") else None, flow if isinstance(flow, dict) else None, data_date)
        print(f"[build] 🧪材料が出たC/D: C/D {precursor['n_cd']}本 → {precursor['n']}本（IR {precursor['counts']['ir']}・テーマ {precursor['counts']['theme']}・資金 {precursor['counts']['flow']}）")
    except Exception as _e:
        print(f"[build] 🧪材料が出たC/Dはスキップ（非致命）: {_e}")
        precursor = {"error": str(_e)}

    top = rows[:TOP_N]
    winnable = build_winnable(rows, data_date)
    print(f"[build] 🏆勝ちやすい順張り: 母集団{winnable.get('n_universe')} 価格帯内{winnable.get('n_band','-')} → {len(winnable.get('members', []))}件")
    out = {
        "schema": "kabuai-phase14",  # phase14 = 先物連動タグ + v2フロント（2026-07-02）
        "data_date": data_date,
        "data_lag_days": data_lag_days,
        "generated_at": datetime.now(JST).strftime("%Y-%m-%d %H:%M:%S"),   # JST表示（runnerはUTC）
        "source": SOURCE,
        "disclaimer": disclaimer,
        "universe_total": len(data),
        "universe_scored": len(rows),
        "min_turnover_yen": MIN_TURNOVER,
        "pick_min_oku": round(PICK_MIN_TURNOVER / 1e8, 1),  # v3: ✅買い候補の表示床（10億）
        "pick_max_rng": PICK_MAX_RNG,  # 値動き天井（%/日）: これ以上動く宝くじ株は買い候補に出さない

        "grade_counts": grade_counts,
        "stock_charts": n_charts,
        "search_index": n_search,
        "ai": ai_meta,
        "market": market,
        "futures": futures_meta,
        "rebound": rebound,
        "sell_watch": sell_watch,
        "daytrade_watch": daytrade_watch,
        "picks_scoreboard": picks_scoreboard,   # ④ 直近の調子メーター
        "theme_blast": theme_blast,
        "sector_today": sector_today,
        "kiwami": kiwami,
        "arena": arena,
        "oshime5": oshime5,
        "sector_heat": sector_heat,
        "signals": signals,
        "signal_track": track,
        "ranking": top,
        "winnable": winnable,    # 🏆勝ちやすい順張り（2026-09-09）
        "plan": plan,            # 📋作戦（2026-09-17）
        "uwick": uwick,          # 🎯上髭逆指値の明日の銘柄（2026-10-13・v7の核）
        "flow": flow, "linkbook": linkbook,            # 💴資金セクター→🔗連動株→🌙PTS（2026-10-14）
        "ir": ir,                # 📰 IRの好材料・悪材料（2026-10-17・v7.5の核）
        "stophigh": stophigh,    # 🚀 今日のストップ高（2026-12-05・v8.13）
        "neba": neba,            # 📏 値幅（境目の1円下・S高が境目・境目ちょうど・S高2〜3回で境目／2026-12-05・v8.15）
        "dbdt": dbdt,            # 📐 日足のダブルボトム／ダブルトップ（今日ネック越え・割れ＋形成中／2026-12-05・v8.16）
        "precursor": precursor,  # 🧪 C/Dに材料が出た（2026-10-17・v7.7）
    }
    print(f"[build] scored {len(rows)} / {len(data)} 銘柄 "
          f"(skip {n_skip} 履歴不足ほか) / {time.time()-t0:.1f}s")
    print(f"[build] grade分布: {grade_counts}")
    print(f"[build] リバウンド広がり: 強反転{sr_count}件 → {rebound['mode']} (しきい値{REBOUND_B})")
    print(f"[build] 地合い: {market.get('label','-')} score={market.get('score')} "
          f"[{market.get('grade')}] {market.get('regime')} breadth={market.get('breadth_pct')}%")
    if market.get("segments"):
        segline = " / ".join(f"{g['label'].split('市場')[0]} {g['score']}[{g['grade']}]{g['regime']}({g['count']})"
                             for g in market["segments"].values())
        print(f"[build] 区分別地合い: {segline}")
    print(f"[build] シグナル点灯数: {sig_counts}")
    if track.get("available"):
        pl = track["period"]
        parts = []
        for k in track["order"]:
            g = track["groups"][k]
            if g["n"] <= 0:
                continue
            h5 = g["h"].get("5") or {}
            parts.append(f"{g['label']} n{g['n']}(5d勝{h5.get('win','-')}%/平均{h5.get('avg','-')}%)")
        print(f"[build] トラックレコード {pl['from']}〜{pl['to']} {pl['names']}銘柄 "
              f"/ {time.time()-t_trk:.1f}s: " + " / ".join(parts))
    print(f"[build] AI要約: provider={ai_meta['provider']} "
          f"LLM={ai_meta['llm_notes']} / rule={ai_meta['rule_notes']} / 計{ai_meta['total']}")
    print(f"[build] 詳細チャートJSON: {n_charts} 銘柄 → data/stocks/")
    print(f"[build] 検索インデックス: {n_search} 銘柄 → data/search_index.json")
    return out


def main():
    out = build()
    dated = DATA_DIR / f"{out['data_date'].replace('-', '')}.json"
    latest = DATA_DIR / "latest.json"
    for p in (dated, latest):
        with open(p, "w", encoding="utf-8") as f:
            json.dump(out, f, ensure_ascii=False, indent=2, allow_nan=False)
    print(f"[build] 出力: {dated.name} / {latest.name}  (データ日付 {out['data_date']})")
    print("[build] TOP5 プレビュー:")
    for r in out["ranking"][:5]:
        print(f"   #{r['rank']:<2} {r['name']:<14} {r['code']} ¥{r['price']:<8} "
              f"指数{r['momentum']:>5} [{r['grade']}] SR{r['sr']:>5} POW{r['power']:>5} "
              f"5日{r['r5']:>+6}% RSI{r['rsi']:>5}")


if __name__ == "__main__":
    main()
