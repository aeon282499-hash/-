"""これから走るレースの予想と買い目。

    python predict.py train                     # 全データで最終モデルを作る（週1回でOK）
    python predict.py 202605050811              # race_id を指定して予想（当日に実行）
    python predict.py 202605050811 --odds "1:3.5,2:12.0,..."   # オッズを手入力する場合

race_id は netkeiba のレースURLに入っている12桁の数字。
オッズは発走直前（できれば5分前以降）に取るほど確定オッズに近く、検証の前提に近くなる。
"""
from __future__ import annotations

import argparse
import os
import pickle
from datetime import date
from pathlib import Path

import numpy as np
import pandas as pd
import requests

from features import FEATURES, build, build_for_prediction, load
from model import (EV_GRID, fit_stage2, market_prob, race_softmax, stage1_prob,
                   train_stage1, win_bets)
from parse import parse_shutuba_page
from scrape import UA

DATA = Path(os.environ.get("KEIBA_DATA", Path(__file__).parent / "data"))
MODEL = DATA / "final_model.pkl"


def train_final():
    races, runners, _ = load(DATA)
    feat = build(races, runners)
    feat = feat[feat["odds"].notna() & feat["finish"].notna()].copy()
    feat["year"] = feat["date"].dt.year
    last = feat["year"].max()
    tr_a = feat[feat["year"] < last]
    val = feat[feat["year"] == last].reset_index(drop=True)
    m_a = train_stage1(tr_a)
    pm, pk = stage1_prob(m_a, val), market_prob(val)
    w = fit_stage2(np.log(pm), np.log(pk), val["win"].values, val["race_id"].values)
    pc = race_softmax(w[0] * np.log(pm) + w[1] * np.log(pk), val["race_id"].values)
    best, best_roi = EV_GRID[-1], -1
    for th in EV_GRID:
        b = win_bets(val, pc, th)
        if len(b) >= 300:
            roi = (b["win"] * b["odds"]).sum() / len(b)
            if roi > best_roi:
                best, best_roi = th, roi
    m = train_stage1(feat)
    MODEL.write_bytes(pickle.dumps({"model": m, "w": w, "th": best}))
    print(f"saved {MODEL}  stage2={np.round(w, 3)}  EV>= {best}")


def fetch_odds(race_id: str) -> dict[int, float]:
    url = (f"https://race.netkeiba.com/api/api_get_jra_odds.html"
           f"?race_id={race_id}&type=1&action=update")
    js = requests.get(url, headers=UA, timeout=20).json()
    odds = js["data"]["odds"]["1"]
    return {int(k): float(v[0]) for k, v in odds.items() if v and v[0] not in ("", "---")}


def predict(race_id: str, odds_str: str | None, race_date: str | None):
    cfg = pickle.loads(MODEL.read_bytes())
    html = requests.get(f"https://race.netkeiba.com/race/shutuba.html?race_id={race_id}",
                        headers=UA, timeout=20)
    html.encoding = "euc-jp" if "euc" in html.headers.get("content-type", "").lower() else html.apparent_encoding
    race, runners = parse_shutuba_page(html.text, race_id)
    race["date"] = race_date or date.today().isoformat()
    if odds_str:
        odds = {int(k): float(v) for k, v in (x.split(":") for x in odds_str.split(","))}
    else:
        odds = fetch_odds(race_id)

    races, hist, _ = load(DATA)
    feat = build_for_prediction(races, hist, race, runners).reset_index(drop=True)
    feat["odds"] = feat["number"].map(odds)
    feat = feat[feat["odds"].notna()].reset_index(drop=True)  # 取消・除外を落とす
    pm = stage1_prob(cfg["model"], feat)
    pk = market_prob(feat)
    w = cfg["w"]
    pc = race_softmax(w[0] * np.log(pm) + w[1] * np.log(pk), feat["race_id"].values)
    out = feat[["number", "horse_name", "odds"]].assign(
        p_ability=pm.round(3), p_market=pk.round(3), p_final=pc.round(3),
        ev=(pc * feat["odds"]).round(2)).sort_values("p_final", ascending=False)
    print(f"\n{race.get('place')} {race['race_no']}R {race.get('race_name')} "
          f"{race.get('surface')} {race.get('distance')}m  ({len(out)}頭)")
    print(out.to_string(index=False))
    buy = out[out["ev"] >= cfg["th"]]
    print(f"\n買い目（単勝・期待値 {cfg['th']} 以上）:",
          "なし（見送り）" if buy.empty else ", ".join(f"{n}番" for n in buy["number"]))
    top = out["number"].tolist()
    if not buy.empty and len(top) >= 4:
        print("参考 馬単:", ", ".join(f"{top[0]}→{b}" for b in top[1:4]))


if __name__ == "__main__":
    ap = argparse.ArgumentParser()
    ap.add_argument("race_id", help="'train' または 12桁の race_id")
    ap.add_argument("--odds", default=None)
    ap.add_argument("--date", default=None, help="レース日 YYYY-MM-DD（省略時は今日）")
    a = ap.parse_args()
    if a.race_id == "train":
        train_final()
    else:
        predict(a.race_id, a.odds, a.date)
