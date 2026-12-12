"""特徴量づくり。

一番大事なルール: **そのレースの発走前に分かる情報しか使わない。**
- 馬・騎手・調教師の成績は「その日より前」のレースだけから計算する（shift / 前日までの累計）。
- 単勝オッズ・人気は確定値なので特徴量には入れない。市場の見立てとして
  第2段階（model.py）で別に扱い、その危うさもレポートに出す。
- 馬体重は発走の約70分前に発表されるので使ってよい。
"""
from __future__ import annotations

import numpy as np
import pandas as pd

CLASS_RANK = {"newcomer": 0, "maiden": 0, "1win": 1, "2win": 2, "3win": 3,
              "OP": 4, "G3": 5, "G2": 6, "G1": 7, "other": 2}
GOING_RANK = {"良": 0, "稍重": 1, "重": 2, "不良": 3}

FEATURES = [
    # 今回のレース条件
    "frame", "number", "n_runners", "carried", "age", "sex_c", "body_weight",
    "body_weight_diff", "distance", "surface_c", "going_c", "place_c", "class_c", "month",
    # 馬の過去
    "h_n", "h_days", "h_last_fr", "h_fr3", "h_fr5", "h_mg3", "h_best_mg5", "h_l3r3",
    "h_win_rate", "h_top3_rate", "h_dist_diff", "h_class_diff", "h_surf_fr", "h_dist_fr",
    "h_pace3",
    # 人
    "j_win", "j_top3", "j_n", "t_win", "t_top3", "t_n", "jh_n",
]


def load(data_dir) -> tuple[pd.DataFrame, pd.DataFrame, pd.DataFrame]:
    ids = {"race_id": str, "horse_id": str, "jockey_id": str, "trainer_id": str}
    races = pd.read_csv(f"{data_dir}/races.csv", dtype=ids)
    runners = pd.read_csv(f"{data_dir}/runners.csv", dtype=ids)
    payouts = pd.read_csv(f"{data_dir}/payouts.csv", dtype=ids)
    return races, runners, payouts


def _people_rates(df: pd.DataFrame, key: str, prefix: str, prior: int = 30) -> pd.DataFrame:
    """騎手・調教師の「前日まで」の勝率・複勝率（少ないサンプルは全体平均へ寄せる）。"""
    g = (df.groupby([key, "date"])
           .agg(rides=("win", "size"), wins=("win", "sum"), top3=("top3", "sum"))
           .reset_index().sort_values([key, "date"]))
    for c in ["rides", "wins", "top3"]:
        g["c_" + c] = g.groupby(key)[c].cumsum() - g[c]  # 当日分を除く累計
    base_w = df["win"].mean()
    base_t = df["top3"].mean()
    g[prefix + "_win"] = (g["c_wins"] + prior * base_w) / (g["c_rides"] + prior)
    g[prefix + "_top3"] = (g["c_top3"] + prior * base_t) / (g["c_rides"] + prior)
    g[prefix + "_n"] = g["c_rides"]
    return g[[key, "date", prefix + "_win", prefix + "_top3", prefix + "_n"]]


def build(races: pd.DataFrame, runners: pd.DataFrame) -> pd.DataFrame:
    r = races.copy()
    r["date"] = pd.to_datetime(r["date"])
    df = runners.merge(r, on="race_id", how="inner", suffixes=("", "_race"))
    df = df[(df["surface"] != "jump") & df["number"].notna()].copy()
    if "n_runners_race" in df:
        df["n_runners"] = df["n_runners_race"]
    df = df.sort_values(["date", "race_id", "number"]).reset_index(drop=True)

    # ---- 結果系（このレースの結果。過去成績を作るためだけに使う） ----
    n = df["n_runners"].clip(lower=2)
    df["win"] = (df["finish"] == 1).astype(int)
    df["top3"] = (df["finish"] <= 3).astype(int)
    df["fr"] = (df["finish"] - 1) / (n - 1)  # 0=1着, 1=最下位
    win_t = df.groupby("race_id")["time_sec"].transform("min")
    df["mg"] = (df["time_sec"] - win_t) / df["distance"] * 1000  # 1000mあたりの着差(秒)
    df["l3r"] = (df.groupby("race_id")["last3f"].rank(method="average") - 1) / (n - 1)
    first_corner = pd.to_numeric(df["passing"].astype(str).str.split("-").str[0], errors="coerce")
    df["pace"] = (first_corner - 1) / (n - 1)  # 0=逃げ, 1=最後方

    # ---- 今回の条件 ----
    df["sex_c"] = df["sex"].map({"M": 0, "F": 1, "G": 2})
    df["surface_c"] = df["surface"].map({"turf": 0, "dirt": 1})
    df["going_c"] = df["going"].map(GOING_RANK)
    df["place_c"] = df["race_id"].str[4:6].astype(int)
    df["class_c"] = df["race_class"].map(CLASS_RANK)
    df["month"] = df["date"].dt.month

    # ---- 馬の過去成績（shift(1) で今回より前だけ） ----
    df = df.sort_values(["horse_id", "date", "race_id"]).reset_index(drop=True)
    h = df.groupby("horse_id", sort=False)

    def past_roll(col, w, fn="mean"):
        s = h[col].shift(1)
        return s.groupby(df["horse_id"]).rolling(w, min_periods=1).agg(fn).reset_index(level=0, drop=True)

    df["h_n"] = h.cumcount()
    df["h_days"] = (df["date"] - h["date"].shift(1)).dt.days
    df["h_last_fr"] = h["fr"].shift(1)
    df["h_fr3"] = past_roll("fr", 3)
    df["h_fr5"] = past_roll("fr", 5)
    df["h_mg3"] = past_roll("mg", 3)
    df["h_best_mg5"] = past_roll("mg", 5, "min")
    df["h_l3r3"] = past_roll("l3r", 3)
    df["h_pace3"] = past_roll("pace", 3)
    cw = h["win"].cumsum() - df["win"]
    ct = h["top3"].cumsum() - df["top3"]
    df["h_win_rate"] = np.where(df["h_n"] > 0, cw / df["h_n"].clip(lower=1), np.nan)
    df["h_top3_rate"] = np.where(df["h_n"] > 0, ct / df["h_n"].clip(lower=1), np.nan)
    df["h_dist_diff"] = df["distance"] - h["distance"].shift(1)
    df["h_class_diff"] = df["class_c"] - h["class_c"].shift(1)

    # 同じ馬場（芝/ダ）・近い距離（±200m）での過去平均着順率
    df["h_surf_fr"] = _cond_past_mean(df, df["surface_c"].astype(str))
    df["h_dist_fr"] = _cond_past_mean(df, (df["distance"] // 400).astype(str))

    # 同じ騎手が過去にこの馬に乗った回数
    df["jh_n"] = df.groupby(["horse_id", "jockey_id"]).cumcount()

    # ---- 騎手・調教師（前日まで） ----
    df = df.merge(_people_rates(df, "jockey_id", "j"), on=["jockey_id", "date"], how="left")
    df = df.merge(_people_rates(df, "trainer_id", "t"), on=["trainer_id", "date"], how="left")

    return df.sort_values(["date", "race_id", "number"]).reset_index(drop=True)


def _cond_past_mean(df: pd.DataFrame, cond: pd.Series) -> pd.Series:
    key = df["horse_id"] + "|" + cond
    fr0 = df["fr"].fillna(0.0)
    valid = df["fr"].notna().astype(int)
    s = fr0.groupby(key, sort=False).cumsum() - fr0  # 今回分を除く
    c = valid.groupby(key, sort=False).cumsum() - valid
    return (s / c.replace(0, np.nan)).astype(float)


def build_for_prediction(races, runners, new_race: dict, new_runners: list[dict]) -> pd.DataFrame:
    """これから走るレースの特徴量。過去データの末尾に仮の行として足して計算する。"""
    nr = pd.DataFrame(new_runners)
    for c in ["finish", "time_sec", "last3f", "odds", "pop"]:
        nr[c] = np.nan
    nr["passing"] = ""
    races2 = pd.concat([races, pd.DataFrame([new_race])], ignore_index=True)
    runners2 = pd.concat([runners, nr], ignore_index=True)
    feat = build(races2, runners2)
    return feat[feat["race_id"] == new_race["race_id"]].copy()
