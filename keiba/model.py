"""学習と、正直なバックテスト（ウォークフォワード）。

使い方:
    python model.py                 # data/ の実データで検証
    python model.py --data data_synth   # 模擬データで動作確認
    python model.py --shuffle       # わざと正解をシャッフル → 儲からないはず（漏れチェック）

やり方（ズルをしないための決まり）:
  テスト年 Y の成績は、Y より前のデータだけで作ったモデルとルールで出す。
    1. 第1段階 (LightGBM): 馬の能力だけを見る。オッズは使わない。
    2. 第2段階 (条件付きロジット): 「第1段階の確率」と「市場(オッズ)の確率」を混ぜる比率を
       Y-1 年で決める（Y-1 年は第1段階の学習に使っていない年）。
    3. 買う基準（期待値のしきい値）も Y-1 年だけで選ぶ。試す候補は数個だけ。
  → Y 年は一度も見ていないデータ。ここでの成績だけが「実力」の目安。

注意: 過去の単勝オッズは確定オッズしか手に入らない。実際に買うときのオッズは
発走前のもので、確定までに下がることが多い（特に期待値が高く見える馬ほど）。
なので「払戻 -10%」の厳しめの数字もいっしょに出す。
"""
from __future__ import annotations

import argparse
import json
from pathlib import Path

import lightgbm as lgb
import numpy as np
import pandas as pd
from scipy.optimize import minimize

from features import FEATURES, build, load

STAKE = 100
EV_GRID = [1.0, 1.1, 1.2, 1.3, 1.5, 1.8]  # 試すしきい値はこれだけ（=6通り）
LGB_PARAMS = dict(objective="binary", learning_rate=0.03, num_leaves=31,
                  min_child_samples=100, feature_fraction=0.8, bagging_fraction=0.8,
                  bagging_freq=1, lambda_l2=1.0, verbose=-1, seed=0)
N_ROUNDS = 600


# ---------------------------------------------------------------- 第1段階
def train_stage1(train: pd.DataFrame, shuffle=False, seed=0):
    y = train["win"].values.copy()
    if shuffle:
        y = np.random.default_rng(seed).permutation(y)
    ds = lgb.Dataset(train[FEATURES], y)
    return lgb.train(LGB_PARAMS, ds, num_boost_round=N_ROUNDS)


def race_softmax(score: np.ndarray, race: np.ndarray) -> np.ndarray:
    s = pd.Series(score)
    s = s - s.groupby(race).transform("max")
    e = np.exp(s)
    return (e / e.groupby(race).transform("sum")).values


def stage1_prob(model, df):
    p = np.clip(model.predict(df[FEATURES]), 1e-6, 1 - 1e-6)
    return race_softmax(np.log(p / (1 - p)), df["race_id"].values)


# ---------------------------------------------------------------- 第2段階
def market_prob(df):
    inv = 1.0 / df["odds"].clip(lower=1.0)
    return (inv / inv.groupby(df["race_id"]).transform("sum")).values


def fit_stage2(lpm, lmk, win, race):
    """p ∝ exp(a·log p_model + b·log p_market) を最尤推定。"""
    def nll(w):
        p = race_softmax(w[0] * lpm + w[1] * lmk, race)
        return -np.mean(np.log(np.clip(p[win == 1], 1e-12, None)))
    return minimize(nll, x0=[0.5, 1.0], method="Nelder-Mead").x


def logloss(p, win):
    return float(-np.mean(np.log(np.clip(p[win == 1], 1e-12, None))))


# ---------------------------------------------------------------- 賭け
def win_bets(df, p, th):
    ev = p * df["odds"].values
    return df.loc[ev >= th].assign(p=p[ev >= th], ev=ev[ev >= th])


def summarize(bets: pd.DataFrame, pay_col: str, n_races_total: int) -> dict:
    if bets.empty:
        return {"bets": 0}
    stake = bets["stake"].sum()
    ret = bets[pay_col].sum()
    by_race = bets.groupby("race_id").agg(s=("stake", "sum"), r=(pay_col, "sum"))
    cum = (by_race["r"] - by_race["s"]).cumsum()
    dd = float((cum.cummax().clip(lower=0) - cum).max())
    hits = bets.loc[bets[pay_col] > 0, pay_col].sort_values(ascending=False)
    k = max(1, int(len(hits) * 0.01)) if len(hits) else 0
    roi_ex = (ret - hits.iloc[:k].sum()) / stake if k else 0.0
    rng = np.random.default_rng(0)
    rs = by_race["r"].values
    ss = by_race["s"].values
    boot = []
    for _ in range(1000):
        i = rng.integers(0, len(rs), len(rs))
        boot.append(rs[i].sum() / ss[i].sum())
    return {
        "races": int(by_race.shape[0]),
        "race_share": round(by_race.shape[0] / n_races_total, 3),
        "bets": int(len(bets)),
        "hit_rate": round(float((bets[pay_col] > 0).mean()), 3),
        "roi": round(ret / stake, 3),
        "roi_90ci": [round(float(np.quantile(boot, 0.05)), 3), round(float(np.quantile(boot, 0.95)), 3)],
        "roi_ex_top1pct": round(roi_ex, 3),
        "profit": int(ret - stake),
        "max_drawdown": int(dd),
    }


def exacta_bets(df, p, races_bought, payouts):
    """単勝で買ったレースで、本命 → 相手3頭の馬単3点（オッズが無いので期待値では選べない）。"""
    pay = payouts[payouts["bet_type"] == "馬単"].set_index(["race_id", "combo"])["payout"]
    d = df[["race_id", "number"]].assign(p=p)
    d = d[d["race_id"].isin(races_bought)].sort_values(["race_id", "p"], ascending=[True, False])
    rows = []
    for rid, g in d.groupby("race_id", sort=False):
        nums = g["number"].astype(int).tolist()
        if len(nums) < 4:
            continue
        for b in nums[1:4]:
            combo = f"{nums[0]}→{b}"
            rows.append({"race_id": rid, "combo": combo, "stake": STAKE,
                         "pay": float(pay.get((rid, combo), 0)) * STAKE / 100})
    return pd.DataFrame(rows)


# ---------------------------------------------------------------- メイン
def walk_forward(feat, payouts, shuffle=False, min_train_years=2):
    feat = feat[feat["odds"].notna() & feat["finish"].notna()].copy()
    feat["year"] = feat["date"].dt.year
    years = sorted(feat["year"].unique())
    report = {}
    for Y in years[min_train_years + 1:]:
        tr_a = feat[feat["year"] < Y - 1]
        val = feat[feat["year"] == Y - 1].reset_index(drop=True)
        tr_b = feat[feat["year"] < Y]
        te = feat[feat["year"] == Y].reset_index(drop=True)
        if tr_a.empty or val.empty or te.empty:
            continue

        m_a = train_stage1(tr_a, shuffle)
        pm_v, pk_v = stage1_prob(m_a, val), market_prob(val)
        w = fit_stage2(np.log(pm_v), np.log(pk_v), val["win"].values, val["race_id"].values)
        pc_v = race_softmax(w[0] * np.log(pm_v) + w[1] * np.log(pk_v), val["race_id"].values)

        # しきい値は検証年(Y-1)だけで選ぶ。最低300点は買う候補の中で回収率最大。
        best, best_roi = EV_GRID[-1], -1
        for th in EV_GRID:
            b = win_bets(val, pc_v, th)
            if len(b) >= 300:
                roi = (b["win"] * b["odds"]).sum() / len(b)
                if roi > best_roi:
                    best, best_roi = th, roi

        m_b = train_stage1(tr_b, shuffle)
        pm_t, pk_t = stage1_prob(m_b, te), market_prob(te)
        pc_t = race_softmax(w[0] * np.log(pm_t) + w[1] * np.log(pk_t), te["race_id"].values)

        b = win_bets(te, pc_t, best).copy()
        b["stake"] = STAKE
        b["pay"] = b["win"] * b["odds"] * STAKE
        b["pay_slip"] = b["pay"] * 0.9
        n_races = te["race_id"].nunique()
        ex = exacta_bets(te, pc_t, set(b["race_id"]), payouts)

        report[int(Y)] = {
            "test_races": int(n_races),
            "stage2_weights(model,market)": [round(float(x), 3) for x in w],
            "ev_threshold(chosen_on_prev_year)": best,
            "logloss_market": round(logloss(pk_t, te["win"].values), 4),
            "logloss_model_only": round(logloss(pm_t, te["win"].values), 4),
            "logloss_combined": round(logloss(pc_t, te["win"].values), 4),
            "win": summarize(b, "pay", n_races),
            "win_payout_minus10pct": summarize(b, "pay_slip", n_races),
            "exacta_3pts": summarize(ex, "pay", n_races) if not ex.empty else {"bets": 0},
        }
        print(json.dumps({int(Y): report[int(Y)]}, ensure_ascii=False, indent=1))
    return report


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--data", default=str(Path(__file__).parent / "data"))
    ap.add_argument("--shuffle", action="store_true", help="正解ラベルをシャッフル（漏れチェック）")
    ap.add_argument("--out", default=None)
    a = ap.parse_args()

    races, runners, payouts = load(a.data)
    feat = build(races, runners)
    rep = walk_forward(feat, payouts, shuffle=a.shuffle)
    out = a.out or str(Path(a.data) / ("report_shuffle.json" if a.shuffle else "report.json"))
    Path(out).write_text(json.dumps(rep, ensure_ascii=False, indent=1), encoding="utf-8")
    print("saved", out)


if __name__ == "__main__":
    main()
