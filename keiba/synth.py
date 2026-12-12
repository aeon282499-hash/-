"""動作確認用の模擬データを作る（本物のレース結果ではない）。

    python synth.py            # → data_synth/ に races.csv / runners.csv / payouts.csv

市場（オッズ）は馬の本当の強さをかなり正しく知っていて、控除率20%を引いた倍率になる。
なのでここで回収率が100%を大きく超えたら「どこかで未来の情報が漏れている」サイン。
"""
from __future__ import annotations

from datetime import date, timedelta
from pathlib import Path

import numpy as np
import pandas as pd

rng = np.random.default_rng(42)
OUT = Path(__file__).parent / "data_synth"
CLASSES = ["maiden", "1win", "2win", "3win", "OP"]


def main(years=(2019, 2020, 2021, 2022, 2023, 2024), races_per_day=24):
    n_h, n_j, n_t = 6000, 120, 200
    ability = rng.normal(0, 1, n_h)
    pref_dist = rng.choice([1200, 1600, 2000, 2400], n_h)
    jockey = rng.normal(0, 0.3, n_j)
    trainer = rng.normal(0, 0.2, n_t)
    h_tr = rng.integers(0, n_t, n_h)
    h_cls = np.zeros(n_h, int)
    birth = rng.integers(years[0] - 4, years[-1] - 1, n_h)

    races, runners, pays = [], [], []
    d = date(years[0], 1, 5)
    while d.year <= years[-1]:
        if d.weekday() in (5, 6):
            for k in range(races_per_day):
                place = ["05", "06", "08"][k // 12]
                doy = d.timetuple().tm_yday
                rid = f"{d.year}{place}{doy // 100 + 1:02d}{doy % 100:02d}{k % 12 + 1:02d}"
                cls = rng.choice(5, p=[.35, .3, .17, .1, .08])
                pool = np.where((h_cls == cls) & (birth < d.year - 1))[0]
                n = int(rng.integers(8, 17))
                if len(pool) < n:
                    continue
                hs = rng.choice(pool, n, replace=False)
                dist = int(rng.choice([1200, 1400, 1600, 1800, 2000, 2400]))
                surf = rng.choice(["turf", "dirt"])
                js = rng.choice(n_j, n, replace=False)
                strength = (ability[hs] + jockey[js] + trainer[h_tr[hs]]
                            - np.abs(dist - pref_dist[hs]) / 800)
                perf = strength + rng.normal(0, 1.0, n)
                order = np.argsort(-perf)
                finish = np.empty(n, int)
                finish[order] = np.arange(1, n + 1)
                # 市場：本当の強さ＋ノイズ。控除率20%
                mk = np.exp(1.1 * (strength + rng.normal(0, 0.35, n)))
                pm = mk / mk.sum()
                odds = np.maximum(1.0, np.round(0.8 / pm, 1))
                pop = pd.Series(-pm).rank(method="first").astype(int).values
                base = dist / 16.5
                t = base + (finish - 1) * 0.15 + rng.normal(0, 0.05, n)
                races.append({"race_id": rid, "place": place, "race_name": "", "surface": surf,
                              "distance": dist, "weather": "晴", "going": "良",
                              "date": d.isoformat(), "race_class": CLASSES[cls],
                              "race_no": k % 12 + 1, "n_runners": n})
                for i in range(n):
                    h = hs[i]
                    runners.append({
                        "race_id": rid, "finish": finish[i], "finish_raw": str(finish[i]),
                        "frame": (i * 8) // n + 1, "number": i + 1, "horse_id": f"h{h}",
                        "horse_name": f"H{h}", "sex": rng.choice(["M", "F"]),
                        "age": d.year - birth[h], "carried": 55.0, "jockey_id": f"j{js[i]}",
                        "trainer_id": f"t{h_tr[h]}", "time_sec": round(t[i], 1),
                        "passing": f"{int(rng.integers(1, n + 1))}-{finish[i]}",
                        "last3f": round(35 + finish[i] * 0.1 + rng.normal(0, .3), 1),
                        "odds": odds[i], "pop": pop[i],
                        "body_weight": int(rng.normal(470, 20)),
                        "body_weight_diff": int(rng.normal(0, 4)),
                    })
                w, s = order[0], order[1]
                pays.append({"race_id": rid, "bet_type": "単勝", "combo": str(w + 1),
                             "payout": int(odds[w] * 100)})
                pe = pm[w] * pm[s] / (1 - pm[w])
                pays.append({"race_id": rid, "bet_type": "馬単", "combo": f"{w + 1}→{s + 1}",
                             "payout": int(max(100, round(0.775 / pe * 10) * 10))})
                # 勝てば昇級
                h_cls[hs[w]] = min(4, h_cls[hs[w]] + 1)
            ability += rng.normal(0, 0.01, n_h)
        d += timedelta(days=1)

    OUT.mkdir(exist_ok=True)
    pd.DataFrame(races).to_csv(OUT / "races.csv", index=False)
    pd.DataFrame(runners).to_csv(OUT / "runners.csv", index=False)
    pd.DataFrame(pays).to_csv(OUT / "payouts.csv", index=False)
    print(len(races), "races,", len(runners), "runners")


if __name__ == "__main__":
    main()
