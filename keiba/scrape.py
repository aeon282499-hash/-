"""netkeiba から過去のレース結果を集める（自分のPCで実行する）。

使い方:
    python scrape.py 2019-01-01 2026-12-31

- 1アクセスごとに 1.5 秒以上あける（相手のサーバーに負担をかけないため）。
- 取ったHTMLは data/html/ に保存するので、途中で止めても再実行で続きから再開できる。
- 結果は data/races.csv / data/runners.csv / data/payouts.csv に出力。
- 目安: 1年 ≒ 約3,400レース ≒ 1.5〜2時間。
"""
from __future__ import annotations

import sys
import time
from datetime import date, timedelta
from pathlib import Path

import pandas as pd
import requests

from parse import parse_race_list, parse_result_page

DATA = Path(__file__).parent / "data"
HTML = DATA / "html"
WAIT = 1.5
UA = {"User-Agent": "Mozilla/5.0 (personal research script)"}

_last = [0.0]


def fetch(url: str, cache: Path, encoding: str) -> str | None:
    if cache.exists():
        return cache.read_text(encoding="utf-8")
    dt = time.time() - _last[0]
    if dt < WAIT:
        time.sleep(WAIT - dt)
    for attempt in range(4):
        try:
            r = requests.get(url, headers=UA, timeout=30)
            _last[0] = time.time()
            if r.status_code == 404:
                return None
            r.raise_for_status()
            r.encoding = encoding
            text = r.text
            cache.parent.mkdir(parents=True, exist_ok=True)
            cache.write_text(text, encoding="utf-8")
            return text
        except requests.RequestException as e:
            print(f"  retry {attempt + 1}: {e}")
            time.sleep(5 * (attempt + 1))
    return None


def race_ids_on(d: date) -> list[str]:
    ds = d.strftime("%Y%m%d")
    url = f"https://race.netkeiba.com/top/race_list_sub.html?kaisai_date={ds}"
    html = fetch(url, HTML / "list" / f"{ds}.html", "utf-8")
    return parse_race_list(html) if html else []


def main(start: str, end: str):
    d0, d1 = date.fromisoformat(start), date.fromisoformat(end)
    races, runners, pays = [], [], []
    d = d0
    while d <= min(d1, date.today()):
        # JRAは基本土日＋祝日・振替。平日も一覧は軽いので全部見る
        ids = race_ids_on(d)
        if ids:
            print(f"{d}: {len(ids)} races")
        for rid in ids:
            html = fetch(f"https://db.netkeiba.com/race/{rid}/",
                         HTML / "race" / rid[:4] / f"{rid}.html", "euc-jp")
            if not html:
                continue
            race, rs, ps = parse_result_page(html, rid)
            if not race.get("date"):
                race["date"] = d.isoformat()
            races.append(race)
            runners.extend(rs)
            pays.extend(ps)
        d += timedelta(days=1)

    DATA.mkdir(exist_ok=True)
    _merge(DATA / "races.csv", pd.DataFrame(races), ["race_id"])
    _merge(DATA / "runners.csv", pd.DataFrame(runners), ["race_id", "number"])
    _merge(DATA / "payouts.csv", pd.DataFrame(pays), ["race_id", "bet_type", "combo"])
    print(f"done: {len(races)} races")


def _merge(path: Path, new: pd.DataFrame, keys):
    """既存CSVに追記（同じレースは新しい方で上書き）。"""
    if new.empty:
        return
    if path.exists():
        old = pd.read_csv(path, dtype={"race_id": str, "horse_id": str,
                                       "jockey_id": str, "trainer_id": str})
        new = pd.concat([old, new]).drop_duplicates(keys, keep="last")
    new.to_csv(path, index=False)


if __name__ == "__main__":
    if len(sys.argv) != 3:
        print(__doc__)
        sys.exit(1)
    main(sys.argv[1], sys.argv[2])
