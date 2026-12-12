"""netkeiba の HTML を表データに変換する。

- レース結果ページ (db.netkeiba.com/race/<race_id>/) → レース情報・出走馬結果・払戻
- 出馬表ページ (race.netkeiba.com/race/shutuba.html?race_id=...) → 予想用の出走馬
- 開催日のレース一覧 → race_id の一覧

表は列の「見出し名」で読むので、列の並びが多少変わっても壊れにくい作りにしてある。
"""
from __future__ import annotations

import re
from datetime import date

from bs4 import BeautifulSoup

JRA_PLACES = {
    "01": "札幌", "02": "函館", "03": "福島", "04": "新潟", "05": "東京",
    "06": "中山", "07": "中京", "08": "京都", "09": "阪神", "10": "小倉",
}

SURFACE = {"芝": "turf", "ダ": "dirt", "障": "jump"}


def _txt(el) -> str:
    return el.get_text(strip=True) if el is not None else ""


def _num(s: str, cast=float):
    s = (s or "").replace(",", "").strip()
    try:
        return cast(s)
    except ValueError:
        return None


def _id(el, kind: str):
    """<a href="/horse/2021105898/"> などから ID を取り出す。"""
    if el is None:
        return None
    a = el.find("a", href=re.compile(kind))
    if a is None:
        return None
    m = re.search(kind + r"/(?:result/recent/)?([0-9a-zA-Z]+)", a["href"])
    return m.group(1) if m else None


def time_to_sec(s: str):
    """'1:34.5' → 94.5, '58.9' → 58.9"""
    s = (s or "").strip()
    m = re.fullmatch(r"(?:(\d+):)?(\d+(?:\.\d+)?)", s)
    if not m:
        return None
    return int(m.group(1) or 0) * 60 + float(m.group(2))


def body_weight(s: str):
    """'468(+2)' → (468, 2)。'計不' などは (None, None)。"""
    m = re.match(r"(\d+)\(([+-]?\d+)\)", (s or "").strip())
    if not m:
        return None, None
    return int(m.group(1)), int(m.group(2))


def sex_age(s: str):
    m = re.match(r"([牡牝セ騸])(\d+)", (s or "").strip())
    if not m:
        return None, None
    sex = {"牡": "M", "牝": "F", "セ": "G", "騸": "G"}[m.group(1)]
    return sex, int(m.group(2))


def parse_course(s: str) -> dict:
    """'芝右1600m / 天候 : 晴 / 芝 : 良 / 発走 : 15:40' などを読む。"""
    out = {"surface": None, "distance": None, "weather": None, "going": None}
    m = re.search(r"(芝|ダ|障)[^0-9]*?(\d{3,4})m", s)
    if m:
        out["surface"] = SURFACE[m.group(1)]
        out["distance"] = int(m.group(2))
    m = re.search(r"天候\s*[:：]\s*(\S+?)(?:\s|/|$)", s)
    if m:
        out["weather"] = m.group(1)
    m = re.search(r"(?:芝|ダート|馬場)\s*[:：]\s*(良|稍重|稍|重|不良|不)", s)
    if m:
        out["going"] = {"稍": "稍重", "不": "不良"}.get(m.group(1), m.group(1))
    return out


def parse_class(s: str) -> str:
    for key, val in [("G1", "G1"), ("GI", "G1"), ("G2", "G2"), ("GII", "G2"),
                     ("G3", "G3"), ("GIII", "G3"), ("オープン", "OP"), ("OP", "OP"),
                     ("リステッド", "OP"), ("3勝", "3win"), ("1600万", "3win"),
                     ("2勝", "2win"), ("1000万", "2win"), ("1勝", "1win"),
                     ("500万", "1win"), ("未勝利", "maiden"), ("新馬", "newcomer")]:
        if key in s:
            return val
    return "other"


def _header_index(table) -> dict:
    head = table.find("tr")
    names = [re.sub(r"\s", "", _txt(th)) for th in head.find_all(["th", "td"])]
    return {n: i for i, n in enumerate(names)}


def parse_result_page(html: str, race_id: str):
    """結果ページ → (race: dict, runners: list[dict], payouts: list[dict])"""
    soup = BeautifulSoup(html, "lxml")
    race = {"race_id": race_id, "place": JRA_PLACES.get(race_id[4:6])}

    intro = soup.find("div", class_="data_intro") or soup
    race["race_name"] = _txt(intro.find("h1"))
    span = intro.find("span")
    race.update(parse_course(_txt(span)))
    small = _txt(intro.find("p", class_="smalltxt"))
    m = re.search(r"(\d{4})年(\d{1,2})月(\d{1,2})日", small)
    race["date"] = date(int(m.group(1)), int(m.group(2)), int(m.group(3))).isoformat() if m else None
    race["race_class"] = parse_class(race["race_name"] + " " + small)
    race["race_no"] = int(race_id[10:12])

    table = soup.find("table", class_="race_table_01")
    runners = []
    if table is not None:
        idx = _header_index(table)

        def col(tds, *names):
            for n in names:
                if n in idx and idx[n] < len(tds):
                    return tds[idx[n]]
            return None

        for tr in table.find_all("tr")[1:]:
            tds = tr.find_all("td")
            if len(tds) < 10:
                continue
            sex, age = sex_age(_txt(col(tds, "性齢")))
            bw, bwd = body_weight(_txt(col(tds, "馬体重")))
            fin = _txt(col(tds, "着順"))
            runners.append({
                "race_id": race_id,
                "finish": _num(re.sub(r"\(.*\)", "", fin), int),  # 中止/除外/失格は None
                "finish_raw": fin,
                "frame": _num(_txt(col(tds, "枠番", "枠")), int),
                "number": _num(_txt(col(tds, "馬番")), int),
                "horse_id": _id(col(tds, "馬名"), "/horse"),
                "horse_name": _txt(col(tds, "馬名")),
                "sex": sex, "age": age,
                "carried": _num(_txt(col(tds, "斤量"))),
                "jockey_id": _id(col(tds, "騎手"), "/jockey"),
                "trainer_id": _id(col(tds, "調教師"), "/trainer"),
                "time_sec": time_to_sec(_txt(col(tds, "タイム"))),
                "passing": _txt(col(tds, "通過")),
                "last3f": _num(_txt(col(tds, "上り", "上がり"))),
                "odds": _num(_txt(col(tds, "単勝"))),
                "pop": _num(_txt(col(tds, "人気")), int),
                "body_weight": bw, "body_weight_diff": bwd,
            })
    race["n_runners"] = sum(1 for r in runners if r["number"] is not None)

    payouts = []
    for pt in soup.find_all("table", class_="pay_table_01"):
        for tr in pt.find_all("tr"):
            th = tr.find("th")
            tds = tr.find_all("td")
            if th is None or len(tds) < 2:
                continue
            kind = _txt(th)
            combos = [c.strip() for c in tds[0].get_text("\n").split("\n") if c.strip()]
            pays = [p.strip() for p in tds[1].get_text("\n").split("\n") if p.strip()]
            for c, p in zip(combos, pays):
                payouts.append({
                    "race_id": race_id, "bet_type": kind,
                    "combo": re.sub(r"\s*(→|-)\s*", r"\1", c),
                    "payout": _num(p, int),
                })
    return race, runners, payouts


def parse_race_list(html: str) -> list[str]:
    """開催日のレース一覧 → JRA の race_id（重複なし・昇順）"""
    ids = set(re.findall(r"race_id=(\d{12})", html))
    return sorted(i for i in ids if i[4:6] in JRA_PLACES)


def parse_shutuba_page(html: str, race_id: str):
    """出馬表ページ → (race: dict, runners: list[dict])。予想（predict.py）で使う。"""
    soup = BeautifulSoup(html, "lxml")
    race = {"race_id": race_id, "place": JRA_PLACES.get(race_id[4:6]),
            "race_no": int(race_id[10:12])}
    race["race_name"] = _txt(soup.find(class_="RaceName"))
    rd1 = _txt(soup.find(class_="RaceData01"))
    race.update(parse_course(rd1.replace("馬場:", "馬場 : ")))
    rd2 = _txt(soup.find(class_="RaceData02"))
    race["race_class"] = parse_class(race["race_name"] + " " + rd2)

    runners = []
    for tr in soup.select("tr.HorseList"):
        def cls(name):
            return tr.find("td", class_=re.compile(name))
        sex, age = sex_age(_txt(cls("Barei")))
        bw, bwd = body_weight(_txt(cls("Weight")))
        tds = tr.find_all("td")
        carried = None
        barei = cls("Barei")
        if barei is not None and barei in tds:
            i = tds.index(barei)
            if i + 1 < len(tds):
                carried = _num(_txt(tds[i + 1]))
        runners.append({
            "race_id": race_id,
            "frame": _num(_txt(cls("^Waku")), int),
            "number": _num(_txt(cls("^Umaban")), int),
            "horse_id": _id(cls("HorseInfo"), "/horse"),
            "horse_name": _txt(cls("HorseInfo")),
            "sex": sex, "age": age, "carried": carried,
            "jockey_id": _id(cls("Jockey"), "/jockey"),
            "trainer_id": _id(cls("Trainer"), "/trainer"),
            "body_weight": bw, "body_weight_diff": bwd,
        })
    race["n_runners"] = len(runners)
    return race, runners
