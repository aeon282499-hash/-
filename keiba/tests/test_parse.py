"""netkeiba のページ構造を真似たHTMLで読み取りを確認する。
（本物のページで最初に動かしたとき、列が取れているかも必ず目で確認すること）"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from parse import parse_race_list, parse_result_page, parse_shutuba_page  # noqa: E402

RESULT = """<html><body>
<div class="data_intro"><dl class="racedata fc"><dt>11 R</dt><dd><h1>東京優駿(G1)</h1>
<p><diary_snap_cut><span>芝左2400m / 天候 : 晴 / 芝 : 良 / 発走 : 15:40</span></diary_snap_cut></p></dd></dl>
<p class="smalltxt">2024年5月26日 2回東京12日目 3歳オープン  (国際)(指)(定量)</p></div>
<table class="race_table_01 nk_tb_common" summary="レース結果">
<tr><th>着順</th><th>枠番</th><th>馬番</th><th>馬名</th><th>性齢</th><th>斤量</th><th>騎手</th><th>タイム</th><th>着差</th><th>ﾀｲﾑ指数</th><th>通過</th><th>上り</th><th>単勝</th><th>人気</th><th>馬体重</th><th>調教師</th></tr>
<tr><td>1</td><td><span>3</span></td><td>5</td><td><a href="/horse/2021105898/">ダノンデサイル</a></td><td>牡3</td><td>57</td><td><a href="/jockey/result/recent/00660/">横山典弘</a></td><td>2:24.3</td><td></td><td>**</td><td>2-2-2-2</td><td>33.5</td><td>46.6</td><td>9</td><td>468(+2)</td><td>[西] <a href="/trainer/result/recent/01157/">安田翔伍</a></td></tr>
<tr><td>2</td><td><span>6</span></td><td>12</td><td><a href="/horse/2021105727/">ジャスティンミラノ</a></td><td>牡3</td><td>57</td><td><a href="/jockey/result/recent/05339/">戸崎圭太</a></td><td>2:24.7</td><td>2.1/2</td><td>**</td><td>5-5-4-4</td><td>33.4</td><td>2.2</td><td>1</td><td>486(-2)</td><td>[西] <a href="/trainer/result/recent/01126/">友道康夫</a></td></tr>
<tr><td>中</td><td><span>1</span></td><td>1</td><td><a href="/horse/2021100000/">テスト</a></td><td>セ3</td><td>57</td><td><a href="/jockey/result/recent/01111/">某</a></td><td></td><td></td><td></td><td></td><td></td><td>99.9</td><td>18</td><td>計不</td><td><a href="/trainer/result/recent/00001/">某</a></td></tr>
</table>
<table class="pay_table_01"><tr><th class="tan">単勝</th><td>5</td><td class="txt_r">4,660</td><td>9</td></tr>
<tr><th class="fuku">複勝</th><td>5<br/>12<br/>9</td><td class="txt_r">820<br/>130<br/>390</td><td>9<br/>1<br/>5</td></tr></table>
<table class="pay_table_01"><tr><th class="uma">馬単</th><td>5 → 12</td><td class="txt_r">10,180</td><td>32</td></tr></table>
</body></html>"""

SHUTUBA = """<html><body><h1 class="RaceName">テストS</h1>
<div class="RaceData01">15:40発走 / 芝2400m (左 A) / 天候:晴<span class="Icon_Weather"></span> / 馬場:稍</div>
<div class="RaceData02"><span>2回</span><span>東京</span><span>3歳オープン</span></div>
<table class="Shutuba_Table"><tr class="HorseList"><td class="Waku3 Txt_C">3</td><td class="Umaban3 Txt_C">5</td>
<td class="CheckMark"></td><td class="Cancel_NoData"></td><td class="HorseInfo"><a href="https://db.netkeiba.com/horse/2021105898">ダノンデサイル</a></td>
<td class="Barei Txt_C">牡3</td><td class="Txt_C">57.0</td><td class="Jockey"><a href="https://db.netkeiba.com/jockey/result/recent/00660/">横山典</a></td>
<td class="Trainer"><a href="https://db.netkeiba.com/trainer/result/recent/01157/">安田翔</a></td><td class="Weight">468<small>(+2)</small></td></tr></table></body></html>"""


def test_result():
    race, rs, ps = parse_result_page(RESULT, "202405021211")
    assert race["date"] == "2024-05-26" and race["surface"] == "turf" and race["distance"] == 2400
    assert race["going"] == "良" and race["race_class"] == "G1" and race["place"] == "東京"
    a, b, c = rs
    assert a["finish"] == 1 and a["number"] == 5 and a["horse_id"] == "2021105898"
    assert a["jockey_id"] == "00660" and a["trainer_id"] == "01157"
    assert a["time_sec"] == 144.3 and a["odds"] == 46.6 and a["body_weight"] == 468 and a["body_weight_diff"] == 2
    assert a["passing"] == "2-2-2-2" and a["last3f"] == 33.5 and a["sex"] == "M" and a["age"] == 3
    assert b["body_weight_diff"] == -2
    assert c["finish"] is None and c["body_weight"] is None and c["sex"] == "G"
    pay = {(p["bet_type"], p["combo"]): p["payout"] for p in ps}
    assert pay[("単勝", "5")] == 4660 and pay[("馬単", "5→12")] == 10180 and pay[("複勝", "9")] == 390


def test_shutuba():
    race, rs = parse_shutuba_page(SHUTUBA, "202405021211")
    assert race["distance"] == 2400 and race["going"] == "稍重" and race["race_class"] == "OP"
    r = rs[0]
    assert r["number"] == 5 and r["frame"] == 3 and r["horse_id"] == "2021105898"
    assert r["carried"] == 57.0 and r["jockey_id"] == "00660" and r["body_weight"] == 468


def test_list():
    html = '<a href="../race/result.html?race_id=202405021211&rf=race_list">x</a><a href="?race_id=202445050101">NAR</a>'
    assert parse_race_list(html) == ["202405021211"]
