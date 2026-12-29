"""🔔 キオクシア引け打法（15:24 → 15:30 大引けの逆張り）の判定・通知・紙の記録（発注は一切しない）

ルール（2026-12-29 時点の設定）:
  対象 285A / 比較 1321 / 月〜木だけ（翌日が休場でも除外しない・金曜は見送り）
  ① |285A の前日比| ≥ 0.5%  ② |285A の前日比 − 1321 の前日比| ≥ 0.5pt  両方満たす日だけ
  285A がマイナスなら買い、プラスなら売り。基準価格 = 15:24 の1分足終値、決済 = 15:30 大引け

通知:
  15:15     今日はロングかショートか見送りか
  15:23     15:15 から判定が変わった日だけ訂正を送る。15:25 からは引けの板寄せで、ザラ場の約定がない。
            15:24 終値を見てからの注文は決済と同じ引け値でしか約定しないので、訂正はこの時点が最後
  15:31     15:24:59 の最終判定と、大引けまでの結果
紙の記録（kioxia_close_log.csv）は 15:23 値と 15:24 終値の両方を残し、実際に入れる価格との差を見る。

使い方:
  python kioxia_close.py --run          # 月〜木 15:13 に起動（Windowsタスク KioxiaCloseRun）。15:31 まで常駐
  python kioxia_close.py --now --dry    # 今の値で判定を1回表示（動作確認用・記録なし）
  python kioxia_close.py --test         # ロジックの自己テスト
通知先: DISCORD_WEBHOOK_KIOXIA_CLOSE_URL（無ければ kioxia_overnight.py と同じ通知先）
価格: 立花API のリアルタイム値。Yahoo は約20分遅れるので使わない。
"""
from __future__ import annotations

import argparse
import csv
import sys
import time
from datetime import date, datetime

import kioxia_overnight as ko

CODE, INDEX = "285A", "1321"
MIN_CHG = 0.5            # ①② 共通のしきい値（% / ポイント）
UNIT = 100
LOG = ko.ROOT / "kioxia_close_log.csv"
COLS = ["date", "signal_1523", "px_1523", "signal", "chg", "index_chg", "px_1524", "close", "ret_1523", "ret_1524"]
LABEL = {"BUY": "ロング", "SELL": "ショート", "SKIP": "見送り"}
ICON = {"BUY": "🟢", "SELL": "🔴", "SKIP": "⚪"}
T_PRE, T_ORDER, T_FINAL, T_CLOSE = "15:15:00", "15:23:00", "15:24:59", "15:31:00"
GRACE = 20               # 注文用・最終判定がこの秒数を超えて遅れたら使わない

ko.WEBHOOK_ENVS = ("DISCORD_WEBHOOK_KIOXIA_CLOSE_URL",) + ko.WEBHOOK_ENVS


def judge(chg: float, index_chg: float) -> tuple[str, str]:
    """前日比（%）2つから (BUY/SELL/SKIP, 理由) を返す。"""
    diff = round(chg - index_chg, 6)
    ng = []
    if abs(round(chg, 6)) < MIN_CHG:
        ng.append(f"前日比 {chg:+.2f}% が±{MIN_CHG}%未満")
    if abs(diff) < MIN_CHG:
        ng.append(f"指数との差 {diff:+.2f}pt が±{MIN_CHG}pt未満")
    if ng:
        return "SKIP", " / ".join(ng)
    return ("BUY" if chg < 0 else "SELL"), f"指数との差 {diff:+.2f}pt"


def ret_pct(signal: str, entry: float, close: float) -> float | None:
    if signal == "SKIP":
        return None
    return (close / entry - 1) * 100 * (1 if signal == "BUY" else -1)


def is_target_day(d: date) -> bool:
    import jpholiday
    if d.weekday() > 3 or jpholiday.is_holiday(d):
        return False
    return (d.month, d.day) not in {(12, 31), (1, 1), (1, 2), (1, 3)}


def fetch(client) -> dict:
    """2銘柄を1回の要求で取る。セッションは LiveFlow と共用なので logout しない。"""
    rows = client.market_price([CODE, INDEX], ("pDPP", "tDPP:T", "pPRP"))
    if len(rows) < 2:
        raise RuntimeError(f"時価が {len(rows)} 銘柄分しか返らない")
    (px, prev), (ipx, iprev) = [(float(r["pDPP"]), float(r["pPRP"])) for r in rows[:2]]
    chg, ichg = (px / prev - 1) * 100, (ipx / iprev - 1) * 100
    signal, reason = judge(chg, ichg)
    return {"px": px, "prev": prev, "chg": chg, "ichg": ichg, "signal": signal, "reason": reason,
            "at": str(rows[0].get("tDPP:T") or "")}


def fetch_retry(client, tries: int = 3) -> dict | None:
    for i in range(tries):
        try:
            return fetch(client)
        except Exception as e:  # noqa: BLE001
            ko.log(f"取得失敗 {i + 1}/{tries}: {e}")
            time.sleep(1)
    return None


def line(q: dict) -> str:
    return f"285A {q['px']:,.0f}円（{q['chg']:+.2f}%） / 1321 {q['ichg']:+.2f}%"


def msg_signal(q: dict, now: datetime, before: str = "") -> str:
    """15:15 の判定。before に15:15の判定を渡すと 15:23 の訂正になる。"""
    head = f"🔔 キオクシア引け打法 {now:%m/%d} {now:%H:%M}"
    if before:
        head += f" ⚠️ 訂正（15:15の{LABEL[before]}から変更）"
    out = [head, f"{ICON[q['signal']]} **{LABEL[q['signal']]}**（{q['reason']}）", line(q)]
    if q["signal"] != "SKIP":
        out.append("入るのは15:24台まで → 大引けで決済" + ("" if before else "。判定が変わったら15:23に訂正を送ります"))
    return "\n".join(out)


def stats(rows: list[dict]) -> str:
    out = []
    for key, name in (("ret_1524", "15:24基準"), ("ret_1523", "15:23基準")):
        v = [float(r[key]) for r in rows if r.get(key)]
        if v:
            out.append(f"{name} {len(v)}回 勝率{sum(x > 0 for x in v) / len(v):.0%} 平均{sum(v) / len(v):+.2f}%")
    return "紙の実績: " + (" ／ ".join(out) or "まだなし")


def msg_result(row: dict, rows: list[dict], now: datetime) -> str:
    out = [f"🏁 キオクシア引け打法 {now:%m/%d} 結果"]
    if row["signal"]:
        out.append(f"最終判定（15:24:59） **{LABEL[row['signal']]}** {float(row['px_1524']):,.0f}円"
                   f"（前日比 {float(row['chg']):+.2f}% / 1321 {float(row['index_chg']):+.2f}%）")
        if row["signal_1523"] and row["signal_1523"] != row["signal"]:
            out.append(f"⚠️ 15:23の{LABEL[row['signal_1523']]}から変わりました")
    else:
        out.append("最終判定: ❌ 15:24:59の値が取れず記録なし")
    out.append(f"大引け {float(row['close']):,.0f}円")
    for key, px, name in (("ret_1524", "px_1524", "15:24基準"), ("ret_1523", "px_1523", "15:23基準")):
        if row[key] != "":
            r = float(row[key])
            yen = r / 100 * float(row[px]) * UNIT
            out.append(f"{'🟢' if r > 0 else '🔴' if r < 0 else '⚪'} {name} {r:+.2f}%（{UNIT}株 {yen:+,.0f}円）")
    out.append(stats(rows))
    return "\n".join(out)


def read_log() -> list[dict]:
    if not LOG.exists():
        return []
    with open(LOG, encoding="utf-8-sig", newline="") as f:
        return list(csv.DictReader(f))


def write_log(rows: list[dict]) -> None:
    with open(LOG, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=COLS)
        w.writeheader()
        w.writerows(rows)


def make_row(day: str, order: dict | None, final: dict | None, close: float) -> dict:
    def ret(q):
        r = ret_pct(q["signal"], q["px"], close) if q else None
        return "" if r is None else f"{r:.3f}"
    return {"date": day,
            "signal_1523": order["signal"] if order else "", "px_1523": order["px"] if order else "",
            "signal": final["signal"] if final else "", "px_1524": final["px"] if final else "",
            "chg": f"{final['chg']:.3f}" if final else "", "index_chg": f"{final['ichg']:.3f}" if final else "",
            "close": close, "ret_1523": ret(order), "ret_1524": ret(final)}


def wait_until(hms: str) -> float:
    """その時刻まで待ち、遅れ（秒）を返す。"""
    h, m, s = map(int, hms.split(":"))
    target = datetime.now().replace(hour=h, minute=m, second=s, microsecond=0)
    while (left := (target - datetime.now()).total_seconds()) > 0:
        time.sleep(min(left, 30))
    return (datetime.now() - target).total_seconds()


def run(dry: bool) -> int:
    now = datetime.now()
    day = f"{now:%Y-%m-%d}"
    if not is_target_day(now.date()):
        ko.log("対象外の日（金土日・休場）→ 終了")
        return 0
    if any(r["date"] == day for r in read_log()):
        ko.log("今日は記録済み → 終了")
        return 0
    from tachibana import TachibanaClient
    client = TachibanaClient()
    fail = f"🔔 キオクシア引け打法 {now:%m/%d}: ❌ "

    pre = None
    if wait_until(T_PRE) < 300:
        pre = fetch_retry(client)
        ko.send(msg_signal(pre, datetime.now()) if pre else fail + "15:15の値が取れない（立花APIのログインを確認）", dry)

    order = None
    if wait_until(T_ORDER) < GRACE:
        order = fetch_retry(client)
        if not order:
            ko.send(fail + "15:23の値が取れない＝再確認できず", dry)
        elif not pre:                     # 15:15 を送れていない日はここで送る
            ko.send(msg_signal(order, datetime.now()), dry)
        elif order["signal"] != pre["signal"]:
            ko.send(msg_signal(order, datetime.now(), pre["signal"]), dry)
    else:
        ko.send(fail + "起動が遅れて判定に間に合わなかった", dry)

    final = None
    if wait_until(T_FINAL) < GRACE:       # 15:25〜15:30 は値が動かないので、数秒遅れても 15:24 の終値
        final = fetch_retry(client)

    wait_until(T_CLOSE)
    close = None
    for _ in range(6):                    # 引けの値が反映されるまで最大3分
        q = fetch_retry(client)
        if q and q["at"] >= "15:30":
            close = q["px"]
            break
        time.sleep(30)
    if close is None:
        ko.send(fail + "大引けの値を確認できない＝結果は未記録", dry)
        return 1
    row = make_row(day, order, final, close)
    rows = read_log() + [row]
    if not dry:
        write_log(rows)
    ko.send(msg_result(row, rows, now), dry)
    return 0


def test() -> int:
    assert judge(-0.5, 0.0)[0] == "BUY" and judge(0.5, 0.0)[0] == "SELL"    # ちょうど0.5は対象
    assert judge(0.49, -3.0)[0] == "SKIP"                                   # ①だけ未達
    assert judge(-1.09, -0.70)[0] == "SKIP"                                 # ②だけ未達（12/15 の実例）
    assert judge(0.79, 1.88)[0] == "SELL"                                   # 指数より弱くてもプラスなら売り（12/14）
    assert abs(ret_pct("BUY", 100, 101) - 1) < 1e-9 and abs(ret_pct("SELL", 100, 101) + 1) < 1e-9
    assert ret_pct("SKIP", 100, 101) is None
    assert is_target_day(date(2026, 12, 30)) and not is_target_day(date(2026, 12, 31))   # 翌日休場でも対象 / 大納会後
    assert not is_target_day(date(2026, 12, 25)) and not is_target_day(date(2027, 1, 11))  # 金曜 / 成人の日

    class Fake:
        def market_price(self, codes, cols):
            assert codes == [CODE, INDEX]
            return [{"pDPP": "8769", "pPRP": "8560", "tDPP:T": "15:24"}, {"pDPP": "632.7", "pPRP": "625"}]
    q = fetch(Fake())                                                       # 12/29 の実値
    assert q["signal"] == "SELL" and round(q["chg"], 2) == 2.44 and round(q["ichg"], 2) == 1.23
    row = make_row("2026-12-29", q, q, 8724.0)
    assert row["ret_1524"] == "0.513"
    miss = make_row("2026-12-29", None, None, 8724.0)
    skip = make_row("2026-12-29", dict(q, signal="SKIP"), q, 8724.0)
    now = datetime(2026, 12, 29, 15, 23)
    for t in (msg_signal(q, now), msg_signal(dict(q, signal="SKIP", reason="テスト"), now, "SELL"), msg_result(row, [row], now),
              msg_result(skip, [skip], now), msg_result(miss, [miss], now)):
        print(t + "\n")
    print("kioxia_close: self-test OK")
    return 0


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--run", action="store_true")
    ap.add_argument("--now", action="store_true")
    ap.add_argument("--test", action="store_true")
    ap.add_argument("--dry", action="store_true", help="通知も記録もしない")
    a = ap.parse_args()
    if a.test:
        return test()
    if a.now:
        from tachibana import TachibanaClient
        q = fetch(TachibanaClient())
        print(f"{LABEL[q['signal']]}（{q['reason']}） {line(q)} 現在値時刻 {q['at']}")
        return 0
    if a.run:
        try:
            return run(a.dry)
        except Exception as e:  # noqa: BLE001
            ko.log(f"例外: {e}")
            ko.send(f"❌ キオクシア引け打法: 処理で例外 {e}", a.dry)
            return 1
    ap.print_help()
    return 0


if __name__ == "__main__":
    sys.exit(main())
