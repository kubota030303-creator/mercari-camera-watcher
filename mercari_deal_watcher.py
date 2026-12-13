"""
mercari_deal_watcher.py
メルカリの新着出品を「メルカリ相場DB」と照らし合わせ、仕入上限以下のものを Discord に通知する。

流れ：
  1. 「メルカリ相場DB」タブ（mercari_market_db.py が作成）を読む
  2. 相場DBにある型番の検索キーワードで、販売中・新しい順の新着を取得
  3. 型番一致・除外ワード・オークション等をルールで判定（相場DBと同じ判定）
  4. 同じ 型番 × 形態（本体/キット/レンズ）× 状態 の仕入上限と比べる
  5. 仕入上限以下で、まだ通知していないものを Discord に送る

n8n も Claude も通さず、Python だけで完結する。

環境変数：
  GOOGLE_CREDENTIALS   （必須）
  DISCORD_WEBHOOK_URL  （必須）
  MAX_AGE_HOURS        （任意）この時間より前に出品されたものは見ない。既定 24
  DRY_RUN              （任意）1 にすると Discord に送らずログに出すだけ
"""

import asyncio
import logging
import os
import time
from datetime import datetime, timedelta

import gspread
import requests
from mercapi import Mercapi

import mercari_market_db as db

logger = logging.getLogger(__name__)

NOTIFIED_TAB = "相場監視_通知済み"
NOTIFIED_RETENTION_DAYS = 30
MAX_AGE_HOURS = int(os.environ.get("MAX_AGE_HOURS", "24") or 24)
MAX_NOTIFY_PER_RUN = 10        # 1回の実行で送る通知の上限（誤検知で大量通知しないため）
MIN_RECENT = 3                 # この件数以上の売れ値がある行の仕入上限だけ信用する
SUSPICIOUS_RATIO = 0.4         # 売れ値中央値のこの割合未満は別機種・付属品とみなして通知しない


# ──────────────────────────────────────────
# 相場DBの読み込み
# ──────────────────────────────────────────
def load_market(gc):
    """{型番キー: {(形態, 状態ID or '全状態'): 行dict}} を返す。"""
    rows = gc.open(db.MASTER_SPREADSHEET).worksheet(db.OUT_TAB).get_all_values()
    header, body = rows[0], rows[1:]
    idx = {h: i for i, h in enumerate(header)}

    def g(r, name):
        i = idx.get(name)
        return r[i] if i is not None and i < len(r) else ""

    market = {}
    for r in body:
        key, form, cid = g(r, "型番キー"), g(r, "形態"), g(r, "状態ID")
        if not key:
            continue
        cid = "全状態" if cid == "全状態" else db._to_int(cid)
        market.setdefault(key, {})[(form, cid)] = {
            "recent": db._to_int(g(r, "直近件数")),
            "median": db._to_int(g(r, "直近売れ値_中央値")),
            "sold30": db._to_int(g(r, "30日成約件数")),
            "on_sale": db._to_int(g(r, "販売中件数")),
            "sale_min": db._to_int(g(r, "販売中_最安")),
            "cap": db._to_int(g(r, "仕入上限(試算)"), default=-1),
        }
    return market


def pick_reference(rows, form, cid):
    """判定に使う相場行を選ぶ。
    同じ状態の行に十分な売れ値があればそれを使う。なければ、状態が「目立った傷や汚れなし」以上に
    良いときだけ全状態の行を使う（状態が悪い出品に全状態の相場を当てると、仕入上限が甘くなるため）。"""
    row = rows.get((form, cid))
    if row and row["recent"] >= MIN_RECENT and row["cap"] > 0:
        return row, db.CONDITIONS.get(cid, "")
    whole = rows.get((form, "全状態"))
    if whole and whole["recent"] >= MIN_RECENT and whole["cap"] > 0 and 1 <= cid <= 3:
        return whole, "全状態"
    return None, ""


# ──────────────────────────────────────────
# 通知済みリスト
# ──────────────────────────────────────────
def open_notified(gc):
    ss = gc.open(db.MASTER_SPREADSHEET)
    try:
        ws = ss.worksheet(NOTIFIED_TAB)
    except gspread.WorksheetNotFound:
        ws = ss.add_worksheet(title=NOTIFIED_TAB, rows=1000, cols=6)
        ws.update(range_name="A1", values=[["item_id", "notified_at", "型番キー", "価格", "仕入上限", "URL"]])
    rows = ws.get_all_values()[1:]
    cutoff = datetime.now(db.JST) - timedelta(days=NOTIFIED_RETENTION_DAYS)
    seen, keep = set(), []
    for r in rows:
        if not r or not r[0]:
            continue
        try:
            t = datetime.fromisoformat(r[1])
        except (ValueError, IndexError):
            t = datetime.now(db.JST)
        if t >= cutoff:
            seen.add(r[0])
            keep.append(r)
    return ws, seen, keep


def save_notified(ws, keep, new_rows):
    """古い行を落として書き直す（書き込みは2回だけ）。"""
    if not new_rows and len(keep) == len(ws.get_all_values()) - 1:
        return
    all_rows = [["item_id", "notified_at", "型番キー", "価格", "仕入上限", "URL"]] + keep + new_rows
    if ws.row_count < len(all_rows):
        ws.resize(rows=len(all_rows) + 100)
    ws.clear()
    ws.update(range_name="A1", values=all_rows, value_input_option="RAW")


# ──────────────────────────────────────────
# Discord
# ──────────────────────────────────────────
def expected_profit(median, price):
    return int(median * (1 - db.FEE_RATE) - db.SHIPPING - db.INSPECTION - price)


def format_message(t, rec, ref, ref_label):
    profit = expected_profit(ref["median"], rec["price"])
    cond = db.CONDITIONS.get(rec["condition_id"], "不明")
    lines = [
        f"📷 **仕入れ候補：{t['key']}**（{rec['form']}・{cond}）",
        f"出品価格：**{rec['price']:,}円**　／　仕入上限：{ref['cap']:,}円",
        f"見込み利益：**{profit:,}円**（売れ値中央値から手数料10%・送料・検品を引いた額）",
        f"直近の売れ値：中央値 {ref['median']:,}円（{ref_label}・{ref['recent']}件）",
        f"30日成約：{ref['sold30']}件　／　販売中：{ref['on_sale']}件"
        + (f"（最安 {ref['sale_min']:,}円）" if ref["sale_min"] else ""),
        f"商品名：{rec['title']}",
        rec["url"],
    ]
    if ref_label == "全状態":
        lines.insert(4, "⚠️ この状態の売れ値が少ないため、全状態の相場で判定しています")
    return "\n".join(lines)[:1990]


def send_discord(content):
    if os.environ.get("DRY_RUN", "").strip() == "1":
        logger.info("[DRY_RUN] Discord送信を省略:\n" + content)
        return True
    url = os.environ.get("DISCORD_WEBHOOK_URL", "").strip()
    if not url:
        logger.error("DISCORD_WEBHOOK_URL が設定されていません。")
        return False
    for _ in range(3):
        res = requests.post(url, json={"content": content}, timeout=30)
        if res.status_code == 429:   # Discord のレート制限
            time.sleep(float(res.json().get("retry_after", 2)))
            continue
        if res.ok:
            time.sleep(1)
            return True
        logger.error(f"Discord送信失敗: {res.status_code} {res.text[:200]}")
        return False
    return False


# ──────────────────────────────────────────
# メイン
# ──────────────────────────────────────────
async def fetch_new(t, common_exclude):
    m = Mercapi()
    raw = await db.search_items(m, t["keyword"], common_exclude, ["STATUS_ON_SALE"], 1)
    return [db.to_record(x, "on_sale") for x in raw]


def evaluate(t, recs, rows, seen, common_exclude, now):
    """通知候補を返す。各要素は (見込み利益, rec, ref, ref_label)。"""
    cutoff = now - timedelta(hours=MAX_AGE_HOURS)
    out, stats = [], {"古い": 0, "通知済み": 0, "ルール除外": 0, "相場なし": 0, "安すぎ": 0, "上限超え": 0}
    for rec in recs:
        if rec["created"] and rec["created"] < cutoff:
            stats["古い"] += 1
            continue
        if rec["id"] in seen:
            stats["通知済み"] += 1
            continue
        ok, _ = db.rule_judge(rec, t, common_exclude)
        if not ok:
            stats["ルール除外"] += 1
            continue
        rec["form"] = db.guess_form(rec["title"], t["kind"])
        ref, label = pick_reference(rows, rec["form"], rec["condition_id"])
        if not ref:
            stats["相場なし"] += 1
            continue
        if rec["price"] < ref["median"] * SUSPICIOUS_RATIO:
            stats["安すぎ"] += 1
            logger.info(f"  [安すぎ・別機種や付属品の疑い] {rec['price']:,}円 {rec['title']} {rec['url']}")
            continue
        if rec["price"] > ref["cap"]:
            stats["上限超え"] += 1
            continue
        out.append((expected_profit(ref["median"], rec["price"]), rec, ref, label))
    return out, stats


def main():
    logger.info("===== メルカリ相場監視 開始 =====")
    gc, sa_email = db.get_gspread_client()
    rot = gc.open_by_key(db.ROTATION_SHEET_ID)
    _, _, common_exclude = db.load_settings(rot)
    market = load_market(gc)
    targets = [t for t in db.load_targets(rot, 1000) if t["key"] in market]
    logger.info(f"監視対象 {len(targets)} 型番（相場DBにある型番のみ）")

    ws, seen, keep = open_notified(gc)
    now = datetime.now(db.JST)
    candidates = []
    for t in targets:
        try:
            recs = asyncio.run(fetch_new(t, common_exclude))
        except Exception as e:
            logger.error(f"[{t['key']}] メルカリ取得エラー: {e}")
            continue
        found, stats = evaluate(t, recs, market[t["key"]], seen, common_exclude, now)
        logger.info(f"[{t['key']}] 取得 {len(recs)} 件 → 候補 {len(found)} 件 "
                    + " ".join(f"{k}{v}" for k, v in stats.items() if v))
        candidates.extend((p, t, rec, ref, label) for p, rec, ref, label in found)

    candidates.sort(key=lambda c: c[0], reverse=True)   # 見込み利益の大きい順
    if len(candidates) > MAX_NOTIFY_PER_RUN:
        logger.warning(f"候補 {len(candidates)} 件のうち上位 {MAX_NOTIFY_PER_RUN} 件だけ通知します")

    new_rows = []
    for profit, t, rec, ref, label in candidates[:MAX_NOTIFY_PER_RUN]:
        if send_discord(format_message(t, rec, ref, label)):
            new_rows.append([rec["id"], now.isoformat(), t["key"], rec["price"], ref["cap"], rec["url"]])
            logger.info(f"通知：{t['key']} {rec['price']:,}円（上限 {ref['cap']:,}円・見込み利益 {profit:,}円）")
    if os.environ.get("DRY_RUN", "").strip() != "1":
        save_notified(ws, keep, new_rows)
    logger.info(f"通知 {len(new_rows)} 件")
    logger.info("===== メルカリ相場監視 完了 =====")


if __name__ == "__main__":
    main()
