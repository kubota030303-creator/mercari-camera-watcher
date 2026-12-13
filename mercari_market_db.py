"""
mercari_market_db.py
メルカリの「売り切れ」「販売中」データから、型番×形態×コンディション別の相場DBを作る。

手作業でやっている調べ方をそのまま自動化したもの：
  - 売り切れのみ × 新しい順 → 直近でいくらで売れたか（コンディション別）
  - 販売中のみ × 新しい順   → 今の競合件数と価格帯

対象型番は「回転商品リスト」スプレッドシートの「仕入れリスト」タブ
（売上DBから30日以内に売れた回数で集計したもの）から上位N件を自動で選ぶ。

出力（仕入れマスター_統合版_v2_v8 に書き込み）：
  - 「メルカリ相場DB」  : 1行 = 型番 × 形態 × コンディション の集計
  - 「メルカリ相場_明細」: 集計に使った／除外した出品の一覧（目視チェック用）

環境変数：
  GOOGLE_CREDENTIALS  （必須）サービスアカウントJSON
  TOP_N               （任意）対象型番の数。既定 15
  ANTHROPIC_API_KEY   （任意）あれば Claude で「本当にその型番か」を判定する。
                       なければルール判定＋外れ値除去のみで動く
"""

import asyncio
import json
import logging
import os
import re
import statistics
import time
import unicodedata
import uuid
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import gspread
import requests
from google.oauth2.service_account import Credentials
from httpx import Request
from mercapi import Mercapi

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S",
)
logger = logging.getLogger(__name__)
JST = ZoneInfo("Asia/Tokyo")

# ──────────────────────────────────────────
# 設定
# ──────────────────────────────────────────
ROTATION_SHEET_ID = os.environ.get(
    "ROTATION_SHEET_ID", "1pkgAQspaNQeQ259gGbN_-NqaqSKkR_vS54zO18nRkH4"
)  # 回転商品リスト（30日以内販売・仕入上限価格）
ROTATION_TAB = "仕入れリスト"
SETTINGS_TAB = "設定"

MASTER_SPREADSHEET = "仕入れマスター_統合版_v2_v8"
OUT_TAB = "メルカリ相場DB"
DETAIL_TAB = "メルカリ相場_明細"

TOP_N = int(os.environ.get("TOP_N", "15") or 15)
SOLD_PAGES = 2            # 売り切れは最大 2ページ（240件）まで遡る
ON_SALE_PAGES = 1         # 販売中は 1ページ（120件）
REQUEST_INTERVAL = 1.5    # メルカリへのリクエスト間隔（秒）
RECENT_N = 10             # 「直近の売れ値」に使う件数（最大）
RECENT_DAYS = 60          # 「直近の売れ値」はこの日数以内に売れたものだけ使う（古い相場で判断しない）

CAMERA_TOP_CATEGORY = 97  # カメラ・光学機器

# 仕入上限の計算に使うコスト（引き継ぎ書の確定値）
FEE_RATE = 0.10
SHIPPING = 1000
INSPECTION = 600
DEFAULT_PROFIT_RATE = 0.15   # 「設定」タブが読めないときの既定値
DEFAULT_MIN_PROFIT = 3000
DEFAULT_COMMON_EXCLUDE = "ジャンク 部品取り 故障 難あり 動作未確認 ケースのみ 箱のみ 説明書のみ"

# メルカリの商品状態（6段階）
CONDITIONS = {
    1: "新品、未使用",
    2: "未使用に近い",
    3: "目立った傷や汚れなし",
    4: "やや傷や汚れあり",
    5: "傷や汚れあり",
    6: "全体的に状態が悪い",
}

KIT_WORDS = ["レンズキット", "ダブルズーム", "Wズーム", "ダブルレンズ", "ズームキット",
             "キット", "レンズ付", "レンズセット", "レンズ2本", "KIT"]

CLAUDE_MODEL = "claude-haiku-5-5"
SEARCH_URL = "https://api.mercari.jp/v2/entities:search"


# ──────────────────────────────────────────
# Google Sheets
# ──────────────────────────────────────────
def get_gspread_client():
    creds_json = os.environ.get("GOOGLE_CREDENTIALS")
    if not creds_json:
        raise EnvironmentError("GOOGLE_CREDENTIALS が設定されていません。")
    info = json.loads(creds_json)
    creds = Credentials.from_service_account_info(info, scopes=[
        "https://www.googleapis.com/auth/spreadsheets",
        "https://www.googleapis.com/auth/drive.readonly",
    ])
    return gspread.authorize(creds), info.get("client_email", "")


def _to_int(v, default=0):
    s = re.sub(r"[^\d\-]", "", str(v))
    try:
        return int(s) if s not in ("", "-") else default
    except ValueError:
        return default


def load_settings(ss):
    """「設定」タブから目標利益率・最低利益・共通除外ワードを読む。"""
    rate, min_profit, common = DEFAULT_PROFIT_RATE, DEFAULT_MIN_PROFIT, DEFAULT_COMMON_EXCLUDE
    try:
        for row in ss.worksheet(SETTINGS_TAB).get_all_values()[1:]:
            if len(row) < 2:
                continue
            key, val = row[0].strip(), row[1].strip()
            if key == "目標利益率" and val:
                rate = float(val.replace("%", "")) / 100 if "%" in val else float(val)
            elif key.startswith("最低利益") and val:
                min_profit = _to_int(val, DEFAULT_MIN_PROFIT)
            elif key == "共通の除外ワード" and val:
                common = val
    except Exception as e:
        logger.warning(f"設定タブの読み込み失敗（既定値で継続）: {e}")
    return rate, min_profit, common.split()


def load_targets(ss, top_n):
    """「仕入れリスト」から 30日以内販売数 の多い順に上位 top_n 件を選ぶ。"""
    rows = ss.worksheet(ROTATION_TAB).get_all_values()
    header, body = rows[0], rows[1:]
    idx = {h.strip(): i for i, h in enumerate(header)}

    def col(r, name):
        i = idx.get(name)
        return r[i].strip() if i is not None and i < len(r) else ""

    targets = []
    for r in body:
        key = col(r, "型番キー")
        kw = col(r, "検索キーワード")
        if not key or not kw:
            continue
        targets.append({
            "key": key,
            "brand": col(r, "ブランド"),
            "kind": col(r, "種別") or "カメラ",
            "keyword": kw,
            "exclude": col(r, "除外ワード（個別）").split(),
            "sold30": _to_int(col(r, "30日以内販売数")),
            "sold_total": _to_int(col(r, "総販売数")),
        })
    targets.sort(key=lambda t: (t["sold30"], t["sold_total"]), reverse=True)
    return targets[:top_n]


def write_tab(gc, title, rows):
    """タブを作り直さずに中身だけ全置換する（書き込みは2回だけ）。"""
    ss = gc.open(MASTER_SPREADSHEET)
    try:
        ws = ss.worksheet(title)
    except gspread.WorksheetNotFound:
        ws = ss.add_worksheet(title=title, rows=max(len(rows) + 50, 100),
                              cols=max(len(rows[0]), 10))
    if ws.row_count < len(rows):
        ws.resize(rows=len(rows) + 50)
    ws.clear()
    ws.update(range_name="A1", values=rows, value_input_option="RAW")
    logger.info(f"「{title}」に {len(rows) - 1} 行を書き込み")


# ──────────────────────────────────────────
# メルカリ検索（mercapi の DPoP 署名を再利用）
# ──────────────────────────────────────────
def _search_body(keyword, exclude, statuses, page_token):
    return {
        "userId": "",
        "pageSize": 120,
        "pageToken": page_token,
        "searchSessionId": uuid.uuid4().hex,
        "indexRouting": "INDEX_ROUTING_UNSPECIFIED",
        "thumbnailTypes": [],
        "searchCondition": {
            "keyword": keyword,
            "excludeKeyword": " ".join(exclude),
            "sort": "SORT_CREATED_TIME",   # 新しい順（メルカリの画面と同じ並び）
            "order": "ORDER_DESC",
            "status": statuses,
            "sizeId": [],
            "categoryId": [CAMERA_TOP_CATEGORY],
            "brandId": [],
            "sellerId": [],
            "priceMin": 0,
            "priceMax": 0,
            "itemConditionId": [],         # 全状態を取ってから手元で分ける（リクエスト数を抑える）
            "shippingPayerId": [],
            "shippingFromArea": [],
            "shippingMethod": [],
            "colorId": [],
            "hasCoupon": False,
            "attributes": [],
            "itemTypes": [],
            "skuIds": [],
            "shopIds": [],
            "excludeShippingMethodIds": [],
        },
        "serviceFrom": "suruga",
        "withItemBrand": True,
        "withItemPromotions": True,
        "withItemSizes": True,
        "useDynamicAttribute": True,
        "withAuction": True,   # オークション出品を見分けるため
    }


async def search_items(m, keyword, exclude, statuses, max_pages):
    items, page_token = [], ""
    for _ in range(max_pages):
        body = _search_body(keyword, exclude, statuses, page_token)
        req = m._sign_request(Request("POST", SEARCH_URL, json=body, headers=m._headers))
        res = await m._client.send(req)
        res.raise_for_status()
        data = res.json()
        batch = data.get("items", []) or []
        items.extend(batch)
        page_token = (data.get("meta") or {}).get("nextPageToken", "")
        await asyncio.sleep(REQUEST_INTERVAL)
        if not page_token or not batch:
            break
    return items


def _ts(v):
    try:
        return datetime.fromtimestamp(int(v), tz=timezone.utc).astimezone(JST)
    except (TypeError, ValueError):
        return None


def to_record(raw, section):
    return {
        "id": raw.get("id", ""),
        "title": raw.get("name", "") or "",
        "price": _to_int(raw.get("price", 0)),
        "condition_id": _to_int(raw.get("itemConditionId", 0)),
        "created": _ts(raw.get("created")),
        "updated": _ts(raw.get("updated")),
        "is_auction": bool(raw.get("auction")),
        "section": section,                 # "sold" / "on_sale"
        "url": f"https://jp.mercari.com/item/{raw.get('id', '')}",
        "ok": True,
        "reason": "",
        "form": "",
    }


# ──────────────────────────────────────────
# 判定（ルール）
# ──────────────────────────────────────────
def norm(s):
    s = unicodedata.normalize("NFKC", s or "").upper()
    return re.sub(r"[‐‑‒–—―−ー－]", "-", s)


def compact(s):
    return re.sub(r"[\s\-/_・]", "", norm(s))


def _ascii_alnum(c):
    return c.isascii() and c.isalnum()


_SEP = r"[\s\-/_・]*"
# 型番の直後に来たら「別の型番」とみなす続き（GR III → GR IIIx、EOS R7 → EOS R7 Mark II など）
_NEXT_MODEL = r"(?![A-Z0-9])(?!" + _SEP + r"(?:MARK|MK" + _SEP + r"[0-9IV]))"


def title_matches(title, keyword):
    """検索キーワードの型番が商品名に含まれるか。
    区切り（空白・ハイフン）の有無は無視し、型番の直後に英数字や Mark II などが続く場合は別機種として不一致。"""
    t, k = norm(title), compact(keyword)
    if not k:
        return False
    core = _SEP.join(re.escape(c) for c in k)
    if re.search(core + _NEXT_MODEL, t):
        return True
    if re.search(core, t):
        return False   # 型番は見つかったが後ろに続きがある＝別の型番
    # キーワードが2語以上のときは間に語が挟まるのも許す
    # （例：「14-42mm EZ」→「14-42mm F3.5-5.6 EZ」、「DX 35mm f/1.8G」→「AF-S DX NIKKOR 35mm f/1.8G」）
    # 語順違いでの誤一致を防ぐため、各語は単語として（前後に英数字が続かない形で）含まれている必要がある
    tokens = [compact(w) for w in norm(keyword).split() if compact(w)]
    if len(tokens) < 2:
        return False
    # 間に語が挟まるのを許すのは、焦点距離・F値など数字入りの語を含むキーワード（レンズ等）だけ。
    # 「GR III」のような機種名で許すと「GR DIGITAL III」（別機種）まで一致してしまう
    if not any(re.search(r"\d", tok) for tok in tokens):
        return False
    for tok in tokens:
        pat = _SEP.join(re.escape(c) for c in tok)
        if not re.search(r"(?<![A-Z0-9])" + pat + r"(?![A-Z0-9])", t):
            return False
    return True


def contains_word(title, words, keyword=""):
    """除外ワードが商品名に「単語として」含まれるか（V が VR に、IV が DIVE に反応しないように）。
    検索キーワードの一部になっている語（GR III を探すときの「GR」など）は除外に使わない。"""
    t, kw = norm(title), compact(keyword)
    for w in words:
        cw = compact(w)
        if not cw or (kw and cw in kw):
            continue
        core = _SEP.join(re.escape(c) for c in cw)
        if re.search(r"(?<![A-Z0-9])" + core + r"(?![A-Z0-9])", t):
            return w
    return ""


def guess_form(title, kind):
    if kind == "レンズ":
        return "レンズ"
    t = norm(title)
    return "キット" if any(norm(w) in t for w in KIT_WORDS) else "本体"


def rule_judge(rec, target, common_exclude):
    if rec["is_auction"]:
        return False, "オークション出品"
    if rec["price"] <= 0:
        return False, "価格なし"
    hit = contains_word(rec["title"], common_exclude)
    if hit:
        return False, f"共通除外ワード「{hit}」"
    hit = contains_word(rec["title"], target["exclude"], target["keyword"])
    if hit:
        return False, f"個別除外ワード「{hit}」"
    if not title_matches(rec["title"], target["keyword"]):
        return False, "型番が商品名に見当たらない"
    if target["kind"] == "レンズ":
        # レンズの相場にカメラ本体付き（レンズキット・ボディとセット）を混ぜない
        t = norm(rec["title"])
        if any(norm(w) in t for w in KIT_WORDS) or re.search(r"ボディ(?!キャップ)", t):
            return False, "カメラ本体とのセット"
    return True, ""


# ──────────────────────────────────────────
# 判定（Claude・任意）
# ──────────────────────────────────────────
def claude_judge(target, recs):
    """ルールを通った出品を Claude に見せ、本当にその型番の本体（またはレンズ）かを判定させる。
    戻り値: {index: (ok, form, reason)}。失敗時は None（ルール判定のみで続行）。"""
    api_key = os.environ.get("ANTHROPIC_API_KEY", "").strip()
    if not api_key or not recs:
        return None
    results = {}
    for start in range(0, len(recs), 100):
        chunk = recs[start:start + 100]
        lines = "\n".join(f"{start + i}\t{r['price']}円\t{r['title']}" for i, r in enumerate(chunk))
        prompt = (
            "あなたは中古カメラ店の仕入れ担当です。メルカリの出品タイトル一覧を見て、"
            f"対象商品「{target['key']}」（種別：{target['kind']}）そのものかどうかを判定してください。\n"
            "判定ルール：\n"
            "- ok=true は、対象と同じ型番・同じ世代（Mark II と III、GR III と IIIx などは別物）で、"
            "本体（レンズならレンズ本体）が出品されているもの\n"
            "- 付属品だけ（バッテリー・ケース・フード・充電器・箱など）、別機種、"
            "故障・ジャンク・部品取りと明記されたものは ok=false\n"
            "- form は カメラなら body（本体のみ・付属品付き含む）か kit（交換レンズ付き）、"
            "レンズなら lens\n"
            "出力は JSON 配列のみ。各要素は {\"i\": 番号, \"ok\": true/false, \"form\": \"body|kit|lens\", "
            "\"reason\": \"ok=false のときの理由を10字程度\"}。説明文は不要です。\n\n"
            "番号\t価格\tタイトル\n" + lines
        )
        try:
            resp = requests.post(
                "https://api.anthropic.com/v1/messages",
                headers={
                    "x-api-key": api_key,
                    "anthropic-version": "2023-06-01",
                    "content-type": "application/json",
                },
                json={
                    "model": CLAUDE_MODEL,
                    "max_tokens": 8000,
                    "messages": [{"role": "user", "content": prompt}],
                },
                timeout=120,
            )
            resp.raise_for_status()
            text = "".join(b.get("text", "") for b in resp.json().get("content", []))
            m = re.search(r"\[.*\]", text, re.S)
            for row in json.loads(m.group(0) if m else text):
                i = int(row.get("i"))
                form = {"body": "本体", "kit": "キット", "lens": "レンズ"}.get(row.get("form", ""), "")
                results[i] = (bool(row.get("ok")), form, str(row.get("reason", "")))
        except Exception as e:
            logger.warning(f"[{target['key']}] Claude判定に失敗（ルール判定のみで続行）: {e}")
            return None
        time.sleep(1)
    return results


# ──────────────────────────────────────────
# 集計
# ──────────────────────────────────────────
def _median_of(recs, form, section):
    prices = [r["price"] for r in recs if r["ok"] and r["form"] == form and r["section"] == section]
    return statistics.median(prices) if len(prices) >= 4 else None


def trim_outliers(recs):
    """形態ごとの売れ値中央値から大きく外れた出品を、売り切れ・販売中の両方から除外する
    （付属品だけ・まとめ売り・出品者の言い値対策）。
    キットは本体相場の7割未満なら付属品のキット（フィルターキット等）とみなして除外する。"""
    body_ref = _median_of(recs, "本体", "sold") or _median_of(recs, "本体", "on_sale")
    if body_ref:
        for r in recs:
            if r["ok"] and r["form"] == "キット" and r["price"] < body_ref * 0.7:
                r["ok"], r["reason"] = False, f"本体相場より安いキット＝付属品の可能性（本体中央値{int(body_ref):,}円）"
    forms = {r["form"] for r in recs if r["ok"]}
    refs = {f: _median_of(recs, f, "sold") or _median_of(recs, f, "on_sale") for f in forms}
    for r in recs:
        if not r["ok"]:
            continue
        med = refs.get(r["form"])
        if not med:
            continue
        if r["price"] < med * 0.45:
            r["ok"], r["reason"] = False, f"相場より極端に安い（売れ値中央値{int(med):,}円）"
        elif r["price"] > med * 2.2:
            r["ok"], r["reason"] = False, f"相場より極端に高い（売れ値中央値{int(med):,}円）"


def quartiles(prices):
    if len(prices) == 1:
        return prices[0], prices[0], prices[0]
    q = statistics.quantiles(prices, n=4, method="inclusive")
    return q[0], statistics.median(prices), q[2]


def purchase_cap(median_price, profit_rate, min_profit):
    profit = max(median_price * profit_rate, min_profit)
    cap = median_price * (1 - FEE_RATE) - SHIPPING - INSPECTION - profit
    return max(int(cap // 100 * 100), 0)


def reliability(n):
    return "高" if n >= 8 else "中" if n >= 4 else "低"


def aggregate(target, recs, profit_rate, min_profit, now):
    """型番 × 形態 × コンディション（＋全状態）の行を作る。"""
    rows = []
    cutoff30 = now - timedelta(days=30)
    cutoff_recent = now - timedelta(days=RECENT_DAYS)
    sold_all = [r for r in recs if r["section"] == "sold"]
    oldest = min((r["updated"] for r in sold_all if r["updated"]), default=None)
    span_days = (now - oldest).days if oldest else ""

    forms = sorted({r["form"] for r in recs if r["ok"]}, key=lambda f: ["本体", "キット", "レンズ"].index(f)
                   if f in ("本体", "キット", "レンズ") else 9)
    for form in forms:
        cond_keys = [None] + sorted(CONDITIONS)
        for cid in cond_keys:
            def pick(section):
                return [r for r in recs if r["ok"] and r["form"] == form and r["section"] == section
                        and (cid is None or r["condition_id"] == cid)]
            sold = sorted(pick("sold"), key=lambda r: r["updated"] or now, reverse=True)
            on_sale = pick("on_sale")
            if not sold and not on_sale:
                continue
            recent = [r["price"] for r in sold
                      if r["updated"] and r["updated"] >= cutoff_recent][:RECENT_N]
            if recent:
                p25, med, p75 = quartiles(recent)
            else:
                p25 = med = p75 = None
            sold30 = sum(1 for r in sold if r["updated"] and r["updated"] >= cutoff30)
            last_sold = sold[0]["updated"].strftime("%Y-%m-%d") if sold and sold[0]["updated"] else ""
            sale_prices = sorted(r["price"] for r in on_sale)
            s25 = s75 = ""
            if sale_prices:
                q = quartiles(sale_prices)
                s25, s75 = int(q[0]), int(q[2])
            cap = purchase_cap(med, profit_rate, min_profit) if med is not None and len(recent) >= 3 else ""
            rows.append([
                target["key"], target["kind"], form,
                "全状態" if cid is None else cid,
                "（全状態）" if cid is None else CONDITIONS[cid],
                len(recent), int(med) if med is not None else "",
                int(p25) if p25 is not None else "", int(p75) if p75 is not None else "",
                len(sold), sold30, last_sold,
                len(on_sale), sale_prices[0] if sale_prices else "", s25, s75,
                cap, reliability(len(recent)) if recent else "",
                target["sold30"], span_days, now.strftime("%Y-%m-%d %H:%M"),
            ])
    return rows


OUT_HEADER = [
    "型番キー", "種別", "形態", "状態ID", "状態",
    "直近件数", "直近売れ値_中央値", "直近売れ値_下位25%", "直近売れ値_上位25%",
    "売り切れ件数(取得分)", "30日成約件数", "最終成約日",
    "販売中件数", "販売中_最安", "販売中_下位25%", "販売中_上位25%",
    "仕入上限(試算)", "信頼度", "自社30日販売数", "売り切れ取得範囲(日)", "更新日時",
]
DETAIL_HEADER = [
    "型番キー", "区分", "状態ID", "状態", "形態", "価格", "成約・更新日", "出品日",
    "判定", "除外理由", "商品名", "URL",
]


def detail_rows(target, recs):
    out = []
    for r in recs:
        out.append([
            target["key"], "売り切れ" if r["section"] == "sold" else "販売中",
            r["condition_id"], CONDITIONS.get(r["condition_id"], ""), r["form"], r["price"],
            r["updated"].strftime("%Y-%m-%d") if r["updated"] else "",
            r["created"].strftime("%Y-%m-%d") if r["created"] else "",
            "採用" if r["ok"] else "除外", r["reason"], r["title"], r["url"],
        ])
    return out


def judge_all(target, recs, common_exclude):
    """ルール判定 → （あれば）Claude判定 → 外れ値除去 の順に ok/form/reason を確定する。"""
    for r in recs:
        r["ok"], r["reason"] = rule_judge(r, target, common_exclude)
        r["form"] = guess_form(r["title"], target["kind"])
    passed = [r for r in recs if r["ok"]]
    verdict = claude_judge(target, passed)
    if verdict is not None:
        for i, r in enumerate(passed):
            if i in verdict:
                ok, form, reason = verdict[i]
                if form:
                    r["form"] = form
                if not ok:
                    r["ok"], r["reason"] = False, f"Claude判定：{reason or '対象外'}"
    trim_outliers(recs)
    return verdict is not None


# ──────────────────────────────────────────
# メイン
# ──────────────────────────────────────────
async def collect(target, common_exclude):
    m = Mercapi()
    # メルカリ側には共通の除外ワードだけ渡す。個別の除外ワード（「V」「IV」など短い語が多い）は
    # メルカリ側の部分一致で巻き込み除外が起きないよう、手元で単語単位に判定する
    exclude = common_exclude
    sold_raw = await search_items(m, target["keyword"], exclude,
                                  ["STATUS_SOLD_OUT", "STATUS_TRADING"], SOLD_PAGES)
    sale_raw = await search_items(m, target["keyword"], exclude, ["STATUS_ON_SALE"], ON_SALE_PAGES)
    return [to_record(x, "sold") for x in sold_raw] + [to_record(x, "on_sale") for x in sale_raw]


def main():
    logger.info("===== メルカリ相場DB 作成 開始 =====")
    gc, sa_email = get_gspread_client()

    try:
        rot = gc.open_by_key(ROTATION_SHEET_ID)
    except Exception as e:
        logger.error(
            f"回転商品リストを開けません: {e}\n"
            f"→ スプレッドシート「回転商品リスト」をサービスアカウント {sa_email} に"
            "閲覧者として共有してください。"
        )
        raise SystemExit(1)

    profit_rate, min_profit, common_exclude = load_settings(rot)
    targets = load_targets(rot, TOP_N)
    logger.info(f"対象型番 {len(targets)} 件（目標利益率 {profit_rate:.0%}・最低利益 {min_profit:,}円）")
    use_claude = bool(os.environ.get("ANTHROPIC_API_KEY", "").strip())
    logger.info(f"Claude判定：{'あり（' + CLAUDE_MODEL + '）' if use_claude else 'なし（ルール判定のみ）'}")

    now = datetime.now(JST)
    out_rows, det_rows = [OUT_HEADER], [DETAIL_HEADER]
    for t in targets:
        try:
            recs = asyncio.run(collect(t, common_exclude))
        except Exception as e:
            logger.error(f"[{t['key']}] メルカリ取得エラー: {e}")
            continue
        judged_by_claude = judge_all(t, recs, common_exclude)
        rows = aggregate(t, recs, profit_rate, min_profit, now)
        out_rows.extend(rows)
        det_rows.extend(detail_rows(t, recs))

        sold_ok = sum(1 for r in recs if r["ok"] and r["section"] == "sold")
        sale_ok = sum(1 for r in recs if r["ok"] and r["section"] == "on_sale")
        n_sold = sum(1 for r in recs if r["section"] == "sold")
        n_sale = len(recs) - n_sold
        summary = next((r for r in rows if r[3] == "全状態"), None)
        med = f"{summary[6]:,}円" if summary and summary[6] != "" else "-"
        logger.info(
            f"[{t['key']}] 売り切れ {sold_ok}/{n_sold} 件採用・販売中 {sale_ok}/{n_sale} 件採用"
            f"・全状態の直近中央値 {med}{'（Claude判定済）' if judged_by_claude else ''}"
        )

    write_tab(gc, OUT_TAB, out_rows)
    write_tab(gc, DETAIL_TAB, det_rows)
    logger.info("===== メルカリ相場DB 作成 完了 =====")


if __name__ == "__main__":
    main()
