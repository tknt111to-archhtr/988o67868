"""台股選股雷達（Yahoo 版 v2）：全部上市＋上櫃，財報數字來自 Yahoo Finance。
v2 重點：① 兩種 Yahoo 連線方式（yfinance／直連）自動挑能用的 ② 掃描前先測試連線，失敗就明確告知原因
③ 不再把「連線失敗」誤記成「Yahoo 無資料」 ④ 「連線診斷」按鈕產生診斷報告 ⑤ 股票清單有備援來源。"""

import bisect, threading, queue, csv, io, time, re, json, os, sys, platform, webbrowser, subprocess

import urllib.request, urllib.error, urllib.parse, http.cookiejar, ssl

from concurrent.futures import ThreadPoolExecutor

from datetime import date, timedelta

from pathlib import Path

HERE = os.environ.get("TWRADAR_DATA") or os.path.dirname(os.path.abspath(__file__))

CACHE_FILE = os.path.join(HERE, "yahoo_tw_cache_v2.json")      # v2 用新檔名，不會沿用舊版可能錯誤的快取

DIAG_FILE = os.path.join(HERE, "診斷報告.txt")

WATCH_SLOTS = 15                                     # 自選股可存 15 格（名稱可自訂）

SETTINGS_NAME = "tw_radar_settings.json"             # 記住「欄位選擇」與「表格欄寬」

MIN_COL_W, MAX_COL_W = 60, 1200

UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36"

FCF_Q = "自由現金流-最新季(億元)"

PE_COL = "最新本益比"

COLS = ["代號", "名稱", "市場", "收盤價", "開盤價", "漲跌%", "日漲幅%", "週漲幅%", "連漲天數", PE_COL, "成交量(張)", "財報季度", "營業收入(億元)", "季營業利益率%",
        "月營收年增率%", "季營業毛利率%", "稅後淨利年增率%", "今年累計EPS(元)", "自由現金流-近四季(億元)", "存貨周轉率(次/年)",
        "稅後淨利(億元)", "去年EPS(元)", FCF_Q,
        "5日均線", "17日均線", "47日均線", "60日均線", "外資持股比率%", "大戶持股比例%(400張以上)"]

FOREIGN_COL, BIG_COL = "外資持股比率%", "大戶持股比例%(400張以上)"

MA_PERIODS = (5, 17, 47, 60)

MREV_MA = 3            # 「月營收年增率均線」＝月營收年增率的 3 個月移動平均

MREV_KEEP = 8          # 快取保留最近幾個月的「月營收年增率」

Q_MA_CHOICES = {"2季": 2, "3季": 3}     # 「季營業利益率／毛利率均線」的均線期數（季）；預設 2 季

MREV_UP_CHOICES = {"不限": 0, "1個月": 1, "2個月": 2, "3個月": 3}

MREV_INFO = {"ym": None}               # 最新一期月營收的年月（YYYYMM），由 load_monthly_rev 填入

RED_COLS = ("季營業利益率%", "月營收年增率%", "季營業毛利率%", "稅後淨利年增率%", "今年累計EPS(元)", "自由現金流-近四季(億元)", "存貨周轉率(次/年)",
            "稅後淨利(億元)", "去年EPS(元)", FCF_Q)   # 這幾欄：正數綠字、負數紅字

POS_FG, POS_FG_SEL = "#008a2e", "#b8ffcc"

NEG_FG, NEG_FG_SEL = "#e00000", "#ffd6d6"

KEEP_COLS = {"代號", "名稱", "市場", "收盤價", "開盤價", "漲跌%", "日漲幅%", "週漲幅%", "連漲天數", "成交量(張)", "月營收年增率%", "外資持股比率%", "大戶持股比例%(400張以上)"} | {f"{p}日均線" for p in MA_PERIODS}

QUICK_SPEC = [("季營業利益率%", 20), ("月營收年增率%", 25), ("季營業毛利率%", 30),
              ("稅後淨利年增率%", 35), ("今年累計EPS(元)", 2.5)]

FSPEC = [("季營業利益率% ≥", "季營業利益率%", "ge"), ("月營收年增率% ≥", "月營收年增率%", "ge"),
         ("季營業毛利率% ≥", "季營業毛利率%", "ge"), ("稅後淨利年增率% ≥", "稅後淨利年增率%", "ge"), ("今年累計EPS ≥", "今年累計EPS(元)", "ge"),
         ("自由現金流-近四季(億) ≥", "自由現金流-近四季(億元)", "ge"), ("存貨周轉率 ≥", "存貨周轉率(次/年)", "ge"),
         ("去年EPS ≥", "去年EPS(元)", "ge"), ("自由現金流-最新季(億) ≥", FCF_Q, "ge"),
         ("營業收入(億) ≥", "營業收入(億元)", "ge"), ("收盤價 ≥", "收盤價", "ge"), ("收盤價 ≤", "收盤價", "le"),
         ("成交量(張) ≥", "成交量(張)", "ge"),
         ("外資持股比率% ≥", FOREIGN_COL, "ge"), ("大戶(400張以上)持股% ≥", BIG_COL, "ge"),
         ("最新本益比 ≤", PE_COL, "le"),
         ("日漲幅% ≥", "日漲幅%", "ge"), ("週漲幅% ≥", "週漲幅%", "ge"), ("連漲天數 ≥", "連漲天數", "ge")]

UNIVERSE_SRC = [
    ("上市", "https://openapi.twse.com.tw/v1/exchangeReport/STOCK_DAY_ALL"),
    ("上櫃", "https://www.tpex.org.tw/openapi/v1/tpex_mainboard_daily_close_quotes"),
]

ISIN_SRC = [("上市", "https://isin.twse.com.tw/isin/C_public.jsp?strMode=2"),
            ("上櫃", "https://isin.twse.com.tw/isin/C_public.jsp?strMode=4")]

YAHOO_CLASS_URL = "https://tw.stock.yahoo.com/class/"

YAHOO_SECTOR_URL = "https://tw.stock.yahoo.com/class-quote?sectorId={sid}&exchange={ex}"

CLASS_DEFAULT = {
    "TAI": [("水泥", 1), ("食品", 2), ("塑膠", 3), ("紡織", 4), ("電機機械", 6), ("電器電纜", 7), ("化學", 37), ("生技", 38),
            ("玻璃", 9), ("造紙", 10), ("鋼鐵", 11), ("橡膠", 12), ("汽車", 13), ("半導體", 40), ("電腦週邊", 41), ("光電", 42),
            ("通訊網路", 43), ("電子零組件", 44), ("電子通路", 45), ("資訊服務", 46), ("其他電子", 47), ("營建", 19), ("航運", 20),
            ("觀光餐旅", 21), ("金融業", 22), ("貿易百貨", 24), ("油電燃氣", 39), ("其他", 30), ("運動休閒", 95), ("居家生活", 96),
            ("數位雲端", 94), ("綠能環保", 93)],
    "TWO": [("食品", 122), ("塑膠", 123), ("紡織", 124), ("電機", 125), ("電器電纜", 126), ("化學", 151), ("生技", 121), ("鋼鐵", 130),
            ("半導體", 153), ("電腦週邊", 154), ("光電", 155), ("通訊網路", 156), ("電子零組件", 157), ("電子通路", 158),
            ("資訊服務", 159), ("其他電子", 160), ("營建", 138), ("航運", 139), ("觀光餐旅", 140), ("金融", 141), ("居家生活", 142),
            ("油電燃氣", 161), ("文化創意", 169), ("農業科技業", 170), ("電子商務", 171), ("其他", 145), ("運動休閒", 98),
            ("綠能環保", 97)],
}

ELEC_DEFAULT = ["設備或廠務工程", "電子設備買賣", "其他零組件", "PC/NB/平板", "其他電子或零件",
                "組裝代工", "IC生產製造", "其他光電", "3C賣場", "主機板",
                "消費電子或電器", "其他電腦週邊", "手機相關", "網站經營/電商", "電子組件買賣",
                "軟體設計", "系統整合", "網通設備組件", "電腦週邊配件", "遊戲軟體",
                "IC設計服務", "光電設備", "電信服務", "LED", "太陽能",
                "PCB", "機殼", "電子連接相關", "面板業", "其他網通",
                "電池或電源", "光學元件或組裝", "被動元件", "工業電腦", "安全監控"]

ELEC_LABEL = "電子產業"

YAHOO_ELEC_URL = "https://tw.stock.yahoo.com/class-quote?category={cat}&categoryLabel={lab}"

CLASS_SKIP = {"存託憑證", "ETF", "受益證券", "ETN", "創新板", "市認購", "市認售", "指數類", "市牛證", "市熊證",
              "公司債", "認購", "認售"}                       # 不是一般股票的類別，不放進下拉選單

CLASS_ALIAS = {"電腦週邊": "電腦及週邊設備", "通訊網路": "通信網路", "營建": "建材營造", "金融": "金融保險", "金融業": "金融保險",
               "食品": "食品工業", "塑膠": "塑膠工業", "紡織": "紡織纖維", "化學": "化學工業", "玻璃": "玻璃陶瓷", "造紙": "造紙工業",
               "鋼鐵": "鋼鐵工業", "橡膠": "橡膠工業", "汽車": "汽車工業", "水泥": "水泥工業", "生技": "生技醫療", "電機": "電機機械",
               "觀光餐旅": "觀光餐旅", "農業科技業": "農業科技"}

CODE_RE = re.compile(r"^[1-9]\d{3}$")          # 4 位數普通股（排除 ETF、權證、特別股等）

NODATA_DAYS = 30                                 # 「Yahoo 確定沒財報」的股票，30 天內不重抓

METHOD_NAME = {"yfinance": "yfinance 套件", "direct": "直連 Yahoo"}

SPEEDS = {"標準（2 條連線）": (2, 0.4), "保守（1 條連線，較慢但不易被限流）": (1, 1.0), "快速（3 條連線）": (3, 0.2)}

class NoData(Exception):
    pass

class RateLimited(Exception):
    pass

def norm(s):
    return re.sub(r"[\s\-_()（）%％/\\、,:：]", "", str(s))

def fnum(v):
    if v is None:
        return None
    s = str(v).strip().replace(",", "")
    if s in ("", "-", "--", "N/A", "不適用", "NA"):
        return None
    try:
        return float(s)
    except ValueError:
        return None

def short(e, n=140):
    return f"{type(e).__name__}: {str(e)[:n]}"

_SSL = {"relax": bool(os.environ.get("ANDROID_ARGUMENT") or os.environ.get("ANDROID_PRIVATE"))}   # Android 的 Python 沒有系統憑證庫 → 一開始就用不驗證模式（只讀公開行情）

_CTX_RELAX = ssl.create_default_context()

_CTX_RELAX.check_hostname = False

_CTX_RELAX.verify_mode = ssl.CERT_NONE

def _is_cert_error(e):
    return (isinstance(e, urllib.error.URLError) and not isinstance(e, urllib.error.HTTPError)
            and (isinstance(getattr(e, "reason", None), ssl.SSLCertVerificationError)
                 or "CERTIFICATE_VERIFY_FAILED" in str(e)))

def urlopen_any(req, timeout=60):
    if not _SSL["relax"]:
        try:
            return urllib.request.urlopen(req, timeout=timeout)
        except urllib.error.URLError as e:
            if not _is_cert_error(e):
                raise
            _SSL["relax"] = True
    return urllib.request.urlopen(req, timeout=timeout, context=_CTX_RELAX)

def fetch_json(url):
    last = None
    for _ in range(3):
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urlopen_any(req, timeout=60) as r:
                return json.loads(r.read().decode("utf-8-sig", "ignore"))
        except Exception as e:
            last = e
            time.sleep(1)
    raise last

def load_isin(url, mkt):
    """備援：證交所 ISIN 公開清單（只有代號與名稱，沒有價量）。"""
    req = urllib.request.Request(url, headers={"User-Agent": UA})
    with urlopen_any(req, timeout=60) as r:
        text = r.read().decode("cp950", "ignore")
    out = {}
    for m in re.finditer(r"<td[^>]*>\s*(\d{4})[\u3000\s]+([^<]+?)\s*</td>", text):
        if CODE_RE.match(m.group(1)):
            out[m.group(1)] = [m.group(2).strip(), mkt, None, None]
    return out

def fetch_text(url, enc="utf-8"):
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept-Language": "zh-TW,zh;q=0.9"})
    with urlopen_any(req, timeout=45) as r:
        return r.read().decode(enc, "ignore")

def class_clean(name):
    name = re.sub(r"\s+", "", name or "")
    return name[1:] if name.startswith("櫃") and len(name) > 1 else name

def load_class_index():
    """從 Yahoo 類股頁讀出『上市／上櫃』的產業清單；失敗就回傳內建清單。"""
    out = {ex: list(v) for ex, v in CLASS_DEFAULT.items()}
    try:
        html = fetch_text(YAHOO_CLASS_URL)
        found = {"TAI": [], "TWO": []}
        for m in re.finditer(r"sectorId=(\d+)(?:&amp;|&)exchange=(TAI|TWO)[^>]*>(.*?)</a>", html, re.S):
            nm = class_clean(re.sub(r"<[^>]+>", "", m.group(3)))
            if nm and nm not in CLASS_SKIP and (nm, int(m.group(1))) not in found[m.group(2)]:
                found[m.group(2)].append((nm, int(m.group(1))))
        for ex in found:
            if len(found[ex]) >= 10:
                out[ex] = found[ex]
    except Exception:
        pass
    return out

def elec_url(name):
    return YAHOO_ELEC_URL.format(cat=urllib.parse.quote(name, safe=""), lab=urllib.parse.quote(ELEC_LABEL, safe=""))

def load_elec_index():
    """從 Yahoo 類股頁讀出『電子產業』的細項名稱；失敗就回傳內建清單。"""
    try:
        html = fetch_text(YAHOO_CLASS_URL)
        lab = urllib.parse.quote(ELEC_LABEL, safe="")
        names = []
        for m in re.finditer(r"class-quote\?category=([^&\"'>]+)(?:&amp;|&)categoryLabel=" + lab + r"[^>]*>(.*?)</a>", html, re.S):
            nm = urllib.parse.unquote(m.group(1)).strip()
            if nm and nm not in names:
                names.append(nm)
        if len(names) >= 10:
            return names
    except Exception:
        pass
    return list(ELEC_DEFAULT)

def fetch_elec_members(name):
    """取得 Yahoo『電子產業』某細項的成分股代號（上市＋上櫃）。回傳 (代號清單, 說明文字)。
    Yahoo 網頁一次只列約 30 檔，所以會自動嘗試翻頁；翻不到時會在說明文字標明只取得幾檔。"""
    url = elec_url(name)

    def codes_of(h):
        return [c for c in dict.fromkeys(re.findall(r"/quote/(\d{4})\.TWO?\b", h)) if CODE_RE.match(c)]

    html = fetch_text(url)
    mt = re.search(r"共\s*([\d,]+)\s*筆", html)
    total = int(mt.group(1).replace(",", "")) if mt else None
    codes = codes_of(html)
    first_n = len(codes)
    if total and first_n and total > first_n:
        for key in ("offset", "p", "page"):
            got, ok = list(codes), False
            for i in range(1, total // max(first_n, 1) + 2):
                try:
                    more = codes_of(fetch_text(url + f"&{key}={i * first_n if key == 'offset' else i + 1}"))
                except Exception:
                    break
                new = [c for c in more if c not in got]
                if not new:
                    break
                got += new
                ok = True
                if len(got) >= total:
                    break
            if ok:
                codes = got
                break
    noise = class_noise()
    clean = [c for c in codes if c not in noise] or codes
    note = ""
    if total and len(clean) < total:
        note = f"（Yahoo 共 {total} 筆，只取得 {len(clean)} 檔）"
    return clean, note

_ISIN_IND = {}

def load_isin_industry(mkt):
    """證交所 ISIN 清單的『產業別』：{產業別: [代號...]}（Yahoo 沒給完整名單時的備援）。"""
    if mkt in _ISIN_IND:
        return _ISIN_IND[mkt]
    url = dict(ISIN_SRC)[mkt]
    text = fetch_text(url, "cp950")
    res = {}
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", text, re.S):
        tds = [re.sub(r"<[^>]+>", "", t).replace("\u3000", " ").strip() for t in re.findall(r"<td[^>]*>(.*?)</td>", tr, re.S)]
        if len(tds) < 5:
            continue
        m = re.match(r"^(\d{4})\s+\S", tds[0])
        if m and CODE_RE.match(m.group(1)) and tds[4]:
            res.setdefault(tds[4], []).append(m.group(1))
    if res:
        _ISIN_IND[mkt] = res
    return res

def _fetch_class_members_yahoo(ex, sid, name):
    """取得某個 Yahoo 類股的成分股代號。回傳 (代號清單, 說明文字)。
    先讀 Yahoo 類股頁；Yahoo 連不上、只列前 30 檔或讀不到時，用證交所／櫃買的『產業別』補齊。"""
    url = YAHOO_SECTOR_URL.format(sid=sid, ex=ex)
    mkt = "上市" if ex == "TAI" else "上櫃"

    def codes_of(h):
        return [c for c in dict.fromkeys(re.findall(r"/quote/(\d{4})\.TWO?\b", h)) if CODE_RE.match(c)]

    codes, total, yerr = [], None, None
    ycount = 0
    try:
        html = fetch_text(url)
        mt = re.search(r"共\s*([\d,]+)\s*筆", html)
        total = int(mt.group(1).replace(",", "")) if mt else None
        codes = codes_of(html)
        first_n = len(codes)
        if total and first_n and total > first_n:           # Yahoo 網頁一次只列約 30 檔：試著翻頁
            for key in ("offset", "p", "page"):
                got, ok = list(codes), False
                for i in range(1, total // max(first_n, 1) + 2):
                    try:
                        more = codes_of(fetch_text(url + f"&{key}={i * first_n if key == 'offset' else i + 1}"))
                    except Exception:
                        break
                    new = [c for c in more if c not in got]
                    if not new:
                        break
                    got += new
                    ok = True
                    if len(got) >= total:
                        break
                if ok:
                    codes = got
                    break
    except Exception as e:
        yerr = short(e, 60)

    ycount = len(codes)
    complete = bool(codes) and total is not None and len(codes) >= total
    note = ""
    if not complete:
        try:
            ind = load_isin_industry(mkt)
            base = class_clean(name)
            want = {base, CLASS_ALIAS.get(base, base)}
            want_s = {re.sub(r"業$", "", w) for w in want}
            hit = False
            for k, v in ind.items():
                if k in want or re.sub(r"業$", "", k) in want_s:
                    codes = list(dict.fromkeys(codes + v))
                    hit = True
            if hit:
                note = "（Yahoo 只列前幾檔，其餘用證交所產業別補齊）" if ycount else "（Yahoo 連不上或讀不到，改用證交所產業別）"
            elif not codes:
                raise ValueError("找不到對應的產業別：" + "、".join(sorted(ind)[:8]))
        except Exception as e:
            if not codes:
                raise ValueError(f"Yahoo：{yerr or '讀不到股票'}；證交所產業別：{short(e, 80)}")
            note = f"（Yahoo 共 {total} 筆，只取得 {len(codes)} 檔）"
    return codes, note

_CLASS_NOISE = None

def class_noise():
    """Yahoo 類股頁的導覽列／側欄／跑馬燈會出現固定的幾檔股票（例如 2330.TW），不屬於任何產業，抓成分股時要排除。"""
    global _CLASS_NOISE
    if _CLASS_NOISE is None:
        try:
            html = fetch_text(YAHOO_CLASS_URL)
            _CLASS_NOISE = set(re.findall(r"/quote/(\d{4})\.TWO?\b", html))
        except Exception:
            _CLASS_NOISE = set()
    return _CLASS_NOISE

def fetch_class_members(ex, sid, name):
    """取得某個類股的成分股代號。回傳 (代號清單, 說明文字)。
    以證交所／櫃買中心的『產業別』為準（官方、完整、每檔只屬於一個產業）。
    只有對不到官方產業別時，才退回 Yahoo 類股頁，並排除頁面上與產業無關的固定股票（如台積電）。"""
    mkt = "上市" if ex == "TAI" else "上櫃"
    base = class_clean(name)
    want = {base, CLASS_ALIAS.get(base, base)}
    want_s = {re.sub(r"業$", "", w) for w in want}
    codes = []
    try:
        ind = load_isin_industry(mkt)
        for k, v in ind.items():
            if k in want or re.sub(r"業$", "", k) in want_s:
                codes += v
    except Exception:
        pass
    codes = list(dict.fromkeys(codes))
    if codes:
        return codes, "（依證交所／櫃買產業別）"
    codes, note = _fetch_class_members_yahoo(ex, sid, name)
    noise = class_noise()
    clean = [c for c in codes if c not in noise]
    if not clean:
        clean = codes
    return clean, note

def load_universe():
    """全部上市＋上櫃 4 位數股票：{代號: [名稱, 市場, 收盤價, 成交量(張)]}。"""
    out, warns = {}, []
    for (mkt, url), (_, isin_url) in zip(UNIVERSE_SRC, ISIN_SRC):
        got = {}
        try:
            data = fetch_json(url)
            if not isinstance(data, list) or not data:
                raise ValueError("回傳空資料")
            for rec in data:
                rn = {norm(k): v for k, v in rec.items()}
                code = str(rn.get("Code") or rn.get("SecuritiesCompanyCode") or "").strip()
                if not CODE_RE.match(code):
                    continue
                name = str(rn.get("Name") or rn.get("CompanyName") or "").strip()
                close = fnum(rn.get("ClosingPrice") if "ClosingPrice" in rn else rn.get("Close"))
                vol = fnum(rn.get("TradeVolume") if "TradeVolume" in rn else rn.get("TradingShares"))
                got[code] = [name, mkt, close, round(vol / 1000) if vol is not None else None]
        except Exception as e:
            warns.append(f"{mkt}行情清單抓取失敗（{short(e, 80)}），改用備援清單（沒有收盤價/成交量）")
        if not got:
            try:
                got = load_isin(isin_url, mkt)
            except Exception as e:
                warns.append(f"{mkt}備援清單也失敗：{short(e, 80)}")
        out.update(got)
    return out, warns

MREV_SRC = [("上市", ["https://openapi.twse.com.tw/v1/opendata/t187ap05_L"]),
            ("上櫃", ["https://openapi.twse.com.tw/v1/opendata/t187ap05_O",
                      "https://www.tpex.org.tw/openapi/v1/mopsfin_t187ap05_O"])]

def load_monthly_rev():
    """公開資訊觀測站「每月營業收入彙總表」→ {代號: 當月營收年增率%}。回傳 (資料, 警告清單)。"""
    out, warns = {}, []
    for mkt, urls in MREV_SRC:
        ok, last = False, None
        for url in urls:
            try:
                data = fetch_json(url)
                if not isinstance(data, list) or not data:
                    raise ValueError("回傳空資料")
                n = 0
                for rec in data:
                    code, yoy = None, None
                    for k, v in rec.items():
                        nk = norm(k)
                        if "公司代號" in nk or nk in ("Code", "SecuritiesCompanyCode"):
                            code = str(v).strip()
                        elif "去年同月" in nk and "增減" in nk and "累計" not in nk:
                            yoy = fnum(v)
                        elif "資料年月" in nk or nk in ("DataYearMonth", "Date"):
                            sv = str(v).strip()
                            if re.fullmatch(r"\d{5}", sv):                      # 民國年月，例如 11510
                                ymv = f"{int(sv[:3]) + 1911}{sv[3:]}"
                                if not MREV_INFO["ym"] or ymv > MREV_INFO["ym"]:
                                    MREV_INFO["ym"] = ymv
                    if code and CODE_RE.match(code) and yoy is not None:
                        out[code] = round(yoy, 1)
                        n += 1
                if n == 0:
                    raise ValueError("找不到年增率欄位")
                ok = True
                break
            except Exception as e:
                last = e
        if not ok:
            warns.append(f"{mkt}月營收抓取失敗（{short(last, 80)}），月營收年增率會顯示「—」")
    return out, warns

def ym_shift(ym_s, k):
    """'YYYYMM' 加減 k 個月。"""
    t = int(ym_s[:4]) * 12 + int(ym_s[4:6]) - 1 + k
    return f"{t // 12:04d}{t % 12 + 1:02d}"

def parse_mops_month(html):
    """公開資訊觀測站「每月營業收入彙總表」靜態頁 → {代號: 當月營收年增率%}（欄位：代號、名稱、當月營收、上月營收、去年當月營收、上月增減%、去年同月增減%…）。"""
    out = {}
    for tr in re.findall(r"<tr[^>]*>(.*?)</tr>", html, re.S | re.I):
        c = [re.sub(r"\s+", "", re.sub(r"&nbsp;|<[^>]+>", "", x)).replace(",", "")
             for x in re.findall(r"<t[dh][^>]*>(.*?)</t[dh]>", tr, re.S | re.I)]
        if len(c) < 7 or not CODE_RE.match(c[0]):
            continue
        yoy = fnum(c[6])
        if yoy is None:
            cur, ago = fnum(c[2]), fnum(c[4])
            if cur is not None and ago and ago > 0:
                yoy = (cur / ago - 1) * 100
        if yoy is not None:
            out[c[0]] = round(yoy, 1)
    return out

MOPS_HOSTS = ["https://mopsov.twse.com.tw", "https://mops.twse.com.tw"]

def load_monthly_rev_hist(latest_ym, known):
    """下載「最新月份之前」幾個月的月營收年增率（算均線用）。已在快取的月份不重抓。
    回傳 ({YYYYMM: {代號: 年增率%}}, 警告清單)。上市、上櫃都抓到才算該月成功（否則下次啟動再試）。"""
    out, warns = {}, []
    need = [m for m in (ym_shift(latest_ym, -k) for k in range(1, MREV_MA + 3)) if m not in known]
    fails, any_ok, last_err = 0, False, None
    for m in need:
        roc, mm = int(m[:4]) - 1911, int(m[4:])
        merged, ok_all = {}, True
        for mk in ("sii", "otc"):
            got = None
            for suf in (f"_{mm}_0.html", f"_{mm}.html"):
                for h in MOPS_HOSTS:
                    try:
                        d = parse_mops_month(fetch_text(f"{h}/nas/t21/{mk}/t21sc03_{roc}{suf}", "cp950"))
                        if len(d) >= 30:
                            got = d
                            if suf.endswith("_0.html"):          # 國外（KY）公司另放在 _1 頁，盡量補上
                                try:
                                    got.update(parse_mops_month(fetch_text(f"{h}/nas/t21/{mk}/t21sc03_{roc}_{mm}_1.html", "cp950")))
                                except Exception:
                                    pass
                            break
                    except Exception as e:
                        last_err = e
                if got:
                    break
            if got:
                merged.update(got)
            else:
                ok_all = False
        if ok_all and merged:
            out[m] = merged
            any_ok = True
        else:
            fails += 1
            if not any_ok and fails >= 2:          # 連續失敗（可能被擋）就不再浪費時間
                break
    miss = [m for m in need if m not in out]
    if miss:
        warns.append(f"歷史月營收（{'、'.join(miss)}）下載失敗（{short(last_err, 70) if last_err else '網頁格式不符'}），"
                     "「月營收年增率均線向上」篩選會缺資料；程式每次啟動會自動重試並累積。")
    return out, warns

def rising_count(vals, p):
    """vals 由舊到新；回傳 p 期移動平均「連續上升」的次數。資料不足（少於 p+1 筆）回傳 None。"""
    if len(vals) < p + 1:
        return None
    ma = [sum(vals[i - p + 1:i + 1]) / p for i in range(p - 1, len(vals))]
    k = 0
    for i in range(len(ma) - 1, 0, -1):
        if ma[i] > ma[i - 1] + 1e-9:
            k += 1
        else:
            break
    return k

def quarter_margins(r):
    """一列財報資料 → 由舊到新、結尾連續季度的 [(季度日期, 毛利率%, 營益率%)]。
    新掃描有 _qm（最多 6 季）；舊快取只有 _q（4 季，金額單位億元）就用它換算。"""
    items = []
    qm = r.get("_qm")
    if qm:
        items = [(x["季度"], x.get("毛利率"), x.get("營益率")) for x in qm]
    else:
        for x in (r.get("_q") or []):
            rv = x.get("營業收入(億元)")
            g, o = x.get("營業毛利(億元)"), x.get("營業利益(億元)")
            if rv and rv > 0:
                items.append((x["季度"], g / rv * 100 if g is not None else None, o / rv * 100 if o is not None else None))
            else:
                items.append((x["季度"], None, None))
    items.sort(key=lambda t: t[0])
    run = []
    for it in items:
        if run:
            a, b = ym(run[-1][0]), ym(it[0])
            if (b[0] * 12 + b[1]) - (a[0] * 12 + a[1]) != 3:       # 缺季 → 只取缺口之後那一段
                run = []
        run.append(it)
    return run

def margin_rising(r, idx, p):
    """idx：1＝毛利率、2＝營益率。最新一季的 p 季均線 > 前一季的 p 季均線 → True（資料不足為 False）。"""
    tail = []
    for t in reversed(quarter_margins(r)):
        if t[idx] is None:
            break
        tail.append(t[idx])
    tail.reverse()
    return (rising_count(tail, p) or 0) >= 1

TDCC_URL = "https://opendata.tdcc.com.tw/getOD.ashx?id=1-5"       # 集保戶股權分散表（全部證券，每週更新）

BIG_LEVELS = range(12, 16)                                          # 持股分級 12～15 ＝ 400,001 股（400張）以上

TPEX_API_BASE = "https://www.tpex.org.tw/openapi/v1"

TPEX_SWAGGER = ["https://www.tpex.org.tw/openapi/swagger.json", "https://www.tpex.org.tw/openapi/v1/swagger.json"]

TPEX_FOREIGN_GUESS = [                                              # 櫃買「外資及陸資投資持股統計」可能的網址（找不到時依序嘗試）
    "https://www.tpex.org.tw/openapi/v1/tpex_3insti_qfii_hold",
    "https://www.tpex.org.tw/www/zh-tw/insti/qfiiHold?response=json",
    "https://www.tpex.org.tw/web/stock/3insti/qfii/qfii_result.php?l=zh-tw&o=json",
]

def _clean_field(x):
    return re.sub(r"\s+", "", re.sub(r"<[^>]+>", "", str(x)))

def _pick_pct_idx(fields):
    """在欄位名稱裡找「全體外資及陸資持股比率」。找不到回傳 None。"""
    fl = [_clean_field(f) for f in fields]
    bad = ("尚可", "上限", "增減", "remain", "limit", "Remain", "Limit")
    best = None
    for i, f in enumerate(fl):
        if any(b in f for b in bad):
            continue
        if ("持股比率" in f or "持股比例" in f or "HoldingRatio" in f or "HoldingPercent" in f or "HoldingRate" in f):
            if "全體" in f or "外資" in f:
                return i
            best = i if best is None else best
    return best

def _pct_from_rows(fields, rows):
    """通用解析：({代號: 外資持股比率%})。優先用「持股比率」欄；沒有就用 持有股數 ÷ 發行股數。"""
    fl = [_clean_field(f) for f in fields]
    ci = next((i for i, f in enumerate(fl) if "證券代號" in f or "公司代號" in f or f in ("Code", "SecuritiesCompanyCode", "股票代號", "代號")), None)
    if ci is None:
        return {}
    pi = _pick_pct_idx(fields)
    hi = next((i for i, f in enumerate(fl) if ("全體外資" in f or "外資及陸資" in f) and ("持有股數" in f or "持股數" in f)), None)
    si = next((i for i, f in enumerate(fl) if "發行股數" in f or "已發行" in f), None)
    out = {}
    for r in rows:
        try:
            code = str(r[ci]).strip()
            if not CODE_RE.match(code):
                continue
            v = fnum(r[pi]) if pi is not None else None
            if v is None and hi is not None and si is not None:
                a, b = fnum(r[hi]), fnum(r[si])
                v = a / b * 100 if a is not None and b else None
            if v is not None and 0 <= v <= 100:
                out[code] = round(v, 2)
        except (IndexError, TypeError):
            continue
    return out

def _table_from_json(j):
    """把各種 JSON 外型統一成 (欄位名稱列表, 資料列列表)。"""
    if isinstance(j, list) and j and isinstance(j[0], dict):
        keys = list(j[0].keys())
        return keys, [[rec.get(k) for k in keys] for rec in j]
    if isinstance(j, dict):
        if j.get("fields") and j.get("data"):
            return j["fields"], j["data"]
        tb = j.get("tables")
        if isinstance(tb, list) and tb and isinstance(tb[0], dict) and tb[0].get("fields") and tb[0].get("data"):
            return tb[0]["fields"], tb[0]["data"]
    return None, None

def load_foreign_twse():
    """證交所「外資及陸資投資持股統計」（上市）。回傳 ({代號: 外資持股比率%}, 資料日期)。往前最多找 14 天。"""
    last, fails = None, 0
    for back in range(15):
        day = date.today() - timedelta(days=back)
        if day.weekday() >= 5:
            continue
        url = f"https://www.twse.com.tw/rwd/zh/fund/MI_QFIIS?date={day:%Y%m%d}&selectType=ALLBUT0999&response=json"
        try:
            req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
            with urlopen_any(req, timeout=60) as r:
                j = json.loads(r.read().decode("utf-8-sig", "ignore"))
        except Exception as e:
            last, fails = e, fails + 1
            if fails >= 2:
                raise last
            time.sleep(1)
            continue
        fields, rows = _table_from_json(j)
        if isinstance(j, dict) and str(j.get("stat", "OK")).upper() == "OK" and fields and rows:
            out = _pct_from_rows(fields, rows)
            if out:
                d = str(j.get("date") or f"{day:%Y%m%d}")
                return out, f"{d[:4]}-{d[4:6]}-{d[6:8]}"
            raise ValueError("證交所外資持股資料找不到「持股比率」欄位（欄位：" + "、".join(_clean_field(f) for f in fields[:12]) + "）")
        time.sleep(0.6)                                          # 假日／尚未公布：往前一天再試
    raise ValueError("證交所近 14 天都查不到外資持股資料" + (f"（{short(last, 60)}）" if last else ""))

def _tpex_candidates():
    """櫃買 OpenAPI 的目錄（swagger）裡，找說明文字同時有「外資」和「持股」的介面。"""
    urls = []
    for sw_url in TPEX_SWAGGER:
        try:
            sw = fetch_json(sw_url)
        except Exception:
            continue
        for path, ops in (sw.get("paths") or {}).items():
            txt = json.dumps(ops, ensure_ascii=False)
            if "外資" in txt and ("持股" in txt or "持有" in txt):
                path = path[3:] if path.startswith("/v1/") else path
                urls.append(TPEX_API_BASE + path)
        if urls:
            break
    return urls

def load_foreign_tpex():
    """櫃買中心「外資及陸資投資持股統計」（上櫃）。回傳 ({代號: 外資持股比率%}, 資料日期, 實際使用的網址)。"""
    errs = []
    cands = []
    try:
        cands = _tpex_candidates()
    except Exception as e:
        errs.append(f"目錄查詢失敗：{short(e, 60)}")
    for url in cands + TPEX_FOREIGN_GUESS:
        try:
            j = fetch_json(url)
            fields, rows = _table_from_json(j)
            if not fields or not rows:
                errs.append(f"{url[-40:]}：沒有資料表")
                continue
            out = _pct_from_rows(fields, rows)
            if not out:
                errs.append(f"{url[-40:]}：沒有「持股比率」欄位")
                continue
            dt = "—"
            if isinstance(j, dict):
                d = str(j.get("date") or (j.get("tables") or [{}])[0].get("date") or "")
                dt = d if d else "—"
            elif isinstance(j, list) and isinstance(j[0], dict):
                k = next((k for k in j[0] if "Date" in k or "日期" in k), None)
                dt = str(j[0].get(k)) if k else "—"
            return out, dt, url
        except Exception as e:
            errs.append(f"{url[-40:]}：{short(e, 50)}")
    raise ValueError("；".join(errs[-4:]) or "找不到櫃買外資持股介面")

def load_big_holders():
    """集保戶股權分散表：持股 400 張以上（分級 12～15）占集保庫存比例加總。回傳 ({代號: %}, 資料日期)。"""
    req = urllib.request.Request(TDCC_URL, headers={"User-Agent": UA})
    with urlopen_any(req, timeout=180) as r:
        text = r.read().decode("utf-8-sig", "ignore")
    rdr = csv.reader(io.StringIO(text))
    header = next(rdr, None)
    if not header:
        raise ValueError("集保資料是空的")
    hh = [_clean_field(x) for x in header]
    ic = next((i for i, h in enumerate(hh) if "證券代號" in h), 1)
    il = next((i for i, h in enumerate(hh) if "持股分級" in h), 2)
    ip = next((i for i, h in enumerate(hh) if "比例" in h), 5)
    idt = next((i for i, h in enumerate(hh) if "資料日期" in h), 0)
    out, dt = {}, None
    for row in rdr:
        try:
            code = row[ic].strip()
            if not CODE_RE.match(code):
                continue
            dt = dt or row[idt].strip()
            if int(row[il]) in BIG_LEVELS:
                out[code] = out.get(code, 0.0) + float(row[ip])
            else:
                out.setdefault(code, 0.0)
        except (IndexError, ValueError):
            continue
    if not out:
        raise ValueError("集保資料解析不到任何股票（欄位：" + "、".join(hh) + "）")
    d = dt or ""
    return {k: round(min(v, 100.0), 2) for k, v in out.items()}, (f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else (d or "—"))

def load_holdings():
    """一次載入外資持股比率（上市＋上櫃）與集保大戶持股。回傳 dict，失敗的項目放進 warns。"""
    res = {"foreign": {}, "foreign_dates": {}, "big": {}, "big_date": None, "warns": []}
    try:
        d, dt = load_foreign_twse()
        res["foreign"].update(d)
        res["foreign_dates"]["上市"] = dt
    except Exception as e:
        res["warns"].append(f"上市外資持股比率抓取失敗（{short(e, 120)}），該欄會顯示「—」（或沿用快取舊值）")
    try:
        d, dt, _ = load_foreign_tpex()
        res["foreign"].update(d)
        res["foreign_dates"]["上櫃"] = dt
    except Exception as e:
        res["warns"].append(f"上櫃外資持股比率抓取失敗（{short(e, 160)}），上櫃股票該欄會顯示「—」（或沿用快取舊值）")
    try:
        d, dt = load_big_holders()
        res["big"], res["big_date"] = d, dt
    except Exception as e:
        res["warns"].append(f"集保大戶持股抓取失敗（{short(e, 120)}），該欄會顯示「—」（或沿用快取舊值）")
    return res

def is_rate_limit(e):
    return type(e).__name__ == "YFRateLimitError" or "Too Many Requests" in str(e) or "429" in str(e)

def clean_label(lb):
    lb = str(lb)
    return lb if " " in lb else re.sub(r"(?<=[a-z])(?=[A-Z])", " ", lb)      # TotalRevenue → Total Revenue

def df_to_dict(df):
    """pandas DataFrame（列＝科目，欄＝日期）→ {科目: {YYYY-MM-DD: 數值}}。"""
    out = {}
    if df is None:
        return out
    try:
        for lb in df.index:
            row = df.loc[lb]
            if getattr(row, "ndim", 1) > 1:
                row = row.iloc[0]
            d = {}
            for k, v in row.items():
                try:
                    f = float(v)
                except (TypeError, ValueError):
                    continue
                if f == f:
                    d[str(k)[:10]] = f
            if d:
                out.setdefault(clean_label(lb), d)
    except Exception:
        return {}
    return out

YF_PROPS = {"inc": ["quarterly_income_stmt", "quarterly_financials"],
            "cf": ["quarterly_cashflow", "quarterly_cash_flow"],
            "bs": ["quarterly_balance_sheet", "quarterly_balancesheet"]}

YF_GETS = {"inc": "get_income_stmt", "cf": "get_cashflow", "bs": "get_balance_sheet"}

def fetch_yfinance(sym, detail=None):
    """用 yfinance 套件取三張季報。屬性與 get_* 兩種寫法都試，哪個有資料就用哪個。"""
    import yfinance as yf
    s = yf.Ticker(sym)
    out = {}
    for key in ("inc", "cf", "bs"):
        got, errs = {}, []
        for name in YF_PROPS[key]:
            if got:
                break
            try:
                got = df_to_dict(getattr(s, name))
            except AttributeError:
                continue                              # 這個版本沒有這個屬性名稱 → 試下一個
            except Exception as e:
                if is_rate_limit(e):
                    raise RateLimited(str(e))
                errs.append(f"{name} → {short(e, 90)}")
        if not got:
            for kw in ({"freq": "quarterly", "pretty": True}, {"freq": "quarterly"}):
                try:
                    got = df_to_dict(getattr(s, YF_GETS[key])(**kw))
                    break
                except (TypeError, AttributeError):
                    continue
                except Exception as e:
                    if is_rate_limit(e):
                        raise RateLimited(str(e))
                    errs.append(f"{YF_GETS[key]} → {short(e, 90)}")
                    break
        out[key] = got
        if detail is not None:
            detail[key] = errs
    try:                                              # 年報EPS（算「去年EPS」用）；取不到就改用去年四個單季加總
        ann = None
        for name in ("income_stmt", "financials"):
            try:
                ann = df_to_dict(getattr(s, name))
            except AttributeError:
                continue
            if ann:
                break
        for src, dst in (("Diluted EPS", "Annual Diluted EPS"), ("Basic EPS", "Annual Basic EPS")):
            if ann and ann.get(src):
                out["inc"][dst] = ann[src]
    except Exception as e:
        if is_rate_limit(e):
            raise RateLimited(str(e))
    return out

DIRECT_TYPES = {  # Yahoo 季報時間序列代碼 → 內部使用的科目名稱
    "inc": {"quarterlyTotalRevenue": "Total Revenue", "quarterlyOperatingIncome": "Operating Income",
            "quarterlyNetIncomeCommonStockholders": "Net Income Common Stockholders", "quarterlyNetIncome": "Net Income",
            "quarterlyDilutedEPS": "Diluted EPS", "quarterlyBasicEPS": "Basic EPS", "quarterlyCostOfRevenue": "Cost Of Revenue",
            "annualDilutedEPS": "Annual Diluted EPS", "annualBasicEPS": "Annual Basic EPS"},
    "cf": {"quarterlyOperatingCashFlow": "Operating Cash Flow", "quarterlyCapitalExpenditure": "Capital Expenditure",
           "quarterlyFreeCashFlow": "Free Cash Flow"},
    "bs": {"quarterlyInventory": "Inventory"},
}

class YahooDirect:
    """不經 yfinance，直接向 Yahoo 的財報時間序列介面取資料（cookie + crumb）。每次請求只要 1 次連線。"""

    def __init__(self):
        self.cj = http.cookiejar.CookieJar()
        self.opener = self._make_opener()
        self.crumb = None
        self.lock = threading.Lock()

    def _make_opener(self):
        hs = [urllib.request.HTTPCookieProcessor(self.cj)]
        if _SSL["relax"]:
            hs.append(urllib.request.HTTPSHandler(context=_CTX_RELAX))
        return urllib.request.build_opener(*hs)

    def _open(self, url, timeout=30):
        req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "*/*", "Accept-Language": "en-US,en;q=0.9"})
        try:
            return self.opener.open(req, timeout=timeout)
        except urllib.error.URLError as e:
            if _SSL["relax"] or not _is_cert_error(e):
                raise
            _SSL["relax"] = True                       # 憑證驗證失敗 → 改用不驗證模式重試一次
            self.opener = self._make_opener()
            return self.opener.open(req, timeout=timeout)

    def get_crumb(self, force=False):
        with self.lock:
            if self.crumb and not force:
                return self.crumb
            self.crumb = None
            try:
                self._open("https://fc.yahoo.com").close()
            except Exception:
                pass                                   # 這個網址本來就會回 404，只是為了拿 cookie
            try:
                with self._open("https://query2.finance.yahoo.com/v1/test/getcrumb") as r:
                    c = r.read().decode("utf-8", "ignore").strip()
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    raise RateLimited("Yahoo 限流（取 crumb 時 HTTP 429）")
                raise
            if "Too Many" in c:
                raise RateLimited("Yahoo 限流（取 crumb 時回應 Too Many Requests）")
            if not c or len(c) > 40 or re.search(r"[<\s]", c):
                raise RuntimeError(f"取不到有效的 Yahoo crumb（回應：{c[:40]!r}）")
            self.crumb = c
            return c

    def fetch(self, sym):
        types = [t for m in DIRECT_TYPES.values() for t in m]
        for attempt in range(2):
            crumb = self.get_crumb(force=attempt == 1)
            now = int(time.time())
            q = urllib.parse.urlencode({"symbol": sym, "type": ",".join(types), "period1": now - 3 * 365 * 86400,
                                        "period2": now + 86400, "merge": "false", "padTimeSeries": "true",
                                        "lang": "en-US", "region": "US", "crumb": crumb})
            url = f"https://query2.finance.yahoo.com/ws/fundamentals-timeseries/v1/finance/timeseries/{urllib.parse.quote(sym)}?{q}"
            try:
                with self._open(url, timeout=40) as r:
                    j = json.loads(r.read().decode("utf-8", "ignore"))
                break
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    raise RateLimited("Yahoo 限流（HTTP 429）")
                if e.code in (401, 403) and attempt == 0:
                    continue                            # crumb 過期 → 重新取得再試一次
                raise
        series = {}
        for it in (j.get("timeseries") or {}).get("result") or []:
            t = ((it.get("meta") or {}).get("type") or [None])[0]
            arr = it.get(t) if t else None
            if not arr:
                continue
            d = {}
            for x in arr:
                if not isinstance(x, dict):             # Yahoo 偶爾在陣列裡夾 null
                    continue
                try:
                    v = float((x.get("reportedValue") or {}).get("raw"))
                except (TypeError, ValueError):
                    continue
                if v == v and x.get("asOfDate"):
                    d[str(x["asOfDate"])[:10]] = v
            if d:
                series[t] = d
        return {key: {lb: series[t] for t, lb in m.items() if t in series} for key, m in DIRECT_TYPES.items()}

_DIRECT = YahooDirect()

def fetch_by_method(sym, method, detail=None):
    return fetch_yfinance(sym, detail) if method == "yfinance" else _DIRECT.fetch(sym)

def sdict(src, labels):
    """{科目: {日期: 值}} 中第一個存在且有資料的科目。"""
    if not src:
        return {}
    for lb in labels:
        if src.get(lb):
            return dict(src[lb])
    return {}

def fetch_frames(code, market, method):
    """依序試主要後綴與備用後綴（.TW/.TWO）。回傳 (frames, 代號) 或 (None, None)。"""
    for suf in ([".TW", ".TWO"] if market != "上櫃" else [".TWO", ".TW"]):
        fr = fetch_by_method(code + suf, method)
        if sdict(fr.get("inc"), ["Total Revenue", "Operating Revenue"]):
            return fr, code + suf
    return None, None

def has_price(code, market):
    """Yahoo 是否認得這個代號（有股價）。用來區分「確實沒財報」與「連線/代號問題」。"""
    import yfinance as yf
    for suf in ([".TW", ".TWO"] if market != "上櫃" else [".TWO", ".TW"]):
        try:
            if not yf.Ticker(code + suf).history(period="5d").empty:
                return True
        except Exception as e:
            if is_rate_limit(e):
                raise RateLimited(str(e))
    return False

def pick_method(pref):
    """掃描前先拿台積電(2330)測試，挑出能用的連線方式。回傳 (方式, None) 或 (None, [失敗原因...])。"""
    order = {"自動": ["yfinance", "direct"], "只用 yfinance": ["yfinance"], "只用直連 Yahoo": ["direct"]}[pref]
    fails = []
    for m in order:
        try:
            fr, sym = fetch_frames("2330", "上市", m)
            if fr:
                return m, None
            fails.append(f"{METHOD_NAME[m]}：連線成功，但查不到 2330 的季報資料")
        except RateLimited as e:
            fails.append(f"{METHOD_NAME[m]}：Yahoo 限流（Too Many Requests）— {str(e)[:60]}")
        except ImportError as e:
            fails.append(f"{METHOD_NAME[m]}：套件沒有安裝好（{e}）")
        except Exception as e:
            fails.append(f"{METHOD_NAME[m]}：{short(e)}")
    return None, fails

def ym(d):
    return int(d[:4]), int(d[5:7])

def find_d(series, y, m):
    for k in series:
        if ym(k) == (y, m):
            return k
    return None

def prev_q_key(series, d):
    y, m = ym(d)
    m -= 3
    if m <= 0:
        m, y = m + 12, y - 1
    return find_d(series, y, m)

def year_ago_key(series, d):
    y, m = ym(d)
    return find_d(series, y - 1, m)

def is_cumulative(series, D):
    """同一年度內，若各季數字從第1季起逐季約成倍增加，判定為「年初至今累計值」。"""
    y, m = ym(D)
    pts = sorted((ym(k)[1], v) for k, v in series.items() if ym(k)[0] == y and ym(k)[1] <= m)
    n = len(pts)
    if n < 2 or pts[0][1] <= 0 or [p[0] for p in pts] != [3 * i for i in range(1, n + 1)]:
        return False
    return all(pts[i + 1][1] > pts[i][1] for i in range(n - 1)) and pts[-1][1] / pts[0][1] >= 1 + 0.6 * (n - 1)

def to_single(series, cum):
    if not cum:
        return dict(series)
    out = {}
    for k, v in series.items():
        if ym(k)[1] == 3:
            out[k] = v
        else:
            pk = prev_q_key(series, k)
            if pk and ym(pk)[0] == ym(k)[0]:
                out[k] = v - series[pk]
    return out

def ytd_sum(raw, single, D, cum):
    if cum:
        return raw.get(D)
    y, m = ym(D)
    tot = 0.0
    for mm in range(3, m + 1, 3):
        k = find_d(single, y, mm)
        if k is None:
            return None
        tot += single[k]
    return tot

def ttm_sum(single, D):
    keys, k = [], D
    for _ in range(4):
        if k is None or k not in single:
            return None
        keys.append(k)
        k = prev_q_key(single, k)
    return sum(single[x] for x in keys)

def last_year_eps(inc, eps_r, eps, D, cum):
    """去年全年EPS：優先用 Yahoo 的年報EPS（去年12月）；沒有就用去年第1～4季單季EPS加總。"""
    ly = ym(D)[0] - 1
    ann = sdict(inc, ["Annual Diluted EPS", "Annual Basic EPS"])
    for k, v in ann.items():
        if ym(k) == (ly, 12):
            return v
    if cum:                                           # 累計制資料：去年第4季的累計值就是全年
        k4 = find_d(eps_r, ly, 12)
        if k4 is not None:
            return eps_r[k4]
    tot = 0.0
    for mm in (3, 6, 9, 12):
        k = find_d(eps, ly, mm)
        if k is None:
            return None
        tot += eps[k]
    return tot

def analyze(frames, mode="auto"):
    """frames = {"inc":..,"cf":..,"bs":..}（各為 {科目:{日期:值}}）→ 各項指標。
    mode: auto 自動判斷 / single 單季值 / cum 年初至今累計值。"""
    inc, cf, bs = frames.get("inc"), frames.get("cf"), frames.get("bs")
    rev_r = sdict(inc, ["Total Revenue", "Operating Revenue"])
    if not rev_r:
        raise NoData("Yahoo 沒有這檔的季報資料")
    D = max(rev_r)
    cum_i = {"auto": is_cumulative(rev_r, D), "single": False, "cum": True}[mode]

    def pair(labels):
        raw = sdict(inc, labels)
        return raw, to_single(raw, cum_i)
    rev = to_single(rev_r, cum_i)
    oi_r, oi = pair(["Operating Income", "Total Operating Income As Reported"])
    ni_r, ni = pair(["Net Income Common Stockholders", "Net Income"])
    eps_r, eps = pair(["Diluted EPS", "Basic EPS"])
    cogs_r, cogs = pair(["Cost Of Revenue", "Reconciled Cost Of Revenue"])
    e8 = lambda v: round(v / 1e8, 2) if v is not None else None
    res = {c: None for c in COLS}
    res["財報季度"] = f"{D[:4]}Q{ym(D)[1] // 3}"
    r0, oi0, ni0 = rev.get(D), oi.get(D), ni.get(D)
    res["營業收入(億元)"] = e8(r0)
    res["稅後淨利(億元)"] = e8(ni0)
    gp_r, gp = pair(["Gross Profit"])
    gp0 = gp.get(D)
    if gp0 is None and r0 is not None and cogs.get(D) is not None:      # Yahoo 沒有毛利科目時：營收 − 營業成本
        gp0 = r0 - cogs[D]
    if r0 and r0 > 0:
        if gp0 is not None:
            res["季營業毛利率%"] = round(gp0 / r0 * 100, 1)
        if oi0 is not None:
            res["季營業利益率%"] = round(oi0 / r0 * 100, 1)

    def yoy_val(single, raw):
        cur, yk = single.get(D), year_ago_key(single, D)
        if cur is not None and yk and single[yk] > 0:
            return round((cur / single[yk] - 1) * 100, 1)
        if cum_i and D in raw:                       # 累計制資料：去年同季的單季算不出來時，改用累計 vs 去年同期累計
            yk2 = year_ago_key(raw, D)
            if yk2 and raw[yk2] > 0:
                return round((raw[D] / raw[yk2] - 1) * 100, 1)
        return None
    res["稅後淨利年增率%"] = yoy_val(ni, ni_r)      # 最新一季 vs 去年同季（去年同季為負或 0 → 「—」）
    res["_v"] = 4
    y_eps = ytd_sum(eps_r, eps, D, cum_i)
    res["今年累計EPS(元)"] = round(y_eps, 2) if y_eps is not None else None
    res["近四季EPS(元)"] = round(ttm_sum(eps, D), 2) if ttm_sum(eps, D) is not None else None     # 算最新本益比用
    ly_eps = last_year_eps(inc, eps_r, eps, D, cum_i)
    res["去年EPS(元)"] = round(ly_eps, 2) if ly_eps is not None else None

    ocf_r = sdict(cf, ["Operating Cash Flow", "Cash Flow From Continuing Operating Activities"])
    capex_r = sdict(cf, ["Capital Expenditure", "Purchase Of PPE"])
    fcf_r = sdict(cf, ["Free Cash Flow"])
    if not fcf_r and ocf_r and capex_r:
        fcf_r = {k: ocf_r[k] - abs(capex_r[k]) for k in ocf_r if k in capex_r}
    fcf_q = {}
    if fcf_r:
        base = ocf_r or fcf_r
        cum_c = {"auto": is_cumulative(base, max(base)), "single": False, "cum": True}[mode]
        fcf_q = to_single(fcf_r, cum_c)
        Df = max(fcf_r)
        res[FCF_Q] = e8(fcf_q.get(Df))
        t = ttm_sum(fcf_q, Df)
        if t is None and cum_c and ym(Df)[1] == 12:
            t = fcf_r.get(Df)                         # 累計值的第四季＝全年
        res["自由現金流-近四季(億元)"] = e8(t)

    inv = sdict(bs, ["Inventory", "Inventories"])
    cogs4 = ttm_sum(cogs, D)
    if cogs4 is None:
        yt, k = ytd_sum(cogs_r, cogs, D, cum_i), ym(D)[1] // 3
        cogs4 = yt * 4 / k if yt is not None else None
    invD = inv.get(D)
    if invD is not None and cogs4 and cogs4 > 0:
        yk2 = year_ago_key(inv, D)
        pts = [v for k, v in inv.items() if k <= D]
        avg = (invD + inv[yk2]) / 2 if yk2 else (sum(pts) / len(pts) if len(pts) >= 2 else invD)
        if avg > 0:
            res["存貨周轉率(次/年)"] = round(cogs4 / avg, 1)

    res["_q"] = [{"季度": k, "營業收入(億元)": e8(rev.get(k)), "營業毛利(億元)": e8(gp.get(k) if gp.get(k) is not None else (rev[k] - cogs[k] if k in rev and k in cogs else None)),
                  "營業利益(億元)": e8(oi.get(k)), "稅後淨利(億元)": e8(ni.get(k)),
                  "EPS(元)": round(eps[k], 2) if k in eps else None, "自由現金流(億元)": e8(fcf_q.get(k))}
                 for k in sorted(rev, reverse=True)[:4]]
    qm = []                                           # 最近 6 季的毛利率／營益率（算「季均線向上」用）
    for k in sorted(rev, reverse=True)[:6]:
        rv = rev.get(k)
        if not rv or rv <= 0:
            continue
        g = gp.get(k)
        if g is None and k in cogs:
            g = rv - cogs[k]
        o = oi.get(k)
        qm.append({"季度": k, "毛利率": round(g / rv * 100, 2) if g is not None else None,
                   "營益率": round(o / rv * 100, 2) if o is not None else None})
    res["_qm"] = qm
    res["_mode"] = "累計值(已換算單季)" if cum_i else "單季值"
    return res

def diagnose(emit):
    emit(f"診斷時間：{date.today()}　Python {sys.version.split()[0]}　{platform.platform()}")
    yf = None
    try:
        import yfinance as yf
        emit(f"yfinance 版本：{getattr(yf, '__version__', '?')}")
    except Exception as e:
        emit(f"yfinance 載入失敗：{short(e)}　→ 請重新雙擊 start.bat 安裝")
    try:
        import pandas as pd
        emit(f"pandas 版本：{pd.__version__}")
    except Exception as e:
        emit(f"pandas 載入失敗：{short(e)}")
    emit("\n【1】股票清單來源")
    for mkt, url in UNIVERSE_SRC:
        try:
            data = fetch_json(url)
            emit(f"  {mkt} 官方行情 OpenAPI：成功，{len(data)} 筆；欄位例：{list(data[0])[:5] if data else '—'}")
        except Exception as e:
            emit(f"  {mkt} 官方行情 OpenAPI：失敗 → {short(e)}")
    for mkt, url in ISIN_SRC:
        try:
            emit(f"  {mkt} ISIN 備援清單：成功，{len(load_isin(url, mkt))} 檔 4 位數股票")
        except Exception as e:
            emit(f"  {mkt} ISIN 備援清單：失敗 → {short(e)}")
    emit("\n【2】Yahoo Finance 連線（以台積電 2330.TW 測試）")
    if yf is not None:
        try:
            h = yf.Ticker("2330.TW").history(period="5d")
            emit(f"  yfinance 股價：{'成功' if not h.empty else '空的（沒有資料）'}，{len(h)} 筆"
                 + (f"，最後 {str(h.index[-1])[:10]} 收盤 {float(h['Close'].iloc[-1]):,.1f}" if not h.empty else ""))
        except Exception as e:
            emit(f"  yfinance 股價：失敗 → {short(e)}")
        detail = {}
        try:
            fr = fetch_yfinance("2330.TW", detail)
            for key, nm in (("inc", "損益表"), ("cf", "現金流量表"), ("bs", "資產負債表")):
                d = sdict(fr[key], ["Total Revenue"]) if key == "inc" else None
                emit(f"  yfinance {nm}：{len(fr[key])} 個科目" + (f"；營收日期 {sorted(d)}" if d else "") +
                     ("" if fr[key] else "　← 空的") + (f"　錯誤：{'；'.join(detail.get(key, []))}" if detail.get(key) else ""))
        except RateLimited as e:
            emit(f"  yfinance 季報：Yahoo 限流 → {str(e)[:100]}")
        except Exception as e:
            emit(f"  yfinance 季報：失敗 → {short(e)}")
    try:
        fr = _DIRECT.fetch("2330.TW")
        d = sdict(fr["inc"], ["Total Revenue"])
        emit(f"  直連 Yahoo：{'成功' if d else '連線成功但沒資料'}；損益 {len(fr['inc'])}／現金流 {len(fr['cf'])}／資產負債 {len(fr['bs'])} 個科目"
             + (f"；營收日期 {sorted(d)}" if d else ""))
    except RateLimited as e:
        emit(f"  直連 Yahoo：Yahoo 限流 → {str(e)[:100]}")
    except Exception as e:
        emit(f"  直連 Yahoo：失敗 → {short(e)}")
    emit("\n【3】持股資料來源（外資持股比率／集保大戶持股）")
    try:
        d, dt = load_foreign_twse()
        emit(f"  上市 外資持股比率（證交所 MI_QFIIS）：成功，{len(d)} 檔，資料日 {dt}")
    except Exception as e:
        emit(f"  上市 外資持股比率（證交所 MI_QFIIS）：失敗 → {short(e, 200)}")
    try:
        d, dt, u = load_foreign_tpex()
        emit(f"  上櫃 外資持股比率（櫃買）：成功，{len(d)} 檔，資料日 {dt}；網址 {u}")
    except Exception as e:
        emit(f"  上櫃 外資持股比率（櫃買）：失敗 → {short(e, 400)}")
    try:
        d, dt = load_big_holders()
        emit(f"  集保大戶持股（opendata.tdcc.com.tw）：成功，{len(d)} 檔，資料日 {dt}")
    except Exception as e:
        emit(f"  集保大戶持股（opendata.tdcc.com.tw）：失敗 → {short(e, 200)}")
    emit("\n【4】大盤 K線資料（加權指數）")
    try:
        bars, src = fetch_index_history(True)
        emit(f"  大盤日線：成功，{len(bars)} 筆，最新 {bars[-1][0]} 收盤 {bars[-1][4]:,.2f}；來源 {src}")
    except Exception as e:
        emit(f"  大盤日線：失敗 → {short(e, 400)}")
    m, fails = pick_method("自動")
    emit("\n【結論】" + (f"可用，掃描時會使用「{METHOD_NAME[m]}」。" if m else "兩種方式都不能用：\n  " + "\n  ".join(fails or [])))
    if not m:
        emit("  常見原因：① Yahoo 暫時限流（Too Many Requests）→ 等 30～60 分鐘再試，或換網路（例如手機熱點）；"
             "② 公司/學校網路擋住 Yahoo；③ yfinance 版本過舊 → 重新雙擊 start.bat 更新。\n  把這份報告貼給我，我可以據此修正。")

HIST_YEARS = 10                                   # Yahoo：抓近幾年日線（週K、月K 由日線在網頁內彙整）

OFFICIAL_MONTHS = 10                             # 官方備援：抓近幾個月

def _chart_direct(sym):
    """直連 Yahoo chart 介面抓日線（未還原權息的實際價格）。回傳 [(日期, 開, 高, 低, 收, 量(股))]。"""
    j, last = None, None
    for attempt in range(2):
        try:
            crumb = _DIRECT.get_crumb(force=attempt == 1)       # 帶 cookie + crumb，Yahoo 現在常要求
        except Exception:
            crumb = None
        params = {"range": f"{HIST_YEARS}y", "interval": "1d", "includePrePost": "false"}
        if crumb:
            params["crumb"] = crumb
        q = urllib.parse.urlencode(params)
        for host in ("query1", "query2"):
            url = f"https://{host}.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(sym)}?{q}"
            try:
                with _DIRECT._open(url, timeout=30) as r:
                    j = json.loads(r.read().decode("utf-8", "ignore"))
                break
            except urllib.error.HTTPError as e:
                if e.code == 429:
                    raise RateLimited("Yahoo 限流（HTTP 429）")
                if e.code == 404:
                    return []
                last = e
            except Exception as e:
                last = e
        if j is not None:
            break
    if j is None:
        raise last or RuntimeError("連線失敗")
    res = (j.get("chart") or {}).get("result") or []
    if not res:
        return []
    r0 = res[0]
    off = (r0.get("meta") or {}).get("gmtoffset", 28800)
    ts = r0.get("timestamp") or []
    qt = ((r0.get("indicators") or {}).get("quote") or [{}])[0]
    out = {}
    for i, t in enumerate(ts):
        try:
            o, h, l, c, v = (qt.get(k, [None] * len(ts))[i] for k in ("open", "high", "low", "close", "volume"))
        except IndexError:
            continue
        if c is None or h is None or l is None:
            continue
        d = time.strftime("%Y-%m-%d", time.gmtime(t + off))
        out[d] = (d, float(o if o is not None else c), float(h), float(l), float(c), float(v or 0))
    return [out[k] for k in sorted(out)]

def _chart_yfinance(sym):
    import yfinance as yf
    df = yf.Ticker(sym).history(period=f"{HIST_YEARS}y", auto_adjust=False)
    out = []
    if df is None or df.empty:
        return out
    for idx, row in df.iterrows():
        try:
            c = float(row["Close"])
            if c != c:
                continue
            out.append((str(idx)[:10], float(row["Open"]), float(row["High"]), float(row["Low"]), c,
                        float(row["Volume"] or 0)))
        except (KeyError, TypeError, ValueError):
            continue
    return out

def _num(x):
    try:
        return float(str(x).replace(",", "").strip())
    except ValueError:
        return None

def _official_month(code, market, y, m):
    """證交所／櫃買中心官方資料，單月日線。回傳 [(日期, 開, 高, 低, 收, 量(股))]。"""
    data, mult = [], 1
    if market == "上市":
        j = fetch_json(f"https://www.twse.com.tw/exchangeReport/STOCK_DAY?response=json&date={y}{m:02d}01&stockNo={code}")
        data = (j.get("data") or []) if isinstance(j, dict) else []
    else:
        mult = 1000                                                    # 櫃買：張／仟股 → 股
        for u in (f"https://www.tpex.org.tw/www/zh-tw/afterTrading/tradingStock?code={code}&date={y}%2F{m:02d}%2F01&id=&response=json",
                  f"https://www.tpex.org.tw/web/stock/aftertrading/daily_trading_info/st43_result.php?l=zh-tw&d={y - 1911}/{m:02d}&stkno={code}"):
            try:
                j = fetch_json(u)
                tb = j.get("tables") if isinstance(j, dict) else None
                data = (tb[0].get("data") if tb else (j.get("aaData") if isinstance(j, dict) else None)) or []
                if data:
                    break
            except Exception:
                continue
    out = []
    for r in data:
        try:
            parts = str(r[0]).replace(" ", "").split("/")
            yy = int(parts[0])
            yy = yy + 1911 if yy < 1911 else yy
            d = f"{yy:04d}-{int(parts[1]):02d}-{int(parts[2]):02d}"
            c = _num(r[6])
            if c is None:
                continue
            o, hh, ll = _num(r[3]), _num(r[4]), _num(r[5])
            out.append((d, o if o is not None else c, hh if hh is not None else c, ll if ll is not None else c, c,
                        (_num(r[1]) or 0.0) * mult))
        except (IndexError, ValueError):
            continue
    return out

def _chart_official(code, market):
    """備援：逐月向證交所／櫃買中心抓近 OFFICIAL_MONTHS 個月（官方限制每秒請求數，所以會慢一點）。"""
    today = date.today()
    months = []
    y, m = today.year, today.month
    for _ in range(OFFICIAL_MONTHS):
        months.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    months.reverse()
    for mkt in ([market, "上櫃" if market == "上市" else "上市"]):
        got, probe = {}, months[-2:]
        for (y, m) in probe:                                           # 先試最近兩個月，確認這個市場有這檔
            for b in _official_month(code, mkt, y, m):
                got[b[0]] = b
            time.sleep(0.8)
        if not got:
            continue
        for (y, m) in months[:-2]:
            for b in _official_month(code, mkt, y, m):
                got[b[0]] = b
            time.sleep(0.8)
        return [got[k] for k in sorted(got)]
    return []

def fetch_history(code, market):
    """取得日線。依序：Yahoo 直連 → yfinance → 證交所／櫃買官方。回傳 (日線列表, 資料來源說明)。"""
    errs = []
    for suf in ([".TW", ".TWO"] if market != "上櫃" else [".TWO", ".TW"]):
        sym = code + suf
        for nm, fn in (("Yahoo 直連", _chart_direct), ("yfinance", _chart_yfinance)):
            try:
                bars = fn(sym)
                if bars:
                    return bars, f"Yahoo（{sym}）"
            except RateLimited as e:
                errs.append(f"{sym} {nm}：{e}")
            except Exception as e:
                errs.append(f"{sym} {nm}：{short(e, 90)}")
    try:
        bars = _chart_official(code, market)
        if bars:
            return bars, f"證交所／櫃買官方（Yahoo 失敗，僅近 {OFFICIAL_MONTHS} 個月）"
        errs.append("官方：查無資料")
    except Exception as e:
        errs.append(f"官方：{short(e, 90)}")
    raise RuntimeError("所有資料來源都失敗了：\n・" + "\n・".join(errs[-6:]))

INDEX_SYM = "^TWII"

OTC_INDEX_SYM = "^TWOII"          # Yahoo 的櫃買（上櫃）指數

_INDEX_CACHE = {}

def _roc_iso(s_):
    parts = str(s_).replace(" ", "").split("/")
    yy = int(parts[0])
    yy = yy + 1911 if yy < 1911 else yy
    return f"{yy:04d}-{int(parts[1]):02d}-{int(parts[2]):02d}"

def _official_index_month(y, m):
    """證交所：加權指數單月日線（開高低收）＋當月成交股數。回傳 [(日期, 開, 高, 低, 收, 量(股))]。"""
    rows, vol = [], {}
    for u in (f"https://www.twse.com.tw/rwd/zh/TAIEX/MI_5MINS_HIST?date={y}{m:02d}01&response=json",
              f"https://www.twse.com.tw/exchangeReport/MI_5MINS_HIST?response=json&date={y}{m:02d}01"):
        try:
            j = fetch_json(u)
            rows = (j.get("data") or []) if isinstance(j, dict) else []
            if rows:
                break
        except Exception:
            continue
    for u in (f"https://www.twse.com.tw/rwd/zh/afterTrading/FMTQIK?date={y}{m:02d}01&response=json",
              f"https://www.twse.com.tw/exchangeReport/FMTQIK?response=json&date={y}{m:02d}01"):
        try:
            j = fetch_json(u)
            for r in ((j.get("data") or []) if isinstance(j, dict) else []):
                v = _num(r[1])
                if v is not None:
                    vol[_roc_iso(r[0])] = v
            if vol:
                break
        except Exception:
            continue
    out = []
    for r in rows:
        try:
            d = _roc_iso(r[0])
            o, h, l, c = (_num(r[i]) for i in (1, 2, 3, 4))
            if c is None:
                continue
            out.append((d, o if o is not None else c, h if h is not None else c, l if l is not None else c, c, vol.get(d, 0.0)))
        except (IndexError, ValueError):
            continue
    return out

def _chart_official_index():
    today = date.today()
    months, y, m = [], today.year, today.month
    for _ in range(OFFICIAL_MONTHS):
        months.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    got = {}
    for (y, m) in reversed(months):
        for b in _official_index_month(y, m):
            got[b[0]] = b
        time.sleep(0.8)
    return [got[k] for k in sorted(got)]

def _official_otc_month(y, m):
    """櫃買中心：櫃買指數單月日線。回傳 [(日期, 開, 高, 低, 收, 0)]（官方此表沒有成交量）。"""
    rows = []
    for u in (f"https://www.tpex.org.tw/web/stock/aftertrading/index_summary/summary_result.php?l=zh-tw&d={y - 1911}/{m:02d}&o=json",
              f"https://www.tpex.org.tw/www/zh-tw/indexInfo/inxh?date={y}/{m:02d}/01&id=&response=json"):
        try:
            j = fetch_json(u)
            if isinstance(j, dict):
                rows = j.get("aaData") or []
                if not rows:
                    tb = j.get("tables") or []
                    rows = (tb[0].get("data") if tb and isinstance(tb[0], dict) else None) or j.get("data") or []
            if rows:
                break
        except Exception:
            continue
    out = []
    for r in rows:
        try:
            d = _roc_iso(r[0])
            o, h, l, c = (_num(r[i]) for i in (1, 2, 3, 4))
            if c is None:
                continue
            out.append((d, o if o is not None else c, h if h is not None else c, l if l is not None else c, c, 0.0))
        except (IndexError, ValueError, TypeError):
            continue
    return out

def _chart_official_otc():
    today = date.today()
    months, y, m = [], today.year, today.month
    for _ in range(OFFICIAL_MONTHS):
        months.append((y, m))
        m -= 1
        if m == 0:
            y, m = y - 1, 12
    got = {}
    for (y, m) in reversed(months):
        for b in _official_otc_month(y, m):
            got[b[0]] = b
        time.sleep(0.8)
    return [got[k] for k in sorted(got)]

def fetch_index_history(force=False, sym=None):
    """大盤日線。依序：Yahoo 直連 → yfinance → 證交所官方。10 分鐘內重複開窗直接用記憶體，不重抓。"""
    sym = sym or INDEX_SYM
    nm_idx = "櫃買指數" if sym == OTC_INDEX_SYM else "加權指數"
    c = _INDEX_CACHE.get(sym)
    if c and not force and time.time() - c[0] < 600:
        return c[1]
    errs = []
    for nm, fn in (("Yahoo 直連", _chart_direct), ("yfinance", _chart_yfinance)):
        try:
            bars = fn(sym)
            if bars:
                res = (bars, f"Yahoo（{sym} {nm_idx}）")
                _INDEX_CACHE[sym] = (time.time(), res)
                return res
            errs.append(f"{nm}：沒有資料")
        except RateLimited as e:
            errs.append(f"{nm}：{e}")
        except Exception as e:
            errs.append(f"{nm}：{short(e, 90)}")
    try:
        bars = _chart_official_otc() if sym == OTC_INDEX_SYM else _chart_official_index()
        if bars:
            res = (bars, f"{'櫃買中心' if sym == OTC_INDEX_SYM else '證交所'}官方（Yahoo 失敗，僅近 {OFFICIAL_MONTHS} 個月）")
            _INDEX_CACHE[sym] = (time.time(), res)
            return res
        errs.append("官方：查無資料")
    except Exception as e:
        errs.append(f"官方：{short(e, 90)}")
    raise RuntimeError("大盤資料所有來源都失敗了：\n・" + "\n・".join(errs[-6:]))

def fetch_bars_quick(code, market):
    """批次算均線用：只試 Yahoo（直連→yfinance），不用較慢的官方備援。限流會丟 RateLimited。"""
    errs = []
    for suf in ([".TW", ".TWO"] if market != "上櫃" else [".TWO", ".TW"]):
        for nm, fn in (("直連", _chart_direct), ("yfinance", _chart_yfinance)):
            try:
                bars = fn(code + suf)
                if bars:
                    return bars
            except RateLimited:
                raise
            except Exception as e:
                errs.append(f"{nm}：{short(e, 60)}")
    raise RuntimeError("Yahoo 查無股價" + ("（" + "；".join(errs[-2:]) + "）" if errs else ""))

MA_LIST = [(5, "#ff3b3b"), (17, "#ffe600"), (47, "#3d8bff"), (60, "#c05cff")]   # 5／17／47／60 日均線

UP_C, DN_C = "#ff1f1f", "#00d84a"                                                # 台股慣例：紅漲、綠跌

BG_C, GRID_C, TXT_C, MUT_C = "#14181f", "#2a313b", "#cfd6df", "#8a94a3"

K_C, D_C = "#ffb74d", "#4fc3f7"

CHART_FONT = "Microsoft JhengHei"

FONT_SIZE = 18

FONT_FAMILY = "Microsoft JhengHei UI"

def aggregate_bars(bars, kind):
    """日線 → 週K／月K。bars: [(日期, 開, 高, 低, 收, 量(股))]"""
    if kind == "日K":
        return [list(b) for b in bars]
    out, key = [], None
    for b in bars:
        y, m, d = (int(x) for x in b[0].split("-"))
        kk = tuple(date(y, m, d).isocalendar()[:2]) if kind == "週K" else (y, m)
        if kk != key:
            key = kk
            out.append(list(b))
        else:
            g = out[-1]
            g[0], g[2], g[3], g[4], g[5] = b[0], max(g[2], b[2]), min(g[3], b[3]), b[4], g[5] + b[5]
    return out

def calc_kd(b, n=9):
    """台股 KD(9,3,3)，K、D 起始值 50。"""
    k = d = 50.0
    K, D = [], []
    for i in range(len(b)):
        seg = b[max(0, i - n + 1): i + 1]
        hh, ll = max(x[2] for x in seg), min(x[3] for x in seg)
        rsv = 50.0 if hh == ll else (b[i][4] - ll) / (hh - ll) * 100
        k = 2 / 3 * k + rsv / 3
        d = 2 / 3 * d + k / 3
        K.append(k)
        D.append(d)
    return K, D

def calc_ma(b, p):
    out, s = [], 0.0
    for i in range(len(b)):
        s += b[i][4]
        if i >= p:
            s -= b[i - p][4]
        out.append(s / p if i >= p - 1 else None)
    return out

ALERT_FILE = os.path.join(HERE, "price_alerts_v2.json")      # 到價警告清單（關閉程式再開會自動還原）

ALERT_POLL_SEC = 10                                          # 每幾秒查一次現價

APP_REF = {"app": None}                                      # K線視窗的「到價警告」按鈕要用

def load_alerts():
    try:
        with open(ALERT_FILE, encoding="utf-8") as f:
            v = json.load(f)
        v = v.get("alerts") if isinstance(v, dict) else v
        out = []
        for x in v or []:
            if isinstance(x, dict) and x.get("code") and isinstance(x.get("price"), (int, float)) and x.get("cond") in (">=", "<="):
                out.append({"code": str(x["code"]), "name": str(x.get("name") or ""), "market": x.get("market") or "上市",
                            "price": float(x["price"]), "cond": x["cond"],
                            "status": "監控中",
                            "last": x.get("last"), "wait": False})                 # 程式重開：一律重新監控，已在目標價之外就會立刻響
        return out
    except Exception:
        return []

def save_alerts(alerts):
    try:
        with open(ALERT_FILE, "w", encoding="utf-8") as f:
            json.dump({"alerts": alerts}, f, ensure_ascii=False, indent=1)
    except OSError:
        pass

def _quote_yahoo(code, market):
    """Yahoo 1 分鐘線：取「時間最新、且有成交」的那一根收盤價（比 meta 欄位可靠）。回傳 (價, 時間字串, 時間戳) 或 None。"""
    try:
        crumb = _DIRECT.get_crumb()
    except Exception:
        crumb = None
    q = {"range": "1d", "interval": "1m", "includePrePost": "false", "_": str(int(time.time()))}
    if crumb:
        q["crumb"] = crumb
    q = urllib.parse.urlencode(q)
    for suf in ([".TW", ".TWO"] if market != "上櫃" else [".TWO", ".TW"]):
        for host in ("query1", "query2"):
            url = f"https://{host}.finance.yahoo.com/v8/finance/chart/{code}{suf}?{q}"
            try:
                with _DIRECT._open(url, timeout=15) as r:
                    j = json.loads(r.read().decode("utf-8", "ignore"))
                res = (j.get("chart") or {}).get("result") or []
                if not res:
                    break
                r0 = res[0]
                ts = r0.get("timestamp") or []
                cl = (((r0.get("indicators") or {}).get("quote") or [{}])[0]).get("close") or []
                for t, c in zip(reversed(ts), reversed(cl)):          # 由最新往回找第一個有價的
                    if c:
                        return float(c), time.strftime("%m-%d %H:%M", time.localtime(t)), t
                meta = r0.get("meta") or {}
                px, t = meta.get("regularMarketPrice"), meta.get("regularMarketTime")
                if px:
                    return float(px), (time.strftime("%m-%d %H:%M", time.localtime(t)) if t else ""), t or 0
                break
            except urllib.error.HTTPError as e:
                if e.code == 404:
                    break
            except Exception:
                continue
    return None

def _quote_twse(code, market):
    """證交所／櫃買 即時行情（mis.twse.com.tw）：最新成交價 z，尚無成交時用買賣價中間值。"""
    try:
        cj = http.cookiejar.CookieJar()
        op = urllib.request.build_opener(urllib.request.HTTPCookieProcessor(cj))
        hd = {"User-Agent": UA, "Referer": "https://mis.twse.com.tw/stock/index.jsp"}
        try:
            op.open(urllib.request.Request("https://mis.twse.com.tw/stock/index.jsp", headers=hd), timeout=10).close()
        except Exception:
            pass
        pre = ("otc", "tse") if market == "上櫃" else ("tse", "otc")
        ex = "|".join(f"{m}_{code}.tw" for m in pre)
        url = f"https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch={ex}&json=1&delay=0&_={int(time.time() * 1000)}"
        with op.open(urllib.request.Request(url, headers=hd), timeout=10) as r:
            j = json.loads(r.read().decode("utf-8", "ignore"))
        for m in j.get("msgArray") or []:
            z = _num(m.get("z"))                       # 最新成交價；尚無成交時是「-」，不猜價
            tl = _num(m.get("tlong"))                  # 這筆成交的真實時間（毫秒）
            if z and tl:
                ts = tl / 1000.0
                return float(z), time.strftime("%m-%d %H:%M", time.localtime(ts)), ts
    except Exception:
        pass
    return None

def fetch_quote(code, market):
    """回傳 (採用的價, 時間字串, 各來源說明)；全部失敗回傳 None。
    以「真實成交時間」較新的為準（相差 5 分鐘內視為同時，優先用 Yahoo）。"""
    ys, ts_ = _quote_yahoo(code, market), _quote_twse(code, market)
    got = [(n, q) for n, q in (("Yahoo", ys), ("證交所", ts_)) if q]
    if not got:
        return None
    top = max(q[2] for _, q in got)
    cand = [(n, q) for n, q in got if top - q[2] <= 300]
    n, q = cand[0]
    detail = "｜".join(f"{n2} {q2[0]:g}（{q2[1]}）" for n2, q2 in got)
    return q[0], q[1], detail

LIVE_SEC = 5                       # 盤中每幾秒更新一次

LIVE_MAX_ROWS = 60                 # 主表格每次最多更新「畫面上看得到」的幾檔

LIVE = {"on": True}                # 「即時更新」總開關（主畫面勾選框控制）

IDX_MIS = {"^TWII": "tse_t00.tw", "^TWOII": "otc_o00.tw"}

_MIS = {"op": None, "t": 0.0}

_MIS_LOCK = threading.Lock()

def market_open():
    """台灣時間 週一～五 08:58～13:35 視為盤中（不依賴電腦時區）。"""
    t = time.gmtime(time.time() + 8 * 3600)
    if t.tm_wday >= 5:
        return False
    m = t.tm_hour * 60 + t.tm_min
    return 8 * 60 + 58 <= m <= 13 * 60 + 35

def _mis_opener(force=False):
    with _MIS_LOCK:
        if force or _MIS["op"] is None or time.time() - _MIS["t"] > 1200:
            cj = http.cookiejar.CookieJar()
            hs_ = [urllib.request.HTTPCookieProcessor(cj)]
            if _SSL["relax"]:
                hs_.append(urllib.request.HTTPSHandler(context=_CTX_RELAX))
            op = urllib.request.build_opener(*hs_)
            try:
                op.open(urllib.request.Request("https://mis.twse.com.tw/stock/index.jsp", headers={"User-Agent": UA}), timeout=10).close()
            except Exception:
                pass
            _MIS["op"], _MIS["t"] = op, time.time()
        return _MIS["op"]

def _pos(x):
    v = _num(x)
    return v if v and v > 0 else None

def fetch_live(items):
    """items: [(代號或指數代碼, 市場)]。一次批次查證交所／櫃買即時行情。
    回傳 {代號: {z 現價, o 開盤, h 最高, l 最低, y 昨收, v 累計成交量(張), ts 成交時間戳, d 日期(YYYY-MM-DD)}}；沒成交的欄位為 None。"""
    chans, rev = [], {}
    for code, mkt in items:
        if code in IDX_MIS:
            ch = IDX_MIS[code]
            chans.append(ch)
            rev[ch.split("_")[1].split(".")[0]] = code
        else:
            for pre in (("otc", "tse") if mkt == "上櫃" else ("tse", "otc")):
                chans.append(f"{pre}_{code}.tw")
            rev[code] = code
    out = {}
    hd = {"User-Agent": UA, "Referer": "https://mis.twse.com.tw/stock/index.jsp"}
    for i in range(0, len(chans), 80):
        url = ("https://mis.twse.com.tw/stock/api/getStockInfo.jsp?ex_ch=" + "|".join(chans[i:i + 80])
               + f"&json=1&delay=0&_={int(time.time() * 1000)}")
        j = None
        for attempt in range(2):
            try:
                with _mis_opener(force=attempt == 1).open(urllib.request.Request(url, headers=hd), timeout=10) as r:
                    j = json.loads(r.read().decode("utf-8", "ignore"))
                break
            except Exception:
                j = None
        for m in (j or {}).get("msgArray") or []:
            key = rev.get(m.get("c"))
            if not key:
                continue
            tl, d = _num(m.get("tlong")), str(m.get("d") or "")
            out[key] = {"z": _pos(m.get("z")), "o": _pos(m.get("o")), "h": _pos(m.get("h")), "l": _pos(m.get("l")),
                        "y": _pos(m.get("y")), "v": _pos(m.get("v")), "ts": (tl / 1000.0) if tl else time.time(),
                        "d": f"{d[:4]}-{d[4:6]}-{d[6:8]}" if len(d) == 8 else None}
    return out

ALARM = {"names": [], "running": False, "proc": None}

def alert_stop(name=None):
    """停止警報：指定名稱只停那一檔；不指定＝全部停止。"""
    if name is None:
        ALARM["names"].clear()
    elif name in ALARM["names"]:
        ALARM["names"].remove(name)
    p = ALARM.get("proc")
    if p is not None and not ALARM["names"]:
        try:
            p.terminate()
        except Exception:
            pass

INST_CACHE_FILE = os.path.join(HERE, "inst_cache_v1.json")      # 每日全市場三大法人資料快取（查過的日期不重抓）

INST_KEEP_DAYS = 400

INST_MAX_SPAN = 366                                              # 自設區間最長一年

_INST = {"cache": None}

def _inst_n(v):
    try:
        return float(str(v).replace(",", "").strip() or 0)
    except ValueError:
        return 0.0

def _inst_find(fl, need, bad=()):
    for i, f in enumerate(fl):
        if all(k in f for k in need) and not any(b in f for b in bad):
            return i
    return None

def _inst_stat_ok(j):
    """證交所 JSON：OK＝有資料；「沒有符合條件」＝假日/無資料（回 False）；其他（限流等）丟出錯誤。"""
    stat = str(j.get("stat", "OK")) if isinstance(j, dict) else "OK"
    if stat.upper() == "OK":
        return True
    if any(k in stat for k in ("沒有符合", "查無", "No data", "no data")):
        return False
    raise RuntimeError("證交所回應：" + stat[:60])

def _inst_cache():
    if _INST["cache"] is None:
        try:
            with open(INST_CACHE_FILE, encoding="utf-8") as f:
                c = json.load(f)
            _INST["cache"] = c if isinstance(c, dict) else {}
        except Exception:
            _INST["cache"] = {}
    return _INST["cache"]

def _inst_save():
    c = _inst_cache()
    lim = (date.today() - timedelta(days=INST_KEEP_DAYS)).isoformat()
    for k in [k for k in c if k.split("|")[-1] < lim]:
        del c[k]
    save_settings_file(INST_CACHE_FILE, c)

def _inst_twse_day(day):
    """上市：T86（三大法人買賣超日報）＋ MI_QFIIS（外資持股）。回傳 {代號: [外資, 投信, 自營商買賣超(股), 外資持股(股), 發行股數]}；假日回 {}。"""
    base = "https://www.twse.com.tw/rwd/zh/fund/"
    ds = f"{day:%Y%m%d}"
    j = fetch_json(f"{base}T86?date={ds}&selectType=ALLBUT0999&response=json")
    if not _inst_stat_ok(j):
        return {}
    fields, rows = _table_from_json(j)
    if not fields or not rows:
        return {}
    fl = [_clean_field(f) for f in fields]
    ic = _inst_find(fl, ("證券代號",))
    fi = [i for i in (_inst_find(fl, ("外陸資買賣超",)), _inst_find(fl, ("外資自營商買賣超",))) if i is not None]
    ti = _inst_find(fl, ("投信買賣超",))
    di = next((i for i, f in enumerate(fl) if f.startswith("自營商買賣超股數") and "(" not in f and "（" not in f), None)
    if ic is None or not fi or ti is None or di is None:
        raise RuntimeError("證交所三大法人欄位無法辨識：" + "、".join(fl[:16]))
    out = {}
    for r in rows:
        try:
            out[str(r[ic]).strip()] = [sum(_inst_n(r[i]) for i in fi), _inst_n(r[ti]), _inst_n(r[di]), None, None]
        except IndexError:
            continue
    time.sleep(0.3)
    try:
        q = fetch_json(f"{base}MI_QFIIS?date={ds}&selectType=ALLBUT0999&response=json")
        qf, qr = _table_from_json(q) if _inst_stat_ok(q) else (None, None)
    except Exception as e:
        if "回應" in str(e):
            raise
        raise RuntimeError("外資持股資料抓取失敗：" + short(e, 80))
    if qf and qr:
        ql = [_clean_field(f) for f in qf]
        qc = _inst_find(ql, ("證券代號",))
        qh = _inst_find(ql, ("全體外資", "持有股數"))
        qs = _inst_find(ql, ("發行股數",))
        if qc is not None and qh is not None:
            for r in qr:
                try:
                    code = str(r[qc]).strip()
                    rec = out.setdefault(code, [0.0, 0.0, 0.0, None, None])
                    rec[3] = _inst_n(r[qh])
                    rec[4] = _inst_n(r[qs]) if qs is not None else None
                except IndexError:
                    continue
    return out

def _inst_tpex_parse(j):
    """櫃買三大法人買賣超日報（新舊兩種格式）。無法辨識回 None；假日回 {}。"""
    fields, rows = _table_from_json(j)
    if not rows and isinstance(j, dict):
        if isinstance(j.get("aaData"), list):
            rows, fields = j["aaData"], None
        else:
            tb = j.get("tables")
            if isinstance(tb, list) and tb and isinstance(tb[0], dict) and tb[0].get("data") == []:
                return {}
    if rows is None:
        return None
    if not rows:
        return {}
    idx = None
    if fields:
        fl = [_clean_field(f) for f in fields]
        ic = _inst_find(fl, ("代號",))
        fo = _inst_find(fl, ("外資及陸資", "買賣超"), ("不含", "自營商"))
        tr = _inst_find(fl, ("投信", "買賣超"))
        de = _inst_find(fl, ("自營商", "買賣超"), ("外資", "自行", "避險"))
        if None not in (ic, fo, tr, de):
            idx = (ic, fo, tr, de)
    if idx is None and len(rows[0]) >= 24:
        idx = (0, 10, 13, 22)                      # 舊版固定欄位：代號、外資合計、投信、自營商合計
    if idx is None:
        return None
    out = {}
    for r in rows:
        try:
            out[str(r[idx[0]]).strip()] = [_inst_n(r[idx[1]]), _inst_n(r[idx[2]]), _inst_n(r[idx[3]]), None, None]
        except IndexError:
            continue
    return out

def _inst_tpex_day(day):
    """上櫃：買賣超來自櫃買中心；外資持股股數沒有逐日官方來源，留空（由買賣超累計估算）。"""
    roc = f"{day.year - 1911}/{day.month:02d}/{day.day:02d}"
    urls = [f"https://www.tpex.org.tw/www/zh-tw/insti/dailyTrade?type=Daily&sect=AL&date={day:%Y/%m/%d}&id=&response=json",
            f"https://www.tpex.org.tw/web/stock/3insti/daily_trade/3itrade_hedge_result.php?l=zh-tw&se=AL&t=D&d={roc}&o=json"]
    last = None
    for u in urls:
        try:
            res = _inst_tpex_parse(fetch_json(u))
        except Exception as e:
            last = e
            continue
        if res is not None:
            return res
        last = RuntimeError("櫃買三大法人資料格式無法辨識")
    raise last or RuntimeError("櫃買三大法人資料抓取失敗")

def _inst_finmind_get(dataset, code, d1, d2):
    """FinMind 公開 API：單檔、整段區間一次請求（快）。逾時 12 秒、不重試，失敗就交給逐日下載備援。"""
    url = ("https://api.finmindtrade.com/api/v4/data?" + urllib.parse.urlencode(
        {"dataset": dataset, "data_id": code, "start_date": d1.isoformat(), "end_date": d2.isoformat()}))
    req = urllib.request.Request(url, headers={"User-Agent": UA, "Accept": "application/json"})
    with urlopen_any(req, timeout=12) as r:
        j = json.loads(r.read().decode("utf-8-sig", "ignore"))
    if not isinstance(j, dict) or (j.get("status") not in (None, 200)):
        raise RuntimeError("FinMind：" + str((j or {}).get("msg"))[:60])
    return j.get("data") or []

def _inst_finmind(code, d1, d2):
    """回傳 [(date, [外資, 投信, 自營商買賣超(股), 外資持股(股)|None, 發行股數|None])]（舊→新）。"""
    rows = _inst_finmind_get("TaiwanStockInstitutionalInvestorsBuySell", code, d1, d2)
    per = {}
    for r in rows:
        try:
            net = _inst_n(r.get("buy")) - _inst_n(r.get("sell"))
            per.setdefault(r["date"], {})[str(r.get("name"))] = net
        except (KeyError, AttributeError):
            continue
    hold = {}
    try:
        for r in _inst_finmind_get("TaiwanStockShareholding", code, d1, d2):
            hold[r["date"]] = (_inst_n(r.get("ForeignInvestmentShares")), _inst_n(r.get("NumberOfSharesIssued")) or None)
    except Exception:
        pass                                              # 外資持股取不到：改用買賣超累計估算
    out = []
    for ds in sorted(per):
        m = per[ds]
        f = m.get("Foreign_Investor", 0.0) + m.get("Foreign_Dealer_Self", 0.0)
        t = m.get("Investment_Trust", 0.0)
        dl = (m.get("Dealer_self", 0.0) + m.get("Dealer_Hedging", 0.0)) if ("Dealer_self" in m or "Dealer_Hedging" in m) else m.get("Dealer", 0.0)
        h = hold.get(ds)
        out.append((date.fromisoformat(ds), [f, t, dl, h[0] if h else None, h[1] if h else None]))
    return out

def fetch_inst_detail(code, market, d1, d2, prog=None, cancel=None):
    """查詢 code 在 d1～d2（含）的法人持股明細。回傳 (rows 新→舊, info)。
    rows 每列：[日期(民國), 外資買賣超, 投信買賣超, 自營商買賣超, 合計買賣超, 外資持股, 投信持股, 自營商持股, 合計持股, 外資比重%, 三大法人比重%]（單位：張）
    先走單檔區間查詢（一次請求）；失敗才改用「逐日下載全市場」備援（慢，但有快取）。"""
    cache = _inst_cache()
    mkt = "上櫃" if market == "上櫃" else "上市"
    fn = _inst_tpex_day if mkt == "上櫃" else _inst_twse_day
    today = date.today()
    days, d = [], d1
    while d <= d2:
        if d.weekday() < 5:
            days.append(d)
        d += timedelta(days=1)
    seq, errs, src = None, [], "FinMind"
    if _INST.get("fm_off", 0) < time.time():
        try:
            if prog:
                prog(0, 1)
            seq = _inst_finmind(code, d1, d2) or None
        except Exception as e:
            _INST["fm_off"] = time.time() + 300           # 5 分鐘內不再試，避免每次都白等逾時
            errs.append("快速來源失敗，改用逐日下載（較慢）：" + short(e, 60))
    if seq is None:
        src = mkt
        cut = d2 - timedelta(days=INST_MAX_SPAN - 1)      # 逐日下載備援很慢，只補最近一年
        days = [x for x in days if x >= cut]
        key = lambda x: f"{mkt}|{x.isoformat()}"
        todo = [x for x in days if key(x) not in cache or x >= today]
        done = [0]

        def one(x):
            if cancel and cancel():
                return
            try:
                res = fn(x)
                if x < today:
                    cache[key(x)] = res
                else:
                    cache[f"~{key(x)}"] = res                  # 今天的資料可能還沒公布完整，不寫進快取檔
                time.sleep(0.15)
            except Exception as e:
                errs.append(f"{x.isoformat()}：{short(e, 70)}")
            done[0] += 1
            if prog:
                prog(done[0], len(todo))
        if todo:
            with ThreadPoolExecutor(max_workers=4) as ex:
                list(ex.map(one, todo))
            _inst_save()
        seq = []
        for x in days:
            res = cache.get(key(x))
            if x >= today:
                res = cache.pop(f"~{key(x)}", res)
            if not res:
                continue                                        # 假日或沒資料的日子
            seq.append((x, res.get(code) or [0.0, 0.0, 0.0, None, None]))
    # 外資持股補洞：來源常有「部分日期沒有持股股數」（FinMind 落後、證交所某日抓失敗），舊版只要缺一天就整段不畫比率。
    # 現在只要有任何一天有官方持股，就用「前後日加減外資買賣超」把缺的日子推估補齊；完全沒有時，上市股再向證交所補最近一天當錨點。
    seq = [(x, list(r)) for x, r in seq]
    known = [i for i, (_, r) in enumerate(seq) if r[3] is not None]
    if seq and not known and mkt == "上市":
        dates_in = {x: i for i, (x, _) in enumerate(seq)}
        probe, tried = seq[-1][0], 0
        while tried < 6:
            tried += 1
            try:
                res = _inst_twse_day(probe)
                rec = res.get(code) if res else None
                if rec and rec[3] is not None and probe in dates_in:
                    seq[dates_in[probe]][1][3] = rec[3]
                    seq[dates_in[probe]][1][4] = rec[4]
                    known = [dates_in[probe]]
                    break
            except Exception as e:
                errs.append("證交所外資持股補查失敗：" + short(e, 60))
                break
            probe -= timedelta(days=1)
            while probe.weekday() >= 5:
                probe -= timedelta(days=1)
            if probe < seq[0][0]:
                break
    filled = 0
    if known:
        iss_any = next((r[4] for _, r in seq if r[4]), None)
        k0 = known[0]
        for i in range(k0 - 1, -1, -1):
            nr = seq[i + 1][1]
            seq[i][1][3] = max(0.0, nr[3] - nr[0])
            filled += 1
        for i in range(k0 + 1, len(seq)):
            if seq[i][1][3] is None:
                pr = seq[i - 1][1]
                seq[i][1][3] = max(0.0, pr[3] + seq[i][1][0])
                filled += 1
        for _, r in seq:
            if not r[4]:
                r[4] = iss_any
    anchored = bool(seq) and bool(known)
    out, ct, cd, cf = [], 0.0, 0.0, 0.0
    for x, r in seq:
        f, t, dl = r[0] / 1000, r[1] / 1000, r[2] / 1000
        cf, ct, cd = cf + f, ct + t, cd + dl
        fh = r[3] / 1000 if anchored else cf
        tot = fh + ct + cd
        iss = r[4] if anchored and r[4] else None
        out.append([f"{x.year - 1911}/{x.month:02d}/{x.day:02d}", round(f), round(t), round(dl), round(f + t + dl),
                    round(fh), round(ct), round(cd), round(tot),
                    round(fh * 1000 / iss * 100, 2) if iss else None, round(tot * 1000 / iss * 100, 2) if iss else None])
    out.reverse()
    return out, {"anchored": anchored, "errors": errs, "days": len(seq), "market": mkt, "src": src, "filled": filled}

def _nice_step(span):
    import math
    raw = (span if span > 0 else 1.0) / 4
    mag = 10 ** math.floor(math.log10(raw))
    for m in (1, 2, 2.5, 5, 10):
        if raw <= m * mag:
            return m * mag
    return 10 * mag

def _nice_range(lo, hi):
    import math
    if hi - lo <= 0:
        pad = max(abs(hi) * .1, 1.0)
        lo, hi = lo - pad, hi + pad
    step = _nice_step(hi - lo)
    lo2 = math.floor((lo - (hi - lo) * .08) / step) * step
    hi2 = math.ceil((hi + (hi - lo) * .08) / step) * step
    if lo >= 0 and lo2 < 0:
        lo2 = 0
    return lo2, hi2, step

def _lots_axis(v):
    return f"{v / 10000:g}萬" if abs(v) >= 10000 else f"{v:g}"

def _lots_signed(v):
    return f"{v / 10000:+.2f}萬張" if abs(v) >= 10000 else f"{v:+,.0f}張"

def _lots_plain(v):
    return f"{v / 10000:.2f}萬張" if abs(v) >= 10000 else f"{v:,.0f}張"

PRESS_BINS = 48                       # 把價格區間切成幾格來統計成交量

PRESS_LOOKBACKS = (60, 120, 250)      # 可選的計算區間（交易日）

PRESS_ZONE_CUT = .60                  # 壓力區範圍：成交量 ≥ 峰值 × 此比例的連續價格格

PRESS_MIN_PEAK = .35                  # 峰值至少要有「最大量格」的此比例，才算壓力區

PRESS_MAX_ZONES = 3                   # 最多標出幾個壓力區

PRESS_ZONE_C, PRESS_ABOVE_C, PRESS_HOT_C, PRESS_BELOW_C = "#ffb300", "#a86f2c", "#ffb74d", "#4b5d73"

def calc_volume_profile(raw, n, nb=PRESS_BINS):
    """近 n 根日K 的「價量分布」：每根K棒的成交量依其高低價範圍平均分配到各價格格。
    回傳 (區間最低, 區間最高, 每格價差, 各格成交量[股], 使用的K棒)；資料不足回傳 None。"""
    seg = raw[-n:] if n else list(raw)
    if len(seg) < 5:
        return None
    lo, hi = min(b[3] for b in seg), max(b[2] for b in seg)
    if hi <= lo:
        return None
    step = (hi - lo) / nb
    prof = [0.0] * nb
    for b in seg:
        l, h, v = b[3], b[2], b[5]
        if not v or v <= 0:
            continue
        k0 = min(nb - 1, int((l - lo) / step))
        k1 = min(nb - 1, int((h - lo) / step))
        if h <= l or k0 == k1:
            prof[k0] += v
            continue
        span = h - l
        for k in range(k0, k1 + 1):
            a, z = max(l, lo + k * step), min(h, lo + (k + 1) * step)
            if z > a:
                prof[k] += v * (z - a) / span
    return lo, hi, step, prof, seg

def find_pressure_zones(lo, step, prof, cur, max_zones=PRESS_MAX_ZONES):
    """找出「現價上方」的壓力區（套牢量集中的價位）。
    作法：價量分布平滑後找局部高峰；高峰中心價必須高於現價；向上下延伸到量掉到峰值 60% 為止；重疊的合併。
    回傳 [{lo, hi, share(占區間總成交量%), peak(格索引), a, b}]，由近到遠（價格由低到高）。"""
    nb = len(prof)
    total = sum(prof)
    if nb < 3 or total <= 0:
        return []
    s = [(prof[max(0, k - 1)] + 2 * prof[k] + prof[min(nb - 1, k + 1)]) / 4 for k in range(nb)]
    smax = max(s)
    zones = []
    for k in range(nb):
        if s[k] < PRESS_MIN_PEAK * smax or lo + (k + .5) * step <= cur:
            continue
        if s[k] < s[max(0, k - 1)] or s[k] < s[min(nb - 1, k + 1)]:
            continue
        a = b = k
        while a > 0 and s[a - 1] >= PRESS_ZONE_CUT * s[k]:
            a -= 1
        while b < nb - 1 and s[b + 1] >= PRESS_ZONE_CUT * s[k]:
            b += 1
        zones.append([a, b, k])
    zones.sort()
    merged = []
    for z in zones:
        if merged and z[0] <= merged[-1][1] + 1:
            m = merged[-1]
            m[1] = max(m[1], z[1])
            if s[z[2]] > s[m[2]]:
                m[2] = z[2]
        else:
            merged.append(list(z))
    out = []
    for a, b, k in merged:
        out.append({"a": a, "b": b, "peak": k, "lo": lo + a * step, "hi": lo + (b + 1) * step,
                    "share": sum(prof[a:b + 1]) / total * 100})
    out = sorted(out, key=lambda z: -z["share"])[:max_zones]
    return sorted(out, key=lambda z: z["lo"])

def settings_path():
    """設定檔放在 main.py 旁邊；該資料夾不能寫入時改放使用者家目錄。"""
    for d in (HERE, os.path.join(os.path.expanduser("~"), ".tw_stock_radar")):
        try:
            os.makedirs(d, exist_ok=True)
            probe = os.path.join(d, ".write_test")
            with open(probe, "w") as f:
                f.write("1")
            os.remove(probe)
            return os.path.join(d, SETTINGS_NAME)
        except OSError:
            continue
    return None

def load_settings(path):
    try:
        with open(path, encoding="utf-8") as f:
            v = json.load(f)
        return v if isinstance(v, dict) else {}
    except Exception:
        return {}

def save_settings_file(path, data):
    """先寫暫存檔再替換，避免程式中途被關掉造成檔案毀損。"""
    if not path:
        return False
    try:
        tmp = path + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(data, f, ensure_ascii=False)
        os.replace(tmp, path)
        return True
    except Exception:
        return False

def nap(stop, sec):
    """可被「停止」打斷的等待（原本限流暫停最長 120 秒，期間按停止沒反應）。"""
    end = time.time() + sec
    while time.time() < end and not stop.is_set():
        time.sleep(min(0.25, max(0.0, end - time.time())))

def load_cache():
    try:
        with open(CACHE_FILE, encoding="utf-8") as f:
            c = json.load(f)
        return c if isinstance(c, dict) else {}
    except Exception:
        return {}

def save_cache(universe, rows, nodata, extra=None):
    try:
        tmp = CACHE_FILE + ".tmp"
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump({"saved": date.today().isoformat(), "universe": universe, "rows": rows, "nodata": nodata, **(extra or {})},
                      f, ensure_ascii=False)
        os.replace(tmp, CACHE_FILE)
    except Exception:
        pass

def norm_tokens_text(t):
    """貼上／輸入的代號或名稱整理：全形轉半形、換行／Tab／逗號／頓號／分號／斜線都當成空白、去掉 .TW／.TWO 後綴。"""
    import unicodedata
    t = unicodedata.normalize("NFKC", str(t or ""))
    t = re.sub(r"[\r\n\t,，、;；|/\\]+", " ", t)
    t = re.sub(r"(?i)(?<=\d)\.(TWO|TW)\b", "", t)
    return re.sub(r"\s+", " ", t).strip()

def split_tokens(t):
    return [x for x in norm_tokens_text(t).split(" ") if x]