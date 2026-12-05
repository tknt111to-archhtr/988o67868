# -*- coding: utf-8 -*-
"""台股選股雷達 Android 版：引擎（不含任何 tkinter）。
把原本 main.py 的 App 類別裡「掃描／均線更新／篩選／自選股／到價警告」邏輯搬出來，
資料抓取與財報計算全部沿用 core.py（由原 main.py 原封不動抽出）。"""
import threading, time, json, os, csv, io
from concurrent.futures import ThreadPoolExecutor
from datetime import date

import core as C

# 手機上沒有 pandas，yfinance 套件通常裝不起來 → 預設只用「直連 Yahoo」（純標準函式庫）
DEFAULT_METHOD = "只用直連 Yahoo"
MODES = {"自動判斷": "auto", "單季值": "single", "年初至今累計值": "cum"}
SPEEDS = C.SPEEDS


def _settings_file():
    return os.path.join(C.HERE, C.SETTINGS_NAME)


class Engine:
    def __init__(self):
        os.makedirs(C.HERE, exist_ok=True)
        cache = C.load_cache()
        self.universe = cache.get("universe", {})
        self.rows = cache.get("rows", {})
        self.nodata = cache.get("nodata", {})
        self.cache_date = cache.get("saved")
        for r in self.rows.values():                       # 舊快取欄位升級（與桌面版相同）
            for o, n in (("累計季EPS(元)", "今年累計EPS(元)"), ("營業毛利率%", "季營業毛利率%"), ("營業利益率%", "季營業利益率%")):
                if o in r:
                    r[n] = r.pop(o)
            if "近四季EPS(元)" in r and r.get("_v") != 4:
                r.pop("近四季EPS(元)")
                r["去年EPS(元)"] = None
            r.pop("營收年增率%", None)
            r.pop("稅後淨利率%", None)
        for c, u in self.universe.items():
            r = self.rows.get(c)
            if r is not None:
                r.setdefault("名稱", u[0]); r.setdefault("市場", u[1])
                if not r.get("名稱"): r["名稱"] = u[0]
                if not r.get("市場"): r["市場"] = u[1]
                if r.get("收盤價") is None and u[2] is not None:
                    r["收盤價"], r["成交量(張)"] = u[2], u[3]
        self.mrev, self.foreign, self.big = {}, {}, {}
        self.mrev_hist = {m: v for m, v in (cache.get("mrev_hist") or {}).items() if isinstance(v, dict)}
        self.mrev_snap = cache.get("mrev_snap")
        self.mrev_up = {}
        self.hold_info = ""
        self.recalc_mrev_up()
        self.settings = C.load_settings(_settings_file())
        self.load_watch()
        self.alerts = C.load_alerts()
        self.alert_events = []                              # 已觸發、等前端取走的到價事件
        self.alert_seq = 0
        self.class_index = {"TAI": list(C.CLASS_DEFAULT["TAI"]), "TWO": list(C.CLASS_DEFAULT["TWO"])}
        self.elec_names = list(C.ELEC_DEFAULT)
        self._class_cache, self._elec_cache = {}, {}
        # 工作狀態
        self.lock = threading.RLock()
        self.stop_ev = threading.Event()
        self.backoff = [0.0]
        self.job = {"kind": None, "running": False, "msg": "", "done": 0, "total": 0, "ok": 0, "nodata": 0, "err": 0,
                    "t0": 0, "warns": [], "reasons": {}, "finished_seq": 0}
        self.last_save = 0
        self._ver = 0                                       # 資料版本號：前端據此決定是否重抓列表
        threading.Thread(target=self._alert_loop, daemon=True).start()

    # ------------------------------------------------------------ 基本
    def bump(self):
        self._ver += 1

    def save(self):
        C.save_cache(self.universe, self.rows, self.nodata, {"mrev_hist": self.mrev_hist, "mrev_snap": self.mrev_snap})
        self.last_save = time.time()

    def save_settings(self):
        C.save_settings_file(_settings_file(), {**self.settings, "watch": {"names": self.watch_names, "lists": self.watch_lists, "sel": self.watch_sel}})

    def _begin(self, kind, keep_warns=False):
        with self.lock:
            if self.job["running"]:
                return False
            self.stop_ev.clear()
            warns = list(self.job["warns"]) if keep_warns else []
            self.job.update(kind=kind, running=True, msg="", done=0, total=0, ok=0, nodata=0, err=0,
                            t0=time.time(), warns=warns, reasons={})
            return True

    def _end(self):
        with self.lock:
            self.job["running"] = False
            self.job["finished_seq"] += 1
        self.save()
        self.cache_date = date.today().isoformat()
        self.bump()

    def msg(self, s):
        self.job["msg"] = s

    def warn(self, s):
        self.job["warns"].append(s)

    def status(self):
        j = dict(self.job)
        j["warns"] = list(j["warns"])
        j["reasons"] = sorted(j["reasons"].items(), key=lambda kv: -kv[1])[:3]
        if j["running"] and j["done"] and j["total"]:
            el = time.time() - j["t0"]
            j["eta_min"] = int(el / j["done"] * (j["total"] - j["done"]) / 60)
        j.update(ver=self._ver, n_rows=len(self.rows), n_have=sum(1 for r in self.rows.values() if r.get("財報季度")),
                 cache_date=self.cache_date, hold_info=self.hold_info, market_open=C.market_open(),
                 mrev_ym=C.MREV_INFO.get("ym"))
        return j

    def stop(self):
        self.stop_ev.set()
        self.msg("停止中…")

    # ------------------------------------------------------------ 載入股票清單等
    def load_universe(self):
        if not self._begin("universe"):
            return False
        threading.Thread(target=self._load_universe_work, daemon=True).start()
        return True

    def _load_universe_work(self):
        try:
            self.msg("下載上市＋上櫃股票清單…")
            uni, warns = C.load_universe()
            if uni:
                self.universe = {c: list(v) for c, v in uni.items()}
                for c, (name, mkt, close, vol) in self.universe.items():
                    r = self.rows.get(c)
                    if r is None:
                        r = {k: None for k in C.COLS}
                        r["代號"] = c
                        self.rows[c] = r
                    r.update({"名稱": name, "市場": mkt})
                    if close is not None:
                        r["收盤價"], r["成交量(張)"] = close, vol
                self.bump()
            for w in warns:
                self.warn(w)
            self.msg("下載月營收（公開資訊觀測站）…")
            mrev, mw = C.load_monthly_rev()
            self.mrev = mrev or self.mrev
            for c, v in (mrev or {}).items():
                if c in self.rows:
                    self.rows[c]["月營收年增率%"] = v
            for w in mw:
                self.warn(w)
            ym0 = C.MREV_INFO.get("ym") or C.ym_shift(date.today().strftime("%Y%m"), -1)
            self.msg("下載歷史月營收（已快取的月份不重抓）…")
            hist, hw = C.load_monthly_rev_hist(ym0, set(self.mrev_hist) - {self.mrev_snap})
            self.mrev_hist.update(hist)
            if mrev:
                self.mrev_hist[ym0] = dict(self.mrev)
                self.mrev_snap = ym0
            for m in sorted(self.mrev_hist)[:-C.MREV_KEEP]:
                del self.mrev_hist[m]
            self.recalc_mrev_up()
            for w in hw:
                self.warn(w)
            self.msg("下載外資持股比率與集保大戶持股…")
            hold = C.load_holdings()
            self.foreign = hold.get("foreign") or self.foreign
            self.big = hold.get("big") or self.big
            self.apply_hold()
            fd = hold.get("foreign_dates") or {}
            self.hold_info = "外資持股資料日 " + ("／".join(f"{k} {v}" for k, v in fd.items()) or "—") + f"｜集保大戶資料日 {hold.get('big_date') or '—'}"
            for w in hold["warns"]:
                self.warn(w)
        except Exception as e:
            self.warn(f"股票清單載入失敗：{C.short(e)}")
        self.msg("")
        self._end()

    def apply_hold(self, code=None):
        for c in ([code] if code else list(self.rows)):
            r = self.rows.get(c)
            if r is None:
                continue
            if c in self.foreign:
                r[C.FOREIGN_COL] = self.foreign[c]
            if c in self.big:
                r[C.BIG_COL] = self.big[c]

    def recalc_mrev_up(self):
        self.mrev_up = {}
        months = sorted(self.mrev_hist)
        if not months:
            return
        last = months[-1]
        seq = [C.ym_shift(last, -k) for k in range(C.MREV_MA + 2, -1, -1)]
        for code in self.mrev_hist[last]:
            vals = []
            for m in seq:
                v = self.mrev_hist.get(m, {}).get(code)
                if v is None:
                    vals = []
                else:
                    vals.append(v)
            self.mrev_up[code] = C.rising_count(vals, C.MREV_MA)

    # ------------------------------------------------------------ 本益比
    @staticmethod
    def ttm_eps(r):
        v = r.get("近四季EPS(元)")
        if v is not None:
            return v
        q = (r.get("_q") or [])[:4]
        if len(q) == 4:
            eps = [x.get("EPS(元)") for x in q]
            ni = [x.get("稅後淨利(億元)") for x in q]
            miss = [i for i, e in enumerate(eps) if e is None]
            if not miss:
                return sum(eps)
            if len(miss) == 1 and all(n is not None for n in ni):
                ok = [i for i in range(4) if i not in miss]
                sn = sum(ni[i] for i in ok)
                if sn > 0:
                    return sum(eps[i] for i in ok) + ni[miss[0]] * (sum(eps[i] for i in ok) / sn)
        if str(r.get("財報季度") or "").endswith("Q4"):
            return r.get("今年累計EPS(元)")
        return None

    @staticmethod
    def calc_pe(r):
        px, eps = r.get("收盤價"), Engine.ttm_eps(r)
        try:
            r[C.PE_COL] = round(float(px) / eps, 2) if px and eps and eps > 0 else None
        except (TypeError, ValueError):
            r[C.PE_COL] = None

    # ------------------------------------------------------------ 掃描財報
    def start_scan(self, only=None, force=False, speed="標準（2 條連線）", mode="自動判斷", method=DEFAULT_METHOD, filters=None):
        only = [c for c in (only or []) if c]
        codes = only or sorted(self.universe)
        if not codes:
            return False, "股票清單還沒載入。請先確認網路，或在「只掃這些代號」輸入代號。"
        today = date.today()
        todo = []
        for c in codes:
            mkt = (self.universe.get(c) or [None, "上市"])[1]
            if not force:
                r = self.rows.get(c)
                if r and r.get("財報季度") and r.get("_v") == 4:
                    continue
                nd = self.nodata.get(c)
                if nd and (today - date.fromisoformat(nd)).days < C.NODATA_DAYS:
                    continue
            todo.append((c, mkt))
        self._chain_codes = set(only) if only else None
        self._chain_filters = filters or {}
        if not todo:                                        # 財報都有快取 → 直接更新均線
            ok = self.start_ma(filters=self._chain_filters, codes=self._chain_codes, force=force, speed=speed)
            return ok, ("財報已有快取，改為更新均線。" if ok else "忙碌中或沒有需要更新的項目。")
        if not self._begin("scan"):
            return False, "已有工作進行中。"
        workers, delay = SPEEDS.get(speed, SPEEDS["標準（2 條連線）"])
        self.job["total"] = len(todo)
        self._chain_ma, self._force, self._speed = True, force, speed
        threading.Thread(target=self._scan_work, args=(todo, MODES.get(mode, "auto"), method, workers, delay), daemon=True).start()
        return True, f"開始掃描 {len(todo)} 檔"

    def _scan_work(self, todo, mode, pref, workers, delay):
        try:
            self.msg("測試 Yahoo 連線（台積電 2330）…")
            method, fails = C.pick_method(pref)
            if not method:
                self.warn("無法從 Yahoo 取得資料，所以沒有開始掃描：\n\n" + "\n".join(fails or [])
                          + "\n\n請按「連線診斷」取得完整報告。常見原因：Yahoo 暫時限流（等 30～60 分鐘或換網路）、網路被擋。")
                self._chain_ma = False
                return
            self.msg(f"連線測試成功，使用「{C.METHOD_NAME[method]}」開始抓取…")

            def one(item):
                code, mkt = item
                for attempt in range(3):
                    if self.stop_ev.is_set():
                        return code, "skip", None
                    wait = self.backoff[0] - time.time()
                    if wait > 0:
                        self.msg(f"Yahoo 限流中，暫停約 {int(wait)} 秒後自動繼續…")
                        C.nap(self.stop_ev, min(wait, 120))
                    try:
                        fr, sym = C.fetch_frames(code, mkt, method)
                        time.sleep(delay)
                        if fr is None:
                            if C.has_price(code, mkt):
                                return code, "nodata", None
                            return code, "err", "Yahoo 查無此代號（沒有股價也沒有財報），或連線被擋"
                        return code, "ok", C.analyze(fr, mode)
                    except C.RateLimited:
                        self.backoff[0] = time.time() + 45 * (attempt + 1)
                    except C.NoData:
                        return code, "nodata", None
                    except Exception as e:
                        return code, "err", C.short(e, 100)
                return code, "ratelimit", None
            streak = 0
            with ThreadPoolExecutor(max_workers=workers) as ex:
                for code, st, res in ex.map(one, todo):
                    if st == "ratelimit":
                        streak += 1
                        if streak >= 3 and not self.stop_ev.is_set():
                            self.stop_ev.set()
                            self.warn("Yahoo 持續限流（Too Many Requests）。已停止並保留已抓的資料；請等 30～60 分鐘（或換網路）後再按「掃描」，會從中斷處繼續。")
                        continue
                    streak = 0
                    self._apply_scan_result(code, st, res)
                    if time.time() - self.last_save > 30:
                        self.save()
        except Exception as e:
            self.warn(f"掃描發生錯誤：{C.short(e)}")
        finally:
            j = self.job
            if not self.stop_ev.is_set() and not j["warns"] and (j["err"] or j["nodata"]):
                top = sorted(j["reasons"].items(), key=lambda kv: -kv[1])[:3]
                self.warn(f"財報掃描完成：有資料 {j['ok']} 檔、Yahoo 無財報 {j['nodata']} 檔、錯誤 {j['err']} 檔。"
                          + ("\n常見錯誤：\n" + "\n".join(f"  {n} 檔：{r}" for r, n in top) if top else ""))
            chain = self._chain_ma and not self.stop_ev.is_set() and not any("持續限流" in w or "沒有開始掃描" in w for w in j["warns"])
            with self.lock:
                j["running"] = False
            self._end()
            if chain:
                self._chain_ma = False
                self.start_ma(filters=self._chain_filters, codes=self._chain_codes, force=self._force, speed=self._speed, keep_warns=True)

    def _apply_scan_result(self, code, st, res):
        j = self.job
        j["done"] += 1
        if st == "ok":
            r = self.rows.setdefault(code, {k: None for k in C.COLS})
            r.update({k: v for k, v in res.items() if k not in C.KEEP_COLS})
            r["代號"] = code
            if code in self.mrev:
                r["月營收年增率%"] = self.mrev[code]
            self.apply_hold(code)
            u = self.universe.get(code)
            if u and not r.get("名稱"):
                r["名稱"], r["市場"] = u[0], u[1]
                if u[2] is not None:
                    r["收盤價"], r["成交量(張)"] = u[2], u[3]
            self.nodata.pop(code, None)
            j["ok"] += 1
        elif st == "nodata":
            self.nodata[code] = date.today().isoformat()
            j["nodata"] += 1
        elif st == "err":
            j["err"] += 1
            j["reasons"][res] = j["reasons"].get(res, 0) + 1
        self.bump()

    # ------------------------------------------------------------ 更新均線
    def ma_targets(self, f, codes=None, force=False):
        today = date.today().isoformat()
        f = self._prepare(f or {})
        need_up3 = bool(f.get("up3"))
        return [r for r in self.rows.values() if self.passes(r, f, True)
                and (codes is None or r.get("代號") in codes)
                and (force or r.get("_ma_upd") != today or r.get("_hclose") is None or r.get("5日均線") is None
                     or r.get("日漲幅%") is None or r.get("連漲天數") is None or (need_up3 and r.get("_up3") is None))]

    def start_ma(self, filters=None, codes=None, force=False, speed="標準（2 條連線）", keep_warns=False):
        targets = self.ma_targets(filters or {}, codes, force)
        if not targets:
            return False
        if not self._begin("ma", keep_warns):
            return False
        workers, delay = SPEEDS.get(speed, SPEEDS["標準（2 條連線）"])
        self.job["total"] = len(targets)
        items = [(r["代號"], r.get("市場") or "上市") for r in targets]
        threading.Thread(target=self._ma_work, args=(items, workers, delay), daemon=True).start()
        return True

    def _ma_work(self, items, workers, delay):
        today = date.today().isoformat()
        self.msg("下載股價計算均線…")

        def one(item):
            code, mkt = item
            for attempt in range(3):
                if self.stop_ev.is_set():
                    return code, "skip", None
                wait = self.backoff[0] - time.time()
                if wait > 0:
                    self.msg(f"Yahoo 限流中，暫停約 {int(wait)} 秒後自動繼續…")
                    C.nap(self.stop_ev, min(wait, 120))
                try:
                    bars = C.fetch_bars_quick(code, mkt)
                    time.sleep(delay)
                    closes = [b[4] for b in bars]
                    vals = {f"{p}日均線": (round(sum(closes[-p:]) / p, 2) if len(closes) >= p else None) for p in C.MA_PERIODS}
                    vals.update({"_hclose": closes[-1], "_ma_date": bars[-1][0], "_ma_upd": today})
                    vals["日漲幅%"] = round((closes[-1] / closes[-2] - 1) * 100, 2) if len(closes) >= 2 and closes[-2] else None
                    vals["週漲幅%"] = round((closes[-1] / closes[-6] - 1) * 100, 2) if len(closes) >= 6 and closes[-6] else None
                    n_up = 0
                    for i in range(len(closes) - 1, 0, -1):
                        if closes[i] > closes[i - 1]:
                            n_up += 1
                        else:
                            break
                    vals["連漲天數"] = n_up if len(closes) >= 2 else None
                    vals["_up3"] = (closes[-1] > closes[-2] > closes[-3] > closes[-4]) if len(closes) >= 4 else None
                    return code, "ok", vals
                except C.RateLimited:
                    self.backoff[0] = time.time() + 45 * (attempt + 1)
                except Exception as e:
                    return code, "err", C.short(e, 100)
            return code, "ratelimit", None
        streak = 0
        try:
            with ThreadPoolExecutor(max_workers=workers) as ex:
                for code, st, res in ex.map(one, items):
                    if st == "ratelimit":
                        streak += 1
                        if streak >= 3 and not self.stop_ev.is_set():
                            self.stop_ev.set()
                            self.warn("Yahoo 持續限流，已停止並保留已更新的均線；請等 30～60 分鐘後再更新。")
                        continue
                    streak = 0
                    j = self.job
                    j["done"] += 1
                    if st == "ok" and code in self.rows:
                        self.rows[code].update(res)
                        j["ok"] += 1
                    elif st == "err":
                        j["err"] += 1
                        j["reasons"][res] = j["reasons"].get(res, 0) + 1
                    self.bump()
                    if time.time() - self.last_save > 30:
                        self.save()
        except Exception as e:
            self.warn(f"均線更新發生錯誤：{C.short(e)}")
        j = self.job
        if j["err"] and not j["warns"]:
            top = sorted(j["reasons"].items(), key=lambda kv: -kv[1])[:3]
            self.warn(f"均線更新完成：成功 {j['ok']} 檔、失敗 {j['err']} 檔（失敗的股票勾選均線時會被排除）。\n常見原因：\n"
                      + "\n".join(f"  {n} 檔：{r}" for r, n in top))
        self.msg("")
        self._end()

    # ------------------------------------------------------------ 篩選
    @staticmethod
    def _num(v):
        try:
            if v is None or str(v).strip() == "":
                return None
            return float(str(v).replace(",", "").strip())
        except ValueError:
            return None

    def _search_tokens(self, f):
        return [t.lower() for t in C.split_tokens(f.get("search", ""))]

    def _match_search(self, r, toks):
        code, name = str(r.get("代號") or ""), str(r.get("名稱") or "").lower()
        return any(t == code or t in code or t in name for t in toks)

    def class_codes(self, ex, sid, name):
        key = (ex, sid)
        if key not in self._class_cache:
            codes, note = C.fetch_class_members(ex, sid, name)
            self._class_cache[key] = set(codes)
        return self._class_cache[key]

    def elec_codes(self, name):
        if name not in self._elec_cache:
            codes, note = C.fetch_elec_members(name)
            self._elec_cache[name] = set(codes)
        return self._elec_cache[name]

    def passes(self, r, f, ignore_ma=False):
        toks = f.get("_toks")
        if toks is None:
            toks = f["_toks"] = self._search_tokens(f)
        w = f.get("watch")
        if w is not None and w != "":
            if r.get("代號") not in f["_watch_set"]:
                return False
            if not toks:
                return True
        if toks:
            if not self._match_search(r, toks):
                return False
            if f.get("search_override"):
                return True
        m = f.get("market") or "全部"
        if m != "全部" and r.get("市場") != m:
            return False
        cls = f.get("_class_sets")
        if cls is not None and r.get("代號") not in cls:
            return False
        if f.get("fcf_pos") and not (r.get(C.FCF_Q) is not None and r[C.FCF_Q] > 0):
            return False
        if f.get("eps_pos") and not (r.get("今年累計EPS(元)") is not None and r["今年累計EPS(元)"] > 0):
            return False
        if f.get("quick"):
            for col, th in C.QUICK_SPEC:
                x = r.get(col)
                if x is None or x < th:
                    return False
        nums = f.get("nums") or {}
        for label, col, op in C.FSPEC:
            v = self._num(nums.get(label))
            if v is None:
                continue
            x = r.get(col)
            if x is None or (op == "le" and x > v) or (op == "ge" and x < v):
                return False
        n_up = int(f.get("mrev_up") or 0)
        if n_up and (self.mrev_up.get(r.get("代號")) or 0) < n_up:
            return False
        if f.get("opm_up") or f.get("gpm_up"):
            qp = int(f.get("q_ma") or 2)
            if f.get("opm_up") and not C.margin_rising(r, 2, qp):
                return False
            if f.get("gpm_up") and not C.margin_rising(r, 1, qp):
                return False
        if not ignore_ma:
            for p in (f.get("ma") or []):
                ma, c = r.get(f"{p}日均線"), r.get("_hclose")
                if ma is None or c is None or c < ma:
                    return False
            if f.get("bull"):
                m4 = [r.get(f"{p}日均線") for p in C.MA_PERIODS]
                if None in m4 or not (m4[0] > m4[1] > m4[2] > m4[3]):
                    return False
            if f.get("up3") and r.get("_up3") is not True:
                return False
        return True

    def _prepare(self, f):
        """把需要額外資料的條件（自選股、產業別）先轉成集合。"""
        f = dict(f or {})
        f["_toks"] = self._search_tokens(f)
        w = f.get("watch")
        if w is not None and w != "":
            f["_watch_set"] = set(self.watch_lists[int(w)])
        sets = []
        cl = f.get("cls") or {}
        picked = [(ex, cl[ex]) for ex in ("TAI", "TWO") if cl.get(ex) not in (None, "")]
        if picked:
            u = set()
            for ex, sid in picked:
                name = next((n for n, s in self.class_index[ex] if str(s) == str(sid)), "")
                u |= self.class_codes(ex, int(sid), name)
            sets.append(u)
        if f.get("elec"):
            sets.append(self.elec_codes(f["elec"]))
        if sets:
            f["_class_sets"] = set.intersection(*sets)
        return f

    def query(self, f, sort_col=None, sort_desc=False, offset=0, limit=200):
        f = self._prepare(f)
        for r in self.rows.values():
            self.calc_pe(r)
        out = sorted((r for r in self.rows.values() if self.passes(r, f)), key=lambda r: r["代號"])
        if sort_col:
            has = sorted([r for r in out if r.get(sort_col) not in (None, "")], key=lambda r: r[sort_col], reverse=bool(sort_desc))
            out = has + [r for r in out if r.get(sort_col) in (None, "")]
        total = len(out)
        mon = {a["code"] for a in self.alerts if a["status"] == "監控中"}
        page = [{**{c: r.get(c) for c in C.COLS}, "_alert": r["代號"] in mon} for r in out[offset:offset + limit]]
        return {"total": total, "rows": page, "ver": self._ver}

    def need_ma_for(self, f):
        """目前篩選條件是否用到均線類資料，而符合其他條件的股票還沒有。"""
        f = self._prepare(f)
        nums = f.get("nums") or {}
        need = any(self._num(nums.get(k)) is not None for k in ("日漲幅% ≥", "週漲幅% ≥", "連漲天數 ≥")) \
            or bool(f.get("ma")) or f.get("bull") or f.get("up3")
        if not need:
            return 0
        return sum(1 for r in self.rows.values() if self.passes(r, f, True)
                   and (r.get("_hclose") is None or r.get("日漲幅%") is None or r.get("連漲天數") is None
                        or (f.get("up3") and r.get("_up3") is None)))

    def export_csv(self, f, sort_col=None, sort_desc=False):
        res = self.query(f, sort_col, sort_desc, 0, 10 ** 6)
        buf = io.StringIO()
        w = csv.writer(buf)
        w.writerow(C.COLS)
        for r in res["rows"]:
            w.writerow(["" if r.get(c) is None else r[c] for c in C.COLS])
        return "\ufeff" + buf.getvalue()

    # ------------------------------------------------------------ 個股
    def detail(self, code):
        r = self.rows.get(code)
        if not r:
            return None
        self.calc_pe(r)
        return {"row": {c: r.get(c) for c in C.COLS}, "q": r.get("_q") or [], "mode": r.get("_mode"),
                "ma_date": r.get("_ma_date"), "mrev_up": self.mrev_up.get(code)}

    def chart(self, code, market, kind="日K"):
        bars, src = C.fetch_history(code, market)
        agg = C.aggregate_bars(bars, kind)
        k, d = C.calc_kd(agg)
        mas = {str(p): C.calc_ma(agg, p) for p, _ in C.MA_LIST} if hasattr(C, "MA_LIST") else {str(p): C.calc_ma(agg, p) for p in C.MA_PERIODS}
        press = None
        pr = C.calc_volume_profile(bars, 120)
        if pr:
            lo, hi, step, prof, _ = pr
            zones = C.find_pressure_zones(lo, step, prof, bars[-1][4])
            press = {"lo": lo, "step": step, "prof": prof, "zones": [{"lo": z["lo"], "hi": z["hi"], "share": z["share"]} for z in zones]}
        return {"src": src, "kind": kind, "bars": agg, "ma": mas, "k": k, "d": d, "press": press}

    def live(self, items):
        return C.fetch_live([(c, m) for c, m in items])

    # ------------------------------------------------------------ 自選股
    def load_watch(self):
        w = self.settings.get("watch") if isinstance(self.settings.get("watch"), dict) else {}
        names = w.get("names") if isinstance(w.get("names"), list) else []
        lists = w.get("lists") if isinstance(w.get("lists"), list) else []
        self.watch_names, self.watch_lists = [], []
        for i in range(C.WATCH_SLOTS):
            n = names[i] if i < len(names) and isinstance(names[i], str) and names[i].strip() else f"自選{i + 1}"
            l = lists[i] if i < len(lists) and isinstance(lists[i], list) else []
            self.watch_names.append(n.strip())
            self.watch_lists.append([str(c) for c in l])
        sel = w.get("sel")
        self.watch_sel = sel if isinstance(sel, int) and not isinstance(sel, bool) and 0 <= sel < C.WATCH_SLOTS else 0

    def watch_info(self):
        return {"names": self.watch_names, "lists": self.watch_lists, "sel": self.watch_sel}

    def watch_edit(self, op, slot, codes=None, name=None):
        slot = max(0, min(C.WATCH_SLOTS - 1, int(slot)))
        lst = self.watch_lists[slot]
        if op == "add":
            lst.extend(c for c in (codes or []) if c not in lst)
            lst.sort()
        elif op == "remove":
            s = set(codes or [])
            self.watch_lists[slot] = [c for c in lst if c not in s]
        elif op == "clear":
            self.watch_lists[slot] = []
        elif op == "rename" and name and name.strip():
            self.watch_names[slot] = name.strip()[:20]
        elif op == "select":
            self.watch_sel = slot
        self.save_settings()

    # ------------------------------------------------------------ 到價警告
    def alert_add(self, code, price, cond):
        code = str(code).strip()
        r = self.rows.get(code) or {}
        u = self.universe.get(code)
        if not (r or u):
            return False, f"找不到代號 {code}（請先載入股票清單）"
        if cond not in (">=", "<="):
            return False, "條件錯誤"
        self.alerts.append({"code": code, "name": r.get("名稱") or (u[0] if u else ""), "market": r.get("市場") or (u[1] if u else "上市"),
                            "price": float(price), "cond": cond, "status": "監控中", "last": None, "wait": False})
        C.save_alerts(self.alerts)
        self.bump()
        return True, "已加入"

    def alert_delete(self, idx):
        if 0 <= idx < len(self.alerts):
            self.alerts.pop(idx)
            C.save_alerts(self.alerts)
            self.bump()

    def alert_rearm(self, idx):
        if 0 <= idx < len(self.alerts):
            self.alerts[idx].update(status="監控中", wait=False)
            C.save_alerts(self.alerts)
            self.bump()

    def _alert_loop(self):
        while True:
            time.sleep(C.ALERT_POLL_SEC)
            try:
                act = [a for a in self.alerts if a["status"] == "監控中"]
                if not act:
                    continue
                box = {}
                for code, mkt in {(a["code"], a["market"]) for a in act}:
                    try:
                        box[code] = C.fetch_quote(code, mkt)
                    except Exception:
                        box[code] = None
                for a in self.alerts:
                    qt = box.get(a["code"])
                    if not qt or a["status"] != "監控中":
                        continue
                    px = qt[0]
                    a["last"] = px
                    sat = (a["cond"] == ">=" and px >= a["price"]) or (a["cond"] == "<=" and px <= a["price"])
                    if a.get("wait"):
                        if not sat:
                            a["wait"] = False
                    elif sat:
                        a["wait"] = True
                        self.alert_seq += 1
                        self.alert_events.append({"seq": self.alert_seq, "code": a["code"], "name": a["name"],
                                                  "price": px, "target": a["price"], "cond": a["cond"]})
                        del self.alert_events[:-50]
                C.save_alerts(self.alerts)
            except Exception:
                pass

    # ------------------------------------------------------------ 診斷
    def diagnose(self):
        lines = []
        C.diagnose(lines.append)
        txt = "\n".join(lines)
        try:
            with open(C.DIAG_FILE, "w", encoding="utf-8") as fh:
                fh.write(txt)
        except OSError:
            pass
        return txt

    def load_class_lists(self):
        try:
            self.class_index = C.load_class_index()
            self.elec_names = C.load_elec_index()
        except Exception:
            pass
