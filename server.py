# -*- coding: utf-8 -*-
"""台股選股雷達 Android 版：本機伺服器（只用 Python 標準函式庫，Android 上不用裝任何套件）。
手機上的 App／瀏覽器透過 http://127.0.0.1:<port> 連到這支程式；資料全部留在手機本機。"""
import json, os, sys, threading, mimetypes, traceback
from http.server import ThreadingHTTPServer, BaseHTTPRequestHandler
from urllib.parse import urlparse, parse_qs

import core as C
from engine import Engine, MODES, SPEEDS, DEFAULT_METHOD

WEB = os.path.join(os.path.dirname(os.path.abspath(__file__)), "web")
ENG = None
_ENG_LOCK = threading.Lock()


def engine():
    global ENG
    with _ENG_LOCK:
        if ENG is None:
            ENG = Engine()
        return ENG


def meta():
    e = engine()
    return {
        "cols": C.COLS, "red_cols": list(C.RED_COLS), "fspec": [[a, b, c] for a, b, c in C.FSPEC],
        "quick_spec": [[a, b] for a, b in C.QUICK_SPEC], "ma_periods": list(C.MA_PERIODS),
        "speeds": list(SPEEDS), "modes": list(MODES), "default_method": DEFAULT_METHOD,
        "methods": ["只用直連 Yahoo", "自動", "只用 yfinance"],
        "classes": e.class_index, "elec": e.elec_names, "watch": e.watch_info(),
        "mrev_up_choices": list(C.MREV_UP_CHOICES), "q_ma_choices": list(C.Q_MA_CHOICES),
        "watch_slots": C.WATCH_SLOTS, "pe_col": C.PE_COL,
    }


class H(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    server_version = "TWRadar/1.0"

    def log_message(self, *a):
        pass

    # ---- 回應工具
    def _send(self, code, body, ctype="application/json; charset=utf-8", extra=None):
        if isinstance(body, (dict, list)):
            body = json.dumps(body, ensure_ascii=False, separators=(",", ":"))
        if isinstance(body, str):
            body = body.encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", ctype)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Cache-Control", "no-store")
        for k, v in (extra or {}).items():
            self.send_header(k, v)
        self.end_headers()
        self.wfile.write(body)

    def _body(self):
        n = int(self.headers.get("Content-Length") or 0)
        if not n:
            return {}
        try:
            return json.loads(self.rfile.read(n).decode("utf-8"))
        except Exception:
            return {}

    # ---- 路由
    def do_GET(self):
        u = urlparse(self.path)
        if u.path.startswith("/api/"):
            return self._api("GET", u.path[5:], parse_qs(u.query), {})
        rel = u.path.lstrip("/") or "index.html"
        fp = os.path.normpath(os.path.join(WEB, rel))
        if not fp.startswith(WEB) or not os.path.isfile(fp):
            return self._send(404, "not found", "text/plain; charset=utf-8")
        ctype = mimetypes.guess_type(fp)[0] or "application/octet-stream"
        if ctype.startswith("text/") or ctype in ("application/javascript", "application/json"):
            ctype += "; charset=utf-8"
        with open(fp, "rb") as fh:
            self._send(200, fh.read(), ctype)

    def do_POST(self):
        u = urlparse(self.path)
        if not u.path.startswith("/api/"):
            return self._send(404, "not found", "text/plain; charset=utf-8")
        self._api("POST", u.path[5:], parse_qs(u.query), self._body())

    def _api(self, method, name, qs, b):
        # 只接受本機來源，避免手機上其他網頁偷打這個 API
        host = (self.headers.get("Host") or "").split(":")[0]
        if host not in ("127.0.0.1", "localhost"):
            return self._send(403, {"error": "forbidden"})
        try:
            e = engine()
            q1 = lambda k, d="": (qs.get(k) or [d])[0]
            if name == "meta":
                return self._send(200, meta())
            if name == "status":
                return self._send(200, e.status())
            if name == "load_universe":
                return self._send(200, {"ok": e.load_universe()})
            if name == "scan":
                ok, msg = e.start_scan(only=C.split_tokens(b.get("only", "")), force=bool(b.get("force")),
                                       speed=b.get("speed") or "標準（2 條連線）", mode=b.get("mode") or "自動判斷",
                                       method=b.get("method") or DEFAULT_METHOD, filters=b.get("filters") or {})
                return self._send(200, {"ok": ok, "msg": msg})
            if name == "ma":
                ok = e.start_ma(filters=b.get("filters") or {}, force=bool(b.get("force")), speed=b.get("speed") or "標準（2 條連線）")
                return self._send(200, {"ok": ok})
            if name == "need_ma":
                return self._send(200, {"n": e.need_ma_for(b.get("filters") or {})})
            if name == "stop":
                e.stop()
                return self._send(200, {"ok": True})
            if name == "query":
                return self._send(200, e.query(b.get("filters") or {}, b.get("sort_col"), b.get("sort_desc"),
                                               int(b.get("offset") or 0), int(b.get("limit") or 200)))
            if name == "export":
                csv_txt = e.export_csv(b.get("filters") or {}, b.get("sort_col"), b.get("sort_desc"))
                return self._send(200, csv_txt, "text/csv; charset=utf-8")
            if name == "detail":
                d = e.detail(q1("code"))
                return self._send(200 if d else 404, d or {"error": "查無此股票"})
            if name == "chart":
                return self._send(200, e.chart(q1("code"), q1("market", "上市"), q1("kind", "日K")))
            if name == "live":
                return self._send(200, e.live([(c, m) for c, m in b.get("items", [])]))
            if name == "watch":
                e.watch_edit(b.get("op"), b.get("slot", 0), b.get("codes"), b.get("name"))
                return self._send(200, e.watch_info())
            if name == "alerts":
                since = int(q1("since", "0") or 0)
                return self._send(200, {"alerts": e.alerts, "events": [x for x in e.alert_events if x["seq"] > since], "seq": e.alert_seq})
            if name == "alert":
                op = b.get("op")
                if op == "add":
                    ok, msg = e.alert_add(b.get("code"), b.get("price"), b.get("cond"))
                    return self._send(200, {"ok": ok, "msg": msg})
                if op == "delete":
                    e.alert_delete(int(b.get("idx")))
                if op == "rearm":
                    e.alert_rearm(int(b.get("idx")))
                return self._send(200, {"ok": True})
            if name == "diag":
                return self._send(200, {"text": e.diagnose()})
            if name == "class_lists":
                e.load_class_lists()
                return self._send(200, {"classes": e.class_index, "elec": e.elec_names})
            if name == "inst":
                from datetime import date as D
                rows, info = C.fetch_inst_detail(b["code"], b.get("market", "上市"),
                                                 D.fromisoformat(b["d1"]), D.fromisoformat(b["d2"]))
                return self._send(200, {"rows": rows, "info": info})
            return self._send(404, {"error": "unknown api"})
        except Exception as ex:
            traceback.print_exc()
            return self._send(500, {"error": C.short(ex, 300)})


def start(port=0, block=True):
    """啟動伺服器；port=0 → 自動挑空閒埠。回傳 (server, port)。"""
    srv = ThreadingHTTPServer(("127.0.0.1", port), H)
    srv.daemon_threads = True
    p = srv.server_address[1]
    threading.Thread(target=engine, daemon=True).start()         # 預先載入快取
    if block:
        srv.serve_forever()
    else:
        threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, p


if __name__ == "__main__":
    port = int(sys.argv[1]) if len(sys.argv) > 1 else 8765
    print(f"台股選股雷達已啟動：請用瀏覽器開啟 http://127.0.0.1:{port}  （Ctrl+C 結束）")
    try:
        start(port)
    except KeyboardInterrupt:
        pass
