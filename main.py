# -*- coding: utf-8 -*-
"""入口程式：Android（python-for-android webview 啟動器）、Termux、電腦都用這支。
啟動本機伺服器後，Android App 會自動用內建 WebView 開啟 http://127.0.0.1:8765 ；
Termux／電腦則自己用瀏覽器開同一個網址。"""
import os, sys

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)

priv = os.environ.get("ANDROID_PRIVATE")           # Android App 專屬、更新 App 也不會被清掉的資料夾
if priv:
    os.environ.setdefault("TWRADAR_DATA", os.path.join(priv, "twradar_data"))
else:
    os.environ.setdefault("TWRADAR_DATA", os.path.join(os.path.expanduser("~"), ".tw_stock_radar"))

import server

PORT = int(os.environ.get("TWRADAR_PORT", "8765"))

if __name__ == "__main__":
    print(f"台股選股雷達已啟動：請用瀏覽器開啟 http://127.0.0.1:{PORT}")
    server.start(PORT)
