ini
[app]
title = 台股選股雷達
package.name = twradar
package.domain = org.twradar
source.dir = .
source.include_exts = py,html,png,json
source.include_patterns = web/*
source.exclude_dirs = .github,termux,android_res,bin,.buildozer
version = 1.0.0
icon.filename = %(source.dir)s/icon.png
presplash.filename = %(source.dir)s/android_res/presplash.png
# 只用 Python 標準函式庫,不需要 pandas/yfinance(手機上通常裝不起來)
requirements = python3
orientation = portrait
fullscreen = 0

# 用 python-for-android 的 webview 啟動器:Python 跑本機伺服器,畫面用 WebView 顯示
p4a.bootstrap = webview
p4a.port = 8765

android.permissions = INTERNET,VIBRATE,WAKE_LOCK
android.api = 34
android.minapi = 24
android.archs = arm64-v8a
android.accept_sdk_license = True
android.build_tools_version = 34.0.0
android.ndk = 25b
# WebView 要連 http://127.0.0.1(本機)→ 需允許明文連線
android.extra_manifest_application_arguments = ./android_res/application_args.xml

[buildozer]
log_level = 2
warn_on_root = 1
