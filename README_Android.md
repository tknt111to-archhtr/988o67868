# 台股選股雷達 Android 版

原本的 tkinter 桌面程式（main.py，5,480 行）無法直接在 Android 執行，所以拆成：
- `core.py`：從原程式原封不動抽出的資料抓取與財報計算（Yahoo／證交所／櫃買／MOPS／集保）
- `engine.py`：掃描、均線更新、篩選、自選股、到價警告（原 App 類別的邏輯，去掉 tkinter）
- `server.py` + `web/index.html`：本機伺服器＋手機版介面（只用 Python 標準函式庫）

## 方式 A：Termux（最快，今天就能用）
1. 安裝 F-Droid 版 Termux，把本資料夾放到手機。
2. `sh termux/start.sh`
3. Chrome 開 http://127.0.0.1:8765 → 選單「加到主畫面」。

## 方式 B：編譯 APK（GitHub Actions，不用裝 Android Studio）
1. 把本資料夾上傳成一個 GitHub 儲存庫。
2. Actions → Build Android APK → Run workflow（首次約 20～40 分鐘）。
3. 完成後下載 Artifact `twradar-apk`，傳到手機安裝（需允許安裝未知來源）。

## 已知限制
- 手機上用「直連 Yahoo」，不使用 yfinance（需要 pandas，手機上難安裝）。
- 到價警告只在 App 開著時監控；鎖屏或被系統關閉就不會響。
- Android 的 Python 沒有系統憑證庫，所以預設不驗證 SSL 憑證（只讀公開行情，不傳送任何帳密）。
