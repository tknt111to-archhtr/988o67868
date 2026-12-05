#!/data/data/com.termux/files/usr/bin/sh
# 在 Termux 裡執行：sh termux/start.sh
cd "$(dirname "$0")/.." || exit 1
if ! command -v python >/dev/null 2>&1; then
  echo "第一次使用：安裝 Python…"; pkg update -y && pkg install -y python
fi
termux-wake-lock 2>/dev/null
echo "啟動中… 請用 Chrome 開啟  http://127.0.0.1:8765"
python main.py
