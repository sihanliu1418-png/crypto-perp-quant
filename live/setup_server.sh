#!/usr/bin/env bash
# 一键部署实时行情记录器（Ubuntu 22.04 / 24.04）
# 用法：把 recorder.py 和本脚本上传到服务器的同一个目录，然后运行：bash setup_server.sh
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="$HOME/qr_live"
SERVICE=qr-recorder

echo "==> 1/5 安装系统依赖"
sudo apt-get update -y -qq
sudo apt-get install -y -qq python3-venv sqlite3 >/dev/null

echo "==> 2/5 复制程序到 $APP_DIR"
mkdir -p "$APP_DIR/data"
if [ "$SRC_DIR" != "$APP_DIR" ]; then
    cp "$SRC_DIR/recorder.py" "$APP_DIR/recorder.py"
fi

echo "==> 3/5 创建 Python 虚拟环境并安装 websockets"
python3 -m venv "$APP_DIR/venv"
"$APP_DIR/venv/bin/pip" install -q --upgrade pip
"$APP_DIR/venv/bin/pip" install -q "websockets>=13"

echo "==> 4/5 打开时间同步，并检查能否连上币安"
sudo timedatectl set-ntp true || true
if ! "$APP_DIR/venv/bin/python" "$APP_DIR/recorder.py" check; then
    echo
    echo "检查没通过，后台服务没有安装。把上面的输出发给 Claude 看看。"
    exit 1
fi

echo "==> 5/5 安装后台服务（开机自启，崩溃后 10 秒自动重启）"
sudo tee /etc/systemd/system/$SERVICE.service >/dev/null <<EOF
[Unit]
Description=QR Binance USDM futures 1m recorder
After=network-online.target
Wants=network-online.target

[Service]
User=$(id -un)
WorkingDirectory=$APP_DIR
Environment=PYTHONUNBUFFERED=1
ExecStart=$APP_DIR/venv/bin/python $APP_DIR/recorder.py run --db $APP_DIR/data/live.db
Restart=always
RestartSec=10

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now $SERVICE
sleep 5
sudo systemctl --no-pager --lines=0 status $SERVICE | head -n 3 || true

cat <<EOF

部署完成，记录器已在后台运行。常用命令：
  查看记录情况：   $APP_DIR/venv/bin/python $APP_DIR/recorder.py status --db $APP_DIR/data/live.db
  看实时日志：     sudo journalctl -u $SERVICE -f        （Ctrl+C 退出，不影响记录）
  重启 / 停止：    sudo systemctl restart $SERVICE   /   sudo systemctl stop $SERVICE
  生成数据快照：   $APP_DIR/venv/bin/python $APP_DIR/recorder.py snapshot --db $APP_DIR/data/live.db
EOF
