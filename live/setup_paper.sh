#!/usr/bin/env bash
# 一键部署模拟盘（和行情记录器在同一台服务器、同一个目录，两者互不影响）
# 用法：把 paper.py 和本脚本上传到服务器的 ~/qr_live，然后运行：
#     bash ~/qr_live/setup_paper.sh            # 本金默认 100000 USDT（纸面上的钱）
#     bash ~/qr_live/setup_paper.sh 50000      # 想换个本金
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="$HOME/qr_live"
DB="$APP_DIR/data/paper.db"
CAPITAL="${1:-100000}"
SERVICE=qr-paper

PY="$APP_DIR/venv/bin/python"
[ -x "$PY" ] || PY="$(command -v python3)"

echo "==> 1/4 复制程序到 $APP_DIR"
mkdir -p "$APP_DIR/data"
if [ "$SRC_DIR" != "$APP_DIR" ]; then
    cp "$SRC_DIR/paper.py" "$APP_DIR/paper.py"
fi

echo "==> 2/4 检查能否访问币安的公开接口"
if ! "$PY" "$APP_DIR/paper.py" check --db "$DB"; then
    echo
    echo "检查没通过，定时任务没有安装。把上面的输出发给 Claude 看看。"
    exit 1
fi

echo "==> 3/4 建账户"
"$PY" "$APP_DIR/paper.py" init --db "$DB" --capital "$CAPITAL" || echo "（账户已经存在，沿用原来的）"

echo "==> 4/4 安装定时任务：每小时的第 0 分 10 秒（UTC）跑一次"
sudo tee /etc/systemd/system/$SERVICE.service >/dev/null <<EOF
[Unit]
Description=QR paper trading (one hourly run)
After=network-online.target
Wants=network-online.target

[Service]
Type=oneshot
User=$(id -un)
WorkingDirectory=$APP_DIR
Environment=PYTHONUNBUFFERED=1
ExecStart=$PY $APP_DIR/paper.py run --db $DB
TimeoutStartSec=1200
EOF
sudo tee /etc/systemd/system/$SERVICE.timer >/dev/null <<EOF
[Unit]
Description=Run QR paper trading every hour

[Timer]
OnCalendar=*-*-* *:00:10 UTC
AccuracySec=1s
Persistent=true
Unit=$SERVICE.service

[Install]
WantedBy=timers.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable --now $SERVICE.timer
systemctl list-timers $SERVICE.timer --no-pager | head -n 2 || true

cat <<EOF

部署完成。模拟盘会在每小时自动运行一次，不用你管。常用命令：
  看收益和持仓：       $PY $APP_DIR/paper.py status
  看今天的打分：       $PY $APP_DIR/paper.py signal
  看最近几次运行记录：  journalctl -u $SERVICE -n 20 --no-pager
  看下次什么时候运行：  systemctl list-timers $SERVICE.timer
  导出数据：           $PY $APP_DIR/paper.py export
  暂停 / 恢复：        sudo systemctl stop $SERVICE.timer   /   sudo systemctl start $SERVICE.timer
EOF
