#!/usr/bin/env bash
# 一键部署网页看板（只读：只看模拟盘和行情记录器的数据库，不改任何东西）
# 用法：把 dashboard.py、dashboard.html 和本脚本上传到服务器的 ~/qr_live，然后运行：
#     bash ~/qr_live/setup_dashboard.sh            # 推荐：只允许本机访问，你用 SSH 隧道打开
#     bash ~/qr_live/setup_dashboard.sh public     # 任何地方都能直接打开，但要设密码
set -euo pipefail

SRC_DIR="$(cd "$(dirname "$0")" && pwd)"
APP_DIR="$HOME/qr_live"
MODE="${1:-local}"
PORT=8050
SERVICE=qr-dashboard

PY="$APP_DIR/venv/bin/python"
[ -x "$PY" ] || PY="$(command -v python3)"

echo "==> 1/3 复制程序到 $APP_DIR"
mkdir -p "$APP_DIR/data"
for f in dashboard.py dashboard.html; do
    [ -f "$SRC_DIR/$f" ] || { echo "找不到 $f，它要和本脚本放在同一个文件夹。"; exit 1; }
    [ "$SRC_DIR" = "$APP_DIR" ] || cp "$SRC_DIR/$f" "$APP_DIR/$f"
done
if [ ! -f "$APP_DIR/paper.py" ]; then
    if [ -f "$SRC_DIR/paper.py" ]; then cp "$SRC_DIR/paper.py" "$APP_DIR/paper.py"
    else echo "看板要用到 paper.py（模拟盘程序），先把它也传到 $APP_DIR。"; exit 1; fi
fi

ARGS="--port $PORT"
if [ "$MODE" = "public" ]; then
    echo "==> 2/3 设置看板密码（至少 8 个字符；输入时屏幕上不显示）"
    while true; do
        read -r -s -p "密码：" P1; echo
        read -r -s -p "再输一遍：" P2; echo
        if [ "$P1" != "$P2" ]; then echo "两次不一样，重来。"; continue; fi
        if [ ${#P1} -lt 8 ]; then echo "太短了，至少 8 个字符。"; continue; fi
        break
    done
    umask 077
    printf '%s\n' "$P1" > "$APP_DIR/dashboard_password"
    chmod 600 "$APP_DIR/dashboard_password"
    ARGS="$ARGS --public --password-file $APP_DIR/dashboard_password"
else
    echo "==> 2/3 只允许本机访问（用 SSH 隧道打开，不用设密码、不用开防火墙）"
fi

echo "==> 3/3 安装后台服务（开机自启，崩溃后 5 秒自动重启）"
sudo tee /etc/systemd/system/$SERVICE.service >/dev/null <<EOF
[Unit]
Description=QR paper trading dashboard (read-only)
After=network-online.target

[Service]
User=$(id -un)
WorkingDirectory=$APP_DIR
Environment=PYTHONUNBUFFERED=1
ExecStart=$PY $APP_DIR/dashboard.py $ARGS
Restart=always
RestartSec=5

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload
sudo systemctl enable $SERVICE >/dev/null 2>&1 || true
sudo systemctl restart $SERVICE
sleep 2
if curl -s -o /dev/null -w '%{http_code}' "http://127.0.0.1:$PORT/" | grep -qE '200|401'; then
    echo "看板已经在运行。"
else
    echo "看板好像没起来，看看日志：journalctl -u $SERVICE -n 30 --no-pager"
    exit 1
fi

IP="$(curl -s --max-time 5 https://api.ipify.org || echo '<服务器IP>')"
if [ "$MODE" = "public" ]; then
cat <<EOF

完成。还差一步：去腾讯云控制台，在这台服务器的「防火墙」（或「安全组」）里放行 TCP $PORT 端口。
然后在任何地方的浏览器打开：  http://$IP:$PORT
用户名随便填，密码是刚才设的。
注意：这是 http 不是 https，密码在网络上不加密传输。只看模拟盘问题不大，但别用你在其他地方用过的密码。
EOF
else
cat <<EOF

完成。在你自己电脑的 PowerShell（或终端）里运行下面这行，并且让这个窗口一直开着：
    ssh -N -L $PORT:127.0.0.1:$PORT $(id -un)@$IP
然后用浏览器打开：  http://localhost:$PORT
看完了在那个窗口按 Ctrl+C 关掉隧道就行，看板本身一直在服务器上运行。
EOF
fi
cat <<EOF

常用命令：
  看看板的日志：  journalctl -u $SERVICE -n 30 --no-pager
  重启 / 停止：   sudo systemctl restart $SERVICE   /   sudo systemctl stop $SERVICE
EOF
