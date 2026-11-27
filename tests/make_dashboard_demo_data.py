"""
做一套看板测试数据：模拟盘按小时跑一个月（数据结束在"现在"），再按分钟生成行情记录器的 live.db。
用法：python tests/make_dashboard_demo_data.py OUT_DIR [days_of_paper]
然后：python live/dashboard.py --paper-db OUT_DIR/data/paper.db --live-db OUT_DIR/data/live.db --no-history
（全是合成数据，只用来看界面）
"""
import io, os, sys, time, contextlib
import numpy as np
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'live')); sys.path.insert(0, HERE)
import paper, recorder
from mock_fapi import Market, serve, SYMBOLS, HOUR

out = sys.argv[1]
paper_days = float(sys.argv[2]) if len(sys.argv) > 2 else 12.6
os.makedirs(f'{out}/data', exist_ok=True)
for f in os.listdir(f'{out}/data'):
    os.remove(f'{out}/data/{f}')
DAY = 24 * HOUR
NOW = int(time.time() * 1000) // 60000 * 60000
END_H = NOW // HOUR * HOUR                      # 最近一个整点
START = (NOW - int(paper_days * DAY)) // DAY * DAY
H0 = START - 21 * DAY
n_days = (END_H - H0) // DAY + 2
mk = Market(H0, n_days, seed=11)
srv, base = serve(mk)
DB = f'{out}/data/paper.db'

def P(*argv, now):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = paper.main(list(argv) + ['--db', DB, '--rest-base', base, '--now', str(now)])
    return rc, buf.getvalue()

print(P('init', '--capital', '100000', now=START - 3 * HOUR)[1].strip().splitlines()[0])
for t in range(START + 10_000, NOW, HOUR):
    rc, o = P('run', now=t)
    assert rc == 0, o

# live.db：每分钟的收盘价，在两个整点之间按"布朗桥"插值，整点上的值和小时 K 线完全一样
rng = np.random.default_rng(5)
live = recorder.open_db(f'{out}/data/live.db')
t0 = max(H0 + 15 * DAY, NOW - 40 * DAY)
rows = []
i0, i1 = (t0 - H0) // HOUR, (NOW - H0) // HOUR
for a, s in enumerate(SYMBOLS):
    for i in range(i0, i1 + 1):
        p0 = mk.close[i - 1, a]
        p1 = mk.close[i, a] if i < mk.T else p0
        w = np.cumsum(rng.normal(0, 0.0009, 60))
        b = w - np.arange(1, 61) / 60 * w[-1]                 # 桥：两头都是 0
        path = p0 * np.exp(np.log(p1 / p0) * np.arange(1, 61) / 60 + b)
        for m in range(60):
            ot = H0 + i * HOUR + m * 60000
            if ot + 60000 > NOW:
                break
            c = float(path[m]); o = float(path[m - 1]) if m else float(p0)
            rows.append((s, ot, o, max(o, c), min(o, c), c, 1.0, c, 10, 0.5, c / 2, ot + 59999, ot + 60000, ot + 60300, 'ws', 0))
live.executemany('INSERT OR IGNORE INTO kline_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)', rows)
live.close()
print('paper start', paper.fmt_ms(START), 'now', paper.fmt_ms(NOW), 'live rows', len(rows))
print(P('status', now=NOW)[1][:1500])
