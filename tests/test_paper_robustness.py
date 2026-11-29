"""模拟盘的异常情况：停机、成交失败、并发运行、账本自洽、各个命令。用法：python tests/test_paper_robustness.py"""
import io, os, sys, contextlib, subprocess, fcntl, tempfile
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'live')); sys.path.insert(0, HERE)
import paper
from mock_fapi import Market, serve, SYMBOLS, HOUR

DAY = 24 * HOUR
H0 = 1767225600000
mk = Market(H0, 70, seed=3, tight=False)
srv, base = serve(mk)
TMP = tempfile.mkdtemp()
DB = os.path.join(TMP, 'paper_robust.db')
for f in (DB, DB + '-wal', DB + '-shm', DB + '.lock'):
    if os.path.exists(f): os.remove(f)

def P(*argv, now):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = paper.main(list(argv) + ['--db', DB, '--rest-base', base, '--now', str(now)])
    return rc, buf.getvalue()

START = H0 + 21 * DAY
print(P('init', now=START - 5 * HOUR)[1].strip())
print('第二次 init：', P('init', now=START - 4 * HOUR)[1].strip().splitlines()[0])
print('开始前 run：', P('run', now=START - 2 * HOUR)[1].strip())

# 第 1-4 天正常
t = START + 10_000
for _ in range(4 * 24):
    rc, out = P('run', now=t); assert rc == 0, out; t += HOUR
# 第 5 天：SOL 的挂单簿 01:00、02:00 取不到 → 03:00 才成交
D5 = START + 4 * DAY
mk.fail[('depth', None)] = D5 + 2 * HOUR + 30_000
for _ in range(5):
    rc, out = P('run', now=t); print(' ', rc, out.strip()[:160]); t += HOUR
for _ in range(19):
    rc, out = P('run', now=t); t += HOUR
# 第 6 天：挂单簿接口坏掉 23 小时 → 当天的换仓错过
D6 = START + 5 * DAY
mk.fail[('depth', None)] = D6 + 23 * HOUR
for _ in range(24):
    rc, out = P('run', now=t); t += HOUR
print('第 6 天之后：', out.strip()[:200])
# 第 7-8 天：服务器关机 30 小时，然后开机
t += 30 * HOUR
rc, out = P('run', now=t); print('关机 30 小时后第一次 run：', rc, out.strip())
assert rc == 0 and '错过了这次换仓' in out and '比计划晚' in out
t += HOUR
for _ in range(5 * 24):
    rc, out = P('run', now=t); assert rc == 0, out; t += HOUR

db = paper.open_db(DB, readonly=True)
cfg = paper.get_cfg(db)
st = dict(db.execute('SELECT status, COUNT(*) FROM decisions GROUP BY status').fetchall())
print('\n决定状态：', st)
assert st.get('missed') == 2 and st.get('decided', 0) == 0, st
for d, k, st, note in db.execute("SELECT day, tranche, status, note FROM decisions WHERE status!='filled'"):
    print('  ', paper.fmt_ms(d, False), 'ABC'[k], st, note)
late = db.execute('SELECT day, MAX(delay_s) FROM trades GROUP BY day HAVING MAX(delay_s) > 60').fetchall()
print('晚成交：', late)
assert len(late) == 2

# 账本自洽：用现金流的办法独立算一遍每份的钱
for k in range(3):
    cash = cfg['capital'] / 3
    cash -= sum(q * p + f for q, p, f in db.execute('SELECT qty, price, fee FROM trades WHERE tranche=?', (k,)))
    cash += db.execute("SELECT COALESCE(SUM(amount),0) FROM ledger WHERE tranche=? AND kind='funding'", (k,)).fetchone()[0]
    cash += sum(q * m for q, m in db.execute('SELECT qty, mark_px FROM positions WHERE tranche=?', (k,)))
    E = paper.equity(db, cfg, k)
    print(f'份 {"ABC"[k]}：账本 {E:.6f}  现金流 {cash:.6f}  差 {E - cash:.2e}')
    assert abs(E - cash) < 1e-6
# 资金费：每一笔都按结算那一刻的持仓算
bad = 0
for ts, k, per, sym, amt in db.execute("SELECT ts, tranche, period_day, symbol, amount FROM ledger WHERE kind='funding'"):
    fa = db.execute("SELECT MAX(filled_at) FROM decisions WHERE tranche=? AND status='filled' AND filled_at <= ?", (k, ts)).fetchone()[0]
    per2 = db.execute('SELECT day FROM decisions WHERE filled_at=? AND tranche=?', (fa, k)).fetchone()[0]
    bad += per != per2
print('资金费归属错的：', bad, '；资金费笔数', db.execute("SELECT COUNT(*) FROM ledger WHERE kind='funding'").fetchone()[0])
assert bad == 0
# 持仓的币都在当前这次的决定里
for k in range(3):
    per = paper.current_period(db, k)
    l, s = db.execute('SELECT longs, shorts FROM decisions WHERE day=?', (per,)).fetchone()
    pos = {sym: q for sym, q in db.execute('SELECT symbol, qty FROM positions WHERE tranche=?', (k,))}
    assert {x for x in pos if pos[x] > 0} == set(l.split(',')) and {x for x in pos if pos[x] < 0} == set(s.split(',')), k
    notional = [abs(q) * db.execute('SELECT mark_px FROM positions WHERE tranche=? AND symbol=?', (k, x)).fetchone()[0] for x, q in pos.items()]
n_daily, n_days = db.execute('SELECT COUNT(*), COUNT(DISTINCT day) FROM daily').fetchone()
print('持仓和决定一致；每日净值', n_daily, '行，', n_days, '天')
assert n_daily == 3 * n_days
db.close()

# 并发：拿着锁的时候再 run 一次
lk = open(DB + '.lock', 'w'); fcntl.flock(lk, fcntl.LOCK_EX)
msg = P('run', now=t)[1].strip(); print('并发：', msg); lk.close()
assert '上一次运行还没结束' in msg

# 命令行（子进程）
env = dict(os.environ)
for cmd in (['status'], ['signal'], ['signal', '--day', '2026-02-01'], ['export', '--out', os.path.join(TMP, 'export')], ['check']):
    r = subprocess.run([sys.executable, os.path.join(HERE, '..', 'live', 'paper.py')] + cmd + ['--db', DB, '--rest-base', base, '--now', str(t)],
                       capture_output=True, text=True)
    print(f'\n$ paper.py {" ".join(cmd)}  (rc={r.returncode})\n' + r.stdout[-3500:] + r.stderr[-2000:])
    assert r.returncode == 0, cmd
files = sorted(os.listdir(os.path.join(TMP, 'export')))
print(files)
assert files == ['daily.csv', 'decisions.csv', 'funding_rates.csv', 'ledger.csv', 'periods.csv', 'signals.csv', 'trades.csv']

# 本金必须大于 0
for bad_cap in ('0', '-5', 'nan'):
    rc, out = P('init', '--capital', bad_cap, '--db', os.path.join(TMP, f'bad{bad_cap}.db'), now=t)
    assert rc == 1 and '大于 0' in out, (bad_cap, out)

# 某一份的钱亏光以后：只平仓，不再开新仓
db = paper.open_db(DB)
k_next = ((t // DAY + 1) * DAY // DAY) % 3          # 明天轮到的那一份
db.execute('INSERT INTO ledger VALUES (?,?,?,?,?,?)', (t, k_next, paper.current_period(db, k_next), 'price', 'TEST', -1e9))
db.close()
for _ in range(26):
    rc, out = P('run', now=t); t += HOUR
db = paper.open_db(DB, readonly=True)
n_pos = db.execute('SELECT COUNT(*) FROM positions WHERE tranche=?', (k_next,)).fetchone()[0]
note = db.execute("SELECT note FROM decisions WHERE tranche=? AND status='filled' ORDER BY day DESC LIMIT 1", (k_next,)).fetchone()[0]
print('亏光那一份：持仓', n_pos, '个；', note)
assert n_pos == 0 and '亏光' in note
assert db.execute('SELECT COUNT(*) FROM positions WHERE tranche!=?', (k_next,)).fetchone()[0] == 16, '其他两份不受影响'
print('全部通过')
