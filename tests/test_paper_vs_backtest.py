"""
把 paper.py 按小时跑一个月（假时钟 + 假币安），再用回测笔记本里的 simulate() 原样算一遍，逐项对账。
用法：python tests/test_paper_vs_backtest.py [tight|real] [seed] [tie]
    tight = 挂单簿无限深、价差为 0（检验算法和回测完全一致）；real = 有价差、按交易所规则取整
"""
import io, os, sys, contextlib, warnings, tempfile
import numpy as np, pandas as pd
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'live')); sys.path.insert(0, HERE)
import paper
from mock_fapi import Market, serve, SYMBOLS, HOUR

mode = sys.argv[1] if len(sys.argv) > 1 else 'tight'
seed = int(sys.argv[2]) if len(sys.argv) > 2 else 0
tie = len(sys.argv) > 3 and sys.argv[3] == 'tie'
DAY = 24 * HOUR
H0 = 1767225600000          # 2026-01-01 00:00 UTC
N_DAYS = 70
mk = Market(H0, N_DAYS, seed=seed, tight=(mode == 'tight'), tie_funding=tie)
srv, base = serve(mk)
DB = os.path.join(tempfile.gettempdir(), f'paper_eq_{mode}_{seed}.db')
for f in (DB, DB + '-wal', DB + '-shm'):
    if os.path.exists(f): os.remove(f)

def P(*argv, now, quiet=True):
    buf = io.StringIO()
    with contextlib.redirect_stdout(buf):
        rc = paper.main(list(argv) + ['--db', DB, '--rest-base', base, '--now', str(now)])
    if not quiet:
        print(buf.getvalue())
    return rc, buf.getvalue()

t_init = H0 + 20 * DAY + 12 * HOUR
print(P('init', '--capital', '30000', now=t_init)[1].strip())
START = H0 + 21 * DAY
END = H0 + 52 * DAY + 5 * HOUR
fails = 0
for t in range(START - HOUR + 10_000, END, HOUR):
    rc, out = P('run', now=t)
    if rc != 0:
        fails += 1
        print('RUN FAIL', out[:300])
print('runs failed:', fails)
assert fails == 0, f'{fails} 次运行失败'

# ---------------- 回测笔记本的算法（从 build_nb4b.py 原样抄过来） ----------------
T = int((END - H0) // HOUR)                       # 到 END 为止已经收盘的小时
ts_all = (H0 // 1000) + np.arange(T) * 3600
A = len(SYMBOLS)
CLOSE = mk.close[:T].copy()
FR = np.full((T, A), np.nan)
for a, s in enumerate(SYMBOLS):
    for t, v, m in mk.funding[s]:
        i = (t // HOUR * HOUR - H0) // HOUR
        if i < T: FR[i, a] = v
C = pd.DataFrame(CLOSE).ffill(limit=24).to_numpy()
LC = np.log(C)
fr0 = np.nan_to_num(FR)
fr_started = np.maximum.accumulate(np.isfinite(FR), axis=0)
cumFR = np.vstack([np.zeros((1, A)), np.cumsum(fr0, axis=0)])
def lag(x, k):
    out = np.full_like(x, np.nan); out[k:] = x[:-k]; return out
def roll(x, k, how, minp=None):
    r = pd.DataFrame(x).rolling(k, min_periods=minp or max(1, k // 2)); return getattr(r, how)().to_numpy()
def cs_rank(x):
    x = np.where(np.isfinite(x), x, np.nan)
    r = pd.DataFrame(x).rank(axis=1).to_numpy()
    n = np.isfinite(x).sum(axis=1, keepdims=True)
    with np.errstate(invalid='ignore', divide='ignore'):
        return ((r - 1) / (n - 1) - 0.5).astype('float32')
fsum = roll(fr0, 24 * 7, 'sum', 1)
if tie:
    fsum = np.round(fsum, 12)   # 资金费大量相同时：回测的滚动求和有浮点噪音，会随机打破平局；paper.py 先取整再排名
RKm = cs_rank(LC - lag(LC, 24 * 14)); RKf = cs_rank(np.where(fr_started, fsum, np.nan))
with warnings.catch_warnings():
    warnings.simplefilter('ignore', RuntimeWarning)
    SIG = np.nanmean(np.stack([RKm.astype('float64'), -RKf.astype('float64')], axis=2), axis=2)
K, R, DELAY_H = 4, 3, 1
def simulate(sig, hour=0, R=3, K=4, B=0, offset=0, lo=None, hi=None):
    d = np.flatnonzero(((ts_all + 3600) % 86400) == hour * 3600)
    dt_s = ts_all[d] + 3600
    day = (dt_s - hour * 3600) // 86400
    m = (dt_s >= lo) & (dt_s < hi) & ((day - 0 - offset) % R == 0)
    d, dt_s = d[m], dt_s[m]
    e = d + DELAY_H; x = e + 24 * R
    keep = x < T
    d, dt_s, e, x = d[keep], dt_s[keep], e[keep], x[keep]
    S = sig[d].astype('float64')
    with np.errstate(invalid='ignore', divide='ignore'):
        Rp = C[x] / C[e] - 1
    Rp = np.where(np.isfinite(Rp), Rp, 0.0)
    FUp = cumFR[x + 1] - cumFR[e + 1]
    ok = np.isfinite(S) & np.isfinite(C[e])
    n_ok = ok.sum(1)
    ord_hi = np.argsort(np.where(ok, -S, np.inf), axis=1, kind='stable')
    ord_lo = np.argsort(np.where(ok, S, np.inf), axis=1, kind='stable')
    w = np.zeros(A); n = len(d)
    gross, fund, turn = np.zeros(n), np.zeros(n), np.zeros(n)
    Wm = np.zeros((n, A))
    for i in range(n):
        new = np.zeros(A)
        if n_ok[i] >= 2 * K:
            okr = ok[i]; longs, shorts = [], []
            for a in ord_hi[i]:
                if len(longs) >= K: break
                if okr[a] and a not in longs and a not in shorts: longs.append(a)
            for a in ord_lo[i]:
                if len(shorts) >= K: break
                if okr[a] and a not in shorts and a not in longs: shorts.append(a)
            new[longs] = 1.0 / K; new[shorts] = -1.0 / K
        turn[i] = np.abs(new - w).sum(); w = new; Wm[i] = w
        gross[i] = w @ Rp[i]; fund[i] = -(w @ FUp[i])
    return pd.DataFrame({'gross': gross, 'funding': fund, 'turnover': turn}, index=dt_s * 1000), Wm

# ---------------- 对账 ----------------
db = paper.open_db(DB, readonly=True)
decs = {d: (k, st, l, s) for d, k, st, l, s in db.execute('SELECT day, tranche, status, longs, shorts FROM decisions')}
per = {(p['tranche'], p['day']): p for p in paper.compare_periods(db)}
n_pick = n_pick_bad = n_per = 0
max_err = dict(gross=0, funding=0, turnover=0)
for off in range(3):
    res, Wm = simulate(SIG, offset=off, lo=START // 1000, hi=END // 1000)
    for i, D in enumerate(res.index):
        D = int(D)
        k, st, l, s = decs[D]
        assert k == off and st == 'filled', (D, k, st)
        bl = {SYMBOLS[a] for a in np.flatnonzero(Wm[i] > 0)}; bs = {SYMBOLS[a] for a in np.flatnonzero(Wm[i] < 0)}
        n_pick += 1
        if bl != set(l.split(',')) or bs != set(s.split(',')):
            n_pick_bad += 1
            print('PICK MISMATCH', paper.fmt_ms(D), sorted(bl), l, sorted(bs), s)
        if (k, D) in per:
            n_per += 1
            p = per[(k, D)]
            for key in max_err:
                max_err[key] = max(max_err[key], abs(p[key] - res.loc[D, key]))
print(f'选币一致：{n_pick - n_pick_bad}/{n_pick}；回测公式逐期对账 {n_per} 期，最大误差 {max_err}')
assert n_pick >= 20 and n_pick_bad == 0, '模拟盘选的币和回测不一致'
assert n_per >= 20 and max(max_err.values()) < 1e-6, f'回测公式对账误差太大：{max_err}'

# 模拟盘 vs 回测公式（USDT）
P_ = list(per.values())
S_ = lambda key: sum(p[key] for p in P_)
print('模拟盘 vs 回测公式（USDT）：')
for a, b in [('p_price', 'bt_price'), ('p_funding', 'bt_funding')]:
    print(f'  {a:10s} {S_(a):+10.2f}   {b:10s} {S_(b):+10.2f}   差 {S_(a) - S_(b):+.2f}')
print(f'  p_exec {S_("p_exec"):+.2f}  p_fee {S_("p_fee"):+.2f}  bt_cost {S_("bt_cost"):+.2f}')
# 账本自洽：每份钱 = 本金/3 + 账本之和；daily 表最后一天
cfg = paper.get_cfg(db)
tot = sum(paper.equity(db, cfg, k) for k in range(3))
print('总资金', round(tot, 2))
assert np.isfinite(tot) and tot > 0
# 模拟盘和回测公式的价格部分应该很接近（差别只来自取整和挂单簿）
assert abs(S_('p_price') - S_('bt_price')) < 0.01 * abs(S_('bt_price')) + 50, (S_('p_price'), S_('bt_price'))
if mode == 'tight':
    # 假接口里 K 线价格保留 8 位小数、挂单价格保留 10 位，只会差一点点
    assert abs(S_('p_exec')) < 0.5, f"挂单簿无限深、价差为 0 时，成交价偏差应该几乎是 0：{S_('p_exec')}"
rc, out = P('status', now=END)
assert rc == 0
print(out)
print('全部通过')
