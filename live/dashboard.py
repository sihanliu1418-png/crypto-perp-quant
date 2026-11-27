#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
模拟盘网页看板
==============

在服务器上开一个只读的小网站，用浏览器看：
    - 收益曲线（每分钟更新）：三份合计、A/B/C 各一条、BTC 持有作对照、回测的预期和正常范围、回撤
    - 20 个币的实时价格和 24 小时走势，标出现在做多 / 做空了哪些
    - 持仓、成交记录、每天的打分

数据从哪来（只读，不会改动任何东西）：
    data/paper.db   模拟盘（paper.py）的账本
    data/live.db    行情记录器（recorder.py）每分钟记的价格

用法（在服务器上）：
    python dashboard.py                      # 只允许本机访问，用 SSH 隧道打开（推荐）
    python dashboard.py --public --password-file dashboard_password
                                             # 任何人都能连，但要输密码

只用 Python 自带的库。和 paper.py、dashboard.html 放在同一个文件夹。
"""
import argparse
import base64
import hmac
import json
import math
import os
import sqlite3
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from urllib.parse import parse_qs, urlparse

HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, HERE)
import paper  # noqa: E402  策略设置、对账公式都直接用 paper.py 里的，保证两边一致

SYMBOLS, R, K, NAMES = paper.SYMBOLS, paper.R, paper.K, paper.NAMES
MINUTE, HOUR, DAY = 60_000, paper.HOUR, paper.DAY
RANGES = {'1d': DAY, '7d': 7 * DAY, '30d': 30 * DAY, '90d': 90 * DAY, 'all': None}
FAKE_NOW = None                 # 测试用


def now_ms():
    return FAKE_NOW if FAKE_NOW is not None else time.time_ns() // 1_000_000


def ro(path):
    if not path or not os.path.exists(path):
        return None
    db = sqlite3.connect(f'file:{path}?mode=ro', uri=True, timeout=5)
    return db


# ---------------------------------------------------------------- 价格
class Prices:
    """
    三个来源合在一起用，t = 收盘时刻（毫秒）：
        live.db     行情记录器每分钟的收盘价（最准，但只有记录器开始运行之后的）
        paper.db    模拟盘做决定时存的 1 小时收盘价
        history.db  看板自己从币安补的 1 小时收盘价（记录器开始之前的历史靠它）
    同一时刻几个来源都有的话，优先用 live.db。
    """

    def __init__(self, live, pdb, hist=None):
        self.live = live
        self.hourly = [(db, tbl) for db, tbl in ((pdb, 'prices'), (hist, 'kline_1h')) if db]

    def latest(self, sym):
        best = None
        if self.live:
            r = self.live.execute('SELECT open_time, close FROM kline_1m WHERE symbol=? ORDER BY open_time DESC LIMIT 1',
                                  (sym,)).fetchone()
            if r:
                best = (r[0] + MINUTE, r[1])
        for db, tbl in self.hourly:
            r = db.execute(f'SELECT open_time, close FROM {tbl} WHERE symbol=? ORDER BY open_time DESC LIMIT 1',
                           (sym,)).fetchone()
            if r and (best is None or r[0] + HOUR > best[0]):
                best = (r[0] + HOUR, r[1])
        return best

    def before(self, sym, t):
        """t 时刻（含）之前最后一个价格"""
        best = None
        if self.live:
            r = self.live.execute('SELECT open_time, close FROM kline_1m WHERE symbol=? AND open_time <= ? '
                                  'ORDER BY open_time DESC LIMIT 1', (sym, t - MINUTE)).fetchone()
            if r:
                best = (r[0] + MINUTE, r[1])
        for db, tbl in self.hourly:
            r = db.execute(f'SELECT open_time, close FROM {tbl} WHERE symbol=? AND open_time <= ? '
                           'ORDER BY open_time DESC LIMIT 1', (sym, t - HOUR)).fetchone()
            if r and (best is None or r[0] + HOUR > best[0]):
                best = (r[0] + HOUR, r[1])
        return best[1] if best else None

    def on_grid(self, sym, grid):
        """grid 上每个时刻的价格（缺了就沿用前一个），返回列表"""
        if not grid:
            return []
        pts = {}
        for db, tbl in reversed(self.hourly):               # 先放补的历史，再用模拟盘存的覆盖
            for t, c in db.execute(f'SELECT open_time + ?, close FROM {tbl} WHERE symbol=? AND open_time BETWEEN ? AND ?',
                                   (HOUR, sym, grid[0] - HOUR, grid[-1] - HOUR)):
                pts[t] = c
        if self.live:                                       # 记录器的分钟数据最后放，优先级最高
            if len(grid) > 1 and grid[1] - grid[0] == MINUTE:
                for t, c in self.live.execute('SELECT open_time + ?, close FROM kline_1m WHERE symbol=? AND open_time BETWEEN ? AND ?',
                                              (MINUTE, sym, grid[0] - MINUTE, grid[-1] - MINUTE)):
                    pts[t] = c
            else:                                           # 点比较稀：只取格点上的那几分钟
                want = [t - MINUTE for t in grid]
                for i in range(0, len(want), 900):
                    chunk = want[i:i + 900]
                    q = f'SELECT open_time + {MINUTE}, close FROM kline_1m WHERE symbol=? AND open_time IN ({",".join("?" * len(chunk))})'
                    for t, c in self.live.execute(q, [sym] + chunk):
                        pts[t] = c
        out, last = [], self.before(sym, grid[0] - 1) if grid[0] not in pts else None
        for t in grid:
            v = pts.get(t)
            if v is not None:
                last = v
            out.append(last)
        return out


class HistoryFiller(threading.Thread):
    """后台线程：从币安取 20 个币过去 N 天的 1 小时 K 线，存进 history.db，之后每 30 分钟补一次新的"""

    def __init__(self, path, days):
        super().__init__(daemon=True)
        self.path, self.days = path, days
        self.status = {'ok': None, 'msg': '还没开始'}

    def fill_once(self):
        db = sqlite3.connect(self.path, timeout=30)
        try:
            db.execute('PRAGMA journal_mode=WAL')
            db.execute('CREATE TABLE IF NOT EXISTS kline_1h (symbol TEXT, open_time INTEGER, close REAL, '
                       'PRIMARY KEY (symbol, open_time))')
            now = now_ms()
            n = 0
            for s in SYMBOLS:
                last = db.execute('SELECT MAX(open_time) FROM kline_1h WHERE symbol=?', (s,)).fetchone()[0]
                start = (now - self.days * DAY) // HOUR * HOUR if last is None else last + HOUR
                ser = paper.fetch_hourly(s, start, now, now)
                db.executemany('INSERT OR IGNORE INTO kline_1h VALUES (?,?,?)', [(s, t, c) for t, c in ser.items()])
                db.commit()
                n += len(ser)
            return n
        finally:
            db.close()

    def run(self):
        while True:
            try:
                n = self.fill_once()
                self.status = {'ok': True, 'msg': f'{time.strftime("%H:%M")} 补了 {n} 根 1 小时 K 线'}
            except Exception as ex:
                self.status = {'ok': False, 'msg': f'从币安补历史价格失败：{ex}'[:200]}
                sys.stderr.write(f'{time.strftime("%Y-%m-%d %H:%M:%S")} {self.status["msg"]}\n')
            time.sleep(1800)


# ---------------------------------------------------------------- 资金曲线
def load_book(pdb):
    """把账本里画曲线要用的东西一次读出来"""
    trades = pdb.execute('SELECT ts, tranche, symbol, qty, price, fee FROM trades ORDER BY ts').fetchall()
    funds = pdb.execute("SELECT ts, tranche, amount FROM ledger WHERE kind='funding' ORDER BY ts").fetchall()
    fills = pdb.execute("SELECT tranche, day, filled_at FROM decisions WHERE status='filled' ORDER BY filled_at").fetchall()
    hold = {}
    for k, day, sym, q in pdb.execute('SELECT tranche, period_day, symbol, qty FROM holdings'):
        hold.setdefault((k, day), {})[sym] = q
    return trades, funds, fills, hold


def equity_on_grid(cfg, book, grid, price_of):
    """
    每一份在 grid 每个时刻的钱：
        本金/3 − Σ(买卖花的钱 + 手续费) + Σ 资金费 + Σ 持有数量 × 当时价格
    （这和 paper.py 账本的算法等价，测试里核对过）
    price_of(sym) -> grid 上的价格列表
    """
    E0 = cfg['capital'] / R
    trades, funds, fills, hold = book
    syms = sorted({s for h in hold.values() for s in h})
    px = {s: price_of(s) for s in syms}
    out = [[0.0] * len(grid) for _ in range(R)]
    for k in range(R):
        tk = [x for x in trades if x[1] == k]
        fk = [x for x in funds if x[1] == k]
        pk = [(fa, day) for kk, day, fa in fills if kk == k]
        i_t = i_f = i_p = 0
        cf, cur, fallback = 0.0, {}, {}
        for g, t in enumerate(grid):
            while i_t < len(tk) and tk[i_t][0] <= t:
                _, _, s, q, p, fee = tk[i_t]
                cf -= q * p + fee
                fallback[s] = p
                i_t += 1
            while i_f < len(fk) and fk[i_f][0] <= t:
                cf += fk[i_f][2]
                i_f += 1
            while i_p < len(pk) and pk[i_p][0] <= t:
                cur = hold.get((k, pk[i_p][1]), {})
                i_p += 1
            val = 0.0
            for s, q in cur.items():
                p = px[s][g] if px[s][g] is not None else fallback.get(s, 0.0)
                val += q * p
            out[k][g] = E0 + cf + val
    return out


def make_grid(t0, t1, step):
    t0 = -(-t0 // step) * step
    g = list(range(t0, t1 + 1, step))
    return g


def pick_step(span):
    if span <= DAY + HOUR:
        return MINUTE
    if span <= 7 * DAY + HOUR:
        return 5 * MINUTE
    return max(1, math.ceil(span / 2000 / HOUR)) * HOUR      # 30 天以上：每 1~2 小时一个点


# ---------------------------------------------------------------- 接口
class Api:
    def __init__(self, paper_db, live_db, hist_db=None):
        self.paper_db, self.live_db, self.hist_db = paper_db, live_db, hist_db
        self.cache, self.lock = {}, threading.Lock()
        self.filler = None

    def cached(self, key, ttl, fn):
        with self.lock:
            hit = self.cache.get(key)
            if hit and time.monotonic() - hit[0] < ttl:
                return hit[1]
        val = fn()
        with self.lock:
            self.cache[key] = (time.monotonic(), val)
        return val

    def open(self):
        return ro(self.paper_db), ro(self.live_db), ro(self.hist_db)

    def run(self, fn, *args):
        pdb, live, hist = self.open()
        try:
            return fn(pdb, live, hist, *args)
        finally:
            for db in (pdb, live, hist):
                if db:
                    db.close()

    def last_time(self, pdb, live, hist=None):
        """'现在'用最新的价格时刻（记录器每分钟一条），不超过真实的现在"""
        now = now_ms()
        t = None
        if live:
            r = live.execute("SELECT MAX(open_time) FROM kline_1m WHERE symbol='BTCUSDT'").fetchone()[0]
            if r is not None:
                t = r + MINUTE
        for db, tbl in ((pdb, 'prices'), (hist, 'kline_1h')):
            if db:
                r = db.execute(f"SELECT MAX(open_time) FROM {tbl} WHERE symbol='BTCUSDT'").fetchone()[0]
                if r is not None and (t is None or r + HOUR > t):
                    t = r + HOUR
        return min(now, t) if t else now

    # ---- 曲线
    def equity(self, rng):
        return self.cached(('eq', rng), 20 if rng == '1d' else 60, lambda: self._equity(rng))

    def _equity(self, rng):
        return self.run(self._equity_db, rng)

    def _equity_db(self, pdb, live, hist, rng):
        if not pdb:
            return {'ok': False, 'msg': '还没有模拟盘数据库（data/paper.db）'}
        cfg = paper.get_cfg(pdb)
        start = cfg.get('start_day')
        tnow = self.last_time(pdb, live, hist)
        if start is None or tnow <= start:
            return {'ok': False, 'msg': '模拟盘还没开始'}
        span = RANGES.get(rng)
        t0 = start if span is None else max(start, tnow - span)
        step = pick_step(tnow - t0)
        grid = make_grid(t0, tnow, step)
        if not grid or grid[0] > start and span is None:
            grid = [start] + grid
        if grid[-1] != tnow:
            grid.append(tnow)
        prices = Prices(live, pdb, hist)
        book = load_book(pdb)
        eq = equity_on_grid(cfg, book, grid, lambda s: prices.on_grid(s, grid))
        cap = cfg['capital']
        tot = [sum(eq[k][i] for k in range(R)) for i in range(len(grid))]
        # 回撤：之前的最高点也要算上
        peak = cap
        if grid[0] > start:
            hg = make_grid(start, grid[0], max(HOUR, pick_step(grid[0] - start)))
            if hg:
                he = equity_on_grid(cfg, book, hg, lambda s: prices.on_grid(s, hg))
                peak = max(peak, max(sum(he[k][i] for k in range(R)) for i in range(len(hg))))
        dd = []
        for v in tot:
            peak = max(peak, v)
            dd.append((v / peak - 1) * 100)
        btc0 = prices.before('BTCUSDT', start)
        btc = prices.on_grid('BTCUSDT', grid)
        days = [(t - start) / DAY for t in grid]
        exp = [paper.BT_ANNUAL * d / 365 * 100 for d in days]
        band = [2 * paper.BT_VOL * math.sqrt(max(d, 0) / 365) * 100 for d in days]
        r2 = lambda v: None if v is None else round(v, 4)
        return {
            'ok': True, 'step': step, 'start': start,
            't': [t // 1000 for t in grid],
            'total': [r2((v / cap - 1) * 100) for v in tot],
            'tranches': [[r2((v / (cap / R) - 1) * 100) for v in eq[k]] for k in range(R)],
            'usdt': [round(v, 2) for v in tot],
            'btc': [r2((p / btc0 - 1) * 100) if (p and btc0) else None for p in btc],
            'exp': [r2(v) for v in exp],
            'lo': [r2(e - b) for e, b in zip(exp, band)],
            'hi': [r2(e + b) for e, b in zip(exp, band)],
            'dd': [r2(v) for v in dd],
        }

    # ---- 总览
    def summary(self):
        return self.cached('summary', 10, self._summary)

    def _summary(self):
        return self.run(self._summary_db)

    def _summary_db(self, pdb, live, hist):
        now = now_ms()
        out = {'now': now, 'symbols': SYMBOLS, 'names': list(NAMES)}
        # 行情记录器
        if live:
            r = live.execute("SELECT MAX(open_time) FROM kline_1m WHERE symbol='BTCUSDT'").fetchone()[0]
            r0 = live.execute("SELECT MIN(open_time) FROM kline_1m WHERE symbol='BTCUSDT'").fetchone()[0]
            out['recorder'] = {'ok': r is not None, 'last': None if r is None else r + MINUTE, 'first': r0}
        else:
            out['recorder'] = {'ok': False, 'last': None, 'msg': '没找到行情记录器的数据库（data/live.db）'}
        out['history'] = dict(self.filler.status) if self.filler else {'ok': None, 'msg': '没开'}
        if hist:
            out['history']['first'] = hist.execute("SELECT MIN(open_time) FROM kline_1h WHERE symbol='BTCUSDT'").fetchone()[0]
        prices = Prices(live, pdb, hist)
        tnow = self.last_time(pdb, live, hist)
        # 20 个币：最新价、24 小时涨跌
        coins = []
        for s in SYMBOLS:
            lt = prices.latest(s)
            p0 = prices.before(s, (lt[0] if lt else tnow) - DAY)
            coins.append({'symbol': s, 'price': lt[1] if lt else None, 'at': lt[0] if lt else None,
                          'chg24': (lt[1] / p0 - 1) * 100 if (lt and p0) else None, 'pos': []})
        out['coins'] = coins
        if not pdb:
            out['paper'] = {'ok': False, 'msg': '还没有模拟盘数据库（data/paper.db）。先按说明部署 paper.py。'}
            return out
        cfg = paper.get_cfg(pdb)
        if 'capital' not in cfg:
            out['paper'] = {'ok': False, 'msg': '模拟盘还没建账户'}
            return out
        cap, start = cfg['capital'], cfg['start_day']
        P = {'ok': True, 'capital': cap, 'start': start, 'started': tnow > start}
        r = pdb.execute('SELECT ts, ok, msg FROM runs ORDER BY ts DESC LIMIT 1').fetchone()
        P['last_run'] = {'ts': r[0], 'ok': bool(r[1]), 'msg': r[2]} if r else None
        P['problems'] = [{'ts': ts, 'msg': m} for ts, m in
                         pdb.execute('SELECT ts, msg FROM runs WHERE ok=0 ORDER BY ts DESC LIMIT 5')]
        P['missed'] = [{'day': d, 'tranche': k, 'note': n} for d, k, n in
                       pdb.execute("SELECT day, tranche, note FROM decisions WHERE status='missed' ORDER BY day DESC LIMIT 5")]
        nxt = max(start, (now // DAY + 1) * DAY)
        P['next'] = {'day': nxt, 'tranche': (nxt // DAY) % R}
        book = load_book(pdb)
        grid = [max(start, tnow - DAY), tnow] if tnow > start else [tnow]
        eq = equity_on_grid(cfg, book, grid, lambda s: prices.on_grid(s, grid))
        tranches = []
        for k in range(R):
            n = pdb.execute("SELECT COUNT(*) FROM decisions WHERE tranche=? AND status='filled'", (k,)).fetchone()[0]
            per = paper.current_period(pdb, k)
            pos = []
            for sym, q, m in pdb.execute('SELECT symbol, qty, mark_px FROM positions WHERE tranche=? ORDER BY qty DESC', (k,)):
                lt = prices.latest(sym)
                p_now = lt[1] if lt else m
                p_in = pdb.execute('SELECT close FROM prices WHERE symbol=? AND open_time=?', (sym, per)).fetchone()
                p_in = p_in[0] if p_in else m
                pos.append({'symbol': sym, 'qty': q, 'side': 'long' if q > 0 else 'short', 'p_in': p_in, 'p_now': p_now,
                            'chg': (p_now / p_in - 1) * 100, 'pnl': q * (p_now - p_in), 'notional': abs(q) * p_now})
                c = coins[SYMBOLS.index(sym)]
                c['pos'].append({'tranche': k, 'side': 'long' if q > 0 else 'short', 'notional': abs(q) * p_now})
            tranches.append({'name': NAMES[k], 'equity': eq[k][-1], 'ret': (eq[k][-1] / (cap / R) - 1) * 100,
                             'n_rebal': n, 'period': per, 'positions': pos})
        P['tranches'] = tranches
        tot = sum(t['equity'] for t in tranches)
        tot0 = sum(eq[k][0] for k in range(R))
        P['total'] = {'equity': tot, 'ret': (tot / cap - 1) * 100, 'pnl': tot - cap,
                      'pnl24': tot - tot0, 'ret24': (tot / tot0 - 1) * 100, 'since24': grid[0]}
        # 最大回撤（按小时的曲线）
        if tnow > start:
            hg = make_grid(start, tnow, max(HOUR, pick_step(tnow - start)))
            hg = ([start] if not hg or hg[0] != start else []) + hg + ([tnow] if hg[-1:] != [tnow] else [])
            he = equity_on_grid(cfg, book, hg, lambda s: prices.on_grid(s, hg))
            peak, mdd = cap, 0.0
            for i in range(len(hg)):
                v = sum(he[k][i] for k in range(R))
                peak = max(peak, v)
                mdd = min(mdd, v / peak - 1)
            P['total']['max_dd'] = mdd * 100
        days = max(0.0, (tnow - start) / DAY)
        P['expected'] = {'days': days, 'exp': paper.BT_ANNUAL * days / 365 * 100,
                         'band': 2 * paper.BT_VOL * math.sqrt(days / 365) * 100}
        # 收益拆解：全部（按现在的价格）
        kinds = dict(pdb.execute('SELECT kind, SUM(amount) FROM ledger GROUP BY kind').fetchall())
        fund, exe, fee = kinds.get('funding', 0.0), kinds.get('exec', 0.0), kinds.get('fee', 0.0)
        P['breakdown'] = {'price': tot - cap - fund - exe - fee, 'funding': fund, 'exec': exe, 'fee': fee}
        # 和回测公式对账（已经结束的持仓期）
        per = paper.compare_periods(pdb)
        S = lambda key: sum(p[key] for p in per)
        P['compare'] = {'n': len(per), 'p_price': S('p_price'), 'p_funding': S('p_funding'),
                        'p_cost': S('p_exec') + S('p_fee'), 'bt_price': S('bt_price'),
                        'bt_funding': S('bt_funding'), 'bt_cost': S('bt_cost')} if per else {'n': 0}
        # 成交质量
        tr = pdb.execute('SELECT qty, price, ref_close, mid, bid, ask, levels, short_depth, delay_s FROM trades').fetchall()
        if tr:
            med = lambda v: sorted(v)[len(v) // 2]
            notional = [abs(q) * p for q, p, *_ in tr]
            slip = [(1 if q > 0 else -1) * (p - ref) / ref * 1e4 for q, p, ref, *_ in tr]
            P['quality'] = {'n': len(tr), 'notional': sum(notional), 'slip_med': med(slip),
                            'slip_wavg': sum(s * n for s, n in zip(slip, notional)) / sum(notional),
                            'half_spread': med([(a - b) / 2 / m * 1e4 for _, _, _, m, b, a, *_ in tr]),
                            'thin': sum(t[7] for t in tr), 'max_level': max(t[6] for t in tr),
                            'delay': med([t[8] for t in tr])}
        out['paper'] = P
        return out

    # ---- 小图：20 个币 24 小时
    def spark(self):
        return self.cached('spark', 30, self._spark)

    def _spark(self):
        return self.run(self._spark_db)

    def _spark_db(self, pdb, live, hist):
        tnow = self.last_time(pdb, live, hist)
        step = 10 * MINUTE
        grid = make_grid(tnow - DAY, tnow, step)
        if grid[-1] != tnow:
            grid.append(tnow)
        prices = Prices(live, pdb, hist)
        return {'t': [t // 1000 for t in grid], 'series': {s: prices.on_grid(s, grid) for s in SYMBOLS}}

    # ---- 单个币
    def coin(self, sym, rng):
        if sym not in SYMBOLS:
            return {'ok': False, 'msg': '没有这个币'}
        return self.cached(('coin', sym, rng), 20, lambda: self._coin(sym, rng))

    def _coin(self, sym, rng):
        return self.run(self._coin_db, sym, rng)

    def _coin_db(self, pdb, live, hist, sym, rng):
        tnow = self.last_time(pdb, live, hist)
        span = RANGES.get(rng) or 30 * DAY
        step = pick_step(span)
        grid = make_grid(tnow - span, tnow, step)
        if grid[-1] != tnow:
            grid.append(tnow)
        prices = Prices(live, pdb, hist)
        trades = []
        if pdb:
            for ts, k, q, p, ref in pdb.execute('SELECT ts, tranche, qty, price, ref_close FROM trades WHERE symbol=? AND ts >= ? '
                                                'ORDER BY ts', (sym, grid[0])):
                trades.append({'t': ts // 1000, 'tranche': NAMES[k], 'qty': q, 'price': p, 'ref': ref})
        return {'ok': True, 't': [t // 1000 for t in grid], 'p': prices.on_grid(sym, grid), 'trades': trades}

    # ---- 表格
    def trades(self, limit):
        return self.run(self._trades, limit)

    def _trades(self, pdb, live, hist, limit):
        if not pdb:
            return {'rows': []}
        rows = []
        for ts, day, k, s, q, p, ref, mid, bid, ask, fee, lv, thin, delay in pdb.execute(
                'SELECT ts, day, tranche, symbol, qty, price, ref_close, mid, bid, ask, fee, levels, short_depth, delay_s '
                'FROM trades ORDER BY ts DESC LIMIT ?', (limit,)):
            rows.append({'ts': ts, 'tranche': NAMES[k], 'symbol': s, 'qty': q, 'price': p, 'notional': abs(q) * p,
                         'slip': (1 if q > 0 else -1) * (p - ref) / ref * 1e4, 'fee': fee, 'levels': lv,
                         'thin': bool(thin), 'delay': delay})
        return {'rows': rows}

    def signal(self, day):
        return self.run(self._signal, day)

    def _signal(self, pdb, live, hist, day):
        if not pdb:
            return {'days': [], 'rows': []}
        days = [d for (d,) in pdb.execute('SELECT DISTINCT day FROM signals ORDER BY day DESC LIMIT 30')]
        if not days:
            return {'days': [], 'rows': []}
        d = day if day in days else days[0]
        dec = pdb.execute('SELECT tranche, status FROM decisions WHERE day=?', (d,)).fetchone()
        rows = [dict(zip(['symbol', 'mom', 'fund', 'rank_mom', 'rank_fund', 'score', 'side'], r)) for r in
                pdb.execute('SELECT symbol, mom, fund, rank_mom, rank_fund, score, side FROM signals WHERE day=? '
                            'ORDER BY score DESC', (d,))]
        return {'days': days, 'day': d, 'tranche': NAMES[dec[0]] if dec else None,
                'status': dec[1] if dec else None, 'rows': rows}


# ---------------------------------------------------------------- 网站
def make_handler(api, html_path, password):
    class H(BaseHTTPRequestHandler):
        timeout = 30
        server_version = 'qr-dashboard'
        sys_version = ''

        def log_message(self, fmt, *args):
            pass

        def send(self, code, body, ctype):
            self.send_response(code)
            self.send_header('Content-Type', ctype)
            self.send_header('Content-Length', str(len(body)))
            self.send_header('Cache-Control', 'no-store')
            self.send_header('X-Content-Type-Options', 'nosniff')
            self.send_header('X-Frame-Options', 'DENY')
            self.send_header('Content-Security-Policy',
                             "default-src 'self'; script-src 'self' 'unsafe-inline'; style-src 'self' 'unsafe-inline'; "
                             "img-src 'self' data:; connect-src 'self'")
            self.end_headers()
            self.wfile.write(body)

        def authorized(self):
            if not password:
                return True
            h = self.headers.get('Authorization', '')
            if not h.startswith('Basic '):
                return False
            try:
                _, _, pw = base64.b64decode(h[6:]).decode('utf-8').partition(':')
            except Exception:
                return False
            return hmac.compare_digest(pw.encode(), password.encode())

        def do_GET(self):
            if not self.authorized():
                time.sleep(1)                      # 猜密码慢一点
                self.send_response(401)
                self.send_header('WWW-Authenticate', 'Basic realm="qr-dashboard", charset="UTF-8"')
                self.send_header('Content-Length', '0')
                self.end_headers()
                return
            u = urlparse(self.path)
            q = {k: v[0] for k, v in parse_qs(u.query).items()}
            try:
                if u.path in ('/', '/index.html'):
                    with open(html_path, 'rb') as f:
                        return self.send(200, f.read(), 'text/html; charset=utf-8')
                if u.path == '/api/summary':
                    data = api.summary()
                elif u.path == '/api/equity':
                    data = api.equity(q.get('range', '7d') if q.get('range') in RANGES else '7d')
                elif u.path == '/api/spark':
                    data = api.spark()
                elif u.path == '/api/coin':
                    data = api.coin(q.get('symbol', ''), q.get('range', '1d') if q.get('range') in RANGES else '1d')
                elif u.path == '/api/trades':
                    data = api.trades(min(1000, max(1, int(q.get('limit', '300')))))
                elif u.path == '/api/signal':
                    data = api.signal(int(q['day']) if q.get('day', '').isdigit() else None)
                else:
                    return self.send(404, b'not found', 'text/plain; charset=utf-8')
                body = json.dumps(clean(data), ensure_ascii=False, allow_nan=False, default=str).encode()
                return self.send(200, body, 'application/json; charset=utf-8')
            except Exception as ex:
                sys.stderr.write(f'{time.strftime("%Y-%m-%d %H:%M:%S")} {u.path} 出错：{ex!r}\n')
                body = json.dumps({'ok': False, 'msg': f'服务器出错：{type(ex).__name__}'}, ensure_ascii=False).encode()
                return self.send(500, body, 'application/json; charset=utf-8')

    return H


def clean(x):
    """NaN / 无穷大 → null，浏览器才能解析"""
    if isinstance(x, float):
        return x if math.isfinite(x) else None
    if isinstance(x, dict):
        return {k: clean(v) for k, v in x.items()}
    if isinstance(x, (list, tuple)):
        return [clean(v) for v in x]
    return x


def main(argv=None):
    global FAKE_NOW
    p = argparse.ArgumentParser(description='模拟盘网页看板')
    p.add_argument('--port', type=int, default=8050)
    p.add_argument('--public', action='store_true', help='允许从外网访问（必须设密码）')
    p.add_argument('--password-file', default=None, help='密码文件（一行），--public 时必须有')
    p.add_argument('--paper-db', default=os.path.join(HERE, 'data', 'paper.db'))
    p.add_argument('--live-db', default=os.path.join(HERE, 'data', 'live.db'))
    p.add_argument('--html', default=os.path.join(HERE, 'dashboard.html'))
    p.add_argument('--history-db', default=os.path.join(HERE, 'data', 'history.db'))
    p.add_argument('--history-days', type=int, default=90, help='从币安补多少天的 1 小时价格（看记录器开始之前的历史）')
    p.add_argument('--no-history', action='store_true', help='不从币安补历史价格')
    p.add_argument('--rest-base', default=paper.REST_BASE, help=argparse.SUPPRESS)
    p.add_argument('--now', type=int, default=None, help=argparse.SUPPRESS)     # 测试用
    a = p.parse_args(argv)
    FAKE_NOW = a.now
    paper.REST_BASE = a.rest_base
    paper.FAKE_NOW = a.now
    password = None
    if a.password_file:
        with open(a.password_file, encoding='utf-8') as f:
            password = f.read().strip()
        if len(password) < 8:
            sys.exit('密码至少 8 个字符。')
    if a.public and not password:
        sys.exit('--public 必须配合 --password-file 使用，不然谁都能看。')
    if not os.path.exists(a.html):
        sys.exit(f'找不到网页文件 {a.html}，它要和 dashboard.py 放在同一个文件夹。')
    host = '0.0.0.0' if a.public else '127.0.0.1'
    api = Api(a.paper_db, a.live_db, None if a.no_history else a.history_db)
    if not a.no_history:
        api.filler = HistoryFiller(a.history_db, a.history_days)
        api.filler.start()
    srv = ThreadingHTTPServer((host, a.port), make_handler(api, a.html, password))
    srv.daemon_threads = True
    where = f'http://<服务器IP>:{a.port}（要输密码）' if a.public else f'http://127.0.0.1:{a.port}（只有本机能打开，用 SSH 隧道）'
    print(f'看板已启动：{where}', flush=True)
    try:
        srv.serve_forever()
    except KeyboardInterrupt:
        pass
    return 0


if __name__ == '__main__':
    sys.exit(main())
