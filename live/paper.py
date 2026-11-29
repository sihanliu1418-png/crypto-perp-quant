#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
币安 USDⓈ-M 永续合约 模拟盘（纸面交易，不动真钱）
================================================

策略：和回测第四部分、稳健性检查里的"文献组合"完全一样
    每天 UTC 0 点（北京时间 8 点）给 20 个币打分：
        分数 = 平均( 过去 14 天涨幅的名次 , 过去 7 天资金费之和的名次 × (−1) )
    分数最高的 4 个做多，最低的 4 个做空，每个占这一份本金的 1/4。
    做完决定等 1 小时（UTC 1 点）再成交，和回测一样。

和回测唯一不同的安排：本金分成 3 份（A、B、C），每天轮流换其中一份，每份每 3 天换一次仓。
    这样不赌"从哪一天开始换"，结果接近回测里 3 个起始日的平均。

模拟得有多真（面试时可以讲）：
    - 只用成交那一刻真实能拿到的数据（币安公开接口，不需要 API key，也不碰你的账户）
    - 成交价：按那一刻真实的挂单簿一档一档"吃"，算出成交均价，而不是直接用收盘价
    - 下单数量按交易所规定的最小单位取整；小于交易所最低金额的单子不下
    - 手续费按吃单 0.05% 收；资金费按每次结算的真实费率 × 当时的标记价格记账
    - 用回测的公式把同一段时间再算一遍，逐项对比"模拟盘 vs 回测"差在哪

用法（在服务器上）：
    python paper.py check      # 测试能不能访问要用到的币安公开接口
    python paper.py init       # 建账户（默认本金 100000 USDT），从下一个 UTC 0 点开始
    python paper.py run        # 把到点该做的事做掉（交给定时任务每小时跑一次）
    python paper.py status     # 看收益、持仓、成交质量、和回测的对比
    python paper.py signal     # 只看今天的打分和会选哪些币，不下单、不写数据库
    python paper.py export     # 导出 CSV，方便下载到本地分析

只用 Python 自带的库，不需要安装别的东西。
"""
import argparse
import calendar
import csv
import fcntl
import json
import math
import os
import sqlite3
import struct
import sys
import time
import traceback
import unicodedata
import urllib.error
import urllib.parse
import urllib.request
from decimal import Decimal, ROUND_DOWN

# ======================= 策略设置（和回测一致，别随便改） =======================
SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'TRXUSDT',
           'AVAXUSDT', 'LINKUSDT', 'DOTUSDT', 'LTCUSDT', 'BCHUSDT', 'ATOMUSDT', 'ETCUSDT', 'XLMUSDT',
           'FILUSDT', 'UNIUSDT', 'NEARUSDT', 'AAVEUSDT']   # 顺序 = 回测里的编号顺序；分数相同时排在前面的优先
K = 4                    # 多空各几个币
R = 3                    # 每份几天换一次仓 = 一共几份
MOM_DAYS = 14            # 动量：看过去几天的涨幅
FUND_DAYS = 7            # 资金费：看过去几天的总和
DELAY_H = 1              # 做决定后几小时成交
FFILL_H = 24             # 某个小时没有价格时，最多往前找几小时
FEE_TAKER = 0.0005       # 吃单手续费（真实收的）
COST_BT = 0.0006         # 回测假设：吃单费 0.05% + 滑点 0.01%
STALE_H = 20             # 服务器停机太久：超过 UTC 0 点 20 小时还没成交，这次换仓就算错过
DEFAULT_CAPITAL = 100_000  # 纸面上的钱；太小的话 BTC 这种按 0.001 个取整，误差会变大
DEPTH_LIMIT = 20         # 看前 20 档挂单
# 回测"后一半"（2024-06 到 2026-10）北京 8 点、3 个起始日的平均，只用来给出"正常范围"做参考
BT_ANNUAL = 0.58         # 一年约 +58%（单利）
BT_VOL = 0.46            # 一年波动约 46%（单个起始日的数，3 份轮换实际会小一点，所以范围偏宽）
# ============================================================================

REST_BASE = 'https://fapi.binance.com'
HERE = os.path.dirname(os.path.abspath(__file__))
DEFAULT_DB = os.path.join(HERE, 'data', 'paper.db')
HOUR = 3_600_000
DAY = 24 * HOUR
NAMES = 'ABC'
FAKE_NOW = None          # 只在测试时用：假装现在是某个时刻
REGION_HINT = ('HTTP 451：服务器所在地区被币安限制（美国、加拿大、荷兰、马来西亚等）。'
               '请换一台日本或其他未受限地区的服务器。')

SCHEMA = """
CREATE TABLE IF NOT EXISTS config (key TEXT PRIMARY KEY, value TEXT);
CREATE TABLE IF NOT EXISTS decisions (
    day           INTEGER PRIMARY KEY,   -- 做决定的时刻（UTC 0 点），毫秒
    tranche       INTEGER NOT NULL,      -- 轮到哪一份：0/1/2 = A/B/C
    status        TEXT    NOT NULL,      -- decided 已决定 / filled 已成交 / missed 错过了
    decided_at    INTEGER,
    filled_at     INTEGER,
    longs         TEXT,                  -- 做多的币，逗号分隔
    shorts        TEXT,                  -- 做空的币
    n_ok          INTEGER,               -- 有几个币能打分
    equity_before REAL,                  -- 换仓前这一份有多少钱（按收盘价重估之后、扣手续费之前）
    note          TEXT
);
CREATE TABLE IF NOT EXISTS signals (
    day INTEGER, symbol TEXT,
    mom REAL,          -- 过去 14 天的对数涨幅
    fund REAL,         -- 过去 7 天资金费之和
    rank_mom REAL, rank_fund REAL,   -- 名次，−0.5（最低）到 +0.5（最高）
    score REAL,        -- 分数 = 平均(rank_mom, −rank_fund)
    side TEXT,         -- long / short / 空
    PRIMARY KEY (day, symbol)
);
CREATE TABLE IF NOT EXISTS prices (     -- 用到过的 1 小时 K 线收盘价
    symbol TEXT, open_time INTEGER, close REAL, PRIMARY KEY (symbol, open_time)
);
CREATE TABLE IF NOT EXISTS funding_rates (
    symbol TEXT, funding_time INTEGER, rate REAL, mark_price REAL,
    applied INTEGER NOT NULL DEFAULT 0,   -- 1 = 已经记到账上
    PRIMARY KEY (symbol, funding_time)
);
CREATE TABLE IF NOT EXISTS positions (   -- 现在的持仓
    tranche INTEGER, symbol TEXT,
    qty REAL,          -- 币的个数，正 = 多，负 = 空
    mark_px REAL,      -- 上次按什么价格算过盈亏
    PRIMARY KEY (tranche, symbol)
);
CREATE TABLE IF NOT EXISTS holdings (    -- 每次换仓后的持仓（历史），用来算某个时刻持有什么
    tranche INTEGER, period_day INTEGER, symbol TEXT, qty REAL, valid_from INTEGER,
    PRIMARY KEY (tranche, period_day, symbol)
);
CREATE TABLE IF NOT EXISTS trades (
    ts INTEGER, day INTEGER, tranche INTEGER, symbol TEXT,
    qty REAL,          -- 正 = 买，负 = 卖
    price REAL,        -- 模拟成交均价（逐档吃挂单）
    ref_close REAL,    -- 成交前最近一根 1 小时 K 线的收盘价（回测假设的成交价）
    mid REAL, bid REAL, ask REAL,
    fee REAL,
    levels INTEGER,    -- 吃到了第几档
    short_depth INTEGER, -- 1 = 前 20 档不够吃
    delay_s REAL       -- 比计划的成交时间晚了几秒
);
CREATE TABLE IF NOT EXISTS ledger (      -- 每一笔钱的变化
    ts INTEGER, tranche INTEGER,
    period_day INTEGER,  -- 属于哪一次换仓之后的持仓期
    kind TEXT,           -- price 价格涨跌 / exec 成交价偏差 / fee 手续费 / funding 资金费
    symbol TEXT, amount REAL
);
CREATE INDEX IF NOT EXISTS idx_ledger ON ledger (tranche, period_day);
CREATE TABLE IF NOT EXISTS daily (day INTEGER, tranche INTEGER, equity REAL, PRIMARY KEY (day, tranche));
CREATE TABLE IF NOT EXISTS runs (ts INTEGER, ok INTEGER, msg TEXT);
"""


# ---------------------------------------------------------------- 小工具
def now_ms():
    return FAKE_NOW if FAKE_NOW is not None else time.time_ns() // 1_000_000


def fmt_ms(ms, with_min=True):
    return time.strftime('%Y-%m-%d %H:%M' if with_min else '%Y-%m-%d', time.gmtime(ms / 1000))


def fmt_day(ms):
    """UTC 日期，外加北京时间"""
    return f'{fmt_ms(ms)} UTC（北京 {time.strftime("%m-%d %H:%M", time.gmtime(ms / 1000 + 8 * 3600))}）'


def f32(x):
    # 回测里名次是用 float32 存的；这里照做，保证分数相同时的先后顺序和回测一样
    return struct.unpack('f', struct.pack('f', x))[0]


def floor_step(x, step):
    if not step:
        return x
    s = Decimal(str(step))
    return float((Decimal(repr(x)) / s).to_integral_value(rounding=ROUND_DOWN) * s)


def pad(x, w):
    # 右对齐，中文字符按两个宽度算
    x = str(x)
    width = sum(2 if unicodedata.east_asian_width(ch) in 'WF' else 1 for ch in x)
    return ' ' * max(0, w - width) + x


def row(cells, widths):
    # 第一列左对齐，其余右对齐
    first = str(cells[0])
    w0 = sum(2 if unicodedata.east_asian_width(ch) in 'WF' else 1 for ch in first)
    return first + ' ' * max(0, widths[0] - w0) + ''.join(pad(c, w) for c, w in zip(cells[1:], widths[1:]))


def short(sym):
    return sym.replace('USDT', '')


class Halt(Exception):
    """币安拒绝访问（地区限制或者请求太多），这次先停下"""


def http_get_json(path, params=None, timeout=15, tries=3):
    url = REST_BASE + path + ('?' + urllib.parse.urlencode(params) if params else '')
    headers = {'User-Agent': 'qr-paper/1.0'}
    if FAKE_NOW is not None:
        headers['X-Fake-Now'] = str(FAKE_NOW)
    for i in range(tries):
        try:
            with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=timeout) as r:
                return json.loads(r.read().decode())
        except urllib.error.HTTPError as ex:
            if ex.code == 451:
                raise Halt(REGION_HINT)
            if ex.code in (418, 429):
                raise Halt(f'HTTP {ex.code}：请求太频繁，被币安暂时限制。等一会儿会自动恢复。')
            if ex.code < 500 or i == tries - 1:
                raise
        except (urllib.error.URLError, TimeoutError, ConnectionError, json.JSONDecodeError):
            if i == tries - 1:
                raise
        time.sleep(0 if FAKE_NOW is not None else 2 * (i + 1))


# ---------------------------------------------------------------- 取数据
def fetch_hourly(symbol, start_ms, end_ms, now):
    """[start_ms, end_ms] 之间开盘、而且在 now 之前已经收盘的 1 小时 K 线 → {开盘时间: 收盘价}"""
    out, cur = {}, start_ms
    while cur <= end_ms:
        rows = http_get_json('/fapi/v1/klines', dict(symbol=symbol, interval='1h', startTime=cur,
                                                     endTime=end_ms, limit=499))
        if not rows:
            break
        for r in rows:
            if int(r[6]) < now:           # 还没收盘的那一根不要
                out[int(r[0])] = float(r[4])
        nxt = int(rows[-1][0]) + HOUR
        if len(rows) < 499 or nxt <= cur:
            break
        cur = nxt
    return out


def fetch_funding(symbol, start_ms, now):
    """start_ms 之后（含）已经结算的资金费 → [(结算时间, 费率, 标记价格)]"""
    out, cur = [], start_ms
    while True:
        rows = http_get_json('/fapi/v1/fundingRate', dict(symbol=symbol, startTime=cur, endTime=now, limit=1000))
        for r in rows:
            t = int(r['fundingTime'])
            if cur <= t <= now:
                mp = r.get('markPrice')
                out.append((t, float(r['fundingRate']), float(mp) if mp not in (None, '') else None))
        if len(rows) < 1000:
            break
        cur = int(rows[-1]['fundingTime']) + 1
    return out


def fetch_rules():
    """交易规则：能不能交易、数量最小单位、最低下单金额"""
    info = http_get_json('/fapi/v1/exchangeInfo')
    out = {}
    for s in info.get('symbols', []):
        sym = s.get('symbol')
        if sym not in SYMBOLS:
            continue
        lot = mkt = {}
        mn = 0.0
        for f in s.get('filters', []):
            if f.get('filterType') == 'LOT_SIZE':
                lot = f
            elif f.get('filterType') == 'MARKET_LOT_SIZE':
                mkt = f
            elif f.get('filterType') == 'MIN_NOTIONAL':
                mn = float(f.get('notional', f.get('minNotional', 0)) or 0)
        use = mkt if float(mkt.get('stepSize', 0) or 0) > 0 else lot       # 市价单用 MARKET_LOT_SIZE
        out[sym] = dict(ok=(s.get('status') == 'TRADING'), step=float(use.get('stepSize', 0) or 0),
                        max_qty=float(use.get('maxQty', 0) or 0) or math.inf, min_notional=mn)
    return out


def fetch_book(symbol):
    d = http_get_json('/fapi/v1/depth', dict(symbol=symbol, limit=DEPTH_LIMIT))
    bids = [(float(p), float(q)) for p, q in d['bids']]
    asks = [(float(p), float(q)) for p, q in d['asks']]
    if not bids or not asks:
        raise ValueError(f'{symbol} 挂单簿是空的')
    return bids, asks


def walk_book(levels, qty, buy):
    """按挂单一档一档吃 qty 个币，返回 (成交均价, 吃到第几档, 挂单够不够)"""
    left, cost, used = qty, 0.0, 0
    for p, q in levels:
        take = min(left, q)
        cost += take * p
        left -= take
        used += 1
        if left <= qty * 1e-12:
            left = 0.0
            break
    if left > 0:      # 前 20 档都吃完了还不够：剩下的按最差一档再差 0.5% 算（保守）
        cost += left * levels[-1][0] * (1.005 if buy else 0.995)
    return cost / qty, used, left > 0


# ---------------------------------------------------------------- 打分（和回测算法逐行对应）
def close_at(series, t):
    """t 时刻的价格 = 在 t 收盘的那根 K 线（开盘时间 t−1h）；缺了就往前找，最多 24 小时"""
    for h in range(FFILL_H + 1):
        v = series.get(t - HOUR - h * HOUR)
        if v is not None:
            return v
    return None


def cs_rank(vals):
    """横截面名次，−0.5（最低）到 +0.5（最高）；相同的取平均名次（和 pandas rank 一样）"""
    idx = [i for i, v in enumerate(vals) if v is not None]
    out = [None] * len(vals)
    n = len(idx)
    if n < 2:
        return out
    srt = sorted(idx, key=lambda i: vals[i])
    i = 0
    while i < n:
        j = i
        while j + 1 < n and vals[srt[j + 1]] == vals[srt[i]]:
            j += 1
        r = (i + j) / 2 + 1
        for t in range(i, j + 1):
            out[srt[t]] = f32((r - 1) / (n - 1) - 0.5)
        i = j + 1
    return out


def compute_signal(D, closes, funding, tradable):
    """
    D：做决定的时刻（UTC 0 点）。closes：{币: {开盘时间: 收盘价}}。funding：{币: [(时间, 费率, 标记价)]}
    返回 (每个币的明细, 做多列表, 做空列表, 能打分的币数)
    """
    mom, fund = [], []
    for s in SYMBOLS:
        c1, c0 = close_at(closes.get(s, {}), D), close_at(closes.get(s, {}), D - MOM_DAYS * DAY)
        mom.append(math.log(c1) - math.log(c0) if c1 and c0 else None)
        # 资金费：结算时间落在 [D−7 天, D) 的那些小时里的，加起来（D 那一刻刚结算的不算，和回测一样）
        by_hour, started = {}, False
        for t, rate, _ in funding.get(s, []):
            h = t // HOUR * HOUR
            if h <= D - HOUR:
                started = True
                if h >= D - FUND_DAYS * DAY:
                    by_hour[h] = rate         # 同一小时有两条的话用后一条（和数据整理时一样）
        fund.append(round(sum(by_hour.values()), 12) if started else None)
    rm, rf = cs_rank(mom), cs_rank(fund)
    score = []
    for a in range(len(SYMBOLS)):
        parts = [p for p in (rm[a], None if rf[a] is None else -rf[a]) if p is not None and not math.isnan(p)]
        score.append(sum(parts) / len(parts) if parts else None)
    ok = [score[a] is not None and tradable.get(SYMBOLS[a], False) for a in range(len(SYMBOLS))]
    cand = [a for a in range(len(SYMBOLS)) if ok[a]]
    longs, shorts = [], []
    if len(cand) >= 2 * K:
        longs = sorted(cand, key=lambda a: -score[a])[:K]                 # 稳定排序：分数相同，编号小的优先
        shorts = [a for a in sorted(cand, key=lambda a: score[a]) if a not in longs][:K]
    detail = []
    for a, s in enumerate(SYMBOLS):
        side = 'long' if a in longs else 'short' if a in shorts else ''
        detail.append(dict(symbol=s, mom=mom[a], fund=fund[a], rank_mom=rm[a], rank_fund=rf[a],
                           score=score[a], side=side))
    return detail, [SYMBOLS[a] for a in longs], [SYMBOLS[a] for a in shorts], len(cand)


# ---------------------------------------------------------------- 数据库
def open_db(path, readonly=False):
    if readonly:
        return sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    db = sqlite3.connect(path, isolation_level=None)
    db.execute('PRAGMA journal_mode=WAL')
    db.executescript(SCHEMA)
    return db


def get_cfg(db):
    return {k: json.loads(v) for k, v in db.execute('SELECT key, value FROM config')}


def set_cfg(db, key, value):
    db.execute('INSERT OR REPLACE INTO config VALUES (?, ?)', (key, json.dumps(value)))


def equity(db, cfg, k):
    s = db.execute('SELECT COALESCE(SUM(amount), 0) FROM ledger WHERE tranche=?', (k,)).fetchone()[0]
    return cfg['capital'] / R + s


def equity_at(db, cfg, k, t):
    s = db.execute('SELECT COALESCE(SUM(amount), 0) FROM ledger WHERE tranche=? AND ts <= ?', (k, t)).fetchone()[0]
    return cfg['capital'] / R + s


def current_period(db, k):
    r = db.execute("SELECT day FROM decisions WHERE tranche=? AND status='filled' ORDER BY filled_at DESC LIMIT 1",
                   (k,)).fetchone()
    return r[0] if r else None


def period_at(db, k, t):
    r = db.execute("SELECT day FROM decisions WHERE tranche=? AND status='filled' AND filled_at <= ? "
                   'ORDER BY filled_at DESC LIMIT 1', (k, t)).fetchone()
    return r[0] if r else None


def mark(db, k, px, ts):
    """把第 k 份的持仓按价格 px 重新估值，盈亏记为 price"""
    period = current_period(db, k)
    for sym, qty, m in db.execute('SELECT symbol, qty, mark_px FROM positions WHERE tranche=?', (k,)).fetchall():
        p = px.get(sym)
        if p is None or not qty:
            continue
        db.execute('INSERT INTO ledger VALUES (?,?,?,?,?,?)', (ts, k, period, 'price', sym, qty * (p - m)))
        db.execute('UPDATE positions SET mark_px=? WHERE tranche=? AND symbol=?', (p, k, sym))


def store_prices(db, sym, series):
    db.executemany('INSERT OR IGNORE INTO prices VALUES (?,?,?)', [(sym, t, c) for t, c in series.items()])


# ---------------------------------------------------------------- run 的各个步骤
def update_funding(db, cfg, now):
    """把新结算的资金费取回来，再按结算那一刻的持仓记账"""
    first = cfg['start_day'] - (FUND_DAYS + 1) * DAY
    for s in SYMBOLS:
        last = db.execute('SELECT MAX(funding_time) FROM funding_rates WHERE symbol=?', (s,)).fetchone()[0]
        rows = fetch_funding(s, first if last is None else last + 1, now)
        db.executemany('INSERT OR IGNORE INTO funding_rates (symbol, funding_time, rate, mark_price) VALUES (?,?,?,?)',
                       [(s, t, r, m) for t, r, m in rows])
    todo = db.execute('SELECT symbol, funding_time, rate, mark_price FROM funding_rates '
                      'WHERE applied=0 AND funding_time >= ? ORDER BY funding_time', (cfg['start_day'],)).fetchall()
    if not todo:
        return 0
    db.execute('BEGIN')
    n = 0
    for sym, t, rate, mp in todo:
        for k in range(R):
            period = period_at(db, k, t)
            if period is None:
                continue
            q = db.execute('SELECT qty FROM holdings WHERE tranche=? AND period_day=? AND symbol=?',
                           (k, period, sym)).fetchone()
            if not q or not q[0]:
                continue
            if mp is None:    # 万一接口没给标记价格，用结算前最近的收盘价代替
                r = db.execute('SELECT close FROM prices WHERE symbol=? AND open_time <= ? ORDER BY open_time DESC '
                               'LIMIT 1', (sym, t // HOUR * HOUR - HOUR)).fetchone()
                mp = r[0] if r else db.execute('SELECT mark_px FROM positions WHERE tranche=? AND symbol=?',
                                               (k, sym)).fetchone()[0]
            db.execute('INSERT INTO ledger VALUES (?,?,?,?,?,?)', (t, k, period, 'funding', sym, -q[0] * mp * rate))
            n += 1
        db.execute('UPDATE funding_rates SET applied=1 WHERE symbol=? AND funding_time=?', (sym, t))
    db.execute('COMMIT')
    return n


def signal_inputs(D, now, db=None):
    """做决定要用的数据：每个币过去 15 天的 1 小时收盘价、资金费、能不能交易"""
    closes = {}
    for s in SYMBOLS:
        for attempt in range(10):
            ser = fetch_hourly(s, D - MOM_DAYS * DAY - (FFILL_H + 2) * HOUR, D - 1, now)
            if (D - HOUR) in ser or attempt == 9 or FAKE_NOW is not None:
                break
            time.sleep(6)            # 刚过 0 点，最后一根 K 线可能还没出来，等一下
        closes[s] = ser
        if db is not None:
            store_prices(db, s, ser)
    if db is not None:
        funding = {s: [] for s in SYMBOLS}
        for s, t, r, m in db.execute('SELECT symbol, funding_time, rate, mark_price FROM funding_rates '
                                     'WHERE funding_time < ? ORDER BY funding_time', (D,)):
            funding.setdefault(s, []).append((t, r, m))
    else:
        funding = {s: fetch_funding(s, D - (FUND_DAYS + 1) * DAY, min(now, D - 1)) for s in SYMBOLS}
    rules = fetch_rules()
    tradable = {s: rules.get(s, {}).get('ok', False) for s in SYMBOLS}
    return closes, funding, tradable


def process_day(db, cfg, D, now):
    """UTC 0 点：所有份按收盘价重估、记一笔每日净值；轮到的那一份做决定"""
    k = (D // DAY) % R
    closes, funding, tradable = signal_inputs(D, now, db)
    db.execute('BEGIN')
    px = {s: close_at(closes[s], D) for s in SYMBOLS}
    for j in range(R):
        mark(db, j, px, D)
        db.execute('INSERT OR REPLACE INTO daily VALUES (?,?,?)', (D, j, equity_at(db, cfg, j, D)))
    if now - D > STALE_H * HOUR:
        db.execute("INSERT OR IGNORE INTO decisions (day, tranche, status, note) VALUES (?,?,'missed',?)",
                   (D, k, f'{fmt_ms(now)} 才运行，已超过 {STALE_H} 小时，这次不换仓'))
        msg = f'{fmt_ms(D, False)}：份 {NAMES[k]} 错过了这次换仓（服务器停机太久）'
    else:
        detail, longs, shorts, n_ok = compute_signal(D, closes, funding, tradable)
        for d in detail:
            db.execute('INSERT OR REPLACE INTO signals VALUES (?,?,?,?,?,?,?,?)',
                       (D, d['symbol'], d['mom'], d['fund'], d['rank_mom'], d['rank_fund'], d['score'], d['side']))
        note = '' if longs else f'只有 {n_ok} 个币能打分，不够 {2 * K} 个，这一份全部平仓'
        db.execute("INSERT OR IGNORE INTO decisions (day, tranche, status, decided_at, longs, shorts, n_ok, note) "
                   "VALUES (?,?,'decided',?,?,?,?,?)", (D, k, now, ','.join(longs), ','.join(shorts), n_ok, note))
        msg = (f'{fmt_ms(D, False)}：份 {NAMES[k]} 决定 多 {" ".join(map(short, longs))}；'
               f'空 {" ".join(map(short, shorts))}' if longs else f'{fmt_ms(D, False)}：{note}')
    set_cfg(db, 'last_day', D)
    db.execute('COMMIT')
    return msg


def fill(db, cfg, D, now):
    """UTC 1 点：按真实挂单簿模拟成交"""
    k, longs, shorts = db.execute('SELECT tranche, longs, shorts FROM decisions WHERE day=?', (D,)).fetchone()
    longs = [s for s in (longs or '').split(',') if s]
    shorts = [s for s in (shorts or '').split(',') if s]
    held = {s: (q, m) for s, q, m in db.execute('SELECT symbol, qty, mark_px FROM positions WHERE tranche=?', (k,))}
    syms = sorted(set(held) | set(longs) | set(shorts), key=SYMBOLS.index)
    # 1) 先把要用的数据全部取到；任何一个取不到，这次就不成交，下个小时再试
    rules = fetch_rules()
    bt_close, ref_close, books = {}, {}, {}
    for s in SYMBOLS:
        ser = fetch_hourly(s, D, D + (STALE_H + 2) * HOUR, now)
        store_prices(db, s, ser)
        if D in ser:
            bt_close[s] = ser[D]
            ref_close[s] = ser[max(ser)]
    for s in syms:
        if s not in ref_close:
            raise RuntimeError(f'{s} 取不到 {fmt_ms(D)} 那根 K 线，下个小时再试')
        if s in longs + shorts and not rules.get(s, {}).get('ok'):
            raise RuntimeError(f'{s} 现在不能交易，下个小时再试')
        books[s] = fetch_book(s)
    t_fill = now_ms() if FAKE_NOW is None else now
    # 2) 记账（一个事务里做完，中途出错就全部不算）
    db.execute('BEGIN')
    mark(db, k, ref_close, t_fill)                     # 旧持仓先按最新收盘价重估，算到上一个持仓期
    E = equity(db, cfg, k)
    stopped = not (E > 0)
    if stopped:                                        # 这一份的钱亏光了：只平仓，不再开新仓
        longs, shorts = [], []
        db.execute("UPDATE decisions SET longs='', shorts='', note=? WHERE day=?",
                   (f'这一份的钱已经亏光（{E:,.2f} USDT），停止交易，只把剩下的仓位平掉', D))
    new_qty = {}
    n_trades = 0
    for s in syms:
        bids, asks = books[s]
        bid, ask = bids[0][0], asks[0][0]
        mid = (bid + ask) / 2
        rule = rules.get(s, {})
        sign = 1 if s in longs else -1 if s in shorts else 0
        tgt = sign * min(floor_step(E / K / mid, rule.get('step', 0)), rule.get('max_qty', math.inf))
        old = held.get(s, (0.0, 0.0))[0]
        dq = tgt - old
        if abs(dq) < 1e-12:
            new_qty[s] = old
            continue
        if tgt != 0 and abs(dq) * mid < rule.get('min_notional', 0):
            new_qty[s] = old            # 调整的量太小，交易所不收，保持原样
            continue
        buy = dq > 0
        px, used, thin = walk_book(asks if buy else bids, abs(dq), buy)
        fee = abs(dq) * px * FEE_TAKER
        ref = ref_close[s]
        db.execute('INSERT INTO trades VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                   (t_fill, D, k, s, dq, px, ref, mid, bid, ask, fee, used, int(thin),
                    (t_fill - D - DELAY_H * HOUR) / 1000))
        db.execute('INSERT INTO ledger VALUES (?,?,?,?,?,?)', (t_fill, k, D, 'exec', s, -dq * (px - ref)))
        db.execute('INSERT INTO ledger VALUES (?,?,?,?,?,?)', (t_fill, k, D, 'fee', s, -fee))
        new_qty[s] = tgt
        n_trades += 1
    db.execute('DELETE FROM positions WHERE tranche=?', (k,))
    for s, q in new_qty.items():
        if q:
            db.execute('INSERT INTO positions VALUES (?,?,?,?)', (k, s, q, ref_close[s]))
            db.execute('INSERT INTO holdings VALUES (?,?,?,?,?)', (k, D, s, q, t_fill))
    db.execute("UPDATE decisions SET status='filled', filled_at=?, equity_before=? WHERE day=?", (t_fill, E, D))
    db.execute('COMMIT')
    late = (t_fill - D - DELAY_H * HOUR) / 60000
    return (f'{fmt_ms(D, False)}：份 {NAMES[k]} 成交 {n_trades} 笔' + (f'（比计划晚 {late:.0f} 分钟）' if late > 10 else '')
            + ('；这一份的钱已经亏光，停止交易' if stopped else ''))


def cmd_run(args):
    os.makedirs(os.path.dirname(os.path.abspath(args.db)), exist_ok=True)
    lock = open(os.path.abspath(args.db) + '.lock', 'w')
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except OSError:
        print('上一次运行还没结束，这次跳过。')
        return 0
    db = open_db(args.db)
    cfg = get_cfg(db)
    if 'capital' not in cfg:
        print('还没建账户，先运行：python paper.py init')
        return 1
    now = now_ms()
    msgs, ok = [], True
    try:
        if now < cfg['start_day']:
            print(f'模拟盘从 {fmt_day(cfg["start_day"])} 开始，现在还没到。')
            return 0
        n = update_funding(db, cfg, now)
        if n:
            msgs.append(f'记了 {n} 笔资金费')
        last = cfg.get('last_day', cfg['start_day'] - DAY)
        for D in range(last + DAY, now // DAY * DAY + 1, DAY):
            msgs.append(process_day(db, cfg, D, now))
        for (D,) in db.execute("SELECT day FROM decisions WHERE status='decided' ORDER BY day").fetchall():
            if now < D + DELAY_H * HOUR:
                continue
            if now - D > STALE_H * HOUR:
                db.execute("UPDATE decisions SET status='missed', note=? WHERE day=?",
                           (f'到 {fmt_ms(now)} 还没成交成功，超过 {STALE_H} 小时，这次不换仓', D))
                msgs.append(f'{fmt_ms(D, False)}：一直没成交成功，这次换仓作废')
                continue
            try:
                msgs.append(fill(db, cfg, D, now))
            except Halt:
                raise
            except Exception as ex:
                if db.in_transaction:
                    db.execute('ROLLBACK')
                ok = False
                msgs.append(f'{fmt_ms(D, False)} 成交失败，下个小时再试：{ex!r}'[:300])
    except Exception as ex:
        if db.in_transaction:
            db.execute('ROLLBACK')
        ok = False
        msgs.append(f'出错：{ex}' if isinstance(ex, Halt) else f'出错：{ex!r}'[:300])
        traceback.print_exc()
    text = '；'.join(msgs) or '没有到点要做的事'
    db.execute('INSERT INTO runs VALUES (?,?,?)', (now, int(ok), text[:1000]))
    print(f'{fmt_ms(now)} UTC', text)
    db.close()
    return 0 if ok else 1


# ---------------------------------------------------------------- 回测公式对账
def compare_periods(db):
    """
    对每一份的每一个已经结束的持仓期，用回测的公式再算一遍：
        价格 = Σ 权重 × (下次成交时的收盘价 / 这次成交时的收盘价 − 1)
        资金费 = −Σ 权重 × 这段时间结算的费率之和
        成本 = −0.06% × 换手（权重变化的绝对值之和）
    再乘上换仓前这一份的资金，换算成 USDT，和模拟盘实际的账对比。
    """
    out = []
    price = {}
    for s, t, c in db.execute('SELECT symbol, open_time, close FROM prices'):
        price[(s, t)] = c
    for k in range(R):
        decs = db.execute("SELECT day, longs, shorts, equity_before FROM decisions WHERE tranche=? AND status='filled' "
                          'ORDER BY day', (k,)).fetchall()
        prev = {}
        for i, (D, longs, shorts, E) in enumerate(decs):
            w = {s: 1 / K for s in (longs or '').split(',') if s}
            w.update({s: -1 / K for s in (shorts or '').split(',') if s})
            turn = sum(abs(w.get(s, 0) - prev.get(s, 0)) for s in set(w) | set(prev))
            prev = w
            if i + 1 >= len(decs):
                break                                   # 最后一个持仓期还没结束
            D2 = decs[i + 1][0]
            gross = 0.0
            for s, wt in w.items():
                a, b = price.get((s, D)), price.get((s, D2))
                if a and b:
                    gross += wt * (b / a - 1)
            fund = 0.0
            for s, wt in w.items():
                # 回测：结算时间所在的小时落在 [D+1h, D2] 之间；同一小时有两条只算后一条
                r = db.execute('SELECT COALESCE(SUM(rate), 0) FROM (SELECT rate, MAX(funding_time) FROM funding_rates '
                               'WHERE symbol=? AND funding_time >= ? AND funding_time < ? GROUP BY funding_time / ?)',
                               (s, D + DELAY_H * HOUR, D2 + HOUR, HOUR)).fetchone()[0]
                fund -= wt * r
            paper = dict(db.execute('SELECT kind, SUM(amount) FROM ledger WHERE tranche=? AND period_day=? GROUP BY kind',
                                    (k, D)).fetchall())
            out.append(dict(tranche=k, day=D, end=D2, equity_before=E, gross=gross, funding=fund, turnover=turn,
                            bt_price=E * gross, bt_funding=E * fund, bt_cost=-E * COST_BT * turn,
                            p_price=paper.get('price', 0.0), p_funding=paper.get('funding', 0.0),
                            p_exec=paper.get('exec', 0.0), p_fee=paper.get('fee', 0.0)))
    return out


# ---------------------------------------------------------------- 各个命令
def cmd_check(args):
    ok = True
    now = now_ms()

    def step(title, fn):
        nonlocal ok
        print(title)
        try:
            fn()
        except Halt as ex:
            ok = False
            print('   失败：', ex)
        except urllib.error.HTTPError as ex:
            ok = False
            print(f'   失败：HTTP {ex.code}')
        except Exception as ex:
            ok = False
            print(f'   失败：{ex!r}')

    def t1():
        t0 = time.time_ns() // 1_000_000
        st = http_get_json('/fapi/v1/time')['serverTime']
        t2 = time.time_ns() // 1_000_000
        off = st - (t0 + t2) / 2 if FAKE_NOW is None else 0
        print(f'   连上了。往返 {t2 - t0} 毫秒；本机时钟和币安差 {off:+.0f} 毫秒',
              '（正常）' if abs(off) < 2000 else '（偏大！运行 sudo timedatectl set-ntp true）')

    def t2():
        rules = fetch_rules()
        miss = [s for s in SYMBOLS if s not in rules]
        bad = [s for s in SYMBOLS if s in rules and not rules[s]['ok']]
        print(f'   20 个币里 {len(rules)} 个查到交易规则', f'；缺 {miss}' if miss else '', f'；暂停交易 {bad}' if bad else '')
        b = rules.get('BTCUSDT')
        if b:
            print(f'   例：BTC 下单数量最小单位 {b["step"]:g} 个，最低下单金额 {b["min_notional"]:g} USDT')
        if miss:
            raise RuntimeError('有币查不到')

    def t3():
        ser = fetch_hourly('BTCUSDT', now - 30 * HOUR, now, now)
        last = max(ser)
        print(f'   BTC 1 小时 K 线 {len(ser)} 根，最新一根 {fmt_ms(last)} 开盘，收盘价 {ser[last]:,.2f}')

    def t4():
        rows = fetch_funding('BTCUSDT', now - 3 * DAY, now)
        t, r, m = rows[-1]
        print(f'   BTC 最近 3 天结算了 {len(rows)} 次资金费；最近一次 {fmt_ms(t)}，费率 {r * 100:.4f}%，'
              + (f'标记价格 {m:,.2f}' if m else '（没有标记价格，会用收盘价代替）'))

    def t5():
        bids, asks = fetch_book('BTCUSDT')
        mid = (bids[0][0] + asks[0][0]) / 2
        depth = sum(p * q for p, q in bids) + sum(p * q for p, q in asks)
        print(f'   BTC 买一 {bids[0][0]:,.2f}，卖一 {asks[0][0]:,.2f}，价差 {(asks[0][0] - bids[0][0]) / mid * 1e4:.2f} 个基点；'
              f'前 {DEPTH_LIMIT} 档一共约 {depth / 1e6:.1f} 百万 USDT')

    step('1) 服务器时间和本机时钟', t1)
    step('2) 交易规则 /fapi/v1/exchangeInfo', t2)
    step('3) 1 小时 K 线 /fapi/v1/klines', t3)
    step('4) 资金费历史 /fapi/v1/fundingRate', t4)
    step('5) 挂单簿 /fapi/v1/depth', t5)
    print('全部通过，可以开始模拟盘。' if ok else '有检查没通过，先别装定时任务。把上面的输出发给 Claude 看看。')
    return 0 if ok else 1


def cmd_init(args):
    if not (math.isfinite(args.capital) and args.capital > 0):
        print('本金必须是一个大于 0 的数。')
        return 1
    db = open_db(args.db)
    cfg = get_cfg(db)
    if 'capital' in cfg:
        print(f'账户已经建过了：本金 {cfg["capital"]:,.0f} USDT，{fmt_day(cfg["start_day"])} 开始。')
        print(f'想重来的话，先删掉 {os.path.abspath(args.db)}（以及同名的 -wal、-shm 文件）再运行 init。')
        return 1
    now = now_ms()
    start = now // DAY * DAY + DAY
    db.execute('BEGIN')
    set_cfg(db, 'capital', float(args.capital))
    set_cfg(db, 'start_day', start)
    set_cfg(db, 'created_at', now)
    set_cfg(db, 'params', dict(K=K, R=R, MOM_DAYS=MOM_DAYS, FUND_DAYS=FUND_DAYS, DELAY_H=DELAY_H,
                               FEE_TAKER=FEE_TAKER, COST_BT=COST_BT, SYMBOLS=SYMBOLS))
    db.execute('COMMIT')
    print(f'账户建好了：本金 {args.capital:,.0f} USDT，分成 A、B、C 三份，每份 {args.capital / R:,.0f} USDT。')
    print(f'第一次做决定：{fmt_day(start)}，之后每天这个时间轮到一份。前 3 天是逐步建仓，第 3 天起三份都有持仓。')
    return 0


def cmd_signal(args):
    now = now_ms()
    D = calendar.timegm(time.strptime(args.day, '%Y-%m-%d')) * 1000 if args.day else now // DAY * DAY
    if D > now:
        print('不能看未来的日子。')
        return 1
    closes, funding, tradable = signal_inputs(D, now)
    detail, longs, shorts, n_ok = compute_signal(D, closes, funding, tradable)
    print(f'{fmt_day(D)} 的打分（这一天轮到份 {NAMES[(D // DAY) % R]}）：')

    def fmt(v, spec, scale=1.0, suffix=''):
        return '—' if v is None else format(v * scale, spec) + suffix

    W = (6, 10, 12, 10, 12, 9, 6)
    print(row(['币', '14天涨幅', '7天资金费', '动量名次', '资金费名次', '分数', ''], W))
    for d in sorted(detail, key=lambda d: -9 if d['score'] is None else -d['score']):
        print(row([short(d['symbol']),
                   fmt(None if d['mom'] is None else math.expm1(d['mom']), '+.1f', 100, '%'),
                   fmt(d['fund'], '+.4f', 100, '%'),
                   fmt(d['rank_mom'], '+.2f'), fmt(d['rank_fund'], '+.2f'), fmt(d['score'], '+.3f'),
                   {'long': '做多', 'short': '做空'}.get(d['side'], '')], W))
    print('（7 天资金费 = 这 7 天里每次结算的费率加起来。付得越多，资金费名次越高，在分数里取反，也就越不看好）')
    if not longs:
        print(f'只有 {n_ok} 个币能打分，不够 {2 * K} 个，不建仓。')
    return 0


def cmd_status(args):
    if not os.path.exists(args.db):
        print('还没有数据库，先运行 python paper.py init')
        return 1
    db = open_db(args.db, readonly=True)
    cfg = get_cfg(db)
    now = now_ms()
    cap = cfg['capital']
    print(f'模拟盘  本金 {cap:,.0f} USDT，分 A、B、C 三份；{fmt_day(cfg["start_day"])} 开始')
    r = db.execute('SELECT ts, ok, msg FROM runs ORDER BY ts DESC LIMIT 1').fetchone()
    if r:
        mins = (now - r[0]) / 60000
        print(f'最近一次运行：{fmt_ms(r[0])} UTC（{mins:.0f} 分钟前）{"" if r[1] else "【失败】"} {r[2][:200]}')
        if mins > 70:
            print('  !! 超过 1 小时没运行了。检查定时任务：systemctl list-timers qr-paper.timer')
    else:
        print('还没运行过。')
    if now < cfg['start_day']:
        print('还没到开始时间。')
        return 0

    # ---- 资金
    print('\n—— 资金（按最近一次重估的价格）')
    W = (6, 10, 10, 10, 10, 18)
    print(row(['份', '起始', '现在', '收益', '换仓次数', '下次换仓'], W))
    tot = 0
    for k in range(R):
        E = equity(db, cfg, k)
        tot += E
        n = db.execute("SELECT COUNT(*) FROM decisions WHERE tranche=? AND status='filled'", (k,)).fetchone()[0]
        nxt = now // DAY * DAY
        while (nxt // DAY) % R != k or nxt + DELAY_H * HOUR <= now:
            nxt += DAY
        print(row([NAMES[k], f'{cap / R:,.0f}', f'{E:,.0f}', f'{(E / (cap / R) - 1) * 100:+.2f}%', n,
                   time.strftime('%m-%d', time.gmtime(nxt / 1000)) + ' UTC 0 点'], W))
    print(row(['合计', f'{cap:,.0f}', f'{tot:,.0f}', f'{(tot / cap - 1) * 100:+.2f}%', '', ''], W))
    ld = db.execute('SELECT MAX(day) FROM daily').fetchone()[0]
    if ld is not None:
        days = (ld - cfg['start_day']) / DAY
        tot_d = sum(e for (e,) in db.execute('SELECT equity FROM daily WHERE day=?', (ld,)))
        got = (tot_d / cap - 1) * 100
        print(f'\n和回测的预期比（截至 {fmt_ms(ld, False)}，已跑 {days:.0f} 天）：模拟盘 {got:+.1f}%')
        if days >= 1:
            exp = BT_ANNUAL * days / 365 * 100
            band = 2 * BT_VOL * math.sqrt(days / 365) * 100
            print(f'  如果策略和回测一样好，这么多天平均应该 {exp:+.1f}%，大约 95% 的情况落在 {exp - band:+.1f}% 到 {exp + band:+.1f}% 之间。')
            print('  落在范围里 ≠ 策略有效；只说明"没有明显比回测差"。几个月的数据证明不了什么。')

    # ---- 收益从哪来
    per = compare_periods(db)
    if per:
        S = lambda key: sum(p[key] for p in per)
        print(f'\n—— 收益从哪来：已经结束的 {len(per)} 个持仓期，模拟盘 vs 回测公式（单位 USDT）')
        W = (26, 12, 12, 10)
        print(row(['', '模拟盘', '回测公式', '差'], W))
        lines = [('价格涨跌', S('p_price'), S('bt_price')),
                 ('资金费', S('p_funding'), S('bt_funding')),
                 ('交易成本', S('p_exec') + S('p_fee'), S('bt_cost'))]
        for name, a, b in lines:
            print(row([name, f'{a:+,.1f}', f'{b:+,.1f}', f'{a - b:+,.1f}'], W))
        print(row(['  其中：成交价比收盘价差', f'{S("p_exec"):+,.1f}', '', ''], W))
        print(row(['  其中：手续费', f'{S("p_fee"):+,.1f}', '', ''], W))
        a = S('p_price') + S('p_funding') + S('p_exec') + S('p_fee')
        b = S('bt_price') + S('bt_funding') + S('bt_cost')
        print(row(['合计', f'{a:+,.1f}', f'{b:+,.1f}', f'{a - b:+,.1f}'], W))
        print('（回测公式：成交价 = 1 小时收盘价，成本 = 0.06% × 换手；模拟盘：按挂单簿成交，手续费 0.05%）')

    # ---- 成交质量
    tr = db.execute('SELECT qty, price, ref_close, mid, bid, ask, levels, short_depth, delay_s FROM trades').fetchall()
    if tr:
        notional = [abs(q) * p for q, p, *_ in tr]
        slip = [(1 if q > 0 else -1) * (p - ref) / ref * 1e4 for q, p, ref, *_ in tr]
        half = [(a - b) / 2 / m * 1e4 for _, _, _, m, b, a, *_ in tr]
        beyond = [(1 if q > 0 else -1) * (p - (a if q > 0 else b)) / m * 1e4 for q, p, _, m, b, a, *_ in tr]
        med = lambda v: round(sorted(v)[len(v) // 2], 2) + 0.0      # + 0.0：不显示 −0.00
        wavg = round(sum(s * n for s, n in zip(slip, notional)) / sum(notional), 2) + 0.0
        print(f'\n—— 成交质量（{len(tr)} 笔，成交额共 {sum(notional):,.0f} USDT）')
        print(f'  成交价比 1 小时收盘价差（正数 = 更贵）：中位数 {med(slip):+.2f} 基点，按成交额加权平均 {wavg:+.2f} 基点'
              f'（回测假设 +1 基点）')
        print(f'    其中 买卖价差的一半：中位数 {med(half):.2f} 基点；吃到第二档以后多付的：中位数 {med(beyond):.2f} 基点')
        print(f'    剩下的是"等那几秒钟价格变了"，有正有负。1 基点 = 0.01%')
        thin = sum(t[7] for t in tr)
        print(f'  前 {DEPTH_LIMIT} 档挂单不够吃的：{thin} 笔；最多吃到第 {max(t[6] for t in tr)} 档；'
              f'成交时间比计划晚的中位数 {med([t[8] for t in tr]):.0f} 秒')

    # ---- 持仓
    print('\n—— 现在的持仓')
    for k in range(R):
        pos = db.execute('SELECT symbol, qty, mark_px FROM positions WHERE tranche=? ORDER BY qty DESC', (k,)).fetchall()
        p = current_period(db, k)
        if not pos:
            print(f'  份 {NAMES[k]}：空仓')
            continue
        L = ' '.join(f'{short(s)}' for s, q, m in pos if q > 0)
        Sx = ' '.join(f'{short(s)}' for s, q, m in pos if q < 0)
        print(f'  份 {NAMES[k]}（{fmt_ms(p, False)} 换的）：多 {L}；空 {Sx}')

    # ---- 每日净值
    rows = db.execute('SELECT day, SUM(equity) FROM daily GROUP BY day ORDER BY day DESC LIMIT ?', (args.days,)).fetchall()
    if rows:
        print(f'\n—— 每天 UTC 0 点的总资金（最近 {len(rows)} 天）')
        rows = rows[::-1]
        prev = None
        for d, e in rows:
            ch = '' if prev is None else f'{(e / prev - 1) * 100:+.2f}%'
            print(f'  {fmt_ms(d, False)}  {e:>12,.1f}  {ch}')
            prev = e

    # ---- 最近的问题
    bad = db.execute('SELECT ts, msg FROM runs WHERE ok=0 ORDER BY ts DESC LIMIT 5').fetchall()
    miss = db.execute("SELECT day, tranche, note FROM decisions WHERE status='missed' ORDER BY day DESC LIMIT 5").fetchall()
    if bad or miss:
        print('\n—— 最近的问题')
        for ts, m in bad:
            print(f'  {fmt_ms(ts)} UTC  {m[:200]}')
        for d, k, note in miss:
            print(f'  {fmt_ms(d, False)} 份 {NAMES[k]} 错过换仓：{note}')
    return 0


def cmd_export(args):
    db = open_db(args.db, readonly=True)
    out = args.out or os.path.join(os.path.dirname(os.path.abspath(args.db)),
                                   time.strftime('export_%Y%m%d_%H%M', time.gmtime(now_ms() / 1000)))
    os.makedirs(out, exist_ok=True)
    tables = {
        'daily': 'SELECT day, tranche, equity FROM daily ORDER BY day, tranche',
        'decisions': 'SELECT * FROM decisions ORDER BY day',
        'signals': 'SELECT * FROM signals ORDER BY day, symbol',
        'trades': 'SELECT * FROM trades ORDER BY ts',
        'ledger': 'SELECT * FROM ledger ORDER BY ts',
        'funding_rates': 'SELECT * FROM funding_rates ORDER BY funding_time, symbol',
    }
    for name, sql in tables.items():
        cur = db.execute(sql)
        with open(os.path.join(out, name + '.csv'), 'w', newline='', encoding='utf-8') as f:
            w = csv.writer(f)
            w.writerow([c[0] for c in cur.description])
            w.writerows(cur)
    per = compare_periods(db)
    with open(os.path.join(out, 'periods.csv'), 'w', newline='', encoding='utf-8') as f:
        if per:
            w = csv.DictWriter(f, fieldnames=list(per[0]))
            w.writeheader()
            w.writerows(per)
    print(f'已导出到 {out}（时间都是 UTC 毫秒）')
    return 0


def main(argv=None):
    global REST_BASE, FAKE_NOW
    p = argparse.ArgumentParser(description='币安 USDⓈ-M 永续合约 模拟盘')
    p.add_argument('command', choices=['check', 'init', 'run', 'status', 'signal', 'export'])
    p.add_argument('--db', default=DEFAULT_DB, help='SQLite 数据库路径')
    p.add_argument('--capital', type=float, default=DEFAULT_CAPITAL, help='init 时的本金（USDT）')
    p.add_argument('--day', default=None, help='signal：看哪一天（UTC，YYYY-MM-DD），默认今天')
    p.add_argument('--days', type=int, default=10, help='status：显示最近几天的净值')
    p.add_argument('--out', default=None, help='export 的输出文件夹')
    p.add_argument('--rest-base', default=REST_BASE, help=argparse.SUPPRESS)
    p.add_argument('--now', type=int, default=None, help=argparse.SUPPRESS)     # 测试用
    args = p.parse_args(argv)
    REST_BASE, FAKE_NOW = args.rest_base, args.now
    try:
        return {'check': cmd_check, 'init': cmd_init, 'run': cmd_run, 'status': cmd_status,
                'signal': cmd_signal, 'export': cmd_export}[args.command](args)
    except Halt as ex:
        print(ex)
        return 1


if __name__ == '__main__':
    sys.exit(main())
