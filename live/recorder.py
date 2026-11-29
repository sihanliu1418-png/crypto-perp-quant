#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
币安 USDⓈ-M 永续合约实时行情记录器
====================================

把 20 个币的 1 分钟 K 线（每分钟收盘后的那一条），以及每分钟一次的标记价格和资金费率存进 SQLite。

为什么要单独记录实时数据：
    回测用的是事后整理好的历史数据；实盘时，你只能用"那一刻已经收到的数据"。
    这个脚本会把每条数据"什么时候收到的"、"从哪条通道收到的"都记下来。
    之后不管换什么模型，都可以在这段数据上回放，比较"实盘 IC"和"回测 IC"差多少、差在哪。

可靠性设计（面试时可以讲）：
    - 同时开 2 条 WebSocket 连接互为备份，同一条数据谁先到就用谁的（INSERT OR IGNORE）
    - 30 秒收不到任何消息，就认为连接已死，立即重连；重连等待时间按 1、2、4…60 秒递增
    - 币安每条连接最多保持 24 小时，这里提前主动换线，两条线换线的时间错开
    - 后台每 20 秒检查一次有没有缺失的分钟，缺了就用 REST 接口补上，并标记 source='rest'
      网络出错时这些分钟会一直留在待补列表里，下一轮再试；只有币安确实没有这一分钟的数据，试 3 次才放弃
    - 服务器重启后，把最近 7 天里所有的缺口（包括停机期间的、以前没补上的）重新查一遍、补回来
    - 每小时和币安服务器对一次时钟，记录本机时钟误差，保证"收到时间"可信

用法（在服务器上）：
    python recorder.py check       # 测试能不能连上币安、本机时钟准不准
    python recorder.py run         # 开始记录（一般交给 systemd 在后台跑）
    python recorder.py status      # 查看最近 24 小时的记录情况：缺没缺数据、延迟多少
    python recorder.py snapshot    # 生成一份数据库快照，方便下载到本地

依赖：Python 3.9+，pip install "websockets>=13"
"""
import argparse
import asyncio
import json
import logging
import os
import signal
import sqlite3
import sys
import time
import unicodedata
import urllib.error
import urllib.request
from collections import Counter

SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'TRXUSDT',
           'AVAXUSDT', 'LINKUSDT', 'DOTUSDT', 'LTCUSDT', 'BCHUSDT', 'ATOMUSDT', 'ETCUSDT', 'XLMUSDT',
           'FILUSDT', 'UNIUSDT', 'NEARUSDT', 'AAVEUSDT']

# 2026-04-23 起，K 线和标记价格只能走 /market 路径（旧的 /ws、/stream 已停用）
WS_BASE = 'wss://fstream.binance.com/market/stream'
REST_BASE = 'https://fapi.binance.com'
DEFAULT_DB = os.path.join(os.path.dirname(os.path.abspath(__file__)), 'data', 'live.db')

N_CONN = 2                 # 同时开几条连接
STALL_SEC = 30             # 多少秒收不到消息就判定连接已死
LIFETIME_SEC = 23 * 3600   # 币安 24 小时强制断开，提前主动换线
GAP_CHECK_SEC = 20         # 多久检查一次缺失
GRACE_MS = 15_000          # 一分钟结束后等 15 秒还没收到，才算缺失
MAX_TRIES = 3              # 同一分钟最多补几次，补不到就放弃（比如那一分钟真的没有数据）
BACKFILL_MAX_DAYS = 7      # 重启后最多往回补几天
MINUTE = 60_000

log = logging.getLogger('recorder')

SCHEMA = """
CREATE TABLE IF NOT EXISTS kline_1m (
    symbol            TEXT    NOT NULL,
    open_time         INTEGER NOT NULL,   -- 这一分钟开始的时间，毫秒
    open REAL, high REAL, low REAL, close REAL,
    volume            REAL,               -- 成交量（币的个数）
    quote_volume      REAL,               -- 成交额（USDT）
    trades            INTEGER,            -- 成交笔数
    taker_buy_volume  REAL,               -- 主动买入量
    taker_buy_quote   REAL,               -- 主动买入额
    close_time        INTEGER,            -- 这一分钟结束的时间，毫秒
    event_time        INTEGER,            -- 币安推送这条消息的时间（REST 补的为空）
    recv_time         INTEGER NOT NULL,   -- 本机收到的时间，毫秒
    source            TEXT    NOT NULL,   -- 'ws' = 实时推送收到；'rest' = 事后补的
    conn              INTEGER,            -- 哪条连接先收到（REST 为 -1）
    PRIMARY KEY (symbol, open_time)
);
CREATE TABLE IF NOT EXISTS mark_1m (
    symbol            TEXT    NOT NULL,
    minute            INTEGER NOT NULL,   -- 所在分钟，毫秒
    event_time        INTEGER,
    recv_time         INTEGER NOT NULL,
    mark_price        REAL,               -- 标记价格
    index_price       REAL,               -- 指数价格（现货加权）
    funding_rate      REAL,               -- 当前预测资金费率
    next_funding_time INTEGER,            -- 下次结算时间
    PRIMARY KEY (symbol, minute)
);
CREATE TABLE IF NOT EXISTS events (
    ts     INTEGER NOT NULL,
    conn   INTEGER,
    kind   TEXT    NOT NULL,              -- connect / closed / disconnect / stall / rotate / error / backfill / gave_up / clock / start / stop
    detail TEXT
);
CREATE INDEX IF NOT EXISTS idx_events_ts ON events (ts);
"""

REGION_HINT = ('HTTP 451：服务器所在地区被币安限制（美国、加拿大、荷兰、马来西亚等）。'
               '请换一台日本或其他未受限地区的服务器。')


def now_ms():
    return time.time_ns() // 1_000_000


def fmt_ms(ms):
    return time.strftime('%Y-%m-%d %H:%M', time.gmtime(ms / 1000)) + ' UTC'


def open_db(path, readonly=False):
    if readonly:
        return sqlite3.connect(f'file:{path}?mode=ro', uri=True)
    os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
    db = sqlite3.connect(path, isolation_level=None)   # 自动提交
    db.execute('PRAGMA journal_mode=WAL')
    db.execute('PRAGMA synchronous=NORMAL')
    db.executescript(SCHEMA)
    return db


def http_get_json(url, timeout=10):
    req = urllib.request.Request(url, headers={'User-Agent': 'qr-recorder/1.0'})
    with urllib.request.urlopen(req, timeout=timeout) as r:
        return json.loads(r.read().decode())


def fetch_klines(rest_base, symbol, start_ms, end_ms):
    """用 REST 取 [start_ms, end_ms] 之间开盘的 1 分钟 K 线，返回原始数组列表。"""
    out, cur = [], start_ms
    while cur <= end_ms:
        url = (f'{rest_base}/fapi/v1/klines?symbol={symbol}&interval=1m'
               f'&startTime={cur}&endTime={end_ms}&limit=1500')
        rows = http_get_json(url)
        if not rows:
            break
        out.extend(rows)
        nxt = int(rows[-1][0]) + MINUTE
        if nxt <= cur:
            break
        cur = nxt
    return out


def server_clock_offset(rest_base):
    """返回 (本机时钟比币安慢多少毫秒, 往返耗时毫秒)。正数 = 本机偏慢。"""
    t0 = now_ms()
    st = http_get_json(f'{rest_base}/fapi/v1/time')['serverTime']
    t1 = now_ms()
    return st - (t0 + t1) / 2, t1 - t0


def http_status_of(exc):
    resp = getattr(exc, 'response', None)
    code = getattr(resp, 'status_code', None) or getattr(exc, 'status_code', None)
    return code


class Recorder:
    def __init__(self, db_path, symbols, ws_base, rest_base, n_conn):
        self.db = open_db(db_path)
        self.symbols = [s.upper() for s in symbols]
        streams = []
        for s in self.symbols:
            streams += [f'{s.lower()}@kline_1m', f'{s.lower()}@markPrice@1s']
        self.ws_url = f'{ws_base}?streams=' + '/'.join(streams)
        self.rest_base = rest_base
        self.n_conn = n_conn
        self.mark_last = {}                 # symbol -> 最近写入的分钟
        self.tries = Counter()              # (symbol, minute) -> 已补次数
        self.stats = Counter()
        self.check_from = self._initial_check_from()

    # ---------- 写库 ----------
    def event(self, conn, kind, detail=''):
        self.db.execute('INSERT INTO events VALUES (?,?,?,?)', (now_ms(), conn, kind, detail))

    def insert_kline(self, row):
        cur = self.db.execute('INSERT OR IGNORE INTO kline_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)', row)
        return cur.rowcount == 1

    def handle(self, raw, conn, recv):
        msg = json.loads(raw)
        d = msg.get('data', msg)
        e = d.get('e')
        if e == 'kline':
            k = d['k']
            if not k.get('x'):
                return                      # 还没收盘的中间更新，不存
            first = self.insert_kline((
                k['s'], int(k['t']), float(k['o']), float(k['h']), float(k['l']), float(k['c']),
                float(k['v']), float(k['q']), int(k['n']), float(k['V']), float(k['Q']),
                int(k['T']), int(d['E']), recv, 'ws', conn))
            self.stats[f'closed_conn{conn}'] += 1
            if first:
                self.stats[f'first_conn{conn}'] += 1
        elif e == 'markPriceUpdate':
            sym = d['s']
            minute = int(d['E']) // MINUTE * MINUTE
            if self.mark_last.get(sym, -1) < minute:
                self.mark_last[sym] = minute
                self.db.execute('INSERT OR IGNORE INTO mark_1m VALUES (?,?,?,?,?,?,?,?)', (
                    sym, minute, int(d['E']), recv, float(d['p']), float(d['i']),
                    float(d['r']) if d.get('r') not in (None, '') else None,
                    int(d['T']) if d.get('T') else None))

    # ---------- WebSocket ----------
    async def conn_loop(self, cid):
        from websockets.asyncio.client import connect
        from websockets.exceptions import ConnectionClosed
        backoff = 1
        lifetime = LIFETIME_SEC - cid * 3600          # 两条线换线时间错开 1 小时
        while True:
            t_open = time.monotonic()
            rotated = False
            try:
                async with connect(self.ws_url, open_timeout=20, ping_interval=20, ping_timeout=20,
                                   close_timeout=5, max_size=2 ** 22) as ws:
                    self.event(cid, 'connect')
                    log.info('连接 %d 已建立', cid)
                    while True:
                        if time.monotonic() - t_open > lifetime:
                            rotated = True
                            self.event(cid, 'rotate')
                            log.info('连接 %d 已运行 %.1f 小时，主动换线', cid, lifetime / 3600)
                            break
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=STALL_SEC)
                        except asyncio.TimeoutError:
                            self.event(cid, 'stall', f'{STALL_SEC}s 无消息')
                            log.warning('连接 %d：%d 秒没收到消息，重连', cid, STALL_SEC)
                            break
                        try:
                            self.handle(raw, cid, now_ms())
                        except (ValueError, KeyError, TypeError) as ex:
                            self.stats['bad_msg'] += 1
                            if self.stats['bad_msg'] <= 5:
                                log.warning('无法解析的消息：%r（%s）', raw[:200], ex)
                        if time.monotonic() - t_open > 60:
                            backoff = 1                  # 稳定运行超过 1 分钟，退避时间复位
            except asyncio.CancelledError:
                raise
            except ConnectionClosed as ex:
                log.info('连接 %d 被对方关闭（%s），准备重连', cid, ex)
                self.event(cid, 'closed', str(ex)[:200])
            except Exception as ex:
                code = http_status_of(ex)
                detail = f'握手被拒绝 HTTP {code}' if code else repr(ex)[:300]
                if code == 451:
                    log.error('连接 %d：%s', cid, REGION_HINT)
                else:
                    log.warning('连接 %d 出错：%s', cid, detail)
                self.event(cid, 'error', detail)
            self.event(cid, 'disconnect')
            wait = 0 if rotated else backoff
            if not rotated:
                backoff = min(backoff * 2, 60)
            await asyncio.sleep(wait)

    # ---------- 补缺口 ----------
    def _initial_check_from(self):
        # 重启后从最近 BACKFILL_MAX_DAYS 天的开头查起（但不早于这个币第一次有数据的时候），
        # 这样停机期间的缺口、以前因为网络问题没补上的缺口，都会再查一遍
        start_min = now_ms() // MINUTE * MINUTE
        floor_min = start_min - BACKFILL_MAX_DAYS * 1440 * MINUTE
        out = {}
        for s in self.symbols:
            first = self.db.execute('SELECT MIN(open_time) FROM kline_1m WHERE symbol=?', (s,)).fetchone()[0]
            out[s] = max(first, floor_min) if first is not None else start_min
        return out

    def missing_minutes(self, symbol, now):
        """返回 symbol 在 [check_from, 最后一个应该到的分钟] 之间还缺的分钟。"""
        due = (now - MINUTE - GRACE_MS) // MINUTE * MINUTE
        lo = self.check_from[symbol]
        if due < lo:
            return [], due
        have = {r[0] for r in self.db.execute(
            'SELECT open_time FROM kline_1m WHERE symbol=? AND open_time BETWEEN ? AND ?', (symbol, lo, due))}
        miss = [m for m in range(lo, due + 1, MINUTE) if m not in have]
        return miss, due

    async def check_gaps(self, now=None):
        loop = asyncio.get_running_loop()
        now = now or now_ms()
        filled_by = {}
        for s in self.symbols:
            miss, due = self.missing_minutes(s, now)
            if miss:
                # 按连续区间分组，一个区间发一次请求
                ranges, a, b = [], miss[0], miss[0]
                for m in miss[1:]:
                    if m == b + MINUTE:
                        b = m
                    else:
                        ranges.append((a, b)); a = b = m
                ranges.append((a, b))
                filled = 0
                failed = []                      # 这一轮因为网络等原因没取到的区间：不算"试过一次"，下一轮再补
                for a, b in ranges:
                    try:
                        rows = await loop.run_in_executor(None, fetch_klines, self.rest_base, s, a, b)
                    except Exception as ex:
                        code = http_status_of(ex) or getattr(ex, 'code', None)
                        log.warning('补 %s %s~%s 失败，下一轮再试：%r', s, fmt_ms(a), fmt_ms(b), ex)
                        self.event(-1, 'error', f'backfill {s} HTTP {code} {ex!r}'[:300])
                        if code in (418, 429, 451):
                            if code == 451:
                                log.error(REGION_HINT)
                            await asyncio.sleep(60)
                            return
                        failed.append((a, b))
                        continue
                    recv = now_ms()
                    want = set(range(a, b + 1, MINUTE))
                    for r in rows:
                        t = int(r[0])
                        if t in want and int(r[6]) < recv:     # 只要已经收盘的
                            if self.insert_kline((s, t, float(r[1]), float(r[2]), float(r[3]), float(r[4]),
                                                  float(r[5]), float(r[7]), int(r[8]), float(r[9]), float(r[10]),
                                                  int(r[6]), None, recv, 'rest', -1)):
                                filled += 1
                if filled:
                    filled_by[s] = (filled, miss[0])
                miss, due = self.missing_minutes(s, now)
                for m in miss:
                    # 只有"请求成功了、币安就是没给这一分钟"才算试过一次；网络出错的不算
                    if not any(a <= m <= b for a, b in failed):
                        self.tries[(s, m)] += 1
            # 往前推进检查起点：已经有了的、或者补了 MAX_TRIES 次还没有的，以后都不再查
            still = [m for m in miss if self.tries[(s, m)] < MAX_TRIES]
            dead = [m for m in miss if self.tries[(s, m)] >= MAX_TRIES]
            if dead:
                self.event(-1, 'gave_up', f'{s} {len(dead)} 分钟，最早 {fmt_ms(dead[0])}')
                log.warning('%s 有 %d 分钟补了 %d 次都没有数据，放弃（最早 %s）', s, len(dead), MAX_TRIES, fmt_ms(dead[0]))
            if due >= self.check_from[s]:
                self.check_from[s] = still[0] if still else due + MINUTE
                for key in [k for k in self.tries if k[0] == s and k[1] < self.check_from[s]]:
                    del self.tries[key]
        if filled_by:
            total = sum(v[0] for v in filled_by.values())
            earliest = min(v[1] for v in filled_by.values())
            names = ','.join(k.replace('USDT', '') for k in filled_by)
            self.stats['backfilled'] += total
            self.event(-1, 'backfill', f'{len(filled_by)} 个币共 {total} 分钟，最早 {fmt_ms(earliest)}：{names}'[:300])
            log.info('用 REST 补了 %d 个币共 %d 分钟（最早 %s）：%s', len(filled_by), total, fmt_ms(earliest), names)

    async def gap_loop(self):
        await asyncio.sleep(GAP_CHECK_SEC)
        while True:
            try:
                await self.check_gaps()
            except asyncio.CancelledError:
                raise
            except Exception as ex:
                log.exception('检查缺失时出错：%r', ex)
            await asyncio.sleep(GAP_CHECK_SEC)

    # ---------- 时钟和日志 ----------
    async def clock_loop(self):
        loop = asyncio.get_running_loop()
        while True:
            try:
                off, rtt = await loop.run_in_executor(None, server_clock_offset, self.rest_base)
                self.event(-1, 'clock', f'offset_ms={off:.0f} rtt_ms={rtt}')
                if abs(off) > 500:
                    log.warning('本机时钟和币安差 %.0f 毫秒，"收到时间"会不准。检查 timedatectl 的时间同步。', off)
            except Exception as ex:
                log.warning('对时失败：%r', ex)
            await asyncio.sleep(3600)

    async def stats_loop(self):
        while True:
            await asyncio.sleep(600)
            parts = [f'{k}={v}' for k, v in sorted(self.stats.items())]
            log.info('过去 10 分钟：%s', ', '.join(parts) or '无数据')
            self.stats.clear()


async def run(args):
    rec = Recorder(args.db, args.symbols, args.ws_base, args.rest_base, args.connections)
    rec.event(-1, 'start', f'symbols={len(rec.symbols)} conns={rec.n_conn}')
    log.info('开始记录 %d 个币，%d 条连接，数据库 %s', len(rec.symbols), rec.n_conn, os.path.abspath(args.db))
    tasks = [asyncio.create_task(rec.conn_loop(i)) for i in range(rec.n_conn)]
    tasks += [asyncio.create_task(c) for c in (rec.gap_loop(), rec.clock_loop(), rec.stats_loop())]
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop.set)
        except (NotImplementedError, RuntimeError):
            pass                                    # Windows 不支持，Ctrl+C 仍然可以停
    stop_task = asyncio.create_task(stop.wait())
    try:
        done, _ = await asyncio.wait(tasks + [stop_task], return_when=asyncio.FIRST_COMPLETED)
    finally:
        for t in tasks + [stop_task]:
            t.cancel()
        await asyncio.gather(*tasks, stop_task, return_exceptions=True)
    crashed = [t for t in done if t is not stop_task and not t.cancelled() and t.exception()]
    if crashed:
        rec.event(-1, 'error', f'task crashed: {crashed[0].exception()!r}'[:300])
        log.error('后台任务意外退出：%r', crashed[0].exception())
    rec.event(-1, 'stop')
    rec.db.close()
    log.info('已停止')
    return 1 if crashed else 0


# ---------- check / status / snapshot ----------
def cmd_check(args):
    ok = True
    print('1) REST 接口和本机时钟')
    try:
        off, rtt = server_clock_offset(args.rest_base)
        print(f'   连上了。往返 {rtt} 毫秒；本机时钟与币安相差 {off:+.0f} 毫秒', '（正常）' if abs(off) < 500 else '（偏大！）')
        if abs(off) >= 500:
            ok = False
            print('   → 运行 sudo timedatectl set-ntp true 打开时间同步，过几分钟再检查')
        rows = http_get_json(f'{args.rest_base}/fapi/v1/klines?symbol=BTCUSDT&interval=1m&limit=1')
        print(f'   BTCUSDT 最新一分钟收盘价 {float(rows[-1][4]):,.2f}')
    except urllib.error.HTTPError as ex:
        ok = False
        print('  ', REGION_HINT if ex.code == 451 else f'失败：HTTP {ex.code}')
    except Exception as ex:
        ok = False
        print(f'   失败：{ex!r}')

    print('2) WebSocket 实时推送（听 8 秒）')

    async def listen():
        from websockets.asyncio.client import connect
        url = f'{args.ws_base}?streams=btcusdt@kline_1m/btcusdt@markPrice@1s'
        n, mark = 0, None
        async with connect(url, open_timeout=20) as ws:
            end = time.monotonic() + 8
            while time.monotonic() < end:
                try:
                    raw = await asyncio.wait_for(ws.recv(), timeout=max(0.1, end - time.monotonic()))
                except asyncio.TimeoutError:
                    break
                n += 1
                d = json.loads(raw).get('data', {})
                if d.get('e') == 'markPriceUpdate':
                    mark = d
        return n, mark

    try:
        n, mark = asyncio.run(listen())
        if n == 0:
            ok = False
            print('   连上了，但 8 秒内没收到任何消息')
        else:
            print(f'   收到 {n} 条消息', end='')
            if mark:
                print(f'；BTC 标记价格 {float(mark["p"]):,.2f}，当前资金费率 {float(mark["r"]) * 100:.4f}%')
            else:
                print()
    except Exception as ex:
        ok = False
        print('  ', REGION_HINT if http_status_of(ex) == 451 else f'失败：{ex!r}')
    print('全部通过，可以开始记录。' if ok else '有检查没通过，先别启动后台服务。')
    return 0 if ok else 1


def pad(x, w):
    # 右对齐，中文字符按两个宽度算，终端里才能对齐
    x = str(x)
    width = sum(2 if unicodedata.east_asian_width(ch) in 'WF' else 1 for ch in x)
    return ' ' * max(0, w - width) + x


def pct(v, q):
    if not v:
        return float('nan')
    v = sorted(v)
    return v[min(len(v) - 1, int(q * (len(v) - 1) + 0.5))]


def cmd_status(args):
    if not os.path.exists(args.db):
        print('还没有数据库：', args.db)
        return 1
    db = open_db(args.db, readonly=True)
    now = now_ms()
    since = (now - args.hours * 3600_000) // MINUTE * MINUTE
    # 多留出一轮补缺口的时间，避免把"正在补"的分钟算成缺失
    due = (now - MINUTE - GRACE_MS - GAP_CHECK_SEC * 1000 - 10_000) // MINUTE * MINUTE
    first, last, n_all = db.execute('SELECT MIN(open_time), MAX(open_time), COUNT(*) FROM kline_1m').fetchone()
    size = sum(os.path.getsize(p) for p in (args.db, args.db + '-wal') if os.path.exists(p)) / 1e6
    print(f'数据库 {os.path.abspath(args.db)}（{size:.1f} MB）')
    if not n_all:
        print('还没有 K 线数据。')
        return 1
    lag_min = (now - last - MINUTE) / 60000
    print(f'K 线共 {n_all:,} 条，{fmt_ms(first)} → {fmt_ms(last)}；最新一条在 {lag_min:.1f} 分钟前收盘',
          '（正常）' if lag_min < 1.5 else '（记录器可能没在运行！用 systemctl status qr-recorder 看看）')
    print(f'\n最近 {args.hours} 小时（{fmt_ms(since)} 起）：')
    W = (10, 7, 7, 9, 10, 10, 12, 10)
    head = ['币种', '应有', '实有', '覆盖率', '实时收到', '事后补的', '延迟中位数', '延迟95%']
    print(''.join(pad(h, w) for h, w in zip(head, W)))
    tot_exp = tot_have = 0
    all_lat = []
    in_db = [r[0] for r in db.execute('SELECT DISTINCT symbol FROM kline_1m')]
    for s in sorted(set(in_db) | {x.upper() for x in args.symbols}):
        s_first = db.execute('SELECT MIN(open_time) FROM kline_1m WHERE symbol=?', (s,)).fetchone()[0]
        if s_first is None:
            print(pad(s, W[0]) + pad('完全没有数据，检查币种名称是否正确', 40))
            continue
        lo = max(since, s_first)
        exp = max(0, (due - lo) // MINUTE + 1)
        n, n_ws, n_rest = db.execute(
            "SELECT COUNT(*), SUM(source='ws'), SUM(source='rest') FROM kline_1m "
            'WHERE symbol=? AND open_time BETWEEN ? AND ?', (s, lo, due)).fetchone()
        lat = [r[0] for r in db.execute(
            "SELECT recv_time - close_time FROM kline_1m WHERE symbol=? AND source='ws' AND open_time BETWEEN ? AND ?",
            (s, lo, due))]
        all_lat += lat
        tot_exp += exp; tot_have += n
        cov = n / exp * 100 if exp else float('nan')
        cells = [s, exp, n, f'{cov:.2f}%', n_ws or 0, n_rest or 0, f'{pct(lat, .5):.0f}ms', f'{pct(lat, .95):.0f}ms']
        print(''.join(pad(c, w) for c, w in zip(cells, W)))
    if tot_exp:
        cells = ['合计', tot_exp, tot_have, f'{tot_have / tot_exp * 100:.2f}%', '', '',
                 f'{pct(all_lat, .5):.0f}ms', f'{pct(all_lat, .95):.0f}ms']
        print(''.join(pad(c, w) for c, w in zip(cells, W)))
    print('（延迟 = 本机收到时间 − K 线收盘时间）')

    n_mark, n_fr = db.execute('SELECT COUNT(*), COUNT(funding_rate) FROM mark_1m WHERE minute >= ?', (since,)).fetchone()
    print(f'\n标记价格/资金费率快照：{n_mark:,} 条（含资金费率 {n_fr:,} 条）')

    print('\n连接事件：')
    rows = db.execute('SELECT kind, COUNT(*) FROM events WHERE ts >= ? GROUP BY kind ORDER BY kind', (since,)).fetchall()
    print('   ' + ('，'.join(f'{k} {c} 次' for k, c in rows) if rows else '无'))
    clk = db.execute("SELECT ts, detail FROM events WHERE kind='clock' ORDER BY ts DESC LIMIT 1").fetchone()
    if clk:
        print(f'   最近一次对时（{fmt_ms(clk[0])}）：{clk[1]}')
    errs = db.execute("SELECT ts, conn, kind, detail FROM events WHERE kind IN ('error','gave_up') AND ts >= ? "
                      'ORDER BY ts DESC LIMIT 5', (since,)).fetchall()
    if errs:
        print('   最近的错误（gave_up = 补了几次都没有数据，放弃了）：')
        for ts, c, k, d in errs:
            print(f'     {fmt_ms(ts)}  连接{c}  {k}  {d}')
    return 0


def cmd_snapshot(args):
    out = args.out or os.path.join(os.path.dirname(os.path.abspath(args.db)),
                                   time.strftime('snapshot_%Y%m%d_%H%M.db', time.gmtime()))
    src = open_db(args.db, readonly=True)
    dst = sqlite3.connect(out)
    src.backup(dst)                 # 在线备份：记录器不用停，得到的是一致的副本
    dst.close(); src.close()
    print(f'快照已保存：{out}（{os.path.getsize(out) / 1e6:.1f} MB）')
    return 0


def main():
    p = argparse.ArgumentParser(description='币安 USDⓈ-M 永续合约实时行情记录器')
    p.add_argument('command', choices=['run', 'check', 'status', 'snapshot'])
    p.add_argument('--db', default=DEFAULT_DB, help='SQLite 数据库路径')
    p.add_argument('--symbols', nargs='+', default=SYMBOLS)
    p.add_argument('--connections', type=int, default=N_CONN)
    p.add_argument('--hours', type=int, default=24, help='status 统计最近几小时')
    p.add_argument('--out', default=None, help='snapshot 的输出路径')
    p.add_argument('--ws-base', default=WS_BASE, help=argparse.SUPPRESS)
    p.add_argument('--rest-base', default=REST_BASE, help=argparse.SUPPRESS)
    args = p.parse_args()
    logging.Formatter.converter = time.gmtime          # 日志时间统一用 UTC，和数据库里的时间对得上
    logging.basicConfig(level=logging.INFO, format='%(asctime)s UTC %(levelname)s %(message)s',
                        stream=sys.stdout)
    if args.command == 'run':
        try:
            return asyncio.run(run(args))
        except KeyboardInterrupt:
            return 0
    return {'check': cmd_check, 'status': cmd_status, 'snapshot': cmd_snapshot}[args.command](args)


if __name__ == '__main__':
    sys.exit(main())
