"""
行情记录器的补缺口逻辑：
  1. 网络连续出错时，缺的分钟不能被当成"补过 3 次、放弃"，网络恢复后要补上
  2. 币安确实没有的分钟，试 3 次后放弃，不会一直重试
  3. 重启后，最近 7 天里以前没补上的内部缺口要重新查、补上
用法：python tests/test_recorder_gaps.py
"""
import asyncio, json, os, sys, tempfile, threading, time, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, os.path.join(HERE, '..', 'live'))
import recorder

MIN = 60_000
STATE = {'fail': 0, 'calls': 0, 'holes': set()}     # fail：接下来几次请求返回 500；holes：币安"确实没有"的分钟


class H(BaseHTTPRequestHandler):
    def log_message(self, *a):
        pass

    def do_GET(self):
        STATE['calls'] += 1
        if STATE['fail'] > 0:
            STATE['fail'] -= 1
            self.send_response(500); self.end_headers(); return
        q = dict(urllib.parse.parse_qsl(urllib.parse.urlparse(self.path).query))
        st, en, lim = int(q['startTime']), int(q['endTime']), int(q.get('limit', 1500))
        rows = []
        for t in range(st // MIN * MIN, en + 1, MIN):
            if t in STATE['holes']:
                continue
            rows.append([t, '1', '1', '1', '1', '1', t + MIN - 1, '1', 1, '0', '0', '0'])
            if len(rows) >= lim:
                break
        body = json.dumps(rows).encode()
        self.send_response(200); self.send_header('Content-Type', 'application/json'); self.end_headers()
        self.wfile.write(body)


srv = ThreadingHTTPServer(('127.0.0.1', 0), H)
threading.Thread(target=srv.serve_forever, daemon=True).start()
base = f'http://127.0.0.1:{srv.server_address[1]}'
DB = os.path.join(tempfile.mkdtemp(), 'live.db')
SYM = 'BTCUSDT'


def seed(db, t0, t1, skip=()):
    for t in range(t0, t1, MIN):
        if t not in skip:
            db.execute('INSERT OR IGNORE INTO kline_1m VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)',
                       (SYM, t, 1, 1, 1, 1, 1, 1, 1, 0, 0, t + MIN - 1, t + MIN, t + MIN + 100, 'ws', 0))


def have(db, t0, t1):
    return db.execute('SELECT COUNT(*) FROM kline_1m WHERE symbol=? AND open_time>=? AND open_time<?', (SYM, t0, t1)).fetchone()[0]


async def main():
    now = recorder.now_ms() // MIN * MIN
    # ---------- 1 + 2：已经在运行的记录器，中间缺了 10 分钟；其中 1 分钟币安"确实没有"
    db = recorder.open_db(DB)
    t0 = now - 60 * MIN
    gap = list(range(now - 30 * MIN, now - 20 * MIN, MIN))
    seed(db, t0, now - 2 * MIN, skip=gap)
    STATE['holes'] = {gap[3]}
    rec = recorder.Recorder(DB, [SYM], recorder.WS_BASE, base, 1)
    rec.check_from[SYM] = t0
    STATE['fail'] = 10 ** 6                                   # 网络一直坏
    for _ in range(6):                                        # 6 轮，超过 MAX_TRIES=3
        await rec.check_gaps(now)
    assert have(rec.db, gap[0], gap[-1] + MIN) == 0
    assert rec.check_from[SYM] <= gap[0], '网络出错时不应该把缺口当成"放弃"往后跳'
    gave_up = rec.db.execute("SELECT COUNT(*) FROM events WHERE kind='gave_up'").fetchone()[0]
    assert gave_up == 0, '网络出错不应该算作"试过"'
    STATE['fail'] = 0                                         # 网络恢复
    for _ in range(4):
        await rec.check_gaps(now)
    got = have(rec.db, gap[0], gap[-1] + MIN)
    assert got == len(gap) - 1, got                           # 除了币安确实没有的那 1 分钟，全补上了
    gave_up = rec.db.execute("SELECT detail FROM events WHERE kind='gave_up'").fetchall()
    assert len(gave_up) == 1 and '1 分钟' in gave_up[0][0], gave_up
    assert rec.check_from[SYM] > gap[-1], '放弃那 1 分钟后，检查起点应该往后走'
    print('1、2 通过：网络坏的时候不放弃，恢复后补上；币安确实没有的 1 分钟试 3 次后放弃')
    rec.db.close()

    # ---------- 3：重启后，最近 7 天里以前留下的内部缺口要重新补
    DB2 = os.path.join(tempfile.mkdtemp(), 'live.db')
    db2 = recorder.open_db(DB2)
    old_gap = list(range(now - 3 * 1440 * MIN, now - 3 * 1440 * MIN + 5 * MIN, MIN))   # 3 天前缺了 5 分钟
    very_old = list(range(now - 9 * 1440 * MIN, now - 9 * 1440 * MIN + 5 * MIN, MIN))  # 9 天前缺的：超过 7 天，不管
    seed(db2, now - 10 * 1440 * MIN, now - 2 * MIN, skip=set(old_gap) | set(very_old))
    db2.close()
    STATE['holes'] = set()
    rec2 = recorder.Recorder(DB2, [SYM], recorder.WS_BASE, base, 1)
    assert rec2.check_from[SYM] <= old_gap[0], '重启后应该从 7 天前查起'
    for _ in range(3):
        await rec2.check_gaps(now)
    assert have(rec2.db, old_gap[0], old_gap[-1] + MIN) == len(old_gap), '3 天前的内部缺口没补上'
    assert have(rec2.db, very_old[0], very_old[-1] + MIN) == 0
    print('3 通过：重启后把 7 天内的旧缺口补上了，超过 7 天的不动')
    print('全部通过')

asyncio.run(main())
