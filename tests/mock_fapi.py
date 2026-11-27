"""假的币安 fapi 公开接口，用合成数据。'现在几点'由请求头 X-Fake-Now 决定。"""
import json, threading, urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import numpy as np

HOUR = 3_600_000
SYMBOLS = ['BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'TRXUSDT',
           'AVAXUSDT', 'LINKUSDT', 'DOTUSDT', 'LTCUSDT', 'BCHUSDT', 'ATOMUSDT', 'ETCUSDT', 'XLMUSDT',
           'FILUSDT', 'UNIUSDT', 'NEARUSDT', 'AAVEUSDT']
BASE = [90000, 3000, 600, 150, 0.6, 0.15, 0.5, 0.12, 30, 15, 6, 80, 400, 8, 20, 0.12, 5, 7, 3, 150]
STEP = {'BTCUSDT': 0.001, 'ETHUSDT': 0.001, 'BNBUSDT': 0.01, 'SOLUSDT': 0.01, 'XRPUSDT': 0.1, 'DOGEUSDT': 1,
        'ADAUSDT': 1, 'TRXUSDT': 1, 'AVAXUSDT': 1, 'LINKUSDT': 0.01, 'DOTUSDT': 0.1, 'LTCUSDT': 0.001,
        'BCHUSDT': 0.001, 'ATOMUSDT': 0.01, 'ETCUSDT': 0.01, 'XLMUSDT': 1, 'FILUSDT': 0.1, 'UNIUSDT': 1,
        'NEARUSDT': 1, 'AAVEUSDT': 0.1}
MINN = {'BTCUSDT': 100, 'ETHUSDT': 20}


class Market:
    def __init__(self, h0, n_days, seed=0, tight=False, tie_funding=False):
        rng = np.random.default_rng(seed)
        self.h0, self.T, self.tight = h0, n_days * 24, tight
        A = len(SYMBOLS)
        common = rng.normal(0, 0.006, self.T)[:, None]
        drift = np.cumsum(rng.normal(0, 0.0004, (self.T, A)), axis=0) * 0.02     # 慢慢变化的趋势 → 动量有点用
        r = common + drift + rng.normal(0, 0.008, (self.T, A))
        self.close = np.array(BASE) * np.exp(np.cumsum(r, axis=0))
        self.open = np.vstack([self.close[:1], self.close[:-1]])
        self.funding = {}
        for a, s in enumerate(SYMBOLS):
            every = 4 if s == 'NEARUSDT' else 8
            hrs = np.arange(0, self.T, every)
            x, rates = 0.0, []
            for _ in hrs:
                x = 0.9 * x + rng.normal(0, 1.5e-4)
                v = 1e-4 if (tie_funding and rng.random() < 0.6) else round(1e-4 + x, 8)
                rates.append(v)
            jitter = rng.integers(0, 10, len(hrs))
            self.funding[s] = [(int(h0 + h * HOUR + j), float(v), float(self.close[h - 1, a]) if h > 0 else BASE[a])
                               for h, j, v in zip(hrs, jitter, rates)]
        self.fail = {}          # (端点, 币) -> 在这个时刻之前都返回 500
        self.calls = []

    def idx_closed(self, now):
        return (now - self.h0) // HOUR - 1        # 最近一根已经收盘的 K 线

    def klines(self, q, now):
        s = q['symbol']; a = SYMBOLS.index(s)
        st, en, lim = int(q['startTime']), int(q.get('endTime', 10 ** 15)), int(q.get('limit', 500))
        i0 = max(0, -(-(st - self.h0) // HOUR))
        out = []
        i = i0
        while len(out) < lim and i < self.T:
            ot = self.h0 + i * HOUR
            if ot > en or ot > now:
                break
            c = self.close[i, a] if ot + HOUR - 1 < now else self.close[i, a] * 1.05   # 没收盘的那根是"半成品"
            out.append([ot, f'{self.open[i, a]:.8f}', '0', '0', f'{c:.8f}', '1', ot + HOUR - 1, '1', 10, '0', '0', '0'])
            i += 1
        return out

    def funding_rate(self, q, now):
        s = q['symbol']; st = int(q.get('startTime', 0)); en = min(int(q.get('endTime', 10 ** 15)), now)
        lim = int(q.get('limit', 100))
        rows = [r for r in self.funding[s] if st <= r[0] <= en][:lim]
        return [{'symbol': s, 'fundingTime': t, 'fundingRate': f'{v:.8f}', 'markPrice': f'{m:.8f}'} for t, v, m in rows]

    def depth(self, q, now):
        s = q['symbol']; a = SYMBOLS.index(s)
        p = float(self.close[self.idx_closed(now), a])
        if self.tight:
            return {'bids': [[f'{p:.10f}', '1e12']], 'asks': [[f'{p:.10f}', '1e12']]}
        q_lvl = 3000 / p
        bids = [[f'{p * (1 - 0.00005 - 0.0001 * j):.10f}', f'{q_lvl:.6f}'] for j in range(20)]
        asks = [[f'{p * (1 + 0.00005 + 0.0001 * j):.10f}', f'{q_lvl:.6f}'] for j in range(20)]
        return {'lastUpdateId': 1, 'E': now, 'T': now, 'bids': bids, 'asks': asks}

    def exchange_info(self):
        out = []
        for s in SYMBOLS:
            st = 1e-8 if self.tight else STEP[s]
            out.append({'symbol': s, 'status': 'TRADING', 'contractType': 'PERPETUAL', 'filters': [
                {'filterType': 'LOT_SIZE', 'stepSize': f'{st:g}', 'minQty': f'{st:g}', 'maxQty': '1000000000'},
                {'filterType': 'MARKET_LOT_SIZE', 'stepSize': f'{st:g}', 'minQty': f'{st:g}', 'maxQty': '1000000000'},
                {'filterType': 'MIN_NOTIONAL', 'notional': str(MINN.get(s, 5))}]})
        out.append({'symbol': 'FOOUSDT', 'status': 'TRADING', 'filters': []})
        return {'symbols': out}


def serve(market, port=0):
    class H(BaseHTTPRequestHandler):
        def log_message(self, *a):
            pass

        def do_GET(self):
            u = urllib.parse.urlparse(self.path)
            q = dict(urllib.parse.parse_qsl(u.query))
            now = int(self.headers.get('X-Fake-Now'))
            market.calls.append((u.path, q.get('symbol'), now))
            key = (u.path.rsplit('/', 1)[-1], q.get('symbol'))
            if market.fail.get(key, -1) > now or market.fail.get((key[0], None), -1) > now:
                self.send_response(500); self.end_headers(); return
            if u.path == '/fapi/v1/time':
                body = {'serverTime': now}
            elif u.path == '/fapi/v1/klines':
                body = market.klines(q, now)
            elif u.path == '/fapi/v1/fundingRate':
                body = market.funding_rate(q, now)
            elif u.path == '/fapi/v1/depth':
                body = market.depth(q, now)
            elif u.path == '/fapi/v1/exchangeInfo':
                body = market.exchange_info()
            else:
                self.send_response(404); self.end_headers(); return
            data = json.dumps(body).encode()
            self.send_response(200)
            self.send_header('Content-Type', 'application/json')
            self.end_headers()
            self.wfile.write(data)

    srv = ThreadingHTTPServer(('127.0.0.1', port), H)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return srv, f'http://127.0.0.1:{srv.server_address[1]}'
