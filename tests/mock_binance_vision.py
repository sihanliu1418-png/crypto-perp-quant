"""生成一个假的 data.binance.vision 目录树，用来测试 download_binance_hourly.py。"""
import io, zipfile, hashlib, sys, calendar
from pathlib import Path
import numpy as np, pandas as pd
root = Path(sys.argv[1]) / 'data'
rng = np.random.default_rng(1)
syms = ['BTCUSDT', 'NEARUSDT', 'AAVEUSDT']
months = ['2021-01', '2021-02', '2021-03']

def put(rel, csv_text, bad_checksum=False):
    p = root / rel; p.parent.mkdir(parents=True, exist_ok=True)
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, 'w') as z:
        z.writestr(p.name.replace('.zip', '.csv'), csv_text)
    data = buf.getvalue(); p.write_bytes(data)
    h = hashlib.sha256(data).hexdigest()
    if bad_checksum: h = '0' * 64
    (p.parent / (p.name + '.CHECKSUM')).write_text(f'{h}  {p.name}\n')

for si, s in enumerate(syms):
    price = [30000, 2.0, 80.0][si]
    for mi, ym in enumerate(months):
        y, m = map(int, ym.split('-'))
        t0 = pd.Timestamp(f'{ym}-01', tz='UTC'); n_h = calendar.monthrange(y, m)[1] * 24
        ot = (t0.value // 10**6) + np.arange(n_h) * 3_600_000
        if s == 'AAVEUSDT' and ym == '2021-02':
            ot = ot[ot != ot[100]]  # 缺一个小时
        c = price * np.exp(np.cumsum(rng.normal(0, 0.01, len(ot))))
        o = np.r_[c[0], c[:-1]]; h = np.maximum(o, c) * 1.002; l = np.minimum(o, c) * 0.998
        v = rng.uniform(100, 1000, len(ot))
        k = pd.DataFrame({'open_time': ot, 'open': o, 'high': h, 'low': l, 'close': c, 'volume': v,
                          'close_time': ot + 3_599_999, 'quote_volume': v * c, 'count': rng.integers(100, 1000, len(ot)),
                          'taker_buy_volume': v * 0.5, 'taker_buy_quote_volume': v * c * 0.5, 'ignore': 0})
        put(f'futures/um/monthly/klines/{s}/1h/{s}-1h-{ym}.zip', k.to_csv(index=False, header=(mi > 0)))
        pr = k.copy(); 
        for col in ['open', 'high', 'low', 'close']: pr[col] = rng.normal(0, 3e-4, len(ot))
        for col in ['volume', 'quote_volume', 'count', 'taker_buy_volume', 'taker_buy_quote_volume']: pr[col] = 0
        put(f'futures/um/monthly/premiumIndexKlines/{s}/1h/{s}-1h-{ym}.zip', pr.to_csv(index=False))
        ft = (t0.value // 10**6) + np.arange(0, n_h, 8) * 3_600_000 + rng.integers(0, 10, n_h // 8)  # 结算时间带几毫秒偏差
        f = pd.DataFrame({'calc_time': ft, 'funding_interval_hours': 8, 'last_funding_rate': rng.normal(1e-4, 1e-4, len(ft)).round(8)})
        put(f'futures/um/monthly/fundingRate/{s}/{s}-fundingRate-{ym}.zip', f.to_csv(index=False, header=not (s == 'NEARUSDT' and ym == '2021-01')))
        for d in range(1, calendar.monthrange(y, m)[1] + 1):
            day = f'{ym}-{d:02d}'
            if s == 'NEARUSDT' and day < '2021-01-15':
                continue  # 模拟：持仓量数据晚一点才有
            ts = pd.date_range(day, periods=288, freq='5min') + pd.Timedelta(minutes=5)
            mt = pd.DataFrame({'create_time': ts.strftime('%Y-%m-%d %H:%M:%S'), 'symbol': s,
                               'sum_open_interest': rng.uniform(1e3, 2e3, 288), 'sum_open_interest_value': rng.uniform(1e7, 2e7, 288),
                               'count_toptrader_long_short_ratio': rng.uniform(0.5, 2, 288), 'sum_toptrader_long_short_ratio': rng.uniform(0.5, 2, 288),
                               'count_long_short_ratio': rng.uniform(0.5, 2, 288), 'sum_taker_long_short_vol_ratio': rng.uniform(0.5, 2, 288)})
            if day == '2021-02-03':
                mt['create_time'] = (ts.tz_localize('UTC').asi8 // 10**6)  # 有的文件时间是毫秒数字
            put(f'futures/um/daily/metrics/{s}/{s}-metrics-{day}.zip', mt.to_csv(index=False),
                bad_checksum=(s == 'AAVEUSDT' and day == '2021-03-10'))
print('mock written to', root)
