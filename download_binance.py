"""
下载 Binance USDT 永续合约的 1 分钟 K 线，整理成和 G-Research 比赛相同的格式，
并按同样的公式计算 Target（未来 15 分钟、剔除大盘后的残差收益）。

用法（在仓库根目录打开命令行）：
    pip install pandas pyarrow
    python download_binance.py                       # 默认：20 个币，2023-01 到上个月
    python download_binance.py --start 2024-01       # 只要 2024 年以后
    python download_binance.py --skip-download       # 不下载，只用已下载的文件重新整理

中断了直接重新运行即可：已经下载并校验过的文件会自动跳过（断点续传）。

输出（默认都在脚本所在的文件夹下）：
    raw\\futures_um_1m\\<币>\\*.zip     原始月度文件（Binance 官方格式，留着以后还能用）
    data\\train.parquet                和 G-Research 的 train.csv 同样的列，另加 Quote_Volume、Taker_Buy_Volume
    data\\asset_details.csv            Asset_ID, Weight, Asset_Name, Symbol
    data\\download_report.csv          每个币的数据覆盖情况，跑完先看这个

注意：中国大陆无法直接访问 Binance。需要在能访问 data.binance.vision 的网络环境下运行。
"""
import argparse
import datetime as dt
import hashlib
import io
import os
import sys
import time
import urllib.error
import urllib.request
import zipfile
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path

try:
    import numpy as np
    import pandas as pd
    import pyarrow as pa
    import pyarrow.parquet as pq
except ImportError:
    sys.exit('缺少依赖，请先运行：pip install pandas pyarrow')

# ======================= 可以改的设置 =======================
DEFAULT_BASE_DIR = None            # 不指定 --base-dir 时，数据放在脚本所在的文件夹
DEFAULT_START = '2023-01'
# 20 个主流币的 USDT 永续合约。前 10 个里有不少和 G-Research 的 14 个币重合，方便以后比较"信号衰减"
DEFAULT_SYMBOLS = [
    'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'TRXUSDT',
    'AVAXUSDT', 'LINKUSDT', 'DOTUSDT', 'LTCUSDT', 'BCHUSDT', 'ATOMUSDT', 'ETCUSDT', 'XLMUSDT',
    'FILUSDT', 'UNIUSDT', 'NEARUSDT', 'AAVEUSDT',
]
BASE_URL = 'https://data.binance.vision/data/futures/um/monthly/klines'
WORKERS = 8
# Target 的参数，与 G-Research 一致
BETA_WINDOW = 3750
FFILL_LIMIT = 60
# ===========================================================

COLS = ['open_time', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'quote_volume',
        'count', 'taker_buy_volume', 'taker_buy_quote_volume', 'ignore']


def last_complete_month():
    first_of_this_month = dt.date.today().replace(day=1)
    return (first_of_this_month - dt.timedelta(days=1)).strftime('%Y-%m')


def month_range(start, end):
    y, m = map(int, start.split('-'))
    ey, em = map(int, end.split('-'))
    out = []
    while (y, m) <= (ey, em):
        out.append(f'{y:04d}-{m:02d}')
        y, m = (y + 1, 1) if m == 12 else (y, m + 1)
    return out


# ----------------------------------------------------------------- 下载
def fetch(url, tries=4, timeout=60):
    """返回内容；404 返回 None；其他错误重试几次后抛出。"""
    for i in range(tries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': 'Mozilla/5.0'})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return r.read()
        except urllib.error.HTTPError as e:
            if e.code == 404:
                return None
            if e.code in (403, 451):
                raise RuntimeError(f'HTTP {e.code}：当前网络无法访问 Binance（地区限制）。请换网络环境后重试。') from e
            err = e
        except Exception as e:  # 网络抖动、超时等
            err = e
        time.sleep(2 ** i)
    raise RuntimeError(f'下载失败 {url}: {err}')


def download_one(symbol, ym, raw_dir, base_url):
    name = f'{symbol}-1m-{ym}.zip'
    path = raw_dir / symbol / name
    if path.exists() and path.stat().st_size > 0:
        return 'exists'
    url = f'{base_url}/{symbol}/1m/{name}'
    for attempt in range(2):
        data = fetch(url)
        if data is None:
            return 'missing'
        chk = fetch(url + '.CHECKSUM')
        if chk is not None:
            expected = chk.decode('utf-8', 'ignore').split()[0].strip().lower()
            if hashlib.sha256(data).hexdigest() != expected:
                continue  # 校验不通过，重下一次
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix('.zip.part')
        tmp.write_bytes(data)
        os.replace(tmp, path)  # 写完再改名，中途断掉不会留下坏文件
        return 'ok'
    return 'checksum_failed'


def download_all(symbols, months, raw_dir, base_url):
    jobs = [(s, m) for s in symbols for m in months]
    print(f'准备下载 {len(symbols)} 个币 × {len(months)} 个月 = {len(jobs)} 个文件 → {raw_dir}')
    status, t0 = {}, time.time()
    with ThreadPoolExecutor(max_workers=WORKERS) as ex:
        futs = {ex.submit(download_one, s, m, raw_dir, base_url): (s, m) for s, m in jobs}
        for i, f in enumerate(as_completed(futs), 1):
            status[futs[f]] = f.result()  # 地区限制等致命错误会在这里抛出并停止
            if i % 50 == 0 or i == len(jobs):
                counts = pd.Series(list(status.values())).value_counts().to_dict()
                print(f'  {i}/{len(jobs)}  {counts}  已用 {time.time() - t0:.0f} 秒')
    bad = [k for k, v in status.items() if v == 'checksum_failed']
    if bad:
        print(f'警告：{len(bad)} 个文件校验失败，重新运行脚本会再试一次：{bad[:5]}')
    return status


# ----------------------------------------------------------------- 读取
def read_zip(path):
    with zipfile.ZipFile(path) as z:
        raw = z.read(z.namelist()[0])
    has_header = not raw[:1].isdigit()  # 新文件第一行是列名，旧文件没有
    d = pd.read_csv(io.BytesIO(raw), header=0 if has_header else None)
    d = d.iloc[:, :len(COLS)]
    d.columns = COLS[:d.shape[1]]
    ot = d['open_time'].astype('int64')
    if ot.max() > 1e14:  # 微秒时间戳 → 毫秒
        ot = ot // 1000
    d['open_time'] = ot
    return d


def read_symbol(symbol, raw_dir, months):
    files = [raw_dir / symbol / f'{symbol}-1m-{m}.zip' for m in months]
    files = [f for f in files if f.exists()]
    if not files:
        return None
    d = pd.concat([read_zip(f) for f in files], ignore_index=True)
    ts = d['open_time'] // 1000
    vol = d['volume'].astype('float64')
    out = pd.DataFrame({
        'timestamp': (ts - ts % 60).astype('int64'),
        'Count': d['count'].astype('float64'),
        'Open': d['open'].astype('float64'),
        'High': d['high'].astype('float64'),
        'Low': d['low'].astype('float64'),
        'Close': d['close'].astype('float64'),
        'Volume': vol,
        'VWAP': np.where(vol > 0, d['quote_volume'].astype('float64') / vol.where(vol > 0), np.nan),
        'Quote_Volume': d['quote_volume'].astype('float64'),
        'Taker_Buy_Volume': d['taker_buy_volume'].astype('float64'),
    })
    return out.drop_duplicates('timestamp', keep='last').sort_values('timestamp').reset_index(drop=True)


# ----------------------------------------------------------------- Target
def compute_target(close_w, w):
    """
    与 G-Research 相同的定义：
      R(t)    = log(P(t+16) / P(t+1))
      M(t)    = 按权重对所有币的 R 做加权平均（"大盘"）
      beta    = rolling_mean(M*R) / rolling_mean(M^2)，窗口 3750 分钟
      Target  = R - beta * M
    """
    missing = close_w.isna()
    lc = np.log(close_w.ffill(limit=FFILL_LIMIT))
    R = lc.shift(-16) - lc.shift(-1)
    del lc
    ok = R.notna().values
    num = np.where(ok, R.values, 0.0) @ w
    den = ok.astype('float64') @ w
    with np.errstate(invalid='ignore', divide='ignore'):
        M = pd.Series(np.where(den > 0, num / den, np.nan), index=R.index)
    minp = int(BETA_WINDOW * 0.8)
    beta = R.mul(M, axis=0).rolling(BETA_WINDOW, min_periods=minp).mean().div(
        (M ** 2).rolling(BETA_WINDOW, min_periods=minp).mean(), axis=0)
    target = R - beta.mul(M, axis=0)
    return target.mask(missing)  # 那一分钟本身没有数据的，Target 为空


# ----------------------------------------------------------------- 整理
def build(symbols, months, raw_dir, out_dir):
    out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    print('\n第 1 遍：读取每个币，统计覆盖情况 ...')
    closes, report, dollar_vol = {}, [], {}
    for s in symbols:
        d = read_symbol(s, raw_dir, months)
        if d is None or len(d) == 0:
            print(f'  {s}: 没有数据，跳过')
            continue
        closes[s] = d.set_index('timestamp')['Close']
        days = (d.timestamp.max() - d.timestamp.min()) / 86400 + 1 / 1440
        dollar_vol[s] = d['Quote_Volume'].sum() / days
        expected = (d.timestamp.max() - d.timestamp.min()) // 60 + 1
        have = {f'{m}' for m in months if (raw_dir / s / f'{s}-1m-{m}.zip').exists()}
        report.append({
            'Symbol': s,
            'first': pd.to_datetime(d.timestamp.min(), unit='s'),
            'last': pd.to_datetime(d.timestamp.max(), unit='s'),
            'rows': len(d),
            'missing_minutes_%': round((1 - len(d) / expected) * 100, 3),
            'months_missing': ','.join(m for m in months if m not in have),
            'avg_daily_volume_musdt': round(dollar_vol[s] / 1e6, 1),
        })
        print(f'  {s}: {len(d):,} 行')
    if not closes:
        sys.exit('一个币的数据都没有读到，请检查下载是否成功。')

    syms = list(closes)
    # 权重：日均成交额（百万 USDT）取对数，最小为 1。只用于计算"大盘"和评价，不是特征
    w = np.array([max(np.log(dollar_vol[s] / 1e6), 1.0) for s in syms])
    assets = pd.DataFrame({'Asset_ID': range(len(syms)), 'Weight': w.round(6),
                           'Asset_Name': [s.replace('USDT', '') for s in syms], 'Symbol': syms})

    print('\n计算 Target ...')
    t_min = min(c.index.min() for c in closes.values())
    t_max = max(c.index.max() for c in closes.values())
    grid = np.arange(t_min, t_max + 60, 60)
    close_w = pd.DataFrame({s: closes[s].reindex(grid) for s in syms}, index=grid)
    del closes
    target_w = compute_target(close_w, w).astype('float32')
    del close_w

    print('\n第 2 遍：写入 train.parquet ...')
    schema = pa.schema([('timestamp', pa.int64()), ('Asset_ID', pa.int32())] +
                       [(c, pa.float32()) for c in ['Count', 'Open', 'High', 'Low', 'Close', 'Volume',
                                                    'VWAP', 'Target', 'Quote_Volume', 'Taker_Buy_Volume']])
    out_path = out_dir / 'train.parquet'
    tmp_path = out_dir / 'train.parquet.part'
    with pq.ParquetWriter(tmp_path, schema, compression='zstd') as writer:
        for aid, s in enumerate(syms):
            d = read_symbol(s, raw_dir, months)
            d['Asset_ID'] = aid
            d['Target'] = target_w[s].reindex(d.timestamp.values).values
            d = d[schema.names]
            year = pd.to_datetime(d.timestamp, unit='s').dt.year
            for _, g in d.groupby(year):  # 每个币每年一个 row group，按时间筛选时读得快
                writer.write_table(pa.Table.from_pandas(g, schema=schema, preserve_index=False))
    os.replace(tmp_path, out_path)
    assets.to_csv(out_dir / 'asset_details.csv', index=False)
    rep = pd.DataFrame(report).merge(assets[['Symbol', 'Asset_ID', 'Weight']], on='Symbol')
    rep.to_csv(out_dir / 'download_report.csv', index=False)

    size_mb = out_path.stat().st_size / 1e6
    print(f'\n完成，用时 {time.time() - t0:.0f} 秒')
    print(f'  {out_path}  ({size_mb:,.0f} MB)')
    print(f'  {out_dir / "asset_details.csv"}')
    print(f'  {out_dir / "download_report.csv"}')
    with pd.option_context('display.width', 200, 'display.max_columns', 20):
        print(rep.to_string(index=False))


def main():
    ap = argparse.ArgumentParser(description='下载 Binance USDT 永续 1m K 线并整理成 G-Research 格式')
    ap.add_argument('--base-dir', default=None, help='输出根目录，默认是脚本所在的文件夹')
    ap.add_argument('--start', default=DEFAULT_START, help='起始月份 YYYY-MM，默认 2023-01')
    ap.add_argument('--end', default=None, help='结束月份 YYYY-MM，默认上个月')
    ap.add_argument('--symbols', nargs='*', default=None, help='币种列表，默认 20 个主流币')
    ap.add_argument('--skip-download', action='store_true', help='不下载，只整理已有文件')
    ap.add_argument('--base-url', default=BASE_URL, help=argparse.SUPPRESS)
    a = ap.parse_args()

    if a.base_dir:
        base = Path(a.base_dir)
    elif DEFAULT_BASE_DIR and Path(DEFAULT_BASE_DIR).exists():
        base = Path(DEFAULT_BASE_DIR)
    else:
        base = Path(__file__).resolve().parent
    raw_dir = base / 'raw' / 'futures_um_1m'
    out_dir = base / 'data'
    symbols = [s.upper() for s in (a.symbols or DEFAULT_SYMBOLS)]
    months = month_range(a.start, a.end or last_complete_month())
    print(f'根目录：{base}\n时间：{months[0]} → {months[-1]}（{len(months)} 个月）\n币种：{", ".join(symbols)}')

    if not a.skip_download:
        download_all(symbols, months, raw_dir, a.base_url.rstrip('/'))
    build(symbols, months, raw_dir, out_dir)


if __name__ == '__main__':
    main()
