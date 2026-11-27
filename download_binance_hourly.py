"""
第四部分用的数据：Binance USDT 永续合约的 1 小时 K 线 + 资金费率 + 期货溢价 + 持仓量，
整理成一张"每小时 × 每个币"的表。

为什么要这些：
    第三部分发现，15 分钟的信号太短，赚的不够付手续费。第四部分改成猜"1 天到 2 周以后谁强谁弱"，
    需要能管更久的线索，以及更长的历史（按天、按周算，样本少很多，所以从 2021 年开始下）。

用法（在仓库根目录打开命令行）：
    python download_binance_hourly.py --probe          # 第一步：每种数据先各试下一两个文件，检查格式（1 分钟）
    python download_binance_hourly.py                  # 第二步：正式下载 + 整理（大约半小时到一小时）
    python download_binance_hourly.py --skip-download  # 不下载，只用已下载的文件重新整理

中断了直接重新运行即可：已经下载并校验过的文件会自动跳过（断点续传）。

下载的四种数据（都来自 Binance 官方公开数据 data.binance.vision，免费，不需要账号）：
    klines              1 小时 K 线：开高低收、成交量、成交笔数、主动买入量
    premiumIndexKlines  1 小时"溢价指数"：合约价格比现货价格贵（正）还是便宜（负）百分之几
    fundingRate         资金费率：每次结算（一般每 8 小时一次）做多的人付给做空的人的比例（负数就反过来）
    metrics             持仓量和多空人数比：每 5 分钟一个快照，每天一个文件

输出（默认都在脚本所在的文件夹下）：
    raw\\hourly\\<数据类型>\\<币>\\*.zip      原始文件（官方格式，留着以后还能用）
    data_hourly\\hourly.parquet              整理好的表，列的含义见文件末尾的 COLUMN_NOTES
    data_hourly\\asset_details.csv           Asset_ID, Weight, Asset_Name, Symbol（和 data\\asset_details.csv 的编号一致）
    data_hourly\\download_report_hourly.csv  每个币每种数据的覆盖情况，跑完先看这个

注意：中国大陆无法直接访问 Binance，需要在能访问 data.binance.vision 的网络环境下运行。
"""
import argparse
import calendar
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
DEFAULT_START = '2021-01'          # 20 个币的合约到 2020 年底都已经上线
DEFAULT_SYMBOLS = [
    'BTCUSDT', 'ETHUSDT', 'BNBUSDT', 'SOLUSDT', 'XRPUSDT', 'DOGEUSDT', 'ADAUSDT', 'TRXUSDT',
    'AVAXUSDT', 'LINKUSDT', 'DOTUSDT', 'LTCUSDT', 'BCHUSDT', 'ATOMUSDT', 'ETCUSDT', 'XLMUSDT',
    'FILUSDT', 'UNIUSDT', 'NEARUSDT', 'AAVEUSDT',
]
BASE_URL = 'https://data.binance.vision/data'
WORKERS = 16                       # 持仓量是每天一个小文件，数量多，所以并发开大一点
# ===========================================================

HOUR_MS = 3_600_000
TYPES = {
    # 名字: (按月还是按天, 网址路径模板)
    'klines':  ('monthly', 'futures/um/monthly/klines/{s}/1h/{s}-1h-{p}.zip'),
    'premium': ('monthly', 'futures/um/monthly/premiumIndexKlines/{s}/1h/{s}-1h-{p}.zip'),
    'funding': ('monthly', 'futures/um/monthly/fundingRate/{s}/{s}-fundingRate-{p}.zip'),
    'metrics': ('daily',   'futures/um/daily/metrics/{s}/{s}-metrics-{p}.zip'),
}
TYPE_CN = {'klines': '1小时K线', 'premium': '溢价指数', 'funding': '资金费率', 'metrics': '持仓量'}
KCOLS = ['open_time', 'open', 'high', 'low', 'close', 'volume', 'close_time', 'quote_volume',
         'count', 'taker_buy_volume', 'taker_buy_quote_volume', 'ignore']
FCOLS = ['calc_time', 'funding_interval_hours', 'last_funding_rate']
MCOLS = ['create_time', 'symbol', 'sum_open_interest', 'sum_open_interest_value',
         'count_toptrader_long_short_ratio', 'sum_toptrader_long_short_ratio',
         'count_long_short_ratio', 'sum_taker_long_short_vol_ratio']
M_OUT = {'sum_open_interest': 'OI', 'sum_open_interest_value': 'OI_Value',
         'count_toptrader_long_short_ratio': 'Top_LS_Account', 'sum_toptrader_long_short_ratio': 'Top_LS_Position',
         'count_long_short_ratio': 'LS_Account', 'sum_taker_long_short_vol_ratio': 'Taker_LS_Vol'}

COLUMN_NOTES = """
hourly.parquet 每一行 = 一个币的一个小时。timestamp 是这个小时开始的时间（秒，UTC），这一行的数据在这个小时结束时才全部知道。
  Open High Low Close Volume Quote_Volume Count Taker_Buy_Volume Taker_Buy_Quote   1 小时 K 线（和分钟数据的意思一样）
  Premium            这个小时结束时的溢价指数：合约比现货贵百分之几（0.001 = 贵 0.1%）
  Funding_Rate       在这个小时里结算的资金费率（没有结算的小时为空）。正数 = 做多的付给做空的
  Funding_Interval_H 这次资金费结算间隔几小时（一般是 8）
  OI                 持仓量：市场上还没平仓的合约有多少个币
  OI_Value           持仓量换算成 USDT
  Top_LS_Account     大户里做多账户数 ÷ 做空账户数
  Top_LS_Position    大户的多头仓位 ÷ 空头仓位
  LS_Account         所有账户里做多账户数 ÷ 做空账户数
  Taker_LS_Vol       主动买入量 ÷ 主动卖出量
  持仓量那几列取的是这个小时内最后一个 5 分钟快照（只用这个小时内的快照，不会用到下一个小时的）。
"""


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


def day_range(months):
    out = []
    for ym in months:
        y, m = map(int, ym.split('-'))
        out += [f'{ym}-{d:02d}' for d in range(1, calendar.monthrange(y, m)[1] + 1)]
    return out


# ----------------------------------------------------------------- 下载
def fetch(url, tries=4, timeout=60):
    """返回内容；404 返回 None；其他错误重试几次后抛出。"""
    err = None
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


def raw_path(raw_dir, kind, symbol, period):
    return raw_dir / kind / symbol / Path(TYPES[kind][1].format(s=symbol, p=period)).name


def download_one(kind, symbol, period, raw_dir, base_url):
    path = raw_path(raw_dir, kind, symbol, period)
    if path.exists() and path.stat().st_size > 0:
        return 'exists'
    url = f'{base_url}/{TYPES[kind][1].format(s=symbol, p=period)}'
    for _ in range(2):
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


def periods_for(kind, months):
    return months if TYPES[kind][0] == 'monthly' else day_range(months)


def download_all(symbols, months, raw_dir, base_url, kinds=tuple(TYPES)):
    all_status = {}
    for kind in kinds:
        jobs = [(s, p) for s in symbols for p in periods_for(kind, months)]
        print(f'\n【{TYPE_CN[kind]}】{len(symbols)} 个币 × {len(jobs) // len(symbols)} 个文件 = {len(jobs)} 个文件')
        status, t0 = {}, time.time()
        step = max(50, len(jobs) // 20)
        with ThreadPoolExecutor(max_workers=WORKERS) as ex:
            futs = {ex.submit(download_one, kind, s, p, raw_dir, base_url): (s, p) for s, p in jobs}
            for i, f in enumerate(as_completed(futs), 1):
                status[futs[f]] = f.result()  # 地区限制等致命错误会在这里抛出并停止
                if i % step == 0 or i == len(jobs):
                    counts = pd.Series(list(status.values())).value_counts().to_dict()
                    print(f'  {i}/{len(jobs)}  {counts}  已用 {time.time() - t0:.0f} 秒', flush=True)
        bad = [k for k, v in status.items() if v == 'checksum_failed']
        if bad:
            print(f'  警告：{len(bad)} 个文件校验失败，重新运行脚本会再试一次：{bad[:5]}')
        all_status[kind] = status
    return all_status


# ----------------------------------------------------------------- 读取
def read_zip_csv(path):
    with zipfile.ZipFile(path) as z:
        raw = z.read(z.namelist()[0])
    first = raw.lstrip()[:1]
    has_header = not (first.isdigit() or first == b'-')
    d = pd.read_csv(io.BytesIO(raw), header=0 if has_header else None)
    if has_header:
        d.columns = [str(c).strip().lower() for c in d.columns]
    return d, has_header


def to_ms(col):
    """时间列统一成毫秒。数字：毫秒（也兼容秒、微秒）；文字：'2023-01-01 00:05:00' 这种，按 UTC。"""
    if pd.api.types.is_numeric_dtype(col):
        v = col.astype('int64').to_numpy()
        v = np.where(v > 1e14, v // 1000, v)        # 微秒 → 毫秒
        v = np.where(v < 1e11, v * 1000, v)         # 秒 → 毫秒
        return v
    t = pd.to_datetime(col.astype(str).str.strip(), utc=True)
    return ((t - pd.Timestamp('1970-01-01', tz='UTC')) // pd.Timedelta(milliseconds=1)).to_numpy().astype('int64')


def pick(d, has_header, names, want):
    """按列名找列；没有列名时按官方顺序。"""
    if has_header:
        for c in d.columns:
            if c == want:
                return d[c]
        raise KeyError(f'找不到列 {want}，文件里的列是 {list(d.columns)}')
    return d.iloc[:, names.index(want)]


def read_klines(path):
    d, _ = read_zip_csv(path)
    d = d.iloc[:, :len(KCOLS)]
    d.columns = KCOLS[:d.shape[1]]
    out = pd.DataFrame({'hour': to_ms(d['open_time']) // HOUR_MS * 3600})
    for c in ['open', 'high', 'low', 'close', 'volume', 'quote_volume', 'count', 'taker_buy_volume', 'taker_buy_quote_volume']:
        out[c] = pd.to_numeric(d[c], errors='coerce').to_numpy()
    return out


def read_funding(path):
    d, hh = read_zip_csv(path)
    out = pd.DataFrame({'hour': to_ms(pick(d, hh, FCOLS, 'calc_time')) // HOUR_MS * 3600,
                        'Funding_Rate': pd.to_numeric(pick(d, hh, FCOLS, 'last_funding_rate'), errors='coerce').to_numpy()})
    try:
        out['Funding_Interval_H'] = pd.to_numeric(pick(d, hh, FCOLS, 'funding_interval_hours'), errors='coerce').to_numpy()
    except (KeyError, IndexError):
        out['Funding_Interval_H'] = np.nan
    return out


def read_metrics(path):
    d, hh = read_zip_csv(path)
    out = pd.DataFrame({'ms': to_ms(pick(d, hh, MCOLS, 'create_time'))})
    for src, dst in M_OUT.items():
        try:
            out[dst] = pd.to_numeric(pick(d, hh, MCOLS, src), errors='coerce').to_numpy()
        except (KeyError, IndexError):
            out[dst] = np.nan
    # 快照时间落在哪个小时，就归到哪个小时（只会用到这个小时之内的快照）
    out['hour'] = out['ms'] // HOUR_MS * 3600
    return out.drop(columns='ms')


def read_many(reader, files):
    parts = [reader(f) for f in files]
    parts = [p for p in parts if len(p)]
    return pd.concat(parts, ignore_index=True) if parts else None


def build_symbol(symbol, raw_dir, months):
    def files(kind):
        fs = [raw_path(raw_dir, kind, symbol, p) for p in periods_for(kind, months)]
        return [f for f in fs if f.exists()]

    k = read_many(read_klines, files('klines'))
    if k is None:
        return None, {}
    k = k.drop_duplicates('hour', keep='last').set_index('hour').sort_index()
    grid = np.arange(k.index.min(), k.index.max() + 3600, 3600)
    out = pd.DataFrame(index=grid)
    out.index.name = 'timestamp'
    names = {'open': 'Open', 'high': 'High', 'low': 'Low', 'close': 'Close', 'volume': 'Volume',
             'quote_volume': 'Quote_Volume', 'count': 'Count', 'taker_buy_volume': 'Taker_Buy_Volume',
             'taker_buy_quote_volume': 'Taker_Buy_Quote'}
    for c, n in names.items():
        out[n] = k[c].reindex(grid).to_numpy()
    info = {'1小时K线_首个': pd.to_datetime(grid[0], unit='s'), '1小时K线_最后': pd.to_datetime(grid[-1], unit='s'),
            '小时数': len(grid), '缺失小时_%': round(100 * (1 - len(k) / len(grid)), 3)}

    p = read_many(read_klines, files('premium'))
    if p is not None:
        p = p.drop_duplicates('hour', keep='last').set_index('hour')['close']
        out['Premium'] = p.reindex(grid).to_numpy()
    else:
        out['Premium'] = np.nan

    f = read_many(read_funding, files('funding'))
    if f is not None:
        f = f.dropna(subset=['Funding_Rate']).groupby('hour').last()
        out['Funding_Rate'] = f['Funding_Rate'].reindex(grid).to_numpy()
        out['Funding_Interval_H'] = f['Funding_Interval_H'].reindex(grid).to_numpy()
    else:
        out['Funding_Rate'] = np.nan
        out['Funding_Interval_H'] = np.nan

    m = read_many(read_metrics, files('metrics'))
    if m is not None:
        m = m.groupby('hour').last()
        for c in M_OUT.values():
            out[c] = m[c].reindex(grid).to_numpy()
        first_m = out.index[np.isfinite(out['OI'].to_numpy())]
        info['持仓量_首个'] = pd.to_datetime(first_m[0], unit='s') if len(first_m) else None
    else:
        for c in M_OUT.values():
            out[c] = np.nan
        info['持仓量_首个'] = None

    info['溢价_覆盖_%'] = round(100 * np.isfinite(out['Premium'].to_numpy()).mean(), 1)
    info['持仓量_覆盖_%'] = round(100 * np.isfinite(out['OI'].to_numpy()).mean(), 1)
    info['资金费结算次数'] = int(np.isfinite(out['Funding_Rate'].to_numpy()).sum())
    days = len(grid) / 24
    info['平均每天结算次数'] = round(info['资金费结算次数'] / days, 2) if days else np.nan
    info['日均成交额_百万USDT'] = round(np.nansum(out['Quote_Volume'].to_numpy()) / days / 1e6, 1) if days else np.nan
    return out.reset_index(), info


def asset_table(symbols, base, dollar_vol):
    """编号尽量和第一份数据（data\\asset_details.csv）保持一致。"""
    old = base / 'data' / 'asset_details.csv'
    ids = {}
    if old.exists():
        o = pd.read_csv(old)
        ids = dict(zip(o['Symbol'], o['Asset_ID']))
    nxt = max(ids.values(), default=-1) + 1
    rows = []
    for s in symbols:
        if s not in ids:
            ids[s] = nxt
            nxt += 1
        rows.append({'Asset_ID': int(ids[s]), 'Weight': round(max(np.log(max(dollar_vol[s], 1e-9)), 1.0), 6),
                     'Asset_Name': s.replace('USDT', ''), 'Symbol': s})
    return pd.DataFrame(rows).sort_values('Asset_ID').reset_index(drop=True)


def build(symbols, months, raw_dir, out_dir, base):
    out_dir.mkdir(parents=True, exist_ok=True)
    t0 = time.time()
    print('\n整理中（读取每个币的四种数据，合成每小时一行）...')
    tables, report, dvol = {}, [], {}
    for s in symbols:
        d, info = build_symbol(s, raw_dir, months)
        if d is None:
            print(f'  {s}: 没有 K 线数据，跳过')
            continue
        tables[s] = d
        dvol[s] = info['日均成交额_百万USDT']
        report.append({'Symbol': s, **info})
        print(f'  {s}: {len(d):,} 小时，持仓量覆盖 {info["持仓量_覆盖_%"]}%，资金费 {info["资金费结算次数"]} 次', flush=True)
    if not tables:
        sys.exit('一个币的数据都没有读到，请检查下载是否成功。')
    assets = asset_table(list(tables), base, dvol)
    aid = dict(zip(assets['Symbol'], assets['Asset_ID']))
    parts = []
    for s, d in tables.items():
        d.insert(1, 'Asset_ID', np.int32(aid[s]))
        parts.append(d)
    df = pd.concat(parts, ignore_index=True)
    df['timestamp'] = df['timestamp'].astype('int64')
    for c in df.columns:
        if c not in ('timestamp', 'Asset_ID'):
            df[c] = df[c].astype('float64')
    out_path, tmp_path = out_dir / 'hourly.parquet', out_dir / 'hourly.parquet.part'
    pq.write_table(pa.Table.from_pandas(df, preserve_index=False), tmp_path, compression='zstd')
    os.replace(tmp_path, out_path)
    assets.to_csv(out_dir / 'asset_details.csv', index=False)
    rep = pd.DataFrame(report).merge(assets[['Symbol', 'Asset_ID']], on='Symbol')
    rep.to_csv(out_dir / 'download_report_hourly.csv', index=False, encoding='utf-8-sig')
    (out_dir / 'COLUMN_NOTES.txt').write_text(COLUMN_NOTES.strip() + '\n', encoding='utf-8')
    print(f'\n完成，用时 {time.time() - t0:.0f} 秒')
    print(f'  {out_path}  ({out_path.stat().st_size / 1e6:,.1f} MB，{len(df):,} 行)')
    print(f'  {out_dir / "asset_details.csv"}')
    print(f'  {out_dir / "download_report_hourly.csv"}')
    with pd.option_context('display.width', 250, 'display.max_columns', 20):
        print(rep.drop(columns=['Asset_ID']).to_string(index=False))


# ----------------------------------------------------------------- 先试一下
def probe(symbols, months, raw_dir, base_url):
    """每种数据下一两个文件，打印原始内容的前几行和整理后的结果，确认格式没问题。"""
    tests = [symbols[0], symbols[-1]]
    picks = {'monthly': [months[0], months[-1]], 'daily': [f'{months[0]}-01', f'{months[-1]}-01']}
    readers = {'klines': read_klines, 'premium': read_klines, 'funding': read_funding, 'metrics': read_metrics}
    problems = []
    for kind in TYPES:
        for s in tests:
            for p in picks[TYPES[kind][0]]:
                st = download_one(kind, s, p, raw_dir, base_url)
                tag = f'{TYPE_CN[kind]} {s} {p}'
                if st == 'missing':
                    print(f'\n—— {tag}：官网没有这个文件（可能那时还没有这种数据），跳过')
                    if p == picks[TYPES[kind][0]][-1]:
                        problems.append(f'{tag}：最近的文件也没有')
                    continue
                if st == 'checksum_failed':
                    problems.append(f'{tag}：校验失败')
                    continue
                path = raw_path(raw_dir, kind, s, p)
                raw, hh = read_zip_csv(path)
                print(f'\n—— {tag}：{"有" if hh else "没有"}列名，{len(raw)} 行')
                print(f'   原始第一行：{raw.iloc[0].to_dict()}')
                try:
                    d = readers[kind](path)
                    print(f'   整理后第一行：{d.iloc[0].to_dict()}')
                    if kind in ('klines',):
                        ok = (d['close'] > 0).all() and (d['high'] >= d['low']).all()
                    elif kind == 'premium':
                        ok = d['close'].abs().max() < 0.05
                    elif kind == 'funding':
                        ok = len(d) > 0 and d['Funding_Rate'].abs().max() < 0.05
                    else:
                        ok = len(d) > 0 and (d['OI'].dropna() > 0).all()
                    hrs = pd.to_datetime(d['hour'], unit='s')
                    print(f'   时间范围：{hrs.min()} → {hrs.max()}   数值检查：{"正常" if ok else "异常"}')
                    if not ok:
                        problems.append(f'{tag}：数值异常')
                except Exception as e:
                    problems.append(f'{tag}：整理出错 {type(e).__name__}: {e}')
                    print(f'   整理出错：{e}')
    print('\n' + '=' * 60)
    if problems:
        print('发现问题，请把这一屏截图发给 Claude：')
        for x in problems:
            print('  -', x)
    else:
        print('格式检查通过。现在可以正式下载：python download_binance_hourly.py')


def main():
    ap = argparse.ArgumentParser(description='下载 Binance USDT 永续的 1 小时 K 线、资金费率、溢价、持仓量')
    ap.add_argument('--base-dir', default=None, help='输出根目录，默认是脚本所在的文件夹')
    ap.add_argument('--start', default=DEFAULT_START, help='起始月份 YYYY-MM，默认 2021-01')
    ap.add_argument('--end', default=None, help='结束月份 YYYY-MM，默认上个月')
    ap.add_argument('--symbols', nargs='*', default=None, help='币种列表，默认 20 个主流币')
    ap.add_argument('--probe', action='store_true', help='只下几个文件检查格式')
    ap.add_argument('--skip-download', action='store_true', help='不下载，只整理已有文件')
    ap.add_argument('--base-url', default=BASE_URL, help=argparse.SUPPRESS)
    a = ap.parse_args()

    if a.base_dir:
        base = Path(a.base_dir)
    elif DEFAULT_BASE_DIR and Path(DEFAULT_BASE_DIR).exists():
        base = Path(DEFAULT_BASE_DIR)
    else:
        base = Path(__file__).resolve().parent
    raw_dir = base / 'raw' / 'hourly'
    out_dir = base / 'data_hourly'
    symbols = [s.upper() for s in (a.symbols or DEFAULT_SYMBOLS)]
    months = month_range(a.start, a.end or last_complete_month())
    base_url = a.base_url.rstrip('/')
    print(f'根目录：{base}\n时间：{months[0]} → {months[-1]}（{len(months)} 个月）\n币种：{", ".join(symbols)}')

    if a.probe:
        probe(symbols, months, raw_dir, base_url)
        return
    if not a.skip_download:
        download_all(symbols, months, raw_dir, base_url)
    build(symbols, months, raw_dir, out_dir, base)


if __name__ == '__main__':
    main()
