#!/usr/bin/env python3
"""
US Macro Dashboard: data updater and archiver.

What it does, every time you run it:
  1. Downloads full histories from official, keyless sources:
       - FRED (St. Louis Fed) for ~45 series (BLS, BEA, Census, Fed, EIA, Freddie Mac, ICE BofA):
         through its API when FRED_API_KEY is set (needed on GitHub), else the keyless CSV page
       - Treasury Fiscal Data API (Monthly Treasury Statement table 1, Debt to the Penny)
       - Daily crude oil and natural gas futures closes per contract month (Yahoo Finance; unofficial)
  2. Archives them in ./archive:
       - archive/series/<ID>.csv      merged history (keeps old points even after a source drops them,
                                      e.g. ICE BofA spreads on FRED only cover the last 3 years)
       - archive/revisions/<ID>.csv   every time a source revises a number it had already published:
                                      date of the run, observation date, old value, new value
       - archive/treasury/*.json      Treasury statement rows
       - archive/futures/futures_daily.csv   one row per date x market x contract month. Run daily and
                                      this becomes your own archive of 1M / 3M / 6M / 1Y-ago curves.
       - archive/run_log.csv          what succeeded or failed on each run
  3. Writes dashboard_data.js next to the dashboard HTML. The dashboard reads it on open and
     replaces its built-in snapshot with the newest data.
  4. Writes US_Macro_Dashboard_share.html: the dashboard with the data inside it, as one file you can
     send to anyone. (Also --single-file PATH, which the GitHub workflow uses to write index.html.)

Usage (Windows: open Command Prompt in this folder):
    python update_data.py                    normal run
    python update_data.py --backfill-curves  also pull ~2 years of daily history for every live futures contract
    python update_data.py --offline          rebuild dashboard_data.js from the archive without downloading
    python update_data.py --no-futures       skip the futures step
    python update_data.py --single-file index.html   also write the one-file dashboard to this path

Needs only Python 3.8+ (no extra packages).
"""
import argparse
import csv
import datetime as dt
import io
import json
import math
import os
import sys
import time
import urllib.error
import urllib.parse
import urllib.request

HERE = os.path.dirname(os.path.abspath(__file__))
ARCH = os.path.join(HERE, 'archive')
OUT_JS = os.path.join(HERE, 'dashboard_data.js')
UA = 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/124.0 Safari/537.36'
TODAY = dt.date.today()

# ---------------------------------------------------------------------------
# FRED series (all keyless via fredgraph.csv). Comment = what the dashboard uses it for.
# ---------------------------------------------------------------------------
FRED = [
    # Inflation (monthly index -> YoY %)
    'CPIAUCSL', 'CPILFESL', 'PCEPI', 'PCEPILFE',
    # Labor
    'UNRATE', 'PAYEMS', 'ICSA', 'JTSJOL',
    # Housing, consumer
    'EXHOSLUSM495S', 'HSN1F', 'MSPNHSUS', 'TOTALSA', 'PSAVERT', 'DRCCLACBS',
    # Output
    'A191RL1Q225SBEA', 'GDP',
    # Energy (daily spot, weekly retail gasoline)
    'DCOILWTICO', 'DCOILBRENTEU', 'DHHNGSP', 'GASREGW',
    # Policy rate and Treasury curve
    'DFEDTARU', 'DGS3MO', 'DGS6MO', 'DGS2', 'DGS3', 'DGS5', 'DGS10', 'DGS30',
    'MORTGAGE30US', 'DFII10', 'T10YIE',
    # Credit spreads (ICE BofA OAS, %)
    'BAMLH0A0HYM2', 'BAMLC0A1CAAA', 'BAMLC0A4CBBB',
    # Liquidity and conditions
    'WALCL', 'WTREGEN', 'RRPONTSYD', 'NFCI', 'DTWEXBGS',
    # Debt (Fed Z.1) and market value of equities
    'CMDEBT', 'BCNSDODNS', 'FGSDODNS', 'NCBEILQ027S', 'GFDEBTN',
    # Federal budget, fiscal years
    'FYFSD', 'FYFSGDA188S',
]
FRED_START = '1990-01-01'
# Free key from https://fred.stlouisfed.org/docs/api/api_key.html. With it, FRED is read through its API;
# without it, through the keyless CSV page (fine from a home PC, but it times out from GitHub's servers).
FRED_API_KEY = os.environ.get('FRED_API_KEY', '').strip()
TREASURY = 'https://api.fiscaldata.treasury.gov/services/api/fiscal_service'
MONTH_CODES = 'FGHJKMNQUVXZ'
MON = ['Jan', 'Feb', 'Mar', 'Apr', 'May', 'Jun', 'Jul', 'Aug', 'Sep', 'Oct', 'Nov', 'Dec']
FUT_MARKETS = {'wti': 'CL', 'brent': 'BZ', 'ng': 'NG'}
FUT_MONTHS_AHEAD = 27

LOG = []


def log(kind, name, status, note=''):
    LOG.append([dt.datetime.now().isoformat(timespec='seconds'), kind, name, status, note])
    print(f'  [{status:7}] {kind:8} {name:16} {note}')


def ensure(path):
    os.makedirs(path, exist_ok=True)
    return path


HOST_FAILS = {}   # consecutive failed downloads per site
HOST_GIVE_UP = 4  # after this many in a row, skip that site for the rest of the run


class SiteSkipped(Exception):
    pass


def http_get(url, tries=3, timeout=25):
    host = urllib.parse.urlsplit(url).netloc
    if HOST_FAILS.get(host, 0) >= HOST_GIVE_UP:
        raise SiteSkipped(f'{host} failed {HOST_GIVE_UP} times in a row this run; using the archive')
    last = None
    for k in range(tries):
        try:
            req = urllib.request.Request(url, headers={'User-Agent': UA, 'Accept': '*/*'})
            with urllib.request.urlopen(req, timeout=timeout) as r:
                data = r.read()
            HOST_FAILS[host] = 0
            return data
        except urllib.error.HTTPError as e:
            last = e
            if e.code in (401, 403, 404):  # a refusal or a missing contract won't change on a retry
                break
            time.sleep(1.5 * (k + 1))
        except Exception as e:  # time-outs and other network errors
            last = e
            time.sleep(1.5 * (k + 1))
    if not isinstance(last, urllib.error.HTTPError) or last.code != 404:
        HOST_FAILS[host] = HOST_FAILS.get(host, 0) + 1
    raise last


def log_revisions(sid, old, new):
    """Record values a source changed after first publishing them (a compact revision history)."""
    rows = [(d, old[d], v) for d, v in new.items() if d in old and old[d] is not None and v is not None and abs(v - old[d]) > 1e-9]
    if not rows:
        return 0
    p = os.path.join(ensure(os.path.join(ARCH, 'revisions')), sid + '.csv')
    first = not os.path.exists(p)
    with open(p, 'a', newline='') as f:
        w = csv.writer(f)
        if first:
            w.writerow(['run_date', 'obs_date', 'old', 'new'])
        for d, o, v in sorted(rows):
            w.writerow([TODAY.isoformat(), d.isoformat(), repr(o), repr(v)])
    return len(rows)


# ---------------------------------------------------------------------------
# Series storage: archive/series/<ID>.csv with date,value (merged across runs)
# ---------------------------------------------------------------------------
def series_path(sid):
    return os.path.join(ensure(os.path.join(ARCH, 'series')), sid + '.csv')


def read_series(sid):
    p = series_path(sid)
    out = {}
    if not os.path.exists(p):
        return out
    with open(p, newline='') as f:
        for row in csv.reader(f):
            if len(row) < 2 or row[0] == 'date':
                continue
            try:
                out[dt.date.fromisoformat(row[0])] = None if row[1] == '' else float(row[1])
            except ValueError:
                continue
    return out


def write_series(sid, ser):
    with open(series_path(sid), 'w', newline='') as f:
        w = csv.writer(f)
        w.writerow(['date', 'value'])
        for d in sorted(ser):
            v = ser[d]
            w.writerow([d.isoformat(), '' if v is None else repr(v)])


def parse_fred_json(data):
    obs = json.loads(data).get('observations') or []
    out = {}
    for o in obs:
        try:
            d = dt.date.fromisoformat(o['date'][:10])
        except (KeyError, ValueError):
            continue
        v = str(o.get('value', '')).strip()
        out[d] = None if v in ('.', '', 'NA') else float(v)
    if not out:
        raise ValueError('no observations')
    return out


def parse_fred_csv(data):
    text = data.decode('utf-8-sig')
    rows = list(csv.reader(io.StringIO(text)))
    if not rows or len(rows[0]) < 2:
        raise ValueError('unexpected FRED format')
    out = {}
    for r in rows[1:]:
        if len(r) < 2 or not r[0]:
            continue
        try:
            d = dt.date.fromisoformat(r[0][:10])
        except ValueError:
            continue
        v = r[1].strip()
        out[d] = None if v in ('.', '', 'NA') else float(v)
    if not out:
        raise ValueError('no observations')
    return out


def update_fred(offline):
    data = {}
    for sid in FRED:
        old = read_series(sid)
        if offline:
            data[sid] = old
            continue
        try:
            if FRED_API_KEY:
                # Official API: answers cloud servers such as GitHub's, which the CSV page often ignores
                url = 'https://api.stlouisfed.org/fred/series/observations?' + urllib.parse.urlencode(
                    {'series_id': sid, 'observation_start': FRED_START, 'file_type': 'json', 'api_key': FRED_API_KEY})
                new = parse_fred_json(http_get(url, timeout=40))
            else:
                url = 'https://fred.stlouisfed.org/graph/fredgraph.csv?' + urllib.parse.urlencode({'id': sid, 'cosd': FRED_START})
                new = parse_fred_csv(http_get(url))
            nrev = log_revisions(sid, old, new)
            merged = dict(old)
            # New download wins; a blank in the new file never erases a value already archived,
            # and older points the source no longer serves are kept.
            merged.update({d: v for d, v in new.items() if v is not None or d not in old})
            write_series(sid, merged)
            data[sid] = merged
            last = max(d for d, v in new.items() if v is not None)
            log('FRED', sid, 'ok', f'{len(new)} obs, latest {last}' + (f', {nrev} revised' if nrev else ''))
        except Exception as e:
            data[sid] = old
            log('FRED', sid, 'FAILED', f'{type(e).__name__}: {e}; using archive ({len(old)} obs)')
        time.sleep(0.6 if FRED_API_KEY else 0.3)  # the API allows 120 requests a minute
    return data


# ---------------------------------------------------------------------------
# Treasury Fiscal Data API
# ---------------------------------------------------------------------------
def fiscal_pages(endpoint, params):
    rows, page = [], 1
    while True:
        q = dict(params)
        q['page[size]'] = '10000'
        q['page[number]'] = str(page)
        url = TREASURY + endpoint + '?' + urllib.parse.urlencode(q, safe='[]:,-')
        js = json.loads(http_get(url))
        rows.extend(js.get('data', []))
        total_pages = int((js.get('meta') or {}).get('total-pages', 1) or 1)
        if page >= total_pages:
            return rows
        page += 1


def read_rows(path):
    # One JSON object per line keeps daily changes small in a git repository.
    if not os.path.exists(path):
        return []
    with open(path, encoding='utf-8') as f:
        txt = f.read().strip()
    if txt.startswith('['):
        return json.loads(txt)
    return [json.loads(line) for line in txt.splitlines() if line.strip()]


def write_rows(path, rows):
    with open(path, 'w', encoding='utf-8') as f:
        for r_ in rows:
            f.write(json.dumps(r_, sort_keys=True) + '\n')


def update_treasury(offline):
    tdir = ensure(os.path.join(ARCH, 'treasury'))
    out = {}
    jobs = {
        'mts_table_1': ('/v1/accounting/mts/mts_table_1', {'filter': 'record_date:gte:2015-10-01', 'sort': '-record_date'}, ('record_date', 'src_line_nbr')),
        'debt_to_penny': ('/v2/accounting/od/debt_to_penny', {'filter': 'record_date:gte:2015-01-01', 'sort': '-record_date'}, ('record_date',)),
    }
    for name, (ep, params, key) in jobs.items():
        path = os.path.join(tdir, name + '.jsonl')
        if not os.path.exists(path) and os.path.exists(path[:-1]):
            path_old = path[:-1]
        else:
            path_old = path
        old = read_rows(path_old)
        if offline:
            out[name] = old
            continue
        try:
            rows = fiscal_pages(ep, params)
            if not rows:
                raise ValueError('empty response')
            merged = {tuple(r.get(k) for k in key): r for r in old}
            merged.update({tuple(r.get(k) for k in key): r for r in rows})
            allrows = sorted(merged.values(), key=lambda r: tuple(str(r.get(k)) for k in key), reverse=True)
            write_rows(path, allrows)
            out[name] = allrows
            log('Treasury', name, 'ok', f'{len(rows)} rows, latest {rows[0].get("record_date")}')
        except Exception as e:
            out[name] = old
            log('Treasury', name, 'FAILED', f'{type(e).__name__}: {e}; using archive ({len(old)} rows)')
    return out


# ---------------------------------------------------------------------------
# Futures curves (Yahoo Finance chart API, per contract month). Unofficial source:
# Yahoo daily closes are close to, but not always identical to, the exchange settlement.
# ---------------------------------------------------------------------------
def fut_path():
    return os.path.join(ensure(os.path.join(ARCH, 'futures')), 'futures_daily.csv')


def read_futures():
    p = fut_path()
    rows = {}
    if os.path.exists(p):
        with open(p, newline='') as f:
            for r in csv.DictReader(f):
                try:
                    rows[(r['date'], r['market'], r['contract'])] = r
                except KeyError:
                    continue
    return rows


def write_futures(rows):
    with open(fut_path(), 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['date', 'market', 'contract', 'ticker', 'close', 'source'])
        w.writeheader()
        for k in sorted(rows):
            w.writerow(rows[k])


def contract_list(n=FUT_MONTHS_AHEAD):
    y, m = TODAY.year, TODAY.month
    out = []
    for _ in range(n):
        out.append((y, m))
        m += 1
        if m > 12:
            y, m = y + 1, 1
    return out


def update_futures(offline, backfill):
    rows = read_futures()
    if offline:
        return rows
    rng = '2y' if backfill else '1mo'
    got = 0
    for mkt, root in FUT_MARKETS.items():
        okm = 0
        for (y, m) in contract_list():
            ticker = f'{root}{MONTH_CODES[m - 1]}{str(y)[2:]}.NYM'
            label = f'{MON[m - 1]} {str(y)[2:]}'
            url = f'https://query1.finance.yahoo.com/v8/finance/chart/{urllib.parse.quote(ticker)}?range={rng}&interval=1d'
            try:
                js = json.loads(http_get(url, tries=2, timeout=20))
                res = (js.get('chart') or {}).get('result') or []
                if not res:
                    continue
                r0 = res[0]
                ts = r0.get('timestamp') or []
                closes = ((r0.get('indicators') or {}).get('quote') or [{}])[0].get('close') or []
                gmt = (r0.get('meta') or {}).get('gmtoffset', -18000)
                for t_, c in zip(ts, closes):
                    if c is None:
                        continue
                    d = dt.datetime.fromtimestamp(t_ + gmt, dt.timezone.utc).date().isoformat()
                    rows[(d, mkt, label)] = {'date': d, 'market': mkt, 'contract': label, 'ticker': ticker, 'close': round(float(c), 4), 'source': 'yahoo'}
                    got += 1
                okm += 1
            except Exception:
                pass  # contract not listed yet, or temporarily unavailable
            time.sleep(0.4)
        log('Futures', mkt, 'ok' if okm else 'FAILED', f'{okm} contracts read' if okm else 'no contracts returned (Yahoo may be rate-limiting; try later)')
    write_futures(rows)
    return rows


# ---------------------------------------------------------------------------
# Helpers to turn histories into what the dashboard shows
# ---------------------------------------------------------------------------
def valid(ser):
    return sorted((d, v) for d, v in ser.items() if v is not None)


def last_on_or_before(ser_sorted, target):
    best = None
    for d, v in ser_sorted:
        if d <= target:
            best = (d, v)
        else:
            break
    return best


def months_back(d, n):
    y, m = d.year, d.month - n
    while m <= 0:
        m += 12
        y -= 1
    day = min(d.day, [31, 29 if y % 4 == 0 and (y % 100 != 0 or y % 400 == 0) else 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31][m - 1])
    return dt.date(y, m, day)


def qtr(d):
    return (d.year, (d.month - 1) // 3 + 1)


def qlabel(q, partial=False):
    return f'Q{q[1]} {str(q[0])[2:]}' + ('*' if partial else '')


def prev_q(q, n=1):
    y, k = q
    for _ in range(n):
        k -= 1
        if k == 0:
            y, k = y - 1, 4
    return (y, k)


def to_trillions(v):
    # FRED Z.1 / H.4.1 series come in millions or billions; pick by magnitude
    return v / 1e6 if abs(v) > 1e5 else v / 1e3


def monthly_map(ser):
    out = {}
    for d, v in valid(ser):
        out[(d.year, d.month)] = v  # last observation in the month
    return out


def yoy_monthly(ser):
    mm = monthly_map(ser)
    return {k: (v / mm[(k[0] - 1, k[1])] - 1) * 100 for k, v in mm.items() if (k[0] - 1, k[1]) in mm and mm[(k[0] - 1, k[1])]}


def quarter_last(monthly):
    """monthly dict {(y,m): v} -> {(y,q): v of last available month in quarter}"""
    out = {}
    for (y, m) in sorted(monthly):
        out[(y, (m - 1) // 3 + 1)] = monthly[(y, m)]
    return out


def r(v, nd):
    return None if v is None or (isinstance(v, float) and math.isnan(v)) else round(v, nd)


def build_quarterly(F):
    # End quarter = the quarter of the latest unemployment print (the most timely monthly series)
    un = valid(F.get('UNRATE', {}))
    if not un:
        return None
    endq = qtr(un[-1][0])
    qs = [prev_q(endq, 15 - i) for i in range(16)]
    partial = endq == qtr(TODAY)
    labels = [qlabel(q) for q in qs]
    if partial:
        labels[-1] = qlabel(endq, True)

    def pick(qmap, nd, scale=1.0):
        return [r(qmap[q] * scale, nd) if q in qmap and qmap[q] is not None else None for q in qs]

    def mlast(sid):
        return quarter_last(monthly_map(F.get(sid, {})))

    def mchange(sid):
        mm = monthly_map(F.get(sid, {}))
        ch = {}
        for (y, m), v in mm.items():
            py, pm = (y, m - 1) if m > 1 else (y - 1, 12)
            if (py, pm) in mm:
                ch[(y, m)] = v - mm[(py, pm)]
        return quarter_last(ch)

    def quarterly(sid):
        return {qtr(d): v for d, v in valid(F.get(sid, {}))}

    q = {
        'cpiHead': pick(quarter_last(yoy_monthly(F.get('CPIAUCSL', {}))), 1),
        'cpiCore': pick(quarter_last(yoy_monthly(F.get('CPILFESL', {}))), 1),
        'pceHead': pick(quarter_last(yoy_monthly(F.get('PCEPI', {}))), 1),
        'pceCore': pick(quarter_last(yoy_monthly(F.get('PCEPILFE', {}))), 1),
        'unemp': pick(mlast('UNRATE'), 1),
        'nfp': pick(mchange('PAYEMS'), 0),
        'claims': pick(mlast('ICSA'), 0, 1 / 1000),
        'jolts': pick(mlast('JTSJOL'), 2, 1 / 1000),
        'exHomes': pick(mlast('EXHOSLUSM495S'), 2, 1 / 1e6),
        'newHomes': pick(mlast('HSN1F'), 0),
        'homePx': pick(mlast('MSPNHSUS'), 1, 1 / 1000),
        'autos': pick(mlast('TOTALSA'), 2),
        'saving': pick(mlast('PSAVERT'), 1),
        'ccDelinq': pick(quarterly('DRCCLACBS'), 2),
        'realGdp': pick(quarterly('A191RL1Q225SBEA'), 1),
        'nomGdp': pick(quarterly('GDP'), 2, 1 / 1000),
        'wti': pick(mlast('DCOILWTICO'), 2),
        'brent': pick(mlast('DCOILBRENTEU'), 2),
        'natgas': pick(mlast('DHHNGSP'), 2),
        'fedFunds': pick(mlast('DFEDTARU'), 2),
        'us10y': pick(mlast('DGS10'), 2),
        'mtg30': pick(mlast('MORTGAGE30US'), 2),
    }
    # Drop series that came back entirely empty (download failed and nothing archived yet)
    q = {k: v for k, v in q.items() if any(x is not None for x in v)}

    # Market value of corporate equities (Fed Z.1) and a log-linear Buffett trend fitted since 1990
    mkt = {qtr(d): to_trillions(v) for d, v in valid(F.get('NCBEILQ027S', {}))}
    gdp = {qtr(d): v / 1000 for d, v in valid(F.get('GDP', {}))}
    mktcap = [r(mkt.get(x), 2) for x in qs]
    trend = None
    pts = [(x[0] + (x[1] - 1) / 4, math.log(mkt[x] / gdp[x] * 100)) for x in sorted(mkt) if x in gdp and x[0] >= 1990 and mkt[x] > 0]
    if len(pts) > 20:
        n = len(pts)
        mx = sum(p[0] for p in pts) / n
        my = sum(p[1] for p in pts) / n
        b = sum((p[0] - mx) * (p[1] - my) for p in pts) / sum((p[0] - mx) ** 2 for p in pts)
        a = my - b * mx
        trend = [round(math.exp(a + b * (x[0] + (x[1] - 1) / 4)), 1) for x in qs]
    return {'quarters': labels, 'q': q, 'mktCap': mktcap if any(v is not None for v in mktcap) else None, 'buffettTrend': trend}


def build_debt(F):
    hh = {qtr(d): to_trillions(v) for d, v in valid(F.get('CMDEBT', {}))}
    co = {qtr(d): to_trillions(v) for d, v in valid(F.get('BCNSDODNS', {}))}
    fe = {qtr(d): to_trillions(v) for d, v in valid(F.get('FGSDODNS', {}))}
    gd = {qtr(d): v / 1000 for d, v in valid(F.get('GDP', {}))}
    common = sorted(set(hh) & set(co) & set(fe) & set(gd))
    if len(common) < 16:
        return None
    qs = common[-16:]
    return {'dates': [qlabel(x) for x in qs], 'gdp': [round(gd[x], 2) for x in qs], 'hhT': [round(hh[x], 2) for x in qs],
            'corpT': [round(co[x], 2) for x in qs], 'fedT': [round(fe[x], 2) for x in qs]}


def fmt_date(d):
    return f'{MON[d.month - 1]} {d.day}, {d.year}'


def build_curves(F):
    tenors = ['DGS3MO', 'DGS6MO', 'DGS2', 'DGS3', 'DGS5', 'DGS10', 'DGS30']
    S = {t: dict(valid(F.get(t, {}))) for t in tenors}
    if not all(S.values()):
        return None
    dates = sorted(set.intersection(*[set(s) for s in S.values()]))
    if not dates:
        return None
    ff, hy, aaa, bbb = (valid(F.get(k, {})) for k in ('DFEDTARU', 'BAMLH0A0HYM2', 'BAMLC0A1CAAA', 'BAMLC0A4CBBB'))
    d0 = dates[-1]
    out = {}
    for key, n, tag in (('today', 0, 'Today'), ('1m', 1, '1M Ago'), ('2m', 2, '2M Ago'), ('3m', 3, '3M Ago'), ('6m', 6, '6M Ago'), ('1y', 12, '1Y Ago')):
        target = months_back(d0, n)
        d = max([x for x in dates if x <= target], default=None)
        if d is None:
            continue
        lv = lambda s: (last_on_or_before(s, d) or (None, None))[1]
        out[key] = {
            'label': f'{tag} ({fmt_date(d)})', 'short': f'{MON[d.month - 1]} {str(d.year)[2:]}', 'date': d.isoformat(),
            'ust': [S[t][d] for t in tenors], 'fedFunds': lv(ff), 'hyOAS': lv(hy), 'aaaOAS': lv(aaa), 'bbbOAS': lv(bbb)}
    return out


def build_real(F):
    re_, be = valid(F.get('DFII10', {})), valid(F.get('T10YIE', {}))
    if not re_ or not be:
        return None
    d0 = min(re_[-1][0], be[-1][0])
    pts = [months_back(d0, n) for n in (12, 9, 6, 3, 2, 1, 0)]
    out = {'dates': [], 'real10y': [], 'be10y': []}
    for p in pts:
        a, b = last_on_or_before(re_, p), last_on_or_before(be, p)
        out['dates'].append(f'{MON[p.month - 1]} {str(p.year)[2:]}')
        out['real10y'].append(a[1] if a else None)
        out['be10y'].append(b[1] if b else None)
    out['asOf'] = d0.isoformat()
    return out


def build_spot(F):
    out = {}
    for mkt, sid in (('wti', 'DCOILWTICO'), ('brent', 'DCOILBRENTEU'), ('gas', 'GASREGW'), ('hh', 'DHHNGSP')):
        s = valid(F.get(sid, {}))
        if not s:
            continue
        d0, v0 = s[-1]
        rec = {'latest': {'d': fmt_date(d0), 'iso': d0.isoformat(), 'v': v0}}
        for k, n in (('1m', 1), ('3m', 3), ('6m', 6), ('1y', 12)):
            x = last_on_or_before(s, months_back(d0, n))
            if x:
                rec[k] = {'d': fmt_date(x[0]), 'v': x[1]}
        out[mkt] = rec
    return out


def build_fiscal_hist(F):
    dfs, pct = dict(valid(F.get('FYFSD', {}))), dict(valid(F.get('FYFSGDA188S', {})))
    years = sorted(dfs)
    if not years:
        return None
    out = {'years': [], 'defB': [], 'defPct': []}
    # FRED dates fiscal-year observations by a calendar date; the dashboard checks the year alignment
    # against its own FY2017-FY2026 figures before using these numbers.
    for d in years:
        out['years'].append('FY' + str(d.year)[2:])
        out['defB'].append(round(-dfs[d] / 1000))  # FRED: $ millions, negative = deficit
        out['defPct'].append(round(-pct[d], 2) if d in pct else None)
    return out


def build_latest(F):
    def lastv(sid):
        s = valid(F.get(sid, {}))
        return (s[-1][0].isoformat(), s[-1][1]) if s else None

    def yoyv(sid):
        s = valid(F.get(sid, {}))
        if not s:
            return None
        x = last_on_or_before(s, months_back(s[-1][0], 12))
        return (s[-1][1] / x[1] - 1) * 100 if x and x[1] else None

    out = {}
    for sid in ('NFCI', 'DTWEXBGS', 'WALCL', 'WTREGEN', 'RRPONTSYD', 'GFDEBTN', 'PSAVERT', 'DRCCLACBS', 'JTSJOL'):
        v = lastv(sid)
        if v:
            out[sid] = {'date': v[0], 'v': v[1]}
    if 'DTWEXBGS' in out:
        out['DTWEXBGS']['yoy'] = yoyv('DTWEXBGS')
    if all(k in out for k in ('WALCL', 'WTREGEN', 'RRPONTSYD')):
        # FRED units: WALCL and WTREGEN in $ millions, RRPONTSYD in $ billions
        out['netLiqT'] = round(out['WALCL']['v'] / 1e6 - out['WTREGEN']['v'] / 1e6 - out['RRPONTSYD']['v'] / 1e3, 2)
        out['rrpB'] = round(out['RRPONTSYD']['v'], 1)
    pay = monthly_map(F.get('PAYEMS', {}))
    if len(pay) >= 4:
        ks = sorted(pay)[-4:]
        ch = [pay[ks[i]] - pay[ks[i - 1]] for i in range(1, 4)]
        out['nfp3m'] = round(sum(ch) / 3)
    return out


def build_futures(rows):
    out = {}
    for mkt in FUT_MARKETS:
        bydate = {}
        for (d, m, c), r_ in rows.items():
            if m != mkt:
                continue
            bydate.setdefault(d, {})[c] = float(r_['close'])
        dates = sorted(d for d, cs in bydate.items() if len(cs) >= 6)
        if not dates:
            continue

        def key_of(lbl):
            mo, yy = lbl.split()
            return (2000 + int(yy), MON.index(mo) + 1)

        def curve(d):
            cs = bydate[d]
            labs = sorted(cs, key=key_of)
            return {'date': d, 'label': fmt_date(dt.date.fromisoformat(d)), 'months': labs, 'data': [round(cs[x], 3) for x in labs]}

        d0 = dates[-1]
        rec = {'today': curve(d0)}
        dd0 = dt.date.fromisoformat(d0)
        for k, n in (('1m', 1), ('3m', 3), ('6m', 6), ('1y', 12)):
            tgt = months_back(dd0, n)
            cand = [d for d in dates if dt.date.fromisoformat(d) <= tgt]
            if cand and (tgt - dt.date.fromisoformat(cand[-1])).days <= 7:
                rec[k] = curve(cand[-1])
        rec['archiveDays'] = len(dates)
        rec['archiveFrom'] = dates[0]
        out[mkt] = rec
    return out


def latest_statement(rows):
    if not rows:
        return None
    latest = max(r_['record_date'] for r_ in rows)
    return [r_ for r_ in rows if r_['record_date'] == latest]


SCRIPT_TAG = '<script src="dashboard_data.js"></script>'


def find_template():
    """If the dashboard was saved under another name, use any .html file next to this script that has the data tag."""
    skip = {'index.html', 'us_macro_dashboard_share.html'}
    for name in sorted(os.listdir(HERE)):
        if not name.lower().endswith(('.html', '.htm')) or name.lower() in skip:
            continue
        path = os.path.join(HERE, name)
        try:
            with open(path, encoding='utf-8') as f:
                if SCRIPT_TAG in f.read():
                    log('Build', 'one-file', 'ok', f'using {name} as the dashboard file')
                    return path
        except (OSError, UnicodeDecodeError):
            continue
    return None


def write_single_file(template, out, js):
    """Copy the dashboard with the data placed inside it, so one file works on its own."""
    with open(template, encoding='utf-8') as f:
        html = f.read()
    if SCRIPT_TAG not in html:
        raise ValueError('the dashboard file has no dashboard_data.js tag; use US_Macro_Dashboard_v11.html from Dec 18, 2026 or later')
    inline = '<script id="dashboard-data">\n' + js.replace('</', '<\\/') + '</script>'
    html = html.replace(SCRIPT_TAG, inline, 1)
    tmp = out + '.tmp'
    with open(tmp, 'w', encoding='utf-8') as f:
        f.write(html)
    os.replace(tmp, out)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument('--offline', action='store_true', help='rebuild dashboard_data.js from the archive only')
    ap.add_argument('--backfill-curves', action='store_true', help='pull ~2 years of daily closes for each live futures contract')
    ap.add_argument('--no-futures', action='store_true', help='skip futures')
    ap.add_argument('--single-file', metavar='PATH', help='also write the one-file dashboard (data inside) to PATH, e.g. index.html')
    ap.add_argument('--template', metavar='HTML', default='US_Macro_Dashboard_v11.html', help='dashboard file to build the one-file version from')
    ap.add_argument('--quiet', action='store_true', help='used by scheduled runs (no pause at the end of the .bat)')
    a = ap.parse_args()
    try:
        sys.stdout.reconfigure(line_buffering=True)  # show progress live in GitHub's log
    except Exception:
        pass

    print(f'US Macro Dashboard updater, {TODAY.isoformat()}' + (' (offline)' if a.offline else ''))
    ensure(ARCH)
    F = update_fred(a.offline)
    T = update_treasury(a.offline)
    FU = read_futures() if a.no_futures else update_futures(a.offline, a.backfill_curves)

    D = {'schema': 1, 'generated': dt.datetime.now().isoformat(timespec='minutes'), 'generatedLabel': fmt_date(TODAY)}
    for name, fn in (('quarterly', lambda: build_quarterly(F)), ('debt', lambda: build_debt(F)), ('curves', lambda: build_curves(F)),
                     ('realDecomp', lambda: build_real(F)), ('spot', lambda: build_spot(F)), ('fiscalHist', lambda: build_fiscal_hist(F)),
                     ('latest', lambda: build_latest(F)), ('futures', lambda: build_futures(FU))):
        try:
            D[name] = fn()
        except Exception as e:
            D[name] = None
            log('Build', name, 'FAILED', f'{type(e).__name__}: {e}')
    D['mts'] = latest_statement(T.get('mts_table_1'))
    penny = T.get('debt_to_penny') or []
    D['penny'] = max(penny, key=lambda r_: r_['record_date']) if penny else None
    D['seriesLatest'] = {sid: max((d for d, v in F[sid].items() if v is not None), default=None) for sid in F}
    D['seriesLatest'] = {k: (v.isoformat() if v else None) for k, v in D['seriesLatest'].items()}
    D['failed'] = [f'{x[1]} {x[2]}' for x in LOG if x[3] == 'FAILED']

    js = 'window.DASH_DATA = ' + json.dumps(D, separators=(',', ':'), default=str) + ';\n'
    with open(OUT_JS, 'w', encoding='utf-8') as f:
        f.write('// Written by update_data.py on ' + D['generated'] + '. Read by US_Macro_Dashboard_v11.html when it sits in the same folder.\n')
        f.write(js)

    singles = []
    tpl = a.template if os.path.isabs(a.template) else os.path.join(HERE, a.template)
    if not os.path.exists(tpl):
        tpl = find_template() or tpl
    if os.path.exists(tpl):
        targets = [os.path.join(HERE, 'US_Macro_Dashboard_share.html')]
        if a.single_file:
            targets.append(a.single_file if os.path.isabs(a.single_file) else os.path.join(HERE, a.single_file))
        try:
            for t in targets:
                write_single_file(tpl, t, js)
                singles.append(t)
        except Exception as e:
            log('Build', 'one-file', 'FAILED', f'{type(e).__name__}: {e}')
    else:
        log('Build', 'one-file', 'skipped', f'{os.path.basename(tpl)} not found next to update_data.py')

    logp = os.path.join(ARCH, 'run_log.csv')
    new = not os.path.exists(logp)
    with open(logp, 'a', newline='') as f:
        w = csv.writer(f)
        if new:
            w.writerow(['time', 'kind', 'name', 'status', 'note'])
        w.writerows(LOG)

    nfail = len(D['failed'])
    print(f'\nWrote {OUT_JS} ({os.path.getsize(OUT_JS) // 1024} KB). {nfail} item(s) failed' + (': ' + ', '.join(D['failed']) if nfail else '.'))
    for t in singles:
        print(f'Wrote {t} ({os.path.getsize(t) // 1024} KB): the dashboard with this data inside, ready to share.')
    print('Open US_Macro_Dashboard_v11.html from this folder to see the refreshed data.')
    return 0


if __name__ == '__main__':
    sys.exit(main())
