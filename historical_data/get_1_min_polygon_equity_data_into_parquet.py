import asyncio
import config
from datetime import datetime, date, timedelta, timezone
import os
import pandas as pd
from polygon import ReferenceClient, StocksClient
import pytz
from sqlmodel__polygon_1_min_ohlcv import Polygon1MinOHLCV
import time
import traceback

import uvloop  # Unix only
key = config.polygon_key

"""
This is what we have used to create 1 minute bar Nautilus catalogs
"""


def unix_convert(ts):
    """convert from unix time to python datetime

    Args:
        ts (int): unix time

    Raises:
        TypeError: in case unix timestamp is invalid

    Returns:
        date: return python date
    """
    if len(str(ts)) == 13:
        ts = int(ts / 1000)
    elif len(str(ts)) == 19:
        ts = int(ts / 1000000000)
    else:
        raise TypeError(f"timestamp length {len(str(ts))} was not 13 or 19")
    return datetime.fromtimestamp(ts, pytz.UTC)  # .strftime('%Y-%m-%d %H:%M:%S')


async def get_bar_data(stocks_client, ticker: str, start_date, end_date):
    resp = await stocks_client.get_aggregate_bars(symbol=ticker
                                                  , from_date=start_date, to_date=end_date, timespan='minute'
                                                  , full_range=True, run_parallel=True
                                                  , high_volatility=True, warnings=False, adjusted=True)

    for d in resp:
        d.setdefault('a')
        d.setdefault('op')
        d.setdefault('n')
        d.setdefault('vw')
        if 'a' in d:
            del d['a']
        if 'n' in d:
            del d['n']
        if 'op' in d:
            del d['op']
    resp = [{'v': d['v'], 'vw': d['vw'], 'o': d['o'], 'c': d['c'], 'h': d['h'], 'l': d['l'], 't': d['t']} for d in resp]
    for d in resp:
        d['bar_volume'] = d.pop('v')
        d['bar_vwap'] = d.pop('vw')
        d['bar_open'] = d.pop('o')
        d['bar_close'] = d.pop('c')
        d['bar_high'] = d.pop('h')
        d['bar_low'] = d.pop('l')
        d['bar_time_start'] = d.pop('t')
        d['symbol'] = ticker
        d['bar_volume'] = int(d['bar_volume'])
        d['timestamp'] = unix_convert(d['bar_time_start'] * 1000000 + 59999999999)  # add 1 minute -1 nanoseconds
        d['utc_datetime'] = unix_convert(d['bar_time_start'] * 1000000 + 59999999999).strftime('%Y-%m-%d %H:%M:%S')
        d['utc_date'] = unix_convert(d['bar_time_start'] * 1000000 + 59999999999).strftime('%Y-%m-%d')
        d['utc_time'] = unix_convert(d['bar_time_start'] * 1000000 + 59999999999).strftime('%H:%M:%S')
        d['save_date'] = datetime.now(timezone.utc)

    resp = [{'symbol': d['symbol'], 'bar_time_start': d['bar_time_start'], 'open': d['bar_open'], 'high': d['bar_high'],
             'low': d['bar_low'], 'close': d['bar_close'], 'volume': d['bar_volume'], 'vwap': d['bar_vwap'],
             'timestamp': d['timestamp'], 'utc_datetime': d['utc_datetime'], 'utc_date': d['utc_date'],
             'utc_time': d['utc_time'], 'save_date': d['save_date']
             } for d in resp]

    return resp


async def get_bar_data_old(stocks_client, ticker: str, start_date, end_date):
    resp = await stocks_client.get_aggregate_bars(symbol=ticker
                                                  , from_date=start_date, to_date=end_date, timespan='minute'
                                                  , full_range=True, run_parallel=True
                                                  , high_volatility=True, warnings=False, adjusted=True)

    ohlcv_data = []
    for d in resp:
        timestamp = unix_convert(d['t'] * 1000000 + 59999999999)  # add 1 minute -1 nanoseconds
        ohlcv_data.append(Polygon1MinOHLCV(
            symbol=ticker,
            bar_time_start=d['t'],
            open=d['o'],
            high=d['h'],
            low=d['l'],
            close=d['c'],
            volume=int(d['v']),
            vwap=d['vw'],
            timestamp=timestamp,
            utc_datetime=timestamp.strftime('%Y-%m-%d %H:%M:%S'),
            utc_date=timestamp.strftime('%Y-%m-%d'),
            utc_time=timestamp.strftime('%H:%M:%S')
        ))

    return ohlcv_data


def get_polygon_key():
    return config.polygon_key


def ticker_factory():
    print("Retrieving tickers")
    ref_client = ReferenceClient(get_polygon_key(), use_async=False)

    try:
        tickers = ref_client.get_tickers(market='stocks', all_pages=True, merge_all_pages=True)
        # filter here if you are just testing, or need to skip symbols
        # tickers = [d for d in tickers if d['ticker'] in symbols]
        tickers = [d for d in tickers if d['ticker'] == 'SPHB']
        print("Tickers retrieved")
        return tickers
    finally:
        ref_client.close()


async def main():
    stocks_client = StocksClient(get_polygon_key(), use_async=True, read_timeout=120)

    try:
        start_date = date(2023, 4, 1)  # 2014
        end_date = date(2024, 3, 26)

        # Create the Home/etl/polygon/raw directory if it doesn't exist
        directory = os.path.expanduser("~/etl/polygon/raw")
        os.makedirs(directory, exist_ok=True)
        # # Create the .data directory if it doesn't exist
        # os.makedirs("import_data/.data", exist_ok=True)

        ticker_list = ticker_factory()
        for ticker in ticker_list:
            t = time.time()
            print(f"Getting data for {ticker}")

            # never stop trying to get the data!!
            while True:
                try:
                    ticker_dict = await get_bar_data(stocks_client, ticker['ticker'], start_date, end_date)
                except Exception as e:
                    # loop forever, reconnecting and retrying
                    print(e)
                    traceback.print_exc()
                    print(f"ERROR:: Bugger! Gonna sleep for a tick, then retry ticker {ticker['ticker']}")

                    try:
                        await asyncio.sleep(3)
                        await stocks_client.close()
                    except Exception:
                        pass

                    stocks_client = StocksClient(get_polygon_key(), use_async=True, read_timeout=120)
                    continue
                break

            if ticker_dict:
                # print("Time to data:", time.time() - t)

                # t = time.time()
                df = pd.DataFrame(ticker_dict)
                df.set_index('timestamp', inplace=True)
                df = df[(df.index >= pd.Timestamp(start_date, tz='UTC')) & (df.index <= pd.Timestamp(end_date, tz='UTC'))]
                # print("Time to dataframe:", time.time() - t)

                # t = time.time()
                output_file = os.path.join(directory, f"{ticker['ticker']}_{start_date}_{end_date}.parquet")
                df.to_parquet(output_file, index=True)
                print(f"Persisted data for {ticker['ticker']} from {start_date} to {end_date} to {output_file}")

            else:
                print(f"No data for {ticker['ticker']}, carrying on")

    except Exception as e:
        print(e)
        traceback.print_exc()

    finally:
        await stocks_client.close()

    return


if __name__ == '__main__':
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())  # Unix only
    print('program start')
    asyncio.run(main())
    print('program end')
