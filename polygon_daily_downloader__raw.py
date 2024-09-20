import asyncio
import config
import os
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import pytz
import time
import traceback
import uvloop  # Unix only

from pandas import DataFrame
from sqlmodel__polygon_1_min_ohlcv import Polygon1MinOHLCV
from datetime import datetime, date, timedelta, timezone
from polygon import ReferenceClient, StocksClient
from tables.polygon_stg.ohlcv__crud import upsert_delta_table

key = config.polygon_key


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


async def get_existing_date_ranges_from_index(ticker, index_dir, dataset):
    """Get the date ranges for the ticker and dataset from the Parquet index."""
    df = read_parquet_index_filtered(index_dir, dataset)
    existing_ranges = df[(df['ticker'] == ticker) & (df['dataset'] == dataset)]
    return [(pd.Timestamp(row['start_date']), pd.Timestamp(row['end_date'])) for _, row in existing_ranges.iterrows()]


async def get_missing_date_ranges(existing_ranges, start_date, end_date):
    """Calculate the missing date ranges that need to be downloaded."""
    missing_ranges = []
    if not existing_ranges:
        return [(start_date, end_date)]

    # Check if there's a gap before the first existing range
    if existing_ranges[0][0] > start_date:
        missing_ranges.append((start_date, existing_ranges[0][0] - timedelta(days=1)))

    # Check gaps between existing ranges
    for i in range(1, len(existing_ranges)):
        if existing_ranges[i][0] > existing_ranges[i-1][1] + timedelta(days=1):
            missing_ranges.append((existing_ranges[i-1][1] + timedelta(days=1), existing_ranges[i][0] - timedelta(days=1)))

    # Check if there's a gap after the last existing range
    if existing_ranges[-1][1] < end_date:
        missing_ranges.append((existing_ranges[-1][1] + timedelta(days=1), end_date))

    return missing_ranges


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


# async def download_and_save_data(stocks_client, ticker, start_date, end_date, dataset, data_dir):
#     """Download data for the ticker and save to Parquet, and update the index with retries."""
#
#     while True:
#         try:
#             print(f"Attempting to retrieve data for {ticker} from {start_date} to {end_date}")
#             ticker_dict = await get_bar_data(stocks_client, ticker['ticker'], start_date, end_date)
#             # ticker_dict = await get_bar_data(stocks_client, ticker, start_date, end_date)
#
#             if ticker_dict:
#                 df = pd.DataFrame(ticker_dict)
#                 df.set_index('timestamp', inplace=True)
#                 df = df[
#                     (df.index >= pd.Timestamp(start_date, tz='UTC')) & (df.index <= pd.Timestamp(end_date, tz='UTC'))]
#
#                 # Create the directory if it doesn't exist
#                 # output_dir = os.path.join(data_dir, "raw", dataset)
#                 os.makedirs(data_dir, exist_ok=True)  # This ensures the directory exists
#
#                 # Save to Parquet
#                 output_file = os.path.join(data_dir, f"{ticker['ticker']}_{start_date}_{end_date}_{dataset}.parquet")
#                 df.to_parquet(output_file, index=True)
#                 print(f"Persisted data for {ticker} from {start_date} to {end_date} to {output_file}")
#
#                 # Update the index
#                 update_parquet_index({
#                     'ticker': ticker,
#                     'dataset': dataset,
#                     'start_date': start_date,
#                     'end_date': end_date
#                 }, dataset_type=dataset)
#             else:
#                 print(f"No data for {ticker} from {start_date} to {end_date}")
#
#             # Break the loop since the data was successfully retrieved and saved
#             break
#
        # except Exception as e:
        #     # Log the error, retry after a short pause
        #     print(f"Error while downloading data for {ticker}: {e}")
        #     traceback.print_exc()
        #     print(f"Retrying download for {ticker} after a short delay...")
        #     await asyncio.sleep(3)  # Pause before retrying
        #
        #     try:
        #         # Re-initialize the StocksClient in case it needs a fresh connection
        #         await stocks_client.close()
        #     except Exception:
        #         pass  # Safeguard if close fails
        #
        #     stocks_client = StocksClient(config.polygon_key, use_async=True, read_timeout=120)


def get_index_directory() -> str:
    return os.path.expanduser("~/data/polygon/raw")


def get_data_directory(dataset) -> str:
    return os.path.join(get_index_directory(), dataset)


def ensure_directory_exists(directory: str):
    """Ensure the directory exists; create it if it does not."""
    if not os.path.exists(directory):
        os.makedirs(directory, exist_ok=True)
        print(f"Directory created: {directory}")


def read_parquet_index_filtered(dataset_type:str, ticker:str=None) -> pd.DataFrame:
    """Read and filter the Parquet index file for specific tickers and dataset types if provided."""
    # Construct the index file path, e.g., 1-min-ohlcv__index.parquet
    index_filepath = os.path.join(get_index_directory(), f"{dataset_type}__index.parquet")

    if os.path.isfile(index_filepath):
        # Load only the necessary columns
        if ticker:
            df = pd.read_parquet(index_filepath, columns=['ticker', 'dataset', 'start_date', 'end_date'])
            return df[(df['ticker'] == ticker) & (df['dataset'] == dataset_type)]
        else:
            return pd.read_parquet(index_filepath)
    else:
        return pd.DataFrame(columns=['ticker', 'dataset', 'start_date', 'end_date'])


def update_parquet_index(new_entry, dataset_type):
    """Update the Parquet index with a new entry."""
    # Construct the index file path, e.g., 1-min-ohlcv__index.parquet
    index_filepath = os.path.join(get_index_directory(), f"{dataset_type}__index.parquet")

    if os.path.isfile(index_filepath):
        df = pd.read_parquet(index_filepath)
        df = df.append(new_entry, ignore_index=True)
    else:
        df = pd.DataFrame([new_entry])

    # Set the 'ticker' column as the index before saving (if you want it as the index)
    df.set_index('ticker', inplace=True)

    # Save the Parquet file with the index
    df.to_parquet(index_filepath, index=True)


async def download_and_save_data(stocks_client, ticker, start_date, end_date, dataset, data_dir):
    """Download data for the ticker and save to Delta Lake, updating the index with retries."""
    while True:
        try:
            print(f"Attempting to retrieve data for {ticker} from {start_date} to {end_date}")
            ticker_dict = await get_bar_data(stocks_client, ticker['ticker'], start_date, end_date)

            if ticker_dict:
                df = pd.DataFrame(ticker_dict)
                df.set_index('timestamp', inplace=True)
                df = df[(df.index >= pd.Timestamp(start_date, tz='UTC')) & (df.index <= pd.Timestamp(end_date))]

                # Upsert into Delta Lake
                upsert_delta_table(data_dir, df)

                print(f"Persisted data for {ticker} from {start_date} to {end_date} into Delta Lake")
            else:
                print(f"No data for {ticker} from {start_date} to {end_date}")

            break
        except Exception as e:
            # Log the error, retry after a short pause
            print(f"Error while downloading data for {ticker}: {e}")
            traceback.print_exc()
            print(f"Retrying download for {ticker} after a short delay...")
            await asyncio.sleep(3)  # Pause before retrying

            try:
                # Re-initialize the StocksClient in case it needs a fresh connection
                await stocks_client.close()
            except Exception:
                pass  # Safeguard if close fails

            stocks_client = StocksClient(config.polygon_key, use_async=True, read_timeout=120)


async def main(dataset:str='1-min-ohlcv'):
    stocks_client = StocksClient(get_polygon_key(), use_async=True, read_timeout=120)

    try:
        start_date = date(2022, 1, 1)
        end_date = date(2023, 12, 31)
        index_directory = get_index_directory()
        data_directory = get_data_directory(dataset)

        # Ensure the directories exist
        ensure_directory_exists(index_directory)
        ensure_directory_exists(data_directory)

        ticker_list = ticker_factory()
        # tickers = ticker_factory()  # ['AAPL', 'GOOG']  # Replace with full ticker list

        for ticker in ticker_list:
            t = time.time()

            existing_ranges = await get_existing_date_ranges_from_index(ticker, index_directory, dataset)
            missing_ranges = await get_missing_date_ranges(existing_ranges, start_date, end_date)
            print(f"Getting data for {ticker} in range {missing_ranges}")

            for missing_start, missing_end in missing_ranges:
                await download_and_save_data(stocks_client, ticker, missing_start, missing_end, dataset, data_directory)

    except Exception as e:
        print(e)
        traceback.print_exc()

    finally:
        await stocks_client.close()


if __name__ == '__main__':
    asyncio.set_event_loop_policy(uvloop.EventLoopPolicy())  # Unix only
    print('program start')
    asyncio.run(main())
    print('program end')
