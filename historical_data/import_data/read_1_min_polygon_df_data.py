import os
import pandas as pd
from datetime import date


def read_polygon_data(symbol: str, from_date: date, thru_date: date):
    file_path = f".data/{symbol}_{from_date}_{thru_date}.parquet"
    
    if os.path.exists(file_path):
        df = pd.read_parquet(file_path)
        print(f"Data loaded from {file_path}")
        print(f"Displaying first 100 rows:\n")
        print(df.head(100))
    else:
        print(f"No data file found for {symbol} from {from_date} to {thru_date}")


if __name__ == "__main__":
    symbol = "QQQ"
    from_date = date(2014, 4, 1)
    thru_date = date(2024, 3, 26)

    read_polygon_data(symbol, from_date, thru_date)
