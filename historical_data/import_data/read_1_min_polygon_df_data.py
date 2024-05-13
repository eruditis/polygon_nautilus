import os
import pandas as pd
from datetime import date


def read_polygon_data(symbol: str, from_date: date, thru_date: date):
    data_files = [f for f in os.listdir(".data") if f.startswith(f"{symbol}_") and f.endswith(".parquet")]
    
    for file in data_files:
        file_from_date = date.fromisoformat(file.split("_")[1])
        file_thru_date = date.fromisoformat(file.split("_")[2].split(".")[0])
        
        if file_from_date <= from_date and file_thru_date >= thru_date:
            file_path = os.path.join(".data", file)
            df = pd.read_parquet(file_path)
            df = df[(df.index >= pd.Timestamp(from_date, tz='UTC')) & (df.index <= pd.Timestamp(thru_date, tz='UTC'))]
            
            print(f"Data loaded from {file_path}")
            print(f"Displaying first 100 rows:\n")
            print(df.head(100))
            return
    
    print(f"No data file found for {symbol} covering the range from {from_date} to {thru_date}")


if __name__ == "__main__":
    symbol = "QQQ"
    from_date = date(2015, 5, 1)
    thru_date = date(2015, 7, 1)

    read_polygon_data(symbol, from_date, thru_date)
