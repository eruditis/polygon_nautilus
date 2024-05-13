import os
from datetime import date
from sqlmodel import select
from sqlalchemy.orm import Session
from sqlmodel__polygon_1_min_ohlcv import Polygon1MinOHLCV


def read_polygon_data(session: Session, symbol: str, from_date: date, thru_date: date):
    statement = select(Polygon1MinOHLCV).where(
        Polygon1MinOHLCV.symbol == symbol,
        Polygon1MinOHLCV.timestamp >= from_date,
        Polygon1MinOHLCV.timestamp <= thru_date
    )
    results = session.exec(statement).all()

    if results:
        print(f"Loaded {len(results)} rows for {symbol} from {from_date} to {thru_date}")
        print(f"Displaying first 100 rows:\n")
        for row in results[:100]:
            print(row)
    else:
        print(f"No data found for {symbol} from {from_date} to {thru_date}")


from sqlmodel import create_engine, SQLModel

if __name__ == "__main__":
    symbol = "QQQ"
    from_date = date(2015, 5, 1) 
    thru_date = date(2015, 7, 1)

    sqlite_file_name = "polygon_1min_ohlcv.db"
    sqlite_url = f"sqlite:///{sqlite_file_name}"

    engine = create_engine(sqlite_url, echo=True)

    SQLModel.metadata.create_all(engine)

    with Session(engine) as session:
        read_polygon_data(session, symbol, from_date, thru_date)
