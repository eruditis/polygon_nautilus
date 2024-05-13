from sqlmodel import Field, SQLModel
from datetime import datetime


class Polygon1MinOHLCV(SQLModel, table=True):
    id: int = Field(default=None, primary_key=True)
    symbol: str
    bar_time_start: int
    open: float
    high: float
    low: float
    close: float
    volume: int
    vwap: float
    timestamp: datetime
    utc_datetime: str
    utc_date: str
    utc_time: str
