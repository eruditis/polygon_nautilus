from sqlmodel import SQLModel, Field
from typing import Optional
from datetime import datetime

class OHLCVData(SQLModel, table=True):
    symbol: str = Field(..., primary_key=True, description="Ticker symbol")
    bar_time_start: datetime = Field(..., description="Start time of the bar")
    open: float = Field(..., description="Opening price")
    high: float = Field(..., description="Highest price")
    low: float = Field(..., description="Lowest price")
    close: float = Field(..., description="Closing price")
    volume: int = Field(..., description="Volume traded")
    vwap: Optional[float] = Field(None, description="Volume-weighted average price")
    timestamp: datetime = Field(..., description="Timestamp of the data")
    utc_datetime: datetime = Field(..., description="Datetime in UTC")
    utc_date: str = Field(..., description="Date in UTC")
    utc_time: str = Field(..., description="Time in UTC")
    save_date: datetime = Field(default_factory=datetime.utcnow, description="When the data was saved")
