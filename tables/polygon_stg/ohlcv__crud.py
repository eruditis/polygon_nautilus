from deltalake import DeltaTable
import pandas as pd


def create_delta_table(data_dir: str, df: pd.DataFrame, partition_cols: list):
    # Write the DataFrame to Delta format
    df.write.format("delta").mode("append").partitionBy(partition_cols).save(data_dir)


def upsert_delta_table(data_dir: str, new_data: pd.DataFrame):
    delta_table = DeltaTable(data_dir)

    delta_table.alias("target").merge(
        new_data.alias("source"),
        "target.symbol = source.symbol AND target.bar_time_start = source.bar_time_start"
    ).whenMatchedUpdateAll().whenNotMatchedInsertAll().execute()


def get_existing_ranges(data_dir: str, symbol: str) -> pd.DataFrame:
    """Get the existing date ranges for a given symbol from the Delta Lake table."""
    delta_table = DeltaTable(data_dir)

    # Load the Delta table as a Pandas DataFrame
    df = delta_table.to_pandas()

    # Filter the DataFrame for the given symbol
    df_symbol = df[df['symbol'] == symbol]

    # Extract the start and end dates for the existing records
    if not df_symbol.empty:
        date_ranges = df_symbol[['bar_time_start', 'bar_time_start']].drop_duplicates()
        return date_ranges
    else:
        return pd.DataFrame(columns=['bar_time_start', 'bar_time_end'])


def get_missing_date_ranges(existing_ranges: pd.DataFrame, start_date: pd.Timestamp, end_date: pd.Timestamp) -> list:
    """Calculate the missing date ranges based on the existing ranges and the desired start and end dates."""
    # Sort existing ranges by start date
    existing_ranges = existing_ranges.sort_values('bar_time_start')

    missing_ranges = []
    current_start = start_date

    # Iterate through existing ranges and find gaps
    for _, row in existing_ranges.iterrows():
        existing_start = row['bar_time_start']

        # If the current start is before the existing range, there's a gap
        if current_start < existing_start:
            missing_ranges.append((current_start, existing_start - pd.Timedelta(days=1)))

        # Move the current start to the end of the current range
        current_start = max(current_start, row['bar_time_start'])

    # Check if there's a gap after the last existing range
    if current_start < end_date:
        missing_ranges.append((current_start, end_date))

    return missing_ranges
