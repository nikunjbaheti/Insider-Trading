"""
Fetch Tej Bazaar NSE + BSE EOD Parquet data and create ONLY one output file:
    Latest_Prices.xlsx

The workbook is saved in the current working directory (where this script
is launched), not necessarily the directory containing this .py file.

Workbook sheets:
    1. Last_10_Sessions  - all NSE + BSE records for the latest 10 dates
    2. Latest_By_Symbol  - latest row per symbol; NSE wins when both
                           exchanges have a record on that latest date

No CSV or Parquet output files are created. Hugging Face downloads are kept
in a temporary cache and deleted automatically when the script exits.

Install dependencies in whichever Python environment you choose:
    python3 -m pip install numpy pyarrow huggingface_hub openpyxl

Run:
    python3 Latest_Prices.py
"""

from __future__ import annotations

import tempfile
from datetime import date, datetime
from pathlib import Path

import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from huggingface_hub import hf_hub_download
from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill
from openpyxl.utils import get_column_letter

REPO_ID = "tejhq/indian-markets"
EXCHANGES = ("nse", "bse")
SESSIONS = 10
OUTPUT_FILE = "Latest_Prices.xlsx"


def download_exchange_year(
    exchange: str,
    year: int,
    cache_dir: str,
) -> pa.Table:
    """Download one exchange/year Parquet file and label its exchange."""
    exchange = exchange.lower()
    filename = f"{exchange}/year={year}/{exchange}_{year}.parquet"

    local_path = hf_hub_download(
        repo_id=REPO_ID,
        filename=filename,
        repo_type="dataset",
        cache_dir=cache_dir
    )

    table = pq.read_table(local_path)

    required = {"date", "symbol", "close"}
    missing = required.difference(table.column_names)
    if missing:
        raise ValueError(
            f"{exchange.upper()} {year} file is missing columns: {sorted(missing)}"
        )

    return table.append_column(
        "exchange",
        pa.array([exchange.upper()] * table.num_rows),
    )


def load_both_exchanges(years: list[int], cache_dir: str) -> pa.Table:
    """Download both exchanges for the requested years and combine them."""
    tables: list[pa.Table] = []
    errors: list[str] = []

    for exchange in EXCHANGES:
        for year in years:
            try:
                tables.append(
                    download_exchange_year(exchange, year, cache_dir)
                )
            except Exception as exc:
                errors.append(f"{exchange.upper()} {year}: {exc}")

    if not tables:
        details = "\n".join(errors)
        raise RuntimeError(
            "Could not download any NSE/BSE Parquet files.\n" + details
        )

    # Missing columns in older yearly files are filled with nulls.
    return pa.concat_tables(tables, promote_options="default")


def numpy_date_array(column: pa.ChunkedArray) -> np.ndarray:
    """Convert Arrow date/timestamp values to NumPy datetime64[D]."""
    values = []
    for item in column.to_pylist():
        if item is None:
            values.append(np.datetime64("NaT", "D"))
        elif isinstance(item, datetime):
            values.append(np.datetime64(item.date(), "D"))
        elif isinstance(item, date):
            values.append(np.datetime64(item, "D"))
        else:
            values.append(np.datetime64(str(item)[:10], "D"))
    return np.asarray(values, dtype="datetime64[D]")


def select_latest_sessions(table: pa.Table, sessions: int) -> pa.Table:
    dates = numpy_date_array(table["date"])
    valid_dates = dates[~np.isnat(dates)]

    if valid_dates.size == 0:
        raise ValueError("No valid trading dates were found.")

    selected_dates = np.unique(valid_dates)[::-1][:sessions]
    row_indices = np.flatnonzero(np.isin(dates, selected_dates))

    if row_indices.size == 0:
        raise ValueError("No rows found for the selected trading sessions.")

    return table.take(pa.array(row_indices, type=pa.int64()))


def select_latest_row_per_symbol(history: pa.Table) -> pa.Table:
    """Select latest date per symbol; prefer NSE for same-symbol/date ties."""
    raw_symbols = history["symbol"].to_pylist()
    exchanges = np.asarray(history["exchange"].to_pylist(), dtype=object)
    dates = numpy_date_array(history["date"])

    valid = np.asarray([
        symbol is not None
        and str(symbol).strip() != ""
        and not np.isnat(day)
        for symbol, day in zip(raw_symbols, dates)
    ])

    original_indices = np.flatnonzero(valid)
    if original_indices.size == 0:
        raise ValueError("No valid symbol/date rows are available.")

    symbols = np.asarray([
        str(raw_symbols[i]).strip().upper() for i in original_indices
    ])
    dates = dates[original_indices]
    exchanges = exchanges[original_indices]

    if "volume" in history.column_names:
        raw_volume = history["volume"].to_pylist()
        volumes = np.asarray([
            float(raw_volume[i]) if raw_volume[i] is not None else -np.inf
            for i in original_indices
        ], dtype=np.float64)
        volumes = np.nan_to_num(volumes, nan=-np.inf)
    else:
        volumes = np.full(original_indices.size, -np.inf)

    exchange_priority = np.where(exchanges == "NSE", 0, 1)
    date_numbers = dates.astype("datetime64[D]").astype(np.int64)

    # np.lexsort: symbol ASC, date DESC, NSE first, volume DESC.
    order = np.lexsort((
        -volumes,
        exchange_priority,
        -date_numbers,
        symbols,
    ))

    sorted_symbols = symbols[order]
    first_for_symbol = np.empty(order.size, dtype=bool)
    first_for_symbol[0] = True
    first_for_symbol[1:] = sorted_symbols[1:] != sorted_symbols[:-1]

    chosen_indices = original_indices[order[first_for_symbol]]
    result = history.take(pa.array(chosen_indices, type=pa.int64()))

    # Standardize symbol values in the output workbook.
    symbol_index = result.schema.get_field_index("symbol")
    normalized_symbols = [
        str(value).strip().upper() if value is not None else None
        for value in result["symbol"].to_pylist()
    ]
    return result.set_column(
        symbol_index,
        "symbol",
        pa.array(normalized_symbols, type=pa.string()),
    )


def to_excel_value(value):
    """Convert Arrow/Python values into values accepted by openpyxl."""
    if value is None:
        return None
    if isinstance(value, np.generic):
        value = value.item()
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.replace(tzinfo=None)
    if isinstance(value, (datetime, date)):
        return value
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    return value


def write_worksheet(workbook: Workbook, table: pa.Table, title: str) -> None:
    worksheet = workbook.create_sheet(title=title)
    worksheet.append(table.column_names)

    header_fill = PatternFill("solid", fgColor="1F4E78")
    header_font = Font(color="FFFFFF", bold=True)

    for cell in worksheet[1]:
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center")

    columns = [table.column(i).to_pylist() for i in range(table.num_columns)]
    for row in zip(*columns):
        worksheet.append([to_excel_value(value) for value in row])

    worksheet.freeze_panes = "A2"
    worksheet.auto_filter.ref = worksheet.dimensions

    for index, column_name in enumerate(table.column_names, start=1):
        width = min(max(len(str(column_name)) + 3, 12), 24)
        worksheet.column_dimensions[get_column_letter(index)].width = width


def create_excel(sessions: int = SESSIONS) -> Path:
    if sessions < 1:
        raise ValueError("sessions must be at least 1")

    # Save in the process's current working directory.
    output_path = Path.cwd() / OUTPUT_FILE

    current_year = date.today().year
    years = [current_year - 1, current_year]

    # TemporaryDirectory is removed automatically after workbook creation.
    with tempfile.TemporaryDirectory(prefix="tej_bazaar_cache_") as temp_cache:
        all_prices = load_both_exchanges(years, temp_cache)
        history = select_latest_sessions(all_prices, sessions)
        latest = select_latest_row_per_symbol(history)

        history = history.sort_by([
            ("date", "ascending"),
            ("symbol", "ascending"),
            ("exchange", "ascending"),
        ])
        latest = latest.sort_by([("symbol", "ascending")])

        workbook = Workbook()
        workbook.remove(workbook.active)

        write_worksheet(workbook, history, f"Last_{sessions}_Sessions")
        write_worksheet(workbook, latest, "Latest_By_Symbol")

        workbook.save(output_path)
        workbook.close()

    return output_path


if __name__ == "__main__":
    create_excel()
