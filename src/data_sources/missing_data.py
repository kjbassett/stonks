import asyncio
import datetime
from functools import partial
import logging
from typing import Callable, List, Optional

_log = logging.getLogger("data_sources.missing_data")

import pandas as pd
from httpx import ReadTimeout
from massive import RESTClient
from src.data_access.dao_manager import dao_manager
from src.utils.market_calendar import (
    earliest_market_time,
    latest_market_time,
    get_open_dates,
    get_min_date,
)
from src.utils.project_utilities import call_limiter

WATCHLIST_KEYWORD = "watchlist"

cmp = dao_manager.get_dao("Company")


async def find_gaps(
    current_data: pd.DataFrame, min_gap_size: int, adjust_for_market_hours: bool
) -> pd.DataFrame:
    """Find stretches with no rows between the retention cutoff and now.

    Args:
        current_data: Existing rows, with a timestamp column.
        min_gap_size: Shortest gap reported, in seconds.
        adjust_for_market_hours: Don't count time the market was closed.

    Returns:
        One row per gap, with start and end timestamps.
    """
    # add dummy timestamps and end of time range to get all gaps
    ends = [earliest_market_time(), latest_market_time()]
    # TODO is it faster to test if there are gaps on the ends before concat?
    current_data = pd.concat([current_data, pd.DataFrame({"timestamp": ends})])
    current_data = current_data.sort_values(by="timestamp")

    # Previous timestamp
    current_data["previous"] = current_data["timestamp"].shift(1)
    current_data = current_data.iloc[1:,]

    # Convert timestamp and previous to datetime columns
    current_data["date"] = (
        pd.to_datetime(current_data.timestamp, unit="s", utc=True)
        .dt.tz_convert("US/Eastern")
        .dt.normalize()
    )

    try:
        prev = pd.to_datetime(current_data.previous, unit="s", utc=True)
    except FloatingPointError as e:
        current_data.to_csv("to_datetime_bad_data.csv")
        _log.error("Bad timestamp data: %s", e)
        return pd.DataFrame({"start": [], "end": []})

    # these two columns are needed for the adjust gap function
    current_data["prev_date"] = prev.dt.tz_convert("US/Eastern").dt.normalize()
    current_data["days_apart"] = (
        current_data["date"] - current_data["prev_date"]
    ).dt.days

    current_data["gap"] = current_data["timestamp"] - current_data["previous"]

    # We filter out gaps that are already too small before adjusting because
    # adjusting can only make it smaller and is an expensive operation.
    # We also filter out after adjusting
    current_data = current_data[current_data["gap"] > min_gap_size]

    if adjust_for_market_hours:
        all_open_dates = get_open_dates(get_min_date(), datetime.datetime.today())
        current_data["gap"] = current_data.apply(
            partial(adjust_gap, all_open_dates),
            axis=1,
        )

    # We are trying to find gaps in the data. Our "endpoints" for our gaps are places where THERE IS DATA.
    # Therefore, we add 60s to the beginning and subtract 60s from the end of each gap.
    # (smallest granularity of data is 1min)
    # unless either t1 or t2 are dummy timestamps that were added to make gaps at the ends detectable

    current_data.reset_index(drop=True, inplace=True)
    current_data.loc[1:, "previous"] += 60  # see comments above
    current_data.loc[: len(current_data) - 1, "timestamp"] -= 60  # see comments above

    gaps = current_data[
        current_data["gap"] > min_gap_size
    ]  # gaps > min_gap_size minutes are counted
    gaps = gaps[["previous", "timestamp"]].rename(
        columns={"previous": "start", "timestamp": "end"}
    )
    return gaps


def adjust_gap(open_dates: pd.Series, row: pd.Series) -> float:
    """Shrink a gap spanning days by the hours the market was closed.

    Args:
        open_dates: Sorted dates the market was open.
        row: A gap with gap, days_apart, date and prev_date.

    Returns:
        The gap in seconds, closed time removed.

    Raises:
        ValueError: If the gap's first day was not a market day.
    """
    if row["days_apart"] == 0:
        return row["gap"]

    # if previous timestamp is a previous day, don't count the time outside the market hours
    # different by day depending on if the market was open or closed
    d1 = row["prev_date"].date()
    d2 = row["date"].date()
    # Get index of previous and current day from array of all open dates
    i1 = open_dates.searchsorted(d1)  # todo memoize
    i2 = open_dates.searchsorted(d2)
    if i1 == len(open_dates) or open_dates[i1] != d1:
        raise ValueError(f"{d1} is not in {open_dates}")
    open_days = i2 - i1
    closed = row["days_apart"] - open_days
    # 28800 is the time between the end of one market day and the start of another. 8pm to 4am = 8 hours * 3600 = 28800
    # 86400 is number of seconds in a day
    row["gap"] = row["gap"] - 28800 * open_days - 86400 * closed
    return row["gap"]


async def filter_out_past_queries(
    table: str, gaps: pd.DataFrame, company_id: int, min_market_ts: int
) -> List[dict]:
    """Remove the parts of each gap that an earlier API query already covered.

    Args:
        table: Data table; its attempts live in <table>AttemptedQueries.
        gaps: Gaps with start and end.
        company_id: Company the gaps belong to.
        min_market_ts: Ignore attempts that ended before this.

    Returns:
        The uncovered parts, as {"start", "end"} dicts.
    """
    past_query_table = table + "AttemptedQueries"
    # Check if gap already in corresponding gap table
    # ptq = previously tried queries
    ptq = await dao_manager.get_dao(past_query_table).get(
        company_id=company_id, end=f">={min_market_ts}"
    )
    # Ensure both dataframes are sorted by start time
    gaps = gaps.sort_values(by="start").reset_index(drop=True)
    ptq = ptq.sort_values(by="start").reset_index(drop=True)

    filtered_gaps = []
    j = 0

    for i, row1 in gaps.iterrows():
        start1, end1 = row1["start"], row1["end"]

        while j < len(ptq):
            start2, end2 = ptq.loc[j, "start"], ptq.loc[j, "end"]

            # If the second range starts after the first range ends, break
            if start2 >= end1:
                break

            # If the second range ends before the first range starts, move to the next range in df2
            if end2 <= start1:
                j += 1
                continue

            # If there is an overlap, adjust the start and end of the first range
            if start2 <= start1 < end2:
                start1 = end2
            elif start1 <= start2 < end1:
                filtered_gaps.append({"start": start1, "end": start2})
                start1 = end2

            # If the first range is completely within the second range, skip to the next range in df1
            if start1 >= end1:
                break

        # If there is any remaining non-overlapping part of the first range, add it to the result
        if start1 < end1:
            filtered_gaps.append({"start": start1, "end": end1})

    return filtered_gaps


async def fill_gap(
    client: RESTClient,
    table: str,
    get_data_func: Callable,
    save_data_func: Callable,
    cpy: pd.Series,
    gap: dict,
) -> None:
    """Fetch one gap from the API, save what comes back, and record the attempt.

    Args:
        client: Massive REST client.
        table: Data table; the attempt is recorded in <table>AttemptedQueries.
        get_data_func: Fetches (client, symbol, start, end) from the API.
        save_data_func: Saves (company_id, data).
        cpy: The company row, with id and symbol.
        gap: {"start", "end"} timestamps.
    """
    async with call_limiter:
        now = datetime.datetime.now().timestamp()
        latest_api_ts = (
            int(now - now % 60) - 60 * 15
        )  # API is 15 minutes behind real time
        start = int(gap["start"])
        end = min(latest_api_ts, int(gap["end"]))
        try:
            data = await get_data_func(client, cpy["symbol"], int(start), int(end))
        except ReadTimeout:
            _log.warning("Data fetch timed out for %s", cpy.get("symbol", "unknown"))
            return

        # save_new_data returns the number of rows inserted, so if it's 0,
        #   we don't want to try this gap again. We save the record of our attempt here
        if data:
            await save_data_func(cpy["id"], data)

        # TODO should I save every attempted query or just the ones that returned no data?
        #  How much data do I expect to lose?
        ptq_table = table + "AttemptedQueries"
        await dao_manager.get_dao(ptq_table).insert((cpy["id"], start, end))


def break_large_gaps(gaps: List[dict], max_gap_size: int) -> List[dict]:
    """Split each gap into pieces of at most max_gap_size seconds."""
    new_gaps = []
    for gap in gaps:
        s = gap["start"]
        while s < gap["end"]:
            new_gaps.append({"start": s, "end": min(s + max_gap_size, gap["end"])})
            s += max_gap_size
    return new_gaps


async def fill_gaps(
    client: RESTClient,
    table: str,
    load_data_func: Callable,
    get_data_func: Callable,
    save_data_func: Callable,
    companies: str = "",
    min_gap_size: int = 1800,
    max_gap_size: int = 0,
    adjust_for_market_hours: bool = False,
    pause_check: Optional[Callable] = None,
) -> None:
    """Find and fill every gap in table, company by company.

    Args:
        client: Massive REST client.
        table: Data table, e.g. "TradingData" or "News".
        load_data_func: Reads (company_id, min_timestamp) existing rows.
        get_data_func: Fetches (client, symbol, start, end) from the API.
        save_data_func: Saves (company_id, data).
        companies: Comma-separated symbols, "watchlist", or empty for all.
        min_gap_size: Shortest gap filled, in seconds.
        max_gap_size: Split gaps longer than this. 0 = never split.
        adjust_for_market_hours: Don't count closed-market time towards a gap.
        pause_check: Awaited before each company, to honour a pause.
    """
    if companies == WATCHLIST_KEYWORD:
        from src.data_sources.watchlist import get_watchlist_and_held_symbols
        symbols = await get_watchlist_and_held_symbols()
        all_companies = await cmp.get()
        companies = all_companies[all_companies["symbol"].isin(symbols)]
    elif companies:
        companies = await cmp.get(symbol=companies)
    else:
        companies = await cmp.get()
    n_cpy = len(companies)
    total_gaps = 0
    symbols_with_gaps = 0
    for i, (c, cpy) in enumerate(companies.iterrows(), 1):
        if pause_check is not None:
            await pause_check()
        min_market_ts = earliest_market_time()
        current_data = await load_data_func(cpy["id"], min_market_ts)
        gaps = await find_gaps(current_data, min_gap_size, adjust_for_market_hours)
        gaps = await filter_out_past_queries(table, gaps, cpy["id"], min_market_ts)
        if max_gap_size:
            gaps = break_large_gaps(gaps, max_gap_size)
        n_gaps = len(gaps)
        if n_gaps:
            symbols_with_gaps += 1
            total_gaps += n_gaps
            _log.info("[%d/%d] %s: %d gap(s)", i, n_cpy, cpy["symbol"], n_gaps)
        else:
            _log.debug("[%d/%d] %s: no gaps", i, n_cpy, cpy["symbol"])
        company_tasks = []
        for gap in gaps:
            _log.debug(
                "%s: gap %s - %s (%ds)",
                cpy["symbol"], gap["start"], gap["end"], gap["end"] - gap["start"],
            )
            company_tasks.append(
                asyncio.create_task(
                    fill_gap(client, table, get_data_func, save_data_func, cpy, gap)
                )
            )
        if company_tasks:
            await asyncio.gather(*company_tasks)
    _log.info(
        "Gap filling complete: %d/%d symbols had gaps (%d total)",
        symbols_with_gaps, n_cpy, total_gaps,
    )
