import datetime
from functools import cache

import pandas as pd
import pandas_market_calendars
from src.utils.project_utilities import config
from webrock.decorator import plugin


def get_min_date() -> pd.Timestamp:
    """First market day inside the retention window (config max_data_age)."""
    earliest = datetime.date.today() - datetime.timedelta(days=config["max_data_age"])
    return market_date_delta(earliest)


def is_open(date: datetime.date) -> bool:
    """Report whether the NYSE has a session on date."""
    if date.weekday() > 4:
        return False
    cal = pandas_market_calendars.get_calendar("NYSE")
    cal = cal.schedule(start_date=date, end_date=date)
    if len(cal.index) == 0:
        return False
    return True


def is_currently_open() -> bool:
    """
    Returns True if the NYSE is open for trading right now.

    Unlike is_open(), this checks both the calendar date (holiday/weekend)
    and whether the current wall-clock time falls within today's session.
    """
    now = pd.Timestamp.now(tz="UTC")
    schedule = pandas_market_calendars.get_calendar("NYSE").schedule(
        start_date=now.date(), end_date=now.date()
    )
    if schedule.empty:
        return False
    return schedule.iloc[0]["market_open"] <= now <= schedule.iloc[0]["market_close"]


@cache
def market_date_delta(date: datetime.datetime, n: int = 0) -> pd.Timestamp:
    """
    Calculates the date that is n days of the market being open after date.
    If n is 0, return the next day that the market is open, including date.
    """
    if n == 0:
        # If n is 0, then we get the next day that the market is open.
        date = date - datetime.timedelta(days=1)
        n = 1

    direction = abs(n) / n
    cal = pandas_market_calendars.get_calendar("NYSE")

    start = date + datetime.timedelta(days=direction)
    days = max(abs(2 * n), 7)  # safe upper and lower bounds ?
    end = date + datetime.timedelta(days=days * direction)
    if start < end:
        cal = cal.schedule(start_date=start, end_date=end)
        cal = cal.head(n)
        return cal.index[-1]
    else:
        cal = cal.schedule(start_date=end, end_date=start)
        cal = cal.tail(abs(n))
        return cal.index[0]


def last_open_date() -> pd.Timestamp:
    """The latest market day whose data should be complete, rolling over at 4am."""
    if datetime.datetime.now().hour < 4:
        return market_date_delta(datetime.datetime.today(), -1)
    return market_date_delta(datetime.datetime.today() + datetime.timedelta(days=1), -1)


def get_open_dates(start: datetime.date, end: datetime.date) -> pd.Series:
    """NYSE session dates from start to end, in order."""
    cal = pandas_market_calendars.get_calendar("NYSE")
    cal = cal.schedule(start_date=start, end_date=end)
    cal = pd.Series(cal.index).dt.date
    return cal


def earliest_market_time() -> int:
    """Unix time of 4am on the first market day in the retention window."""
    min_date = get_min_date()
    min_time = datetime.datetime.combine(min_date, datetime.time(4, 0, 0))
    return int(min_time.timestamp())


def latest_market_time(delay: int = 900) -> int:
    """Latest unix time the API should have data for.

    Args:
        delay: How far the API runs behind real time, in seconds. Five more
            minutes are allowed on top.
    """
    # data delayed by 15 minutes, extra 5 minutes buffer
    lmt1 = datetime.datetime.now().timestamp() - delay - 300

    lmt2 = last_open_date()
    lmt2 = datetime.datetime.combine(lmt2, datetime.time(hour=20))
    lmt2 = lmt2.timestamp()
    return int(min(lmt1, lmt2))


@plugin()
async def update_market_calendar() -> None:
    """Store NYSE sessions from the retention cutoff to a week ahead."""
    from src.data_access.dao_manager import dao_manager

    earliest = datetime.date.today() - datetime.timedelta(days=config["max_data_age"])
    latest = datetime.date.today() + datetime.timedelta(days=7)
    await dao_manager.get_dao("MarketCalendar").populate_market_calendar(
        earliest, latest
    )

