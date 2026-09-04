import asyncio
from typing import Dict, List, Optional, Tuple

import numpy as np
import pandas as pd

from src.trading.brokers.base_broker import BaseBroker, TradeResult
from src.trading.portfolio import Portfolio, Position


class PaperBroker(BaseBroker):
    """
    Simulates order execution against a local Portfolio.

    Uses raw_price_data (a DataFrame with columns: symbol, timestamp, close, and
    optionally spread_pct_est) as the ground truth for prices. Call
    advance_time() to step the internal clock to the next timestamp in the price
    history — get_price() then returns the most recent close at or before that
    timestamp.

    Fills are immediate, but no longer free. Where raw_price_data carries
    spread_pct_est, a buy fills half a spread above the close and a sell half a
    spread below, because a real order crosses to the other side of the book.
    Schwab charges no commission on listed stock, so this is the dominant cost
    of trading and it appears on no fee schedule. It is tracked apart from
    fees_paid so the two remain legible separately.

    A frame without the column costs nothing to trade, which is what every
    result before this assumed.
    An asyncio.Lock serialises concurrent fill_order calls so that portfolio
    cash and share counts are never mutated by two coroutines simultaneously.
    """

    def __init__(
        self,
        price_history: pd.DataFrame,
        starting_cash: float = 100_000.0,
        flat_fee: float = 0.0,
        percent_fee: float = 0.0,
    ):
        self.portfolio = Portfolio(starting_cash)
        self.flat_fee = flat_fee
        self.percent_fee = percent_fee
        self._lock = asyncio.Lock()
        self._current_ts: float = float("-inf")
        self._price_index: Dict[str, Tuple[np.ndarray, np.ndarray]] = (
            self._build_price_index(price_history)
        )
        self._spread_index: Dict[str, Tuple[np.ndarray, np.ndarray]] = (
            self._build_spread_index(price_history)
        )
        self.spread_paid: float = 0.0
        self._all_timestamps: List[float] = self._extract_timestamps(price_history)
        self._ts_index: int = 0

    @staticmethod
    def _build_price_index(
        df: pd.DataFrame,
    ) -> Dict[str, Tuple[np.ndarray, np.ndarray]]:
        """
        Pre-process raw_price_data into per-symbol sorted arrays for O(log n) lookup.

        Returns:
            {symbol: (timestamps_array, closes_array)} both sorted ascending by timestamp.
        """
        index: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
        if df is None or df.empty:
            return index
        for symbol, group in df.groupby("symbol"):
            group = group.sort_values("timestamp")
            index[symbol] = (
                group["timestamp"].to_numpy(dtype=float),
                group["close"].to_numpy(dtype=float),
            )
        return index

    @staticmethod
    def _build_spread_index(
        df: pd.DataFrame,
    ) -> Dict[str, Tuple[np.ndarray, np.ndarray]]:
        """Pre-process spread estimates the same way prices are indexed.

        Args:
            df: raw_price_data, which may or may not carry spread_pct_est.

        Returns:
            {symbol: (timestamps_array, spreads_array)}, empty when the column
            is absent so that a frame without it trades free.
        """
        index: Dict[str, Tuple[np.ndarray, np.ndarray]] = {}
        if df is None or df.empty or "spread_pct_est" not in df.columns:
            return index
        for symbol, group in df.groupby("symbol"):
            group = group.sort_values("timestamp")
            index[symbol] = (
                group["timestamp"].to_numpy(dtype=float),
                # A missing estimate means unknown, and charging an unknown cost
                # would be inventing one. Absent is free, same as no column.
                group["spread_pct_est"].fillna(0.0).to_numpy(dtype=float),
            )
        return index

    @staticmethod
    def _extract_timestamps(df: pd.DataFrame) -> List[float]:
        """Return the sorted unique timestamps across all symbols."""
        if df is None or df.empty:
            return []
        return sorted(df["timestamp"].unique().tolist())

    def advance_time(self) -> Optional[float]:
        """
        Advance to the next timestamp in the price history.

        Updates the internal clock so get_price() reflects the new tick.
        Returns the timestamp advanced to, or None when all ticks are exhausted.
        """
        if self._ts_index >= len(self._all_timestamps):
            return None
        self._current_ts = self._all_timestamps[self._ts_index]
        self._ts_index += 1
        return self._current_ts

    async def get_price(self, symbol: str) -> Optional[float]:
        """
        Return the most recent close price for symbol at or before _current_ts.
        Returns None if the symbol is unknown or has no data before _current_ts.
        """
        if symbol not in self._price_index:
            return None
        timestamps, closes = self._price_index[symbol]
        idx = int(np.searchsorted(timestamps, self._current_ts, side="right")) - 1
        if idx < 0:
            return None
        return float(closes[idx])

    async def get_spread(self, symbol: str) -> float:
        """Return the estimated proportional spread at or before _current_ts.

        Args:
            symbol: Ticker to look up.

        Returns:
            The estimate, or 0.0 when the symbol, the bar or the whole column
            is missing -- an unknown cost is not charged.
        """
        if symbol not in self._spread_index:
            return 0.0
        timestamps, spreads = self._spread_index[symbol]
        idx = int(np.searchsorted(timestamps, self._current_ts, side="right")) - 1
        if idx < 0:
            return 0.0
        return float(spreads[idx])

    def fill_price(self, price: float, spread: float, is_buying: bool) -> float:
        """Move a mid price to the side of the book the order has to cross.

        Args:
            price: The bar close.
            spread: Proportional spread estimate for that bar.
            is_buying: True for a buy, which lifts the offer.

        Returns:
            The price actually paid or received.
        """
        half = spread / 2.0
        return price * (1.0 + half) if is_buying else price * (1.0 - half)

    async def get_prices_for_positions(
        self, positions: Dict[str, Position]
    ) -> Dict[str, float]:
        """
        Build a {symbol: price} dict for all held symbols that have price data
        available at the current simulation timestamp.
        """
        prices: Dict[str, float] = {}
        for symbol in positions:
            price = await self.get_price(symbol)
            if price is not None:
                prices[symbol] = price
        return prices

    async def fill_order(
        self,
        symbol: str,
        shares_delta: float,
        price: float,
    ) -> TradeResult:
        """Fill an order at the given price, capping buys to cash and sells to owned shares."""
        async with self._lock:
            if symbol not in self.portfolio.positions:
                self.portfolio.positions[symbol] = Position()
            pos = self.portfolio.positions[symbol]

            is_buying = shares_delta > 0
            # Crossing the spread happens before anything else: it changes the
            # price, so it changes what is affordable and what the fee is.
            mid_price = price
            spread = await self.get_spread(symbol)
            price = self.fill_price(price, spread, is_buying)
            fee = (
                (self.flat_fee + abs(shares_delta * price) * self.percent_fee)
                if abs(shares_delta) > 1e-6
                else 0.0
            )

            if is_buying:
                cost = shares_delta * price + fee
                if cost > self.portfolio.cash:
                    affordable = (self.portfolio.cash - self.flat_fee) / (
                        1.0 + self.percent_fee
                    )
                    shares_delta = affordable / price
                    fee = self.flat_fee + affordable * self.percent_fee
            else:
                max_sell = -pos.shares
                if shares_delta < max_sell:
                    shares_delta = max_sell

            if abs(shares_delta) < 1e-6:
                return TradeResult(symbol, 0.0, price, True, "no_change")

            cost = shares_delta * price
            self.portfolio.cash -= cost + fee
            self.portfolio.fees_paid += fee
            # What the crossing cost, against filling at the close for free.
            # Tracked apart from fees_paid: one is charged by the broker and one
            # by the market, and only the second scales with how illiquid the
            # names being traded are.
            self.spread_paid += abs(shares_delta) * abs(price - mid_price)

            new_shares = pos.shares + shares_delta
            if new_shares > 1e-9:
                pos.avg_price = (
                    pos.avg_price * pos.shares + price * shares_delta
                ) / new_shares
            pos.shares = new_shares

            return TradeResult(symbol, shares_delta, price, True)

    async def get_positions(self) -> Dict[str, Position]:
        """Return a copy of the current portfolio positions."""
        return dict(self.portfolio.positions)

    async def get_equity(self) -> float:
        """Return total portfolio value using prices at the current simulation timestamp."""
        prices = await self.get_prices_for_positions(self.portfolio.positions)
        return self.portfolio.total_equity(prices)

    def get_fees_paid(self) -> float:
        """Return cumulative fees paid."""
        return self.portfolio.fees_paid

    def get_spread_paid(self) -> float:
        """Return the cumulative cost of crossing the spread."""
        return self.spread_paid
