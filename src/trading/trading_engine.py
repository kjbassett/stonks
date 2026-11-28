import asyncio
import logging
import pandas as pd
from collections import defaultdict
from datetime import date, datetime, timezone
from typing import Dict, List, Optional, Tuple

from src.ml_diagnostics.checks import compute_classification_metrics
from src.trading.brokers.base_broker import BaseBroker, TradeResult
from src.trading.brokers.paper_broker import PaperBroker
from src.trading.portfolio import Position
from src.trading.strategy import (
    AbsoluteThresholdRule,
    DropWorstFractionRule,
    EqualWeight,
    InformationRatioSelectionRule,
    InverseVarianceWeight,
    PositivePredictionRule,
    ProportionalWeight,
    SelectionRule,
    StrategyPolicy,
    TopFractionRule,
    WeightingRule,
)
from src.utils.project_utilities import config


_log = logging.getLogger("trading.engine")


class TradingEngine:
    """
    Drives a trading policy and owns all safety guardrails.

    Safety hierarchy:
    - Tick-level: stop-loss detection (runs on every raw price tick in backtest)
    - Trade-level: PDT enforcement, stale-prediction blocking, halt-buy blocking

    Parameters
    ----------
    broker : BaseBroker
        The broker to execute trades through.
    policy : StrategyPolicy, optional
        Required for backtest(). Optional for step()-based live trading.
    df : pd.DataFrame, optional
        Filtered prediction data for backtesting. Required columns:
        symbol, timestamp (unix seconds), close, prediction, variance.
    rebalance_interval_hours : float
        Minimum gap between rebalances. 0.0 = every timestamp.
    allow_intraday : bool
        If False, block same-day round-trips (PDT rule).
    max_drawdown_pct : float
        Halt trading when portfolio drops this fraction from peak equity.
    stop_loss_pct : float
        Auto-close positions that lose this fraction from average cost.
    stale_prediction_hours : float
        Block buys when the prediction is older than this many hours.
    """

    def __init__(
        self,
        broker: BaseBroker,
        policy: Optional[StrategyPolicy] = None,
        df: Optional[pd.DataFrame] = None,
        rebalance_interval_hours: float = 1.0,
        allow_intraday: bool = True,
        max_drawdown_pct: float = 0.10,
        stop_loss_pct: float = 0.05,
        stale_prediction_hours: float = 2.0,
    ) -> None:
        self.broker = broker
        self.df = df.sort_values("timestamp") if df is not None else None
        self.rebalance_interval_hours = rebalance_interval_hours
        self.allow_intraday = allow_intraday
        self.max_drawdown_pct = max_drawdown_pct
        self.stop_loss_pct = stop_loss_pct
        self.stale_prediction_hours = stale_prediction_hours
        self.policy = policy
        self._last_rebalance_ts: Optional[float] = None
        self._last_equity: Optional[float] = None
        self._peak_equity: Optional[float] = None
        self._halted: bool = False
        self._needs_liquidation: bool = False
        self._intraday_buys: defaultdict = defaultdict(int)
        self._intraday_sells: defaultdict = defaultdict(int)
        self._trade_log: list = []
        self._equity_curve: list = []
        self._selected_predictions: list = []
        self._last_tick_ts: Optional[float] = None
        self._warned_pdt_blocked_stop_loss: set = set()

    # ------------------------------------------------------------------
    # Execution
    # ------------------------------------------------------------------

    async def execute_target_exposure(
        self,
        symbol: str,
        target_exposure: float,
        price: float,
        equity: float,
        trade_date: Optional[date] = None,
        trigger: Optional[str] = None,
    ) -> TradeResult:
        """
        Adjust symbol so its market value equals target_exposure * equity.
        Fetches the current position to compute the required delta, then calls execute_trade.
        """
        positions = await self.broker.get_positions()
        pos = positions.get(symbol, Position())
        shares_delta = (equity * target_exposure - pos.shares * price) / price
        return await self.execute_trade(
            symbol, shares_delta, price, trade_date, trigger=trigger,
            current_shares=pos.shares,
        )

    async def execute_trade(
        self,
        symbol: str,
        shares_delta: float,
        price: float,
        trade_date: Optional[date] = None,
        prediction_ts: Optional[datetime] = None,
        trigger: Optional[str] = None,
        current_shares: float = 0.0,
    ) -> TradeResult:
        """
        Apply per-trade safety filters, then execute.
        trigger is stamped onto the TradeResult for audit purposes.
        current_shares is used to suppress no-op logs for flat positions.
        """
        pdt_blocked_buys, pdt_blocked_sells = self._find_pdt_blocks(trade_date)
        reason = None
        direction = "BUY" if shares_delta > 0 else "SELL"
        if abs(shares_delta) < 1e-6:
            reason = "no_change"
        elif self._halted and direction == "BUY":
            _log.warning(f"Buy blocked: trading is halted. symbol={symbol}")
            reason = "halted"
        elif direction == "BUY" and symbol in pdt_blocked_buys:
            _log.warning(
                f"PDT block: buying {symbol} would complete a same-day round-trip. "
                f"Set allow_intraday=True or ensure account >= $25k."
            )
            reason = "pdt_blocked"
        elif direction == "SELL" and symbol in pdt_blocked_sells:
            _log.warning(
                f"PDT block: selling {symbol} would complete a same-day round-trip. "
                f"Set allow_intraday=True or ensure account >= $25k."
            )
            reason = "pdt_blocked"
        elif direction == "BUY" and not self._prediction_fresh(prediction_ts):
            _log.warning(f"Stale prediction for {symbol}: blocking buy.")
            reason = "stale_prediction"
        if reason is not None:
            result = TradeResult(symbol, 0.0, price, False, reason, trigger)
        else:
            result = await self.broker.fill_order(symbol, shares_delta, price)
            result.trigger = trigger

        is_no_change = result.reason == "no_change" or (
            result.filled and abs(result.shares_delta) < 1e-6
        )
        if is_no_change:
            if current_shares > 0:
                _log.info(
                    f"No change: {symbol} holding {current_shares:.4f} shares "
                    f"@ ${price:.2f} | date={trade_date}"
                )
        elif result.filled:
            _log.info(
                f"Trade executed: {symbol} {direction} {abs(result.shares_delta):.4f} shares "
                f"@ ${price:.2f} | date={trade_date} | reason={result.reason}"
            )
            self._record_trade(symbol, trade_date or date.today(), direction)
            self._trade_log.append({
                "ts": self._last_tick_ts,
                "date": str(trade_date),
                "symbol": symbol,
                "direction": direction,
                "shares": abs(result.shares_delta),
                "price": price,
                "value": abs(result.shares_delta) * price,
                "trigger": trigger,
            })
        else:
            _log.warning(
                f"Trade not filled: {symbol} {direction} | reason={result.reason} | date={trade_date}"
            )
        return result

    # ------------------------------------------------------------------
    # Forced-close execution
    # ------------------------------------------------------------------

    async def _execute_liquidation_sweep(
        self, positions: Dict[str, Position], prices: Dict[str, float]
    ) -> List[TradeResult]:
        """Close all open positions as part of a drawdown-halt liquidation."""
        self._needs_liquidation = False
        symbols = [s for s in positions if s in prices and positions[s].shares > 0]
        if not symbols:
            return []
        _log.warning(f"Drawdown liquidation: closing {len(symbols)} position(s).")
        return list(await asyncio.gather(*[
            self.execute_target_exposure(
                s, 0.0, prices[s], 0.0, trigger="drawdown_halt"
            )
            for s in symbols
        ]))

    async def _execute_stop_loss_closes(
        self, symbols: List[str], prices: Dict[str, float], trade_date: date
    ) -> List[TradeResult]:
        """Force-close all stop-loss-triggered positions.

        Symbols currently PDT-blocked from selling are skipped (retried on a
        later tick once the block clears, e.g. the next trade_date) and
        warned about once per symbol/day rather than every tick, since the
        block condition doesn't change tick-to-tick.
        """
        _, pdt_blocked_sells = self._find_pdt_blocks(trade_date)
        closeable = []
        for sym in symbols:
            if sym in pdt_blocked_sells:
                key = (sym, trade_date)
                if key not in self._warned_pdt_blocked_stop_loss:
                    self._warned_pdt_blocked_stop_loss.add(key)
                    _log.warning(
                        f"Stop-loss for {sym} blocked by PDT rule; will retry once allowed."
                    )
                continue
            closeable.append(sym)
            _log.warning(f"Stop-loss trigger: closing {sym} @ ${prices[sym]:.2f}.")
        return list(await asyncio.gather(*[
            self.execute_target_exposure(
                sym, 0.0, prices[sym], 0.0, trade_date, trigger="stop_loss"
            )
            for sym in closeable
        ]))

    # ------------------------------------------------------------------
    # Safety checks
    # ------------------------------------------------------------------

    def _record_trade(self, symbol: str, trade_date: date, direction: str) -> None:
        """Record a completed trade for intraday PDT tracking."""
        key = (symbol, trade_date)
        if direction == "BUY":
            self._intraday_buys[key] += 1
        else:
            self._intraday_sells[key] += 1

    def _prediction_fresh(self, prediction_ts: Optional[datetime]) -> bool:
        """Return True if prediction_ts is within the staleness threshold, or if None."""
        if prediction_ts is None:
            return True
        age_h = (datetime.now(timezone.utc) - prediction_ts).total_seconds() / 3600.0
        return age_h <= self.stale_prediction_hours

    def _is_rebalance_due(self, ts: float) -> bool:
        """Return True if enough time has elapsed since the last rebalance."""
        if self._last_rebalance_ts is None:
            return True
        return (ts - self._last_rebalance_ts) >= self.rebalance_interval_hours * 3600

    def _find_pdt_blocks(self, trade_date: date) -> Tuple[List[str], List[str]]:
        """Return (blocked_buys, blocked_sells) based on today's intraday trade history."""
        if self.allow_intraday:
            return [], []
        blocked_buys = [
            sym for sym, d in self._intraday_sells
            if d == trade_date and self._intraday_sells[(sym, d)] > 0
        ]
        blocked_sells = [
            sym for sym, d in self._intraday_buys
            if d == trade_date and self._intraday_buys[(sym, d)] > 0
        ]
        return blocked_buys, blocked_sells

    def _find_stop_loss_triggers(
        self, positions: Dict[str, Position], prices: Dict[str, float], equity: float
    ) -> List[str]:
        """
        Return symbols whose price is below their stop-loss threshold.
        If the account drawdown exceeds max_drawdown_pct, halt trading and return
        all held symbols for liquidation.
        """
        if self._peak_equity is not None and equity < self._peak_equity * (1.0 - self.max_drawdown_pct):
            if not self._halted:
                self._halted = True
                self._needs_liquidation = True
                _log.warning(
                    f"TRADING HALTED: equity ${equity:,.2f} dropped "
                    f">{self.max_drawdown_pct:.0%} from peak ${self._peak_equity:,.2f}."
                )
            return [sym for sym, pos in positions.items() if pos.shares > 0]

        triggered = []
        for sym, pos in positions.items():
            if sym not in prices or pos.shares <= 1e-6 or pos.avg_price <= 0:
                continue
            if prices[sym] < pos.avg_price * (1.0 - self.stop_loss_pct):
                triggered.append(sym)
        return triggered

    def _log_daily_snapshot(
        self,
        trade_date: date,
        equity: float,
        positions: Dict[str, Position],
        prices: Dict[str, float],
    ) -> None:
        """Log equity and open positions at the start of a new trading day."""
        held = {s: p for s, p in positions.items() if p.shares > 0}
        if held:
            parts = [
                f"{s}: {p.shares:.2f}sh @ ${prices.get(s, 0.0):.2f}"
                f" = ${p.market_value(prices.get(s, 0.0)):,.2f}"
                for s, p in held.items()
            ]
            pos_str = ", ".join(parts)
        else:
            pos_str = "no open positions"
        _log.info(f"[{trade_date}] Day start: equity=${equity:,.2f} | {pos_str}")

    def reset_halt(self) -> None:
        """Clear the drawdown halt so automated trading can resume."""
        self._halted = False
        self._peak_equity = None
        self._needs_liquidation = False

    async def restore_intraday_state(self) -> None:
        """Reload today's fills from broker to restore PDT tracking after a restart."""
        today = date.today()
        fills = await self.broker.get_today_fills()
        for symbol, direction in fills:
            self._record_trade(symbol, today, direction)

    # ------------------------------------------------------------------
    # Rebalancing helpers
    # ------------------------------------------------------------------

    async def _run_rebalance(
        self,
        df_ts: pd.DataFrame,
        equity: float,
        trade_date: date,
    ) -> None:
        """Execute rebalancing trades for one timestamp: sells before buys.

        PDT-blocked symbols are silently skipped before any coroutine is created.
        The first attempt for a newly blocked symbol still fires execute_trade
        (which records the block and logs a WARNING); subsequent rebalance ticks
        that day are suppressed here.
        """
        positions = await self.broker.get_positions()
        pdt_blocked_buys, pdt_blocked_sells = self._find_pdt_blocks(trade_date)
        sell_coros, buy_coros = [], []
        for _, row in df_ts.iterrows():
            symbol, price, target_exposure = row["symbol"], row["close"], row["portfolio_weight"]
            pos = positions.get(symbol, Position())
            current_exposure = pos.market_value(price) / equity if equity > 0 else 0.0
            is_sell = target_exposure < current_exposure

            if is_sell and symbol in pdt_blocked_sells:
                continue
            if not is_sell and symbol in pdt_blocked_buys:
                continue

            coro = self.execute_target_exposure(
                symbol, target_exposure, price, equity, trade_date=trade_date
            )
            (sell_coros if is_sell else buy_coros).append(coro)
        sell_results = await asyncio.gather(*sell_coros)
        buy_results = await asyncio.gather(*buy_coros)
        n_filled = sum(
            1 for r in (*sell_results, *buy_results)
            if r.filled and abs(r.shares_delta) >= 1e-6
        )
        _log.info(
            "Rebalance: %d/%d symbol(s) evaluated, %d trade(s) executed.",
            len(sell_coros) + len(buy_coros), len(df_ts), n_filled,
        )

    async def _run_adapt(self, df_ts: pd.DataFrame) -> None:
        """Update policy parameters based on the realized return since the last tick."""
        equity = await self.broker.get_equity()
        if self._last_equity is not None:
            realized_return = (equity - self._last_equity) / self._last_equity
            utilization = float(df_ts["portfolio_weight"].sum())
            self.policy.adapt(realized_return, utilization)
        self._last_equity = equity

    # ------------------------------------------------------------------
    # Main entry points
    # ------------------------------------------------------------------

    async def step(self, df_ts: pd.DataFrame, adapt_policy: bool = True) -> None:
        """
        Process one snapshot of weighted recommendations (live trading path).

        Checks all held positions for stop losses, then rebalances if due.

        Parameters
        ----------
        df_ts : pd.DataFrame
            Must contain: symbol, timestamp, close, portfolio_weight.
            Optionally: prediction_ts.
        adapt_policy : bool
            If True (default), call policy.adapt() after each tick.
        """
        ts = float(df_ts["timestamp"].max())
        trade_date = datetime.fromtimestamp(ts, tz=timezone.utc).date()

        positions = await self.broker.get_positions()
        prices = {row["symbol"]: row["close"] for _, row in df_ts.iterrows()}
        equity = await self.broker.get_equity()

        if self._peak_equity is None or equity > self._peak_equity:
            self._peak_equity = equity

        stop_loss_symbols = self._find_stop_loss_triggers(positions, prices, equity)

        if self._halted:
            if self._needs_liquidation:
                await self._execute_liquidation_sweep(positions, prices)
            return

        await self._execute_stop_loss_closes(stop_loss_symbols, prices, trade_date)

        if not self._is_rebalance_due(ts):
            return

        equity = await self.broker.get_equity()
        df_ts = df_ts.copy()
        await self._run_rebalance(df_ts, equity, trade_date)
        if adapt_policy:
            await self._run_adapt(df_ts)
        self._last_rebalance_ts = ts

    async def backtest(self, adapt_policy: bool = True) -> dict:
        """
        Run the policy over the full historical DataFrame.

        The broker drives the tick loop via advance_time() — it steps through its
        own price history so TradingEngine has no knowledge of timestamps or prices.
        Stop-losses run on every tick; rebalancing only happens at timestamps
        present in self.df (the filtered predictions).

        Parameters
        ----------
        adapt_policy : bool
            If True (default), call policy.adapt() after each rebalance.

        Returns
        -------
        dict with keys: total_equity, policy, broker, fees_paid, spread_paid,
        trade_log, equity_curve, selected_predictions. equity_curve marks each tick at its open, before that
        tick's trades; total_equity is the value after the final tick.
        """
        if self.df is None:
            raise ValueError(
                "df is required for backtest(). Pass df at init, or use step() for live trading."
            )
        if self.policy is None:
            raise ValueError("policy is required for backtest().")

        self._last_rebalance_ts = None
        self._last_equity = None
        self._peak_equity = None
        self._halted = False
        self._needs_liquidation = False
        self._trade_log = []
        self._equity_curve = []
        self._selected_predictions = []
        self._last_tick_ts = None
        await self.restore_intraday_state()

        pred_timestamps = set(self.df["timestamp"].unique())
        current_day: Optional[date] = None

        while (ts := self.broker.advance_time()) is not None:
            self._last_tick_ts = ts
            trade_date = datetime.fromtimestamp(ts, tz=timezone.utc).date()

            positions = await self.broker.get_positions()
            prices = await self.broker.get_prices_for_positions(positions)
            equity = await self.broker.get_equity()
            self._equity_curve.append((ts, equity))

            if trade_date != current_day:
                current_day = trade_date
                self._log_daily_snapshot(trade_date, equity, positions, prices)

            if self._peak_equity is None or equity > self._peak_equity:
                self._peak_equity = equity

            stop_loss_symbols = self._find_stop_loss_triggers(positions, prices, equity)

            if self._halted:
                await self._execute_liquidation_sweep(positions, prices)
                break

            if stop_loss_symbols:
                await self._execute_stop_loss_closes(stop_loss_symbols, prices, trade_date)

            if ts not in pred_timestamps or not self._is_rebalance_due(ts):
                continue

            df_ts = self.df[self.df["timestamp"] == ts].copy()
            df_ts["portfolio_weight"] = self.policy.apply(df_ts)
            # Captured here, one rebalance at a time, because the selection
            # rules rank within a timestamp: top_fraction and drop_worst applied
            # to the whole frame at once would pick a different set than the
            # backtest actually held.
            self._selected_predictions.append(df_ts[df_ts["portfolio_weight"] > 0])
            equity = await self.broker.get_equity()
            await self._run_rebalance(df_ts, equity, trade_date)
            if adapt_policy:
                await self._run_adapt(df_ts)
            self._last_rebalance_ts = ts

        equity = await self.broker.get_equity()
        return {
            "total_equity": equity,
            "policy": self.policy,
            "broker": self.broker,
            "fees_paid": self.broker.get_fees_paid(),
            "spread_paid": self.broker.get_spread_paid(),
            "trade_log": self._trade_log,
            "equity_curve": self._equity_curve,
            "selected_predictions": self.selected_predictions(),
        }

    def selected_predictions(self) -> pd.DataFrame:
        """The prediction rows the policy allocated weight to, across the run.

        The whole validation set measures the network; this measures the slice
        of it the strategy actually put money on, which is the only part whose
        accuracy shows up in the equity curve.

        Returns:
            The selected rows with their portfolio_weight, or an empty frame
            with the prediction columns when nothing was ever selected.
        """
        frames = [frame for frame in self._selected_predictions if not frame.empty]
        if not frames:
            columns = list(self.df.columns) + ["portfolio_weight"] if self.df is not None else []
            return pd.DataFrame(columns=columns)
        return pd.concat(frames, ignore_index=True)

    @staticmethod
    def _parse_prediction_ts(df_ts: pd.DataFrame) -> Optional[datetime]:
        """Extract a timezone-aware prediction timestamp from the dataframe if present."""
        if "prediction_ts" not in df_ts.columns:
            return None
        val = df_ts["prediction_ts"].dropna()
        if val.empty:
            return None
        return datetime.fromtimestamp(float(val.iloc[0]), tz=timezone.utc)


def build_selection_rule(
    selection_rule: str,
    drop_fraction: float = 0.5,
    keep_fraction: float = 0.1,
    min_prediction: float = 0.0,
    min_ratio: float = 0.02,
) -> SelectionRule:
    """Build a selection rule from its name and the parameters it may use.

    Every rule's parameter is accepted regardless of which rule is named, so the
    search can carry one parameter set and switch rules freely; the unused ones
    are simply ignored.

    Args:
        selection_rule: One of positive, drop_worst, top_fraction,
            absolute_threshold, information_ratio.
        drop_fraction: For drop_worst.
        keep_fraction: For top_fraction.
        min_prediction: For absolute_threshold.
        min_ratio: For information_ratio.

    Returns:
        The configured SelectionRule.
    """
    builders = {
        "positive": lambda: PositivePredictionRule(),
        "drop_worst": lambda: DropWorstFractionRule(drop_fraction),
        "top_fraction": lambda: TopFractionRule(keep_fraction),
        "absolute_threshold": lambda: AbsoluteThresholdRule(min_prediction),
        "information_ratio": lambda: InformationRatioSelectionRule(min_ratio),
    }
    if selection_rule not in builders:
        raise ValueError(
            f"Unknown selection_rule {selection_rule!r}. "
            f"Expected one of {sorted(builders)}"
        )
    return builders[selection_rule]()


def build_weighting_rule(
    weighting_rule: str, weighting_aggressiveness: float = 1.0
) -> WeightingRule:
    """Build a weighting rule from its name.

    Args:
        weighting_rule: One of equal, proportional, inverse_variance.
        weighting_aggressiveness: Exponent, for proportional.

    Returns:
        The configured WeightingRule.
    """
    builders = {
        "equal": lambda: EqualWeight(),
        "proportional": lambda: ProportionalWeight(weighting_aggressiveness),
        "inverse_variance": lambda: InverseVarianceWeight(),
    }
    if weighting_rule not in builders:
        raise ValueError(
            f"Unknown weighting_rule {weighting_rule!r}. "
            f"Expected one of {sorted(builders)}"
        )
    return builders[weighting_rule]()


async def backtest_policy(
    predictions: pd.DataFrame,
    raw_price_data: pd.DataFrame,
    policy: StrategyPolicy,
    rebalance_interval_hours: float = 1.0,
    allow_intraday: bool = False,
    max_drawdown_pct: float = 0.10,
    stop_loss_pct: float = 0.05,
) -> dict:
    """Run one policy over the prediction window through a paper broker.

    Shared by the tuned strategy and the naive benchmark so that fees,
    stop-losses and PDT rules are identical on both sides of the comparison --
    which is the whole point of running the benchmark through the engine rather
    than computing it in pandas.

    Args:
        predictions: Rows with symbol, timestamp, close, prediction, variance.
        raw_price_data: Prices for the broker to step through.
        policy: The strategy to run.
        rebalance_interval_hours: Minimum gap between rebalances.
        allow_intraday: False blocks same-day round-trips (PDT).
        max_drawdown_pct: Drawdown from peak that halts trading.
        stop_loss_pct: Loss from average cost that closes a position.

    Returns:
        The engine's backtest result dict.
    """
    required_cols = {"symbol", "timestamp", "close", "prediction", "variance"}
    missing = required_cols - set(predictions.columns)
    if missing:
        raise ValueError(f"Predictions missing required columns: {missing}")

    cfg = config["trading_rules"]
    broker = PaperBroker(
        raw_price_data,
        starting_cash=cfg["starting_cash"],
        flat_fee=cfg["flat_fee"],
        percent_fee=cfg["percent_fee"],
    )
    engine = TradingEngine(
        broker,
        policy=policy,
        df=predictions,
        rebalance_interval_hours=rebalance_interval_hours,
        allow_intraday=allow_intraday,
        max_drawdown_pct=max_drawdown_pct,
        stop_loss_pct=stop_loss_pct,
    )
    result = await engine.backtest()
    # The broker steps through its whole price history, but nothing can trade
    # before the first prediction, so earlier points are flat cash.
    first_tradeable = predictions["timestamp"].min()
    result["equity_curve"] = [
        point for point in result["equity_curve"] if point[0] >= first_tradeable
    ]
    return result


def to_bar_returns(equity_curve: List[Tuple[float, float]]) -> pd.DataFrame:
    """Convert an equity curve into the return realised over each bar.

    A bar is one broker tick -- 60 seconds against the current price data, not an
    hour, even though rebalancing is throttled to hourly. Compounded growth is
    the same at any resolution, so the chart and the score do not care; the name
    does, because a series labelled hourly would be read as 24 points per day.

    These are the returns the strategy actually earns, as opposed to the
    multi-bar target the network is trained on.

    Args:
        equity_curve: (timestamp, equity) pairs from a backtest.

    Returns:
        DataFrame with timestamp, equity and bar_return. Empty when the curve is
        too short to have a return.
    """
    frame = pd.DataFrame(equity_curve, columns=["timestamp", "equity"])
    if len(frame) < 2:
        return frame.assign(bar_return=pd.Series(dtype=float))
    frame["bar_return"] = frame["equity"].pct_change()
    return frame.dropna(subset=["bar_return"]).reset_index(drop=True)


def score_per_day(
    total_equity: float,
    predictions: pd.DataFrame,
    equity_curve: List[Tuple[float, float]],
) -> float:
    """Per-day compound return, so runs of different lengths are comparable.

    Measured over the period the strategy was actually exposed: from the first
    bar it could trade on to the end of the backtest. The broker steps through
    its whole price history, which starts long before the validation predictions
    do, while rebalancing can only happen where a prediction exists -- so neither
    span is right on its own. Dividing by the prediction span alone put a
    10-day gain in the exponent of a 4-hour window and returned 38811.

    Args:
        total_equity: Equity at the end of the backtest.
        predictions: The rows the backtest could rebalance on.
        equity_curve: (timestamp, equity) pairs from the backtest.

    Returns:
        (total_equity/starting_cash) ** (1/days) - 1, or 0.0 when undefined.
    """
    cumulative = total_equity / config["trading_rules"]["starting_cash"]
    if not equity_curve or predictions.empty:
        return 0.0
    first_tradeable = float(predictions["timestamp"].min())
    end = float(equity_curve[-1][0])
    calendar_days = (end - first_tradeable) / (24 * 3600)
    if calendar_days <= 1e-9 or cumulative <= 0:
        return 0.0
    return cumulative ** (1.0 / calendar_days) - 1.0


async def train_trading_policy(
    predictions: pd.DataFrame,
    raw_price_data: pd.DataFrame,
    rebalance_interval_hours: float = 1.0,
    allow_intraday: bool = False,
    max_drawdown_pct: float = 0.10,
    stop_loss_pct: float = 0.05,
    selection_rule: str = "information_ratio",
    drop_fraction: float = 0.5,
    keep_fraction: float = 0.1,
    min_prediction: float = 0.0,
    min_ratio: float = 0.02,
    weighting_rule: str = "equal",
    weighting_aggressiveness: float = 1.0,
    max_position_weight: float = 0.25,
) -> Tuple[StrategyPolicy, float, pd.DataFrame, pd.DataFrame, dict]:
    """
    Train a trading policy via market simulation.

    The strategy defaults reproduce what live trading ran before the rules were
    tunable: gate on the information ratio at 0.02, then weight evenly.

    Returns:
        policy: StrategyPolicy (stateful, trained)
        score: float — per-day compound return, see score_per_day.
        trade_log: DataFrame of filled trades with columns ts, date, symbol,
            direction, shares, price, value, trigger
        bar_returns: DataFrame of the return realised over each bar
        selected_metrics: classification metrics over only the predictions the
            policy allocated weight to. The whole-validation figure measures the
            network; this measures the slice that reached the equity curve, and
            the gap between them is what the selection rules are worth.
    """
    policy = StrategyPolicy(
        build_selection_rule(
            selection_rule, drop_fraction, keep_fraction, min_prediction, min_ratio
        ),
        build_weighting_rule(weighting_rule, weighting_aggressiveness),
        max_position_weight=max_position_weight,
    )
    result = await backtest_policy(
        predictions, raw_price_data, policy,
        rebalance_interval_hours, allow_intraday, max_drawdown_pct, stop_loss_pct,
    )
    return (
        result["policy"],
        score_per_day(result["total_equity"], predictions, result["equity_curve"]),
        pd.DataFrame(result["trade_log"]),
        to_bar_returns(result["equity_curve"]),
        compute_classification_metrics(result["selected_predictions"]),
    )


async def run_naive_benchmark(
    predictions: pd.DataFrame,
    raw_price_data: pd.DataFrame,
    rebalance_interval_hours: float = 1.0,
    allow_intraday: bool = False,
    max_drawdown_pct: float = 0.10,
    stop_loss_pct: float = 0.05,
) -> pd.DataFrame:
    """Backtest the naive strategy: hold everything predicted to rise, equally.

    Every selection rule tested so far was measured against this and none beat
    it significantly, so a tuned strategy's returns mean little without it
    alongside. Reading it off the same engine keeps the costs identical.

    Args:
        predictions: Rows with symbol, timestamp, close, prediction, variance.
        raw_price_data: Prices for the broker to step through.
        rebalance_interval_hours: Minimum gap between rebalances.
        allow_intraday: False blocks same-day round-trips (PDT).
        max_drawdown_pct: Drawdown from peak that halts trading.
        stop_loss_pct: Loss from average cost that closes a position.

    Returns:
        naive_bar_returns: DataFrame of the return realised over each bar.
    """
    result = await backtest_policy(
        predictions,
        raw_price_data,
        StrategyPolicy(PositivePredictionRule(), EqualWeight()),
        rebalance_interval_hours, allow_intraday, max_drawdown_pct, stop_loss_pct,
    )
    return to_bar_returns(result["equity_curve"])


async def apply_trading_policy(
    predictions: pd.DataFrame,
    policy: StrategyPolicy,
) -> pd.DataFrame:
    """
    Apply a trained trading policy to new data.

    Returns:
        recommendations: pd.DataFrame with portfolio_weight column added
    """
    required_cols = {"symbol", "timestamp", "prediction", "variance"}
    missing = required_cols - set(predictions.columns)
    if missing:
        raise ValueError(f"Predictions missing required columns: {missing}")
    predictions = predictions.copy()
    predictions["portfolio_weight"] = policy.apply(predictions)
    return predictions
