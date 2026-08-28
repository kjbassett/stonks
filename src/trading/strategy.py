"""Turning predictions into portfolio weights.

Two decisions, deliberately separated: *which* symbols to hold, and *how much*
of each. They used to be one -- rules returned a score and selection was the
side effect of some scores being zero -- which made it impossible to ask whether
a disappointing strategy picked the wrong symbols or sized them wrong.

Every selection rule requires a positive prediction before anything else. A rule
that only ranks would otherwise buy the least-bad symbol in a bar where every
prediction is negative.
"""

from abc import ABC, abstractmethod

import numpy as np
import pandas as pd

# Variance reaches zero for a symbol the model is certain about, and dividing by
# it would hand that symbol the entire portfolio.
VARIANCE_FLOOR = 1e-8

# Rebalances averaged over before adapt() moves a rule's parameters. Fewer than
# this and it would be reacting to a single bar.
ADAPT_WINDOW = 5


class SelectionRule(ABC):
    """Decides which symbols are eligible to hold this bar."""

    @abstractmethod
    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        """Return a boolean mask over ``df_ts``'s rows, in row order.

        Args:
            df_ts: One timestamp's rows. Has prediction and variance columns.

        Returns:
            True for each symbol eligible to hold.
        """

    def adapt(self, avg_return: float, avg_utilization: float) -> None:
        """Adjust the rule from recent results. Most rules have nothing to tune."""


class WeightingRule(ABC):
    """Decides how much of the portfolio each selected symbol gets."""

    @abstractmethod
    def weight(self, df_ts: pd.DataFrame, selected: np.ndarray) -> np.ndarray:
        """Return an unnormalised weight per row, zero where not selected.

        Args:
            df_ts: One timestamp's rows.
            selected: Mask from the selection rule.

        Returns:
            Relative weights. StrategyPolicy normalises and caps them.
        """

    def adapt(self, avg_return: float, avg_utilization: float) -> None:
        """Adjust the rule from recent results. Most rules have nothing to tune."""


class StrategyPolicy:
    """Applies a selection rule then a weighting rule to one bar's predictions."""

    def __init__(
        self,
        selection_rule: SelectionRule,
        weighting_rule: WeightingRule,
        max_position_weight: float = 0.25,
    ) -> None:
        """
        Args:
            selection_rule: Chooses which symbols are eligible.
            weighting_rule: Sizes the chosen symbols.
            max_position_weight: Largest share of the portfolio one symbol may
                hold. Weight above it is redistributed to symbols below it.
        """
        if not 0 < max_position_weight <= 1:
            raise ValueError(
                f"max_position_weight must be in (0, 1]. Got {max_position_weight}"
            )
        self.selection_rule = selection_rule
        self.weighting_rule = weighting_rule
        self.max_position_weight = max_position_weight

        self.utilization_history: list = []
        self.return_history: list = []

    def apply(self, df_ts: pd.DataFrame) -> np.ndarray:
        """Return the portfolio weight for each row of ``df_ts``, in row order.

        Args:
            df_ts: One timestamp's rows, with prediction and variance columns.

        Returns:
            Weights summing to at most 1. The shortfall, if any, stays in cash.
        """
        if df_ts.empty:
            return np.zeros(0, dtype=float)
        selected = np.asarray(self.selection_rule.select(df_ts), dtype=bool)
        weights = np.asarray(
            self.weighting_rule.weight(df_ts, selected), dtype=float
        )
        # No shorting, so a rule producing a negative weight means "don't hold".
        weights = np.clip(weights, 0.0, None)
        return self._cap_and_redistribute(normalize(weights))

    def _cap_and_redistribute(self, weights: np.ndarray) -> np.ndarray:
        """Cap each weight, moving the excess to the largest uncapped holdings.

        Deliberately array-based rather than Series-based. df_ts carries the
        index it was sliced with, so positional lookups on a Series would be
        read as labels -- which only stayed hidden while nothing ever exceeded
        the cap.

        Args:
            weights: Normalised weights.

        Returns:
            Weights with none above max_position_weight.
        """
        capped = np.clip(weights, 0.0, self.max_position_weight)
        remainder = float((weights - capped).sum())
        for i in np.argsort(-capped):
            # Descending order, so once a weight is zero every later one is too.
            if remainder <= 0 or capped[i] == 0:
                break
            room = self.max_position_weight - capped[i]
            if room > 0:
                transfer = min(room, remainder)
                capped[i] += transfer
                remainder -= transfer
        return capped

    def adapt(self, realized_return: float, utilization: float) -> None:
        """Feed one rebalance's outcome back into both rules.

        Args:
            realized_return: Portfolio return since the last rebalance.
            utilization: Fraction of the portfolio deployed.
        """
        self.return_history.append(realized_return)
        self.utilization_history.append(utilization)

        if len(self.return_history) < ADAPT_WINDOW:
            return

        avg_return = sum(self.return_history[-ADAPT_WINDOW:]) / ADAPT_WINDOW
        avg_util = sum(self.utilization_history[-ADAPT_WINDOW:]) / ADAPT_WINDOW
        self.selection_rule.adapt(avg_return, avg_util)
        self.weighting_rule.adapt(avg_return, avg_util)


# ----------------------------------------------------------------------
# Selection rules
# ----------------------------------------------------------------------


class PositivePredictionRule(SelectionRule):
    """Hold everything predicted to rise.

    The naive baseline, and the best net-of-cost rule measured so far: the
    concentrated rules earn more gross return but trade it away in turnover.
    """

    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        return df_ts["prediction"].to_numpy() > 0


class DropWorstFractionRule(SelectionRule):
    """Hold everything predicted to rise except the weakest fraction of them.

    The best gross rule measured: dropping the worst half of positive
    predictions produced a Newey-West t of 2.12.
    """

    def __init__(self, drop_fraction: float = 0.5) -> None:
        """
        Args:
            drop_fraction: Share of the positive predictions to drop, weakest
                first. 0 keeps them all, matching PositivePredictionRule.
        """
        if not 0 <= drop_fraction < 1:
            raise ValueError(f"drop_fraction must be in [0, 1). Got {drop_fraction}")
        self.drop_fraction = drop_fraction

    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        predictions = df_ts["prediction"].to_numpy()
        eligible = predictions > 0
        candidates = np.flatnonzero(eligible)
        n_dropped = int(np.floor(len(candidates) * self.drop_fraction))
        if n_dropped == 0:
            return eligible
        weakest = candidates[np.argsort(predictions[candidates])[:n_dropped]]
        eligible[weakest] = False
        return eligible


class TopFractionRule(SelectionRule):
    """Hold only the strongest fraction of the positive predictions.

    The top 10% produced the highest gross return of any rule measured,
    +0.0466 percentage points per hour -- before costs.
    """

    def __init__(self, keep_fraction: float = 0.1) -> None:
        """
        Args:
            keep_fraction: Share of the positive predictions to keep, strongest
                first. Always keeps at least one when anything is positive.
        """
        if not 0 < keep_fraction <= 1:
            raise ValueError(f"keep_fraction must be in (0, 1]. Got {keep_fraction}")
        self.keep_fraction = keep_fraction

    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        predictions = df_ts["prediction"].to_numpy()
        candidates = np.flatnonzero(predictions > 0)
        selected = np.zeros(len(predictions), dtype=bool)
        if len(candidates) == 0:
            return selected
        n_kept = max(1, int(np.ceil(len(candidates) * self.keep_fraction)))
        strongest = candidates[np.argsort(-predictions[candidates])[:n_kept]]
        selected[strongest] = True
        return selected


class AbsoluteThresholdRule(SelectionRule):
    """Hold symbols predicted to rise by at least a fixed amount.

    Measured worse the higher the threshold went, monotonically. Kept so the
    search can confirm that rather than inherit it, and because min_prediction=0
    degenerates to PositivePredictionRule.
    """

    def __init__(self, min_prediction: float = 0.0) -> None:
        """
        Args:
            min_prediction: Smallest predicted return worth holding.
        """
        if min_prediction < 0:
            raise ValueError(
                f"min_prediction must be non-negative. Got {min_prediction}"
            )
        self.min_prediction = min_prediction

    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        predictions = df_ts["prediction"].to_numpy()
        return (predictions > 0) & (predictions >= self.min_prediction)


class InformationRatioSelectionRule(SelectionRule):
    """Hold symbols whose prediction is large relative to its uncertainty.

    Gates on prediction squared over variance, which prefers high-conviction,
    low-uncertainty symbols. This is what live trading currently runs, at
    min_ratio=0.02 with adaptation switched off.
    """

    def __init__(self, min_ratio: float = 0.0, learning_rate: float = 0.0) -> None:
        """
        Args:
            min_ratio: Smallest prediction-squared-over-variance worth holding.
            learning_rate: How fast adapt() moves min_ratio. 0 pins it.
        """
        if min_ratio < 0:
            raise ValueError(f"min_ratio must be non-negative. Got {min_ratio}")
        self.min_ratio = min_ratio
        self.learning_rate = learning_rate

    def select(self, df_ts: pd.DataFrame) -> np.ndarray:
        predictions = df_ts["prediction"].to_numpy()
        variance = df_ts["variance"].to_numpy() + VARIANCE_FLOOR
        ratios = np.square(predictions) / variance
        return (predictions > 0) & (ratios >= self.min_ratio)

    def adapt(self, avg_return: float, avg_utilization: float) -> None:
        """Loosen the gate while it is paying off, tighten it when it is not."""
        if self.learning_rate == 0:
            return
        if avg_return > 0 and avg_utilization < 1:
            # Working, but capital is idle -- let more symbols through.
            self.min_ratio = max(0.0, self.min_ratio * (1 - self.learning_rate))
        elif avg_return < 0:
            self.min_ratio *= 1 + self.learning_rate


# ----------------------------------------------------------------------
# Weighting rules
# ----------------------------------------------------------------------


class EqualWeight(WeightingRule):
    """Split the portfolio evenly across the selected symbols.

    The baseline every selection experiment was measured against, and the one
    none of them significantly beat.
    """

    def weight(self, df_ts: pd.DataFrame, selected: np.ndarray) -> np.ndarray:
        return selected.astype(float)


class ProportionalWeight(WeightingRule):
    """Size each symbol by its predicted return, raised to a power.

    The exponent is the concentration dial: 1 is proportional, above 1 crowds
    the portfolio into the strongest predictions, below 1 flattens toward equal.
    """

    def __init__(self, aggressiveness: float = 1.0) -> None:
        """
        Args:
            aggressiveness: Exponent applied to the prediction.
        """
        if aggressiveness <= 0:
            raise ValueError(
                f"aggressiveness must be positive. Got {aggressiveness}"
            )
        self.aggressiveness = aggressiveness

    def weight(self, df_ts: pd.DataFrame, selected: np.ndarray) -> np.ndarray:
        predictions = np.clip(df_ts["prediction"].to_numpy(), 0.0, None)
        return np.where(selected, predictions**self.aggressiveness, 0.0)


class InverseVarianceWeight(WeightingRule):
    """Size each symbol by how certain the model is about it."""

    def weight(self, df_ts: pd.DataFrame, selected: np.ndarray) -> np.ndarray:
        variance = df_ts["variance"].to_numpy() + VARIANCE_FLOOR
        return np.where(selected, 1.0 / variance, 0.0)


def normalize(x: np.ndarray) -> np.ndarray:
    """Scale values to sum to 1, or to all zeros when nothing is positive."""
    total = x.sum()
    if total <= 0:
        return np.zeros_like(x)
    return x / total
