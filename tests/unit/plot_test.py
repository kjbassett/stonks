"""Unit tests for src/plot.py."""

import unittest

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import numpy as np
import pandas as pd

from src.plot import plot_equity_curves

HOUR = 3600


def make_returns(values):
    return pd.DataFrame(
        {
            "timestamp": [(i + 1) * HOUR for i in range(len(values))],
            "equity": np.cumprod([1.0 + v for v in values]) * 100_000,
            "hourly_return": values,
        }
    )


class TestPlotEquityCurves(unittest.TestCase):

    def _plot(self, strategy, naive):
        fig = plot_equity_curves(strategy, naive)
        self.addCleanup(plt.close, fig)
        return fig

    def test_both_curves_are_drawn(self):
        # Arrange
        strategy = make_returns([0.01, 0.02, -0.01])
        naive = make_returns([0.005, 0.005, 0.005])
        # Act
        fig = self._plot(strategy, naive)
        # Assert
        self.assertEqual(len(fig.axes[0].get_lines()), 3)  # two curves + baseline

    def test_the_curves_show_compounded_growth_from_one(self):
        # Arrange - 10% then 10% again is 1.21, not 1.20. Plotting the raw
        # returns instead would understate a long run badly.
        strategy = make_returns([0.1, 0.1])
        # Act
        fig = self._plot(strategy, make_returns([0.0, 0.0]))
        # Assert
        drawn = fig.axes[0].get_lines()[1].get_ydata()
        np.testing.assert_allclose(drawn, [1.1, 1.21])

    def test_a_missing_benchmark_still_plots_the_strategy(self):
        # Arrange - a halted or single-tick benchmark run produces no returns,
        # which should not cost us the chart of the run we care about.
        fig = self._plot(make_returns([0.01, 0.02]), pd.DataFrame())
        # Assert
        self.assertEqual(len(fig.axes[0].get_lines()), 2)  # one curve + baseline

    def test_two_empty_inputs_still_produce_a_figure(self):
        # Arrange - the gene must not take the whole organism down at the end of
        # a run just because it had nothing to draw.
        fig = self._plot(pd.DataFrame(), pd.DataFrame())
        # Assert
        self.assertEqual(len(fig.axes[0].get_lines()), 1)  # baseline only

    def test_the_chart_is_labelled(self):
        fig = self._plot(make_returns([0.01]), make_returns([0.01]))
        self.assertTrue(fig.axes[0].get_title())
        self.assertTrue(fig.axes[0].get_ylabel())


if __name__ == "__main__":
    unittest.main()
