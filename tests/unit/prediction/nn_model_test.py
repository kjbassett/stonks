"""Unit tests for src/prediction/nn_model.py."""

import functools
import unittest

import torch.nn.functional as F
from src.prediction.nn_model import (
    SELECT_ON_MEAN_SQUARED_ERROR,
    SELECT_ON_VALIDATION_LOSS,
    asymmetric_nll_loss,
    selection_value,
)


import torch
import torch.nn as nn
from torch.utils.data import DataLoader, Dataset

from src.prediction.nn_model import (
    _build_mlp,
    _final_linear,
    _inverse_softplus,
    _ResidualBlock,
    _run_validation,
    asymmetric_mse_loss,
    create_model,
)


class _StubDataset(Dataset):
    """Minimal Dataset matching the (x, y, weight, meta) contract of HybridDataset."""

    def __init__(self, n: int, in_dim: int, weight: float = 1.0) -> None:
        torch.manual_seed(0)
        self.x = torch.randn(n, in_dim)
        self.y = torch.randn(n)
        self.weights = torch.full((n,), weight)

    def __len__(self) -> int:
        return len(self.x)

    def __getitem__(self, idx: int) -> tuple:
        meta = {
            "symbol": "TEST",
            "timestamp": torch.tensor(1700000000 + idx),
            "close": torch.tensor(100.0),
        }
        return self.x[idx], self.y[idx], self.weights[idx], meta


class TestInverseSoftplus(unittest.TestCase):
    def test_round_trips_through_softplus(self):
        # Arrange
        target = 1.0
        # Act
        bias = _inverse_softplus(target)
        # Assert
        self.assertAlmostEqual(
            nn.functional.softplus(torch.tensor(bias)).item(), target, places=6
        )

    def test_stays_accurate_for_tiny_variance(self):
        # Arrange - naive log(exp(v) - 1) loses precision here; expm1 does not.
        target = 1e-6
        # Act
        bias = _inverse_softplus(target)
        # Assert
        self.assertAlmostEqual(
            nn.functional.softplus(torch.tensor(bias)).item() / target, 1.0, places=4
        )

    def test_differs_from_the_identity_it_replaced(self):
        # Arrange - the bug was writing the variance straight into the bias.
        target = 1.0
        # Act
        naive = nn.functional.softplus(torch.tensor(target)).item()
        # Assert
        self.assertGreater(abs(naive - target), 0.3)

    def test_zero_raises_value_error(self):
        with self.assertRaises(ValueError):
            _inverse_softplus(0.0)

    def test_negative_raises_value_error(self):
        with self.assertRaises(ValueError):
            _inverse_softplus(-1.0)


class TestLossWeightBroadcast(unittest.TestCase):
    """Regression tests for the (N, 1) * (N,) -> (N, N) outer-product bug."""

    def test_weighted_loss_keeps_sample_shape(self):
        # Arrange
        n = 8
        loss = torch.rand(n, 1)
        weights = torch.rand(n).unsqueeze(1)
        # Act
        weighted = loss * weights
        # Assert
        self.assertEqual(weighted.shape, (n, 1))

    def test_unsqueezed_weights_apply_per_sample(self):
        # Arrange - a zero weight must remove exactly one sample's loss.
        loss = torch.ones(4, 1)
        weights = torch.tensor([1.0, 0.0, 1.0, 1.0]).unsqueeze(1)
        # Act
        total = (loss * weights).sum().item()
        # Assert
        self.assertEqual(total, 3.0)

    def test_unsqueezed_weights_do_not_broadcast_to_outer_product(self):
        # Arrange - without unsqueeze this summed to n * n instead of n.
        n = 6
        loss = torch.ones(n, 1)
        weights = torch.ones(n)
        # Act
        buggy = (loss * weights).sum().item()
        fixed = (loss * weights.unsqueeze(1)).sum().item()
        # Assert
        self.assertEqual(buggy, n * n)
        self.assertEqual(fixed, n)


class TestRunValidation(unittest.IsolatedAsyncioTestCase):
    async def test_reports_mean_per_sample_loss_not_batch_size_multiple(self):
        # Arrange
        in_dim, batch_size = 12, 4
        model = create_model(in_dim, 2, 8, 0.0)
        dataset = _StubDataset(16, in_dim)
        loader = DataLoader(dataset, batch_size=batch_size)
        # Neutral quadrant weights so this measures the broadcast alone.
        loss_fn = functools.partial(
            asymmetric_mse_loss, negative_pair_weight=1.0, false_positive_weight=1.0
        )

        # Act
        val_loss, predictions, mean_squared_error = await _run_validation(
            model, loader, loss_fn, torch.device("cpu"), desc="test"
        )

        # Assert - with unit weights and a mu of 0 at init, the loss is just
        # mean(target ** 2). The pre-fix code returned batch_size times this.
        expected = float((predictions["target"] ** 2).mean())
        self.assertAlmostEqual(val_loss, expected, places=4)
        self.assertLess(val_loss, expected * batch_size / 2)
        # Neutral weights make the asymmetric MSE plain MSE, so the two agree.
        self.assertAlmostEqual(mean_squared_error, val_loss, places=4)


class TestVarianceHeadInit(unittest.TestCase):
    def test_seeded_bias_produces_the_requested_variance(self):
        # Arrange
        in_dim = 12
        model = create_model(in_dim, 2, 8, 0.0)
        init_var = 0.42

        # Act
        with torch.no_grad():
            _final_linear(model.variance_head).bias.data.fill_(
                _inverse_softplus(init_var)
            )
        model.eval()
        _, var = model(torch.randn(5, in_dim))

        # Assert
        self.assertTrue(torch.allclose(var, torch.full_like(var, init_var), atol=1e-5))


class TestModelInitialisation(unittest.TestCase):
    def test_mean_starts_at_zero(self):
        # Arrange - zero-initialised head outputs make the untrained model
        # predict the mean of the standardized target rather than a random offset.
        in_dim = 20
        model = create_model(in_dim, 3, 16, 0.0)
        model.eval()
        # Act
        mu, _ = model(torch.randn(8, in_dim))
        # Assert
        self.assertTrue(torch.all(mu == 0))

    def test_hidden_layers_use_kaiming_not_pytorch_default(self):
        # Arrange - the default gives weight variance 1/(3*fan_in); Kaiming for
        # ReLU gives 2/fan_in, a factor of 6 apart.
        in_dim, width = 64, 128
        model = create_model(in_dim, 4, width, 0.0)
        # Act
        weight = model.fc[0].weight
        observed = weight.var().item()
        # Assert
        self.assertAlmostEqual(observed / (2.0 / in_dim), 1.0, delta=0.25)


class TestGradientFlow(unittest.TestCase):
    def test_gradient_reaches_input_at_maximum_configured_depth(self):
        # Arrange - the pre-residual architecture produced ~1e-11 here, which is
        # what caused the model to collapse to a constant prediction.
        numeric_dim, text_dim = 60, 384
        model = create_model(
            numeric_dim + text_dim, 12, 750, 0.1,
            text_input_dim=text_dim,
            numeric_subnet_n_layers=3, text_subnet_n_layers=3,
            y_subnet_n_layers=2, uncertainty_subnet_n_layers=2,
        )
        model.train()
        optimizer = torch.optim.Adam(model.parameters(), lr=1e-3)

        # Act - step once so the zero-initialised head outputs become non-zero,
        # then measure how much gradient reaches the input.
        for _ in range(2):
            x = torch.randn(32, numeric_dim + text_dim, requires_grad=True)
            y = torch.randn(32, 1)
            optimizer.zero_grad()
            mu, var = model(x)
            asymmetric_mse_loss(mu, y, var).mean().backward()
            optimizer.step()

        # Assert
        self.assertGreater(x.grad.std().item(), 1e-8)
        self.assertGreater(model.numeric_subnet[0].weight.grad.std().item(), 1e-8)


class TestBuildMlp(unittest.TestCase):
    def test_empty_subnet_is_identity(self):
        # Arrange / Act
        module = _build_mlp(10, [], out_dim=None)
        # Assert
        self.assertIsInstance(module, nn.Identity)
        self.assertEqual(len(list(module.parameters())), 0)

    def test_empty_head_is_bare_linear(self):
        # Arrange / Act
        module = _build_mlp(10, [], out_dim=1)
        # Assert
        self.assertIsInstance(module, nn.Linear)

    def test_single_hidden_layer_has_no_residual_block(self):
        # Arrange - the first layer changes shape, so it cannot be residual.
        module = _build_mlp(10, [4], out_dim=1)
        # Act
        blocks = [m for m in module if isinstance(m, _ResidualBlock)]
        # Assert
        self.assertEqual(len(blocks), 0)

    def test_extra_hidden_layers_become_residual_blocks(self):
        # Arrange / Act
        module = _build_mlp(10, [4, 4, 4], out_dim=1)
        blocks = [m for m in module if isinstance(m, _ResidualBlock)]
        # Assert
        self.assertEqual(len(blocks), 2)

    def test_non_uniform_widths_raise_value_error(self):
        with self.assertRaises(ValueError):
            _build_mlp(10, [8, 4], out_dim=1)


if __name__ == "__main__":
    unittest.main()


class TestBetaNllProtectsTheMean(unittest.TestCase):
    """Gaussian NLL lets the variance head mute the mean.

    The squared mean error is divided by the predicted variance, so inflating
    variance on hard examples is cheaper than predicting them. Measured on a
    32-organism run, 31 ended the NLL phase with a worse mean than the MSE
    warm-up had already reached.
    """

    def mean_gradient(self, variance, beta):
        """d(loss)/d(mu) for one sample at a given predicted variance."""
        mu = torch.zeros(1, 1, requires_grad=True)
        target = torch.full((1, 1), 2.0)
        asymmetric_nll_loss(
            mu, target, torch.full((1, 1), variance), beta=beta
        ).sum().backward()
        return float(mu.grad.item())

    def test_plain_nll_lets_variance_shrink_the_mean_gradient(self):
        # Arrange - this is the pathology, stated as a test.
        tight = abs(self.mean_gradient(1.0, beta=0.0))
        loose = abs(self.mean_gradient(9.0, beta=0.0))
        # Assert - nine times the variance, a ninth of the gradient
        self.assertAlmostEqual(loose, tight / 9.0, places=4)

    def test_beta_one_makes_the_mean_gradient_independent_of_variance(self):
        # Arrange - the point of beta-NLL: the mean trains as it would under
        # MSE while the variance head still learns.
        tight = self.mean_gradient(1.0, beta=1.0)
        loose = self.mean_gradient(9.0, beta=1.0)
        # Assert
        self.assertAlmostEqual(tight, loose, places=4)

    def test_beta_half_sits_between_the_two(self):
        losses = [abs(self.mean_gradient(9.0, beta=b)) for b in (0.0, 0.5, 1.0)]
        self.assertLess(losses[0], losses[1])
        self.assertLess(losses[1], losses[2])

    def test_beta_zero_is_the_untouched_loss(self):
        # Arrange - the default must not silently reshape the objective.
        mu = torch.zeros(2, 1)
        target = torch.full((2, 1), 1.0)
        var = torch.full((2, 1), 4.0)
        plain = F.gaussian_nll_loss(mu, target, var, reduction="none")
        # Act
        same = asymmetric_nll_loss(mu, target, var, beta=0.0)
        # Assert
        torch.testing.assert_close(same, plain)

    def test_the_variance_head_still_receives_a_gradient(self):
        # Arrange - beta must not detach the variance out of the loss entirely,
        # or the uncertainty head stops learning.
        var = torch.full((1, 1), 4.0, requires_grad=True)
        asymmetric_nll_loss(
            torch.zeros(1, 1), torch.full((1, 1), 1.0), var, beta=1.0
        ).sum().backward()
        # Assert
        self.assertIsNotNone(var.grad)
        self.assertNotEqual(float(var.grad.item()), 0.0)


class TestSelectionValue(unittest.TestCase):
    """beta repairs the gradient; this decides which checkpoint is kept.

    With NLL selection a repaired mean is never chosen, which is why beta alone
    showed no effect across 25 organisms.
    """

    def test_loss_selection_returns_the_loss_unchanged(self):
        self.assertEqual(
            selection_value(0.42, 0.03, SELECT_ON_VALIDATION_LOSS), 0.42)

    def test_mse_selection_returns_the_mse_unchanged(self):
        self.assertEqual(
            selection_value(0.42, 0.03, SELECT_ON_MEAN_SQUARED_ERROR), 0.03)

    def test_a_more_accurate_mean_sorts_below_a_less_accurate_one(self):
        better = selection_value(9.9, 0.01, SELECT_ON_MEAN_SQUARED_ERROR)
        worse = selection_value(0.1, 0.05, SELECT_ON_MEAN_SQUARED_ERROR)
        self.assertLess(better, worse)

    def test_mse_selection_ignores_the_loss_entirely(self):
        # Arrange - the whole point: an NLL bought with inflated variance must not win.
        self.assertEqual(
            selection_value(0.01, 0.02, SELECT_ON_MEAN_SQUARED_ERROR),
            selection_value(99.0, 0.02, SELECT_ON_MEAN_SQUARED_ERROR))

    def test_rank_correlation_is_no_longer_a_metric(self):
        # Arrange - removed: it cannot see the sign every selection rule gates on.
        with self.assertRaises(ValueError):
            selection_value(0.4, 0.02, "rank_correlation")

    def test_an_unknown_metric_is_rejected(self):
        # Arrange - invalid input: silently defaulting would hide a typo'd gene.
        with self.assertRaises(ValueError):
            selection_value(0.4, 0.0, "spearman")
