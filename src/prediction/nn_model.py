import collections
import copy
import logging
import math
from typing import Callable, Optional

_log = logging.getLogger("prediction.nn_model")

import numpy as np
import pandas as pd
import torch
import torch.nn as nn
import torch.nn.functional as F
from torch.utils.data import DataLoader, Dataset
from tqdm import tqdm

from src.ml_diagnostics.checks import (
    compute_classification_metrics,
    compute_within_bar_rank_correlation,
)
from src.utils.pause import is_stop_requested, wait_while_paused

# Max L2 norm for gradient clipping during training.
MAX_GRAD_NORM = 1.0


def asymmetric_nll_loss(
    mu: torch.Tensor,
    target: torch.Tensor,
    var: torch.Tensor,
    negative_pair_weight: float = 1.0,
    false_positive_weight: float = 1.0,
    beta: float = 0.0,
) -> torch.Tensor:
    """Gaussian NLL with asymmetric weighting based on prediction/target sign.

    Since we never short stocks, the model only needs to know the sign of negative
    predictions — not their magnitude. We also upweight the worst trading mistake:
    predicting a gain on a stock that actually falls (false positive).

    Quadrant weights (target sign, prediction sign):
      (+, +): 1.0 — normal, rank correctly
      (+, -): 1.0 — missed opportunity, penalise normally
      (-, +): false_positive_weight — would buy a loser, most costly
      (-, -): negative_pair_weight — correct direction, magnitude doesn't matter

    Both weights default to 1.0, i.e. a plain symmetric Gaussian NLL. The
    asymmetry is opt-in so that a caller which does not set it gets the
    textbook loss rather than a silently reshaped objective.

    Args:
        mu: Predicted mean, shape (N, 1).
        target: Actual target, shape (N, 1).
        var: Predicted variance, shape (N, 1).
        negative_pair_weight: Loss weight when both target and prediction are
            negative. 1.0 disables this quadrant's reweighting.
        false_positive_weight: Loss weight when target is negative but prediction
            is positive. 1.0 disables this quadrant's reweighting.
        beta: Scales each sample's loss by its own detached variance, which
            decides how much the variance head is allowed to mute the mean.
            Gaussian NLL divides the squared mean error by the variance, so a
            model can cut its loss by predicting a large variance on hard
            examples instead of predicting them better -- and the mean stops
            improving there. Measured on a 32-organism run, 31 ended the NLL
            phase with a worse mean than the MSE warm-up had already reached.
            0 is plain NLL. 1 cancels the division entirely, so the mean sees
            the same gradient it would under MSE while the variance head still
            trains (beta-NLL, Seitzer et al. 2022).

    Returns:
        Per-sample loss tensor of shape (N, 1).
    """
    loss = F.gaussian_nll_loss(mu, target, var, reduction="none")
    if beta:
        # Detached: this reweights the gradient the mean receives, and must not
        # become a path for the variance head to shrink its own loss.
        loss = loss * var.detach() ** beta
    neg_target = target < 0
    false_positive_mask = neg_target & (mu >= 0)
    negative_pair_mask = neg_target & (mu < 0)

    # false_positive_weight > 1 must only amplify penalties, not rewards.
    # NLL can go negative (tight variance), and multiplying a negative loss by a
    # weight > 1 would make it more negative — rewarding a bad prediction.
    # Clamp to 0 before amplifying so the false-positive quadrant is always a cost.
    fp_loss = torch.clamp(loss, min=0) * false_positive_weight
    loss = torch.where(false_positive_mask, fp_loss, loss)
    loss = torch.where(negative_pair_mask, loss * negative_pair_weight, loss)
    return loss


def asymmetric_mse_loss(
    mu: torch.Tensor,
    target: torch.Tensor,
    var: torch.Tensor = None,  # unused; accepted only for call-site parity with asymmetric_nll_loss
    negative_pair_weight: float = 1.0,
    false_positive_weight: float = 1.0,
) -> torch.Tensor:
    """Plain MSE with the same asymmetric sign-based weighting as asymmetric_nll_loss.

    Used for the mean-only "warm-up" phase of two-phase training, where the
    uncertainty subnetwork is frozen and there's no variance to fit an NLL
    against. Gaussian NLL with a *fixed* variance is a constant plus MSE scaled
    by a constant, so minimizing this during warm-up is equivalent to
    fixed-variance NLL, matching the mean-only warm-up described in todo.txt.

    Args:
        mu: Predicted mean, shape (N, 1).
        target: Actual target, shape (N, 1).
        var: Unused (kept so this can be passed to the same call sites as
            asymmetric_nll_loss without branching on phase).
        negative_pair_weight: Loss weight when both target and prediction are
            negative. 1.0 (the default) gives plain symmetric MSE.
        false_positive_weight: Loss weight when target is negative but prediction
            is positive. 1.0 (the default) gives plain symmetric MSE.

    Returns:
        Per-sample loss tensor of shape (N, 1).
    """
    loss = F.mse_loss(mu, target, reduction="none")
    neg_target = target < 0
    false_positive_mask = neg_target & (mu >= 0)
    negative_pair_mask = neg_target & (mu < 0)
    # MSE is never negative, so unlike asymmetric_nll_loss no clamp is needed
    # before amplifying — there's no risk of making a negative loss "worse".
    loss = torch.where(false_positive_mask, loss * false_positive_weight, loss)
    loss = torch.where(negative_pair_mask, loss * negative_pair_weight, loss)
    return loss


class _ResidualBlock(nn.Module):
    """Pre-norm residual block: ``x + Dropout(Activation(Linear(LayerNorm(x))))``.

    The identity term is what makes depth safe. In a plain stack the Jacobian is
    a product of per-layer Jacobians, so its magnitude is (per-layer gain)^depth
    and the signal dies or explodes exponentially. Here each layer contributes
    ``(I + J_f)``, and expanding the product leaves a standalone ``I`` term, so
    gradient always has an unattenuated path back to the input — a block that
    learns nothing costs nothing instead of costing a constant factor.

    Pre-norm (normalize the branch input) rather than post-norm (normalize the
    sum): post-norm places a LayerNorm *on* the residual path, re-attenuating it
    and requiring learning-rate warm-up to train. Pre-norm keeps the identity
    path clean all the way to the input.

    Dropout sits inside the branch, never on the identity path, so stacking
    blocks does not compound the drop probability along the residual stream.
    """

    def __init__(self, dim: int, dropout_rate: float, activation: type[nn.Module] = nn.ReLU) -> None:
        """Initialise the block.

        Args:
            dim: Feature width; input and output are both this size.
            dropout_rate: Dropout probability applied inside the branch.
            activation: Activation class used inside the branch.
        """
        super().__init__()
        self.norm = nn.LayerNorm(dim)
        self.linear = nn.Linear(dim, dim)
        self.activation = activation()
        self.dropout = nn.Dropout(dropout_rate)

    def forward(self, x: torch.Tensor) -> torch.Tensor:
        """Apply the block.

        Args:
            x: Input tensor of shape (N, dim).

        Returns:
            Tensor of shape (N, dim).
        """
        return x + self.dropout(self.activation(self.linear(self.norm(x))))


def _build_mlp(
    in_dim: int,
    hidden_layers: list,
    out_dim: int = None,
    activation: type[nn.Module] = nn.ReLU,
    dropout_rate: float = 0.0,
) -> nn.Module:
    """Build a residual MLP, with two distinct "empty" behaviors depending on role.

    The first hidden layer is a plain projection because it changes shape and so
    cannot be residual; every subsequent layer is a _ResidualBlock. A LayerNorm
    closes the stack: residual accumulation grows activation scale as roughly
    sqrt(depth), and the output projection needs a normalized input.

    All hidden widths are expected to be equal (create_model builds
    ``[width] * n_layers``). A width change mid-stack would break the residual
    shape match, so it is rejected rather than silently falling back.

    Args:
        in_dim: Input dimension.
        hidden_layers: Hidden layer widths, in order. Empty means passthrough
            (out_dim=None) or a single linear projection (out_dim set).
        out_dim: When None, this is a pre-trunk "feature subnet" — an empty
            config returns nn.Identity() (zero params, no state_dict keys).
            When set, this is a post-trunk "head" — an empty config returns a
            bare nn.Linear(in_dim, out_dim), matching a plain single-layer head.
            This distinction (Identity vs bare Linear) is deliberate: it keeps a
            model built with all-empty subnet configs structurally identical to
            one with no subnets at all.
        activation: Activation class used in the projection and in each block.
        dropout_rate: Dropout probability inside each block and after the
            input projection.

    Returns:
        nn.Identity, a bare nn.Linear, or an nn.Sequential residual MLP.

    Raises:
        ValueError: If ``hidden_layers`` contains more than one distinct width.
    """
    if not hidden_layers:
        return nn.Identity() if out_dim is None else nn.Linear(in_dim, out_dim)

    if len(set(hidden_layers)) > 1:
        raise ValueError(
            f"Residual blocks require a uniform hidden width, got {hidden_layers}"
        )
    width = hidden_layers[0]

    # Input projection: changes shape, so it stays a plain layer.
    layers = [nn.Linear(in_dim, width), activation(), nn.Dropout(dropout_rate)]
    layers += [
        _ResidualBlock(width, dropout_rate, activation=activation)
        for _ in range(len(hidden_layers) - 1)
    ]
    layers.append(nn.LayerNorm(width))
    if out_dim is not None:
        layers.append(nn.Linear(width, out_dim))
    return nn.Sequential(*layers)


def _final_linear(module: nn.Module) -> nn.Linear:
    """Return the last nn.Linear layer of a head, whether bare or an nn.Sequential."""
    return module if isinstance(module, nn.Linear) else module[-1]


def _inverse_softplus(value: float) -> float:
    """Return the pre-softplus value that softplus maps to ``value``.

    ``NumericalModel.forward`` applies softplus to the variance head's raw output,
    so seeding that head to predict a known variance means writing the *inverse*
    into its bias — writing the variance directly yields softplus(variance)
    instead (e.g. 1.0 becomes 1.31).

    Args:
        value: Desired post-softplus output. Must be positive.

    Returns:
        The pre-softplus value ``b`` such that ``softplus(b) == value``.

    Raises:
        ValueError: If ``value`` is not positive; softplus has no inverse there.
    """
    if value <= 0:
        raise ValueError(f"softplus output must be positive, got {value}")
    # expm1 stays accurate for small values, where exp(v) - 1 loses precision.
    return math.log(math.expm1(value))


class NumericalModel(nn.Module):
    def __init__(
        self,
        input_dim: int,
        hidden_dim: int,
        output_dim: int = 1,  # output dim PER HEAD
        n_hidden_layers: int = 2,
        dropout_rate: float = 0.3,
        text_input_dim: int = 0,
        numeric_subnet_layers: list = None,
        text_subnet_layers: list = None,
        y_subnet_layers: list = None,
        uncertainty_subnet_layers: list = None,
    ):
        super().__init__()
        numeric_subnet_layers = numeric_subnet_layers or []
        text_subnet_layers = text_subnet_layers or []
        y_subnet_layers = y_subnet_layers or []
        uncertainty_subnet_layers = uncertainty_subnet_layers or []
        if text_input_dim == 0:
            # Guard against a degenerate Linear(0, x) first layer if the GA
            # ever mutates a nonzero text-subnet depth while num_news == 0.
            text_subnet_layers = []

        self.numeric_dim = input_dim - text_input_dim
        self.text_input_dim = text_input_dim

        self.numeric_subnet = _build_mlp(
            self.numeric_dim, numeric_subnet_layers, dropout_rate=dropout_rate
        )
        numeric_out_dim = numeric_subnet_layers[-1] if numeric_subnet_layers else self.numeric_dim

        self.text_subnet = _build_mlp(
            text_input_dim, text_subnet_layers, dropout_rate=dropout_rate
        )
        text_out_dim = text_subnet_layers[-1] if text_subnet_layers else text_input_dim

        trunk_input_dim = numeric_out_dim + text_out_dim

        # Same residual construction as the subnets: a plain input projection
        # followed by n-1 residual blocks and a closing LayerNorm.
        self.fc = _build_mlp(
            trunk_input_dim, [hidden_dim] * n_hidden_layers, dropout_rate=dropout_rate
        )

        # Two separate heads: mean and variance
        self.mean_head = _build_mlp(hidden_dim, y_subnet_layers, out_dim=output_dim, dropout_rate=dropout_rate)
        self.variance_head = _build_mlp(
            hidden_dim, uncertainty_subnet_layers, out_dim=output_dim, dropout_rate=dropout_rate
        )

        self._init_weights()

    def _init_weights(self) -> None:
        """Initialise every Linear layer for stable signal propagation.

        PyTorch's default for nn.Linear is kaiming_uniform_(a=sqrt(5)), giving
        weight variance 1/(3*fan_in) and so a per-layer activation-variance gain
        of 0.5 * fan_in * 1/(3*fan_in) = 1/6 under ReLU. That is survivable at
        depth 3 and fatal by depth 15, where activations hit a bias-driven floor
        and the output stops depending on the input at all. Kaiming for ReLU
        (variance 2/fan_in) sets that gain to 1.

        The two head output layers are zero-initialised instead: nothing follows
        them, so ReLU-gain Kaiming would over-scale, and starting at zero makes
        the model predict mu=0 with the variance seeded by
        train_numerical_model — the marginal distribution of the standardized
        target, i.e. a calibrated baseline rather than a random offset.

        Zeroing the head output weights means the first optimizer step updates
        only those two layers — with the weight at zero, d(mu)/d(trunk) is zero,
        so nothing upstream sees gradient yet. They become non-zero after that
        one step and the rest of the network trains normally from step two. This
        is expected, not a bug.

        LayerNorm's defaults (unit weight, zero bias) are already correct and
        are left alone.
        """
        for module in self.modules():
            if isinstance(module, nn.Linear):
                nn.init.kaiming_normal_(module.weight, nonlinearity="relu")
                nn.init.zeros_(module.bias)

        for head in (self.mean_head, self.variance_head):
            output_layer = _final_linear(head)
            nn.init.zeros_(output_layer.weight)
            nn.init.zeros_(output_layer.bias)

    def forward(self, x: torch.Tensor) -> tuple[torch.Tensor, torch.Tensor]:
        """Predict a mean and a positive variance for each row of x."""
        h = self.numeric_subnet(x[:, : self.numeric_dim])
        if self.text_input_dim > 0:
            h = torch.cat([h, self.text_subnet(x[:, self.numeric_dim :])], dim=1)
        h = self.fc(h)
        mu = self.mean_head(h)
        var = self.variance_head(h)  # variance (pre-softplus)
        var = nn.functional.softplus(var)  # enforce that variance must be positive
        return mu, var


async def _run_validation(
    model: nn.Module,
    test_loader: DataLoader,
    loss_fn: nn.Module,
    device: torch.device,
    desc: str = "val",
    val_batches: int | None = None,
    pause_check: Optional[Callable] = wait_while_paused,
    loss_label: str = "NLL",
) -> tuple[float, pd.DataFrame, float]:
    """Run a validation pass over exactly val_batches batches (or all if None).

    Args:
        model: Model to evaluate.
        test_loader: Validation DataLoader (should use shuffle=True for sampling).
        loss_fn: Loss function.
        device: Torch device.
        desc: tqdm description prefix.
        val_batches: Exact number of batches to process. When set, every checkpoint
            sees the same sample count, making loss values directly comparable.
            When None, iterates the full loader.
        loss_label: Name to show in the log line for the reported loss value
            (e.g. "MSE(warmup)" during a mean-only warm-up phase, "NLL" otherwise).

    Returns:
        Tuple of (val_loss, predictions_df, unweighted MSE of the mean).
    """
    model.eval()
    val_loss = 0.0
    samples_seen = 0
    preds, variances, targets, symbols, timestamps, closes = [], [], [], [], [], []
    with torch.no_grad():
        for i, (x_batch, y_batch, weights, meta) in enumerate(tqdm(test_loader, desc=desc)):
            if val_batches is not None and i >= val_batches:
                break
            if pause_check is not None:
                await pause_check()
            x_batch = x_batch.to(device)
            y_batch = y_batch.to(device).unsqueeze(1)
            # unsqueeze to (N, 1) to match the loss shape. Without it, (N, 1) * (N,)
            # broadcasts to an (N, N) outer product, which silently discards the
            # per-sample weighting and inflates the reported loss by batch_size.
            weights = weights.to(device).unsqueeze(1)

            mu, var = model(x_batch)
            loss = loss_fn(mu, y_batch, var)
            val_loss += (loss * weights).sum().item()
            samples_seen += len(y_batch)

            preds.extend(mu.cpu().numpy().flatten())
            variances.extend(var.cpu().numpy().flatten())
            targets.extend(y_batch.cpu().numpy().flatten())
            symbols.extend(meta["symbol"])
            timestamps.extend(meta["timestamp"].numpy())
            closes.extend(meta["close"].numpy())

    val_loss /= samples_seen
    predictions = pd.DataFrame(
        {
            "symbol": symbols,
            "timestamp": timestamps,
            "target": targets,
            "prediction": preds,
            "variance": variances,
            "close": closes,
        }
    )
    mse = ((predictions["target"] - predictions["prediction"]) ** 2).mean()
    var_mean = float(np.mean(predictions["variance"]))
    var_p90 = float(np.percentile(predictions["variance"], 90))
    var_max = float(np.max(predictions["variance"]))
    optimal_var = mse / var_mean
    m = compute_classification_metrics(predictions)
    rank_correlation = compute_within_bar_rank_correlation(predictions)
    _log.info(
        "%s=%.4f | MSE=%.4f | rank_corr=%+.4f | optimality=%.4f (ideal≈1) | "
        "var: mean=%.4e p90=%.4e max=%.4e | "
        "TP=%.1f%% FP=%.1f%% TN=%.1f%% FN=%.1f%% | "
        "precision=%.1f%% recall=%.1f%% accuracy=%.1f%% F1=%.3f",
        loss_label, val_loss, mse, rank_correlation, optimal_var,
        var_mean, var_p90, var_max,
        m["true_positive_pct"] * 100, m["false_positive_pct"] * 100,
        m["true_negative_pct"] * 100, m["false_negative_pct"] * 100,
        m["precision"] * 100, m["recall"] * 100, m["accuracy"] * 100, m["f1_score"],
    )
    return val_loss, predictions, float(mse)


# Which validation number decides the kept checkpoint. Gaussian NLL rewards a
# calibrated variance as much as an accurate mean, so a model predicting roughly
# zero with honest uncertainty scores well on it: 31 of 32 organisms ended the
# NLL phase with a worse mean than their MSE warm-up while their NLL improved.
# MSE of the mean scores sign and size, which every selection rule and weighting
# consumes, and the variance head cannot game it. Rank correlation was tried and
# dropped: it is blind to sign and scale, so it cannot see the > 0 gate.
SELECT_ON_VALIDATION_LOSS = "validation_loss"
SELECT_ON_MEAN_SQUARED_ERROR = "mean_squared_error"
EARLY_STOPPING_METRICS = (SELECT_ON_VALIDATION_LOSS, SELECT_ON_MEAN_SQUARED_ERROR)


def selection_value(
    val_loss: float, mean_squared_error: float, early_stopping_metric: str
) -> float:
    """Return the number to minimise for checkpoint selection.

    Args:
        val_loss: Validation loss for this pass.
        mean_squared_error: Unweighted MSE of the mean for this pass.
        early_stopping_metric: One of EARLY_STOPPING_METRICS.

    Returns:
        The chosen metric; lower is better for both.

    Raises:
        ValueError: On an unknown metric.
    """
    if early_stopping_metric == SELECT_ON_VALIDATION_LOSS:
        return val_loss
    if early_stopping_metric == SELECT_ON_MEAN_SQUARED_ERROR:
        return mean_squared_error
    raise ValueError(
        f"early_stopping_metric must be one of {EARLY_STOPPING_METRICS}")


# --- Training loop for numerical-only model ---
async def train_numerical_model(
    model: "NumericalModel",
    train_loader: DataLoader,
    test_loader: DataLoader,
    device: torch.device,
    epochs: int,
    optimizer: torch.optim.Optimizer,
    loss_fn: Callable,
    batches_before_validation: int | None = None,
    patience: int = 10,
    val_batches: int | None = None,
    val_smoothing_window: int = 3,
    pause_check: Optional[Callable] = wait_while_paused,
    loss_label: str = "NLL",
    early_stopping_metric: str = SELECT_ON_VALIDATION_LOSS,
) -> tuple:
    """Train with periodic validation and early stopping; keep the best checkpoint.

    Args:
        model: NumericalModel to train, in place.
        train_loader: Training batches.
        test_loader: Validation batches.
        device: Where to train.
        epochs: Most epochs to run.
        optimizer: Optimizer over model's parameters.
        loss_fn: Loss on (mu, y, var).
        batches_before_validation: Validate this often. None = once per epoch.
        patience: Validations without improvement before stopping.
        val_batches: Validation batches per check. None = all.
        val_smoothing_window: Validations averaged when judging improvement.
        pause_check: Awaited each batch, to honour a pause.
        loss_label: Name of the loss in logs.
        early_stopping_metric: Which validation metric picks the checkpoint.

    Returns:
        (state_dict, optimizer_state_dict, epoch, smoothed_loss, predictions,
        train_loss_history, val_loss_history) for the best checkpoint.
    """
    # Validate once per epoch by default; caller can override to a fixed interval.
    if batches_before_validation is None:
        batches_before_validation = len(train_loader)

    # --- Initialization of variance_head ---
    # Harmless to redo when variance_head is frozen (e.g. during a warm-up
    # phase called via train_model) — it's a direct tensor write, not a
    # gradient-based update, and simply reinitializes to the same value.
    y_all = np.concatenate([y.numpy() for _, y, _, _ in train_loader], axis=0)
    init_var = np.var(y_all) + 1e-6
    with torch.no_grad():
        _final_linear(model.variance_head).bias.data.fill_(_inverse_softplus(init_var))

    best_smoothed_loss = float("inf")
    best_state_dict = None
    best_optimizer_state_dict = None
    best_epoch = None
    best_predictions = None

    train_loss_history = []
    val_loss_history = []
    val_loss_window: collections.deque = collections.deque(maxlen=val_smoothing_window)

    global_step = 0
    patience_counter = 0
    stop_training = False

    for epoch in range(epochs):
        if stop_training:
            break
        if pause_check is not None:
            await pause_check()
        if is_stop_requested():
            # Leaves with the best checkpoint already saved, so the organism
            # still scores rather than the whole population being lost.
            _log.warning("Stop requested; ending training at epoch %d.", epoch)
            break
        # --- Training ---
        model.train()  # signal to layers like dropout to act differently
        for x_batch, y_batch, weights, _ in tqdm(
            train_loader, desc=f"Epoch {epoch+1} [train]"
        ):
            global_step += 1
            x_batch = x_batch.to(device)
            y_batch = y_batch.to(device).unsqueeze(1)
            # See _run_validation: (N, 1) * (N,) would broadcast to (N, N).
            weights = weights.to(device).unsqueeze(1)

            optimizer.zero_grad()
            mu, var = model(x_batch)
            loss = loss_fn(mu, y_batch, var)
            loss = (loss * weights).mean()
            train_loss_history.append(loss.item())
            loss.backward()
            # Gaussian NLL produces large gradients when predicted variance is small.
            torch.nn.utils.clip_grad_norm_(model.parameters(), MAX_GRAD_NORM)
            optimizer.step()

            # --- Validation every N batches ---
            if global_step % batches_before_validation != 0:
                continue

            val_loss, predictions, mean_squared_error = await _run_validation(
                model, test_loader, loss_fn, device, desc=f"Epoch {epoch+1} [val]",
                val_batches=val_batches, pause_check=pause_check, loss_label=loss_label,
            )
            val_loss_history.append((global_step, val_loss))

            # --- Trailing-average best-model selection ---
            val_loss_window.append(
                selection_value(val_loss, mean_squared_error, early_stopping_metric))
            smoothed = sum(val_loss_window) / len(val_loss_window)
            if smoothed < best_smoothed_loss:
                best_smoothed_loss = smoothed
                best_state_dict = copy.deepcopy(model.state_dict())
                best_optimizer_state_dict = copy.deepcopy(optimizer.state_dict())
                best_epoch = epoch + 1
                best_predictions = predictions

                patience_counter = 0
                _log.info("New best model at step %d (smoothed=%.4f)", global_step, smoothed)
            else:
                patience_counter += 1
                _log.info(
                    "No improvement (%d/%d patience) smoothed=%.4f",
                    patience_counter, patience, smoothed,
                )

                if patience_counter >= patience:
                    _log.info(
                        "Early stopping at step %d (best epoch was %s)",
                        global_step, best_epoch,
                    )
                    stop_training = True
                    break

            model.train()  # switch back to training mode

    # If validation never fired, do a final pass now so we always return a valid checkpoint.
    if best_state_dict is None:
        _log.info("Validation never fired — running final validation pass.")
        val_loss, predictions, _mean_squared_error = await _run_validation(
            model, test_loader, loss_fn, device, desc="final val", val_batches=val_batches,
            pause_check=pause_check, loss_label=loss_label,
        )
        best_smoothed_loss = val_loss
        best_state_dict = copy.deepcopy(model.state_dict())
        best_optimizer_state_dict = copy.deepcopy(optimizer.state_dict())
        best_epoch = epochs
        best_predictions = predictions
        val_loss_history.append((global_step, val_loss))

    # restore best weights + optimizer state
    model.load_state_dict(best_state_dict)
    optimizer.load_state_dict(best_optimizer_state_dict)

    return (
        best_state_dict,
        best_optimizer_state_dict,
        best_epoch,
        best_smoothed_loss,
        best_predictions,
        train_loss_history,
        val_loss_history,
    )


def create_model(
    structured_input_dim: int,
    n_hidden_layers: int,
    hidden_dim: int,
    dropout_rate: float,
    text_input_dim: int = 0,
    numeric_subnet_n_layers: int = 0,
    numeric_subnet_width_mult: float = 1.0,
    text_subnet_n_layers: int = 0,
    text_subnet_width_mult: float = 1.0,
    y_subnet_n_layers: int = 0,
    y_subnet_width_mult: float = 1.0,
    uncertainty_subnet_n_layers: int = 0,
    uncertainty_subnet_width_mult: float = 1.0,
) -> NumericalModel:
    """Create a NumericalModel with the given architecture.

    New parameters are all appended strictly after the original four, so ezmt
    organisms saved before the subnetwork feature existed can still replay their
    old positional args against this signature. Note that the *weights* of such
    organisms are no longer loadable: model version 2 rebuilt the trunk and
    subnets as residual blocks, which changes the state_dict keys. load_model
    rejects version-1 checkpoints explicitly; they must be retrained.

    Each subnetwork's width is a multiplier of the dimension it's actually
    summarizing (numeric_input_dim, text_input_dim, or the trunk's hidden_dim
    for the two post-trunk heads) rather than an arbitrary absolute width, so
    subnet capacity scales with what it has to represent regardless of how
    num_news/embedding model/hidden_dim happen to be configured elsewhere.

    Args:
        structured_input_dim: Total input dimension (numerical + embedding dims).
        n_hidden_layers: Number of trunk hidden layers.
        hidden_dim: Width of each trunk hidden layer.
        dropout_rate: Dropout probability.
        text_input_dim: Portion of structured_input_dim that is news-embedding
            data (num_news * embedding_dim); 0 when there's no text/news input.
        numeric_subnet_n_layers: Depth of the pre-trunk numeric-feature subnet;
            0 = passthrough (today's behavior).
        numeric_subnet_width_mult: Numeric subnet hidden width as a multiple of
            (structured_input_dim - text_input_dim).
        text_subnet_n_layers: Depth of the pre-trunk news-embedding subnet;
            0 = passthrough.
        text_subnet_width_mult: Text subnet hidden width as a multiple of text_input_dim.
        y_subnet_n_layers: Depth of the mean-prediction head; 0 = bare nn.Linear
            (today's behavior).
        y_subnet_width_mult: y-subnet hidden width as a multiple of hidden_dim.
        uncertainty_subnet_n_layers: Depth of the variance-prediction head;
            0 = bare nn.Linear (today's behavior).
        uncertainty_subnet_width_mult: Uncertainty-subnet hidden width as a
            multiple of hidden_dim.

    Returns:
        Initialised NumericalModel.
    """
    numeric_dim = structured_input_dim - text_input_dim

    def _width(n_layers: int, mult: float, reference_dim: int) -> int:
        return max(1, round(mult * reference_dim)) if n_layers and reference_dim > 0 else 0

    numeric_width = _width(numeric_subnet_n_layers, numeric_subnet_width_mult, numeric_dim)
    text_width = _width(text_subnet_n_layers, text_subnet_width_mult, text_input_dim)
    y_width = _width(y_subnet_n_layers, y_subnet_width_mult, hidden_dim)
    uncertainty_width = _width(uncertainty_subnet_n_layers, uncertainty_subnet_width_mult, hidden_dim)

    return NumericalModel(
        structured_input_dim,
        hidden_dim,
        1,
        n_hidden_layers,
        dropout_rate=dropout_rate,
        text_input_dim=text_input_dim,
        numeric_subnet_layers=[numeric_width] * numeric_subnet_n_layers,
        text_subnet_layers=[text_width] * text_subnet_n_layers,
        y_subnet_layers=[y_width] * y_subnet_n_layers,
        uncertainty_subnet_layers=[uncertainty_width] * uncertainty_subnet_n_layers,
    )


async def train_model(
    model: NumericalModel,
    train_dataset: Dataset,
    test_dataset: Dataset,
    batch_size: int = 32,
    epochs: int = 10,
    lr: float = 1e-4,
    patience: int = 10,
    batches_before_validation: int | None = None,
    negative_pair_weight: float = 1.0,
    false_positive_weight: float = 1.0,
    val_batches: int | None = None,
    val_smoothing_window: int = 3,
    pause_check: Optional[Callable] = wait_while_paused,
    early_stopping_metric: str = SELECT_ON_VALIDATION_LOSS,
    warmup_max_epochs: int = 0,
    warmup_patience: int = 10,
    nll_beta: float = 0.0,
) -> tuple:
    """Train ``model`` and return the best checkpoint.

    Args:
        model: NumericalModel to train.
        train_dataset: Training Dataset.
        test_dataset: Validation Dataset.
        batch_size: Mini-batch size.
        epochs: Maximum number of epochs for the main (NLL) training phase.
        lr: Adam learning rate.
        batches_before_validation: Validate every N batches (default: once per epoch).
        negative_pair_weight: Loss weight when both target and prediction are
            negative. 1.0 (the default) leaves the loss symmetric.
        false_positive_weight: Loss weight when target is negative but prediction
            positive. 1.0 (the default) leaves the loss symmetric.
        val_batches: Exact number of batches per validation pass. When set, the test
            loader is shuffled so each checkpoint sees a fresh random subset.
            When None, the full test set is used.
        val_smoothing_window: Number of recent val losses to average for best-model
            selection and early-stopping patience.
        warmup_max_epochs: When > 0, run a mean-only warm-up phase first: the
            uncertainty subnetwork's parameters are frozen and the model trains
            against asymmetric_mse_loss instead of asymmetric_nll_loss, for at
            most this many epochs — but the phase ends earlier, adaptively,
            whenever MSE plateaus for warmup_patience validations (reusing
            train_numerical_model's own early-stopping, not a fixed duration).
            0 (default) skips warm-up entirely, matching prior behavior.
            Addresses the "variance attenuation" pathology of heteroscedastic
            NLL regression, where the network can cheaply reduce loss by
            inflating predicted variance instead of improving the mean —
            described in this project's todo.txt as the standard fix.
        warmup_patience: Early-stopping patience for the warm-up phase.
        early_stopping_metric: Which validation number decides the kept
            checkpoint. See EARLY_STOPPING_METRICS.
        nll_beta: How much the variance head may mute the mean. 0 is plain NLL;
            1 gives the mean the gradient it would get under MSE. See
            asymmetric_nll_loss.

    Returns:
        8-tuple: (model_state_dict, optimizer_state_dict, epoch, smoothed_val_loss,
                  predictions, train_loss_history, val_loss_history, warmup_mse) —
                  the first 7 are from the main (NLL) phase; the warm-up phase's
                  checkpoint itself is never returned (a model with an untrained
                  uncertainty head should never be the one that ends up saved),
                  but its best smoothed loss is, for tracking/comparison.
                  warmup_mse is None when warmup_max_epochs is 0.
    """
    import functools

    nll_loss_fn = functools.partial(
        asymmetric_nll_loss,
        negative_pair_weight=negative_pair_weight,
        false_positive_weight=false_positive_weight,
        beta=nll_beta,
    )
    mse_loss_fn = functools.partial(
        asymmetric_mse_loss,
        negative_pair_weight=negative_pair_weight,
        false_positive_weight=false_positive_weight,
    )
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    train_loader = DataLoader(train_dataset, batch_size=batch_size, shuffle=True)
    shuffle_test = val_batches is not None
    test_loader = DataLoader(test_dataset, batch_size=batch_size, shuffle=shuffle_test)
    model = model.to(device)
    # Built once, before any freezing — Adam lazily initializes per-parameter
    # moment state the first time it sees a non-None grad, not at construction
    # time, so a frozen-then-unfrozen parameter picks up fresh state exactly
    # when it starts training again. No optimizer rebuild needed between phases.
    optimizer = torch.optim.Adam(model.parameters(), lr=lr)

    warmup_mse = None
    if warmup_max_epochs > 0:
        for p in model.variance_head.parameters():
            p.requires_grad_(False)
        warmup_result = await train_numerical_model(
            model, train_loader, test_loader, device, warmup_max_epochs, optimizer, mse_loss_fn,
            batches_before_validation, patience=warmup_patience, val_batches=val_batches,
            val_smoothing_window=val_smoothing_window, pause_check=pause_check,
            loss_label="MSE(warmup)", early_stopping_metric=early_stopping_metric,
        )
        warmup_mse = warmup_result[3]  # best_smoothed_loss
        for p in model.variance_head.parameters():
            p.requires_grad_(True)

    final_result = await train_numerical_model(
        model, train_loader, test_loader, device, epochs, optimizer, nll_loss_fn,
        batches_before_validation, patience=patience, val_batches=val_batches,
        val_smoothing_window=val_smoothing_window, pause_check=pause_check,
        early_stopping_metric=early_stopping_metric,
        loss_label="NLL",
    )
    return (*final_result, warmup_mse)


# 2: trunk and subnets rebuilt as pre-norm residual blocks with LayerNorm and
#    Kaiming init. Version-1 checkpoints have incompatible state_dict keys and
#    must be retrained.
_CURRENT_MODEL_VERSION = 2


def load_model(
    model_state: dict,
    optimizer_state: dict,
    epoch: int,
    structured_input_dim: int,
    n_hidden_layers: int,
    hidden_dim: int,
    dropout_rate: float,
    text_input_dim: int = 0,
    numeric_subnet_n_layers: int = 0,
    numeric_subnet_width_mult: float = 1.0,
    text_subnet_n_layers: int = 0,
    text_subnet_width_mult: float = 1.0,
    y_subnet_n_layers: int = 0,
    y_subnet_width_mult: float = 1.0,
    uncertainty_subnet_n_layers: int = 0,
    uncertainty_subnet_width_mult: float = 1.0,
    model_version: int = 1,
    lr: float = 1e-4,
) -> tuple:
    """Recreate a NumericalModel and restore saved weights.

    Args:
        model_state: state_dict from a previous training run.
        optimizer_state: optimizer state_dict from a previous training run.
        epoch: Last training epoch (passed through unchanged).
        structured_input_dim: Model input dimension.
        n_hidden_layers: Number of hidden layers.
        hidden_dim: Width of each hidden layer.
        dropout_rate: Dropout probability.
        text_input_dim, numeric_subnet_*, text_subnet_*, y_subnet_*,
            uncertainty_subnet_*: see create_model — must match what the
            checkpoint was trained with.
        model_version: Architecture version the checkpoint was saved under.
            Checked against this module's current version so a mismatch raises
            a clear error instead of a cryptic state_dict key-mismatch trace.
        lr: Adam learning rate.

    Returns:
        Tuple of (model, optimizer, epoch).
    """
    if model_version != _CURRENT_MODEL_VERSION:
        raise ValueError(
            f"Checkpoint was saved under model_version={model_version}, but this "
            f"code is at model_version={_CURRENT_MODEL_VERSION}. The architecture "
            "may have changed incompatibly — retrain instead of loading."
        )
    model = create_model(
        structured_input_dim, n_hidden_layers, hidden_dim, dropout_rate,
        text_input_dim=text_input_dim,
        numeric_subnet_n_layers=numeric_subnet_n_layers,
        numeric_subnet_width_mult=numeric_subnet_width_mult,
        text_subnet_n_layers=text_subnet_n_layers,
        text_subnet_width_mult=text_subnet_width_mult,
        y_subnet_n_layers=y_subnet_n_layers,
        y_subnet_width_mult=y_subnet_width_mult,
        uncertainty_subnet_n_layers=uncertainty_subnet_n_layers,
        uncertainty_subnet_width_mult=uncertainty_subnet_width_mult,
    )
    model.load_state_dict(model_state)
    optimizer = torch.optim.Adam(model.parameters(), lr=lr)
    optimizer.load_state_dict(optimizer_state)
    return model, optimizer, epoch


def infer(model: "NumericalModel", dataset: Dataset) -> pd.DataFrame:
    """Predict every row of dataset.

    Returns:
        One row per input: symbol, timestamp, target (NaN in live inference),
        prediction, variance and close.
    """
    device = torch.device("cuda" if torch.cuda.is_available() else "cpu")
    model = model.to(device)
    model.eval()

    data_loader = DataLoader(dataset, batch_size=32, shuffle=False)

    preds, variances, symbols, timestamps, closes, targets = [], [], [], [], [], []
    with torch.no_grad():
        for x_batch, y_batch, _weights, meta in tqdm(data_loader, desc="Running inference"):
            x_batch = x_batch.to(device)
            meta = {
                k: v.numpy() if isinstance(v, torch.Tensor) else v
                for k, v in meta.items()
            }
            mu, var = model(x_batch)

            preds.extend(mu.cpu().numpy().flatten())
            variances.extend(var.cpu().numpy().flatten())
            symbols.extend(meta["symbol"])
            timestamps.extend(meta["timestamp"])
            closes.extend(meta["close"])
            # NaN in true inference mode, where no future return exists yet.
            # Carrying it through means validation output can be analysed
            # directly instead of being re-joined to the preprocessed frame.
            targets.extend(y_batch.numpy().flatten())

    predictions = pd.DataFrame(
        {
            "symbol": symbols,
            "timestamp": timestamps,
            "target": targets,
            "prediction": preds,
            "variance": variances,
            "close": closes,
        }
    )

    return predictions
