"""Baseline models that establish whether the features carry learnable signal.

The neural network being unable to beat a constant predictor has two very
different explanations: the features hold no signal at this horizon, or the deep
pipeline is destroying signal that is actually there. A ridge regression and a
gradient-boosted tree on the same preprocessed frames separate those cases
cheaply, with no GPU and nothing to tune.

Read the ``r2`` column first. It is computed against the *test* set's own
variance, so it answers "better than predicting the mean of the data being
scored" without assuming the train-fitted scaling left the test target at unit
variance. r2 <= 0 means no skill.
"""

import json
import logging
import os
from typing import Optional

import numpy as np
import pandas as pd
from lightgbm import LGBMRegressor
from sklearn.linear_model import Ridge

_log = logging.getLogger("ml_diagnostics.baselines")

from src.prediction.dataset import NON_FEATURE_COLS as _DATASET_NON_FEATURE_COLS

TARGET_COL = "target"
# Same exclusions the real datasets use, so baselines score the features the
# model actually receives rather than a slightly different set.
NON_FEATURE_COLS = tuple(sorted(_DATASET_NON_FEATURE_COLS))

# Kept small deliberately. These are diagnostics, not candidate models -- a tuned
# tree that beat the network would not tell us anything an untuned one does not.
GBM_N_ESTIMATORS = 200
GBM_LEARNING_RATE = 0.05
RIDGE_ALPHA = 1.0


def select_feature_columns(df: pd.DataFrame, ignore_cols: tuple = NON_FEATURE_COLS) -> list:
    """Return the numeric feature columns of a preprocessed frame.

    Args:
        df: Preprocessed DataFrame.
        ignore_cols: Columns that are identifiers or the target, not features.

    Returns:
        Sorted list of numeric column names, excluding ``ignore_cols``.
    """
    numeric = df.select_dtypes(include=[np.number]).columns
    return sorted(c for c in numeric if c not in ignore_cols)


def score_predictions(y_true: np.ndarray, y_pred: np.ndarray) -> dict:
    """Score predictions on both magnitude and direction.

    Direction is scored against the majority-class rate rather than 50%: in a
    market that rises most periods, "always up" is a strong baseline and beating
    a coin flip means nothing.

    Args:
        y_true: Actual target values.
        y_pred: Predicted values.

    Returns:
        Dict with mse, r2, directional_accuracy, majority_baseline and
        edge_pp (directional accuracy minus the majority baseline, in points).
    """
    y_true = np.asarray(y_true, dtype=float)
    y_pred = np.asarray(y_pred, dtype=float)

    mse = float(np.mean((y_true - y_pred) ** 2))
    variance = float(np.var(y_true))
    r2 = 1.0 - mse / variance if variance > 0 else float("nan")

    true_up = y_true > 0
    pred_up = y_pred > 0
    accuracy = float(np.mean(true_up == pred_up))
    positive_rate = float(np.mean(true_up))
    majority = max(positive_rate, 1.0 - positive_rate)

    return {
        "mse": mse,
        "r2": r2,
        "directional_accuracy": accuracy,
        "majority_baseline": majority,
        "edge_pp": (accuracy - majority) * 100.0,
    }


def _fit_predict_mean(x_train: np.ndarray, y_train: np.ndarray, x_test: np.ndarray) -> np.ndarray:
    """Predict the training mean for every row -- the bar any model must clear."""
    return np.full(len(x_test), float(np.mean(y_train)))


def _fit_predict_ridge(x_train: np.ndarray, y_train: np.ndarray, x_test: np.ndarray) -> np.ndarray:
    """Fit a ridge regression; detects any linear signal in the features."""
    model = Ridge(alpha=RIDGE_ALPHA)
    model.fit(x_train, y_train)
    return model.predict(x_test)


def _fit_predict_gbm(x_train: np.ndarray, y_train: np.ndarray, x_test: np.ndarray) -> np.ndarray:
    """Fit a gradient-boosted tree; detects non-linear and interaction signal."""
    model = LGBMRegressor(
        n_estimators=GBM_N_ESTIMATORS,
        learning_rate=GBM_LEARNING_RATE,
        verbose=-1,
    )
    model.fit(x_train, y_train)
    return model.predict(x_test)


BASELINE_MODELS = {
    "mean": _fit_predict_mean,
    "ridge": _fit_predict_ridge,
    "gradient_boosting": _fit_predict_gbm,
}


def compare_baselines(
    train_df: pd.DataFrame,
    test_df: pd.DataFrame,
    target_col: str = TARGET_COL,
    ignore_cols: tuple = NON_FEATURE_COLS,
    models: Optional[dict] = None,
) -> pd.DataFrame:
    """Fit each baseline on ``train_df`` and score it on ``test_df``.

    Args:
        train_df: Preprocessed training frame, including the target column.
        test_df: Preprocessed test frame, including the target column.
        target_col: Name of the target column.
        ignore_cols: Columns that are identifiers or the target.
        models: Mapping of name -> fit_predict callable. Defaults to
            BASELINE_MODELS.

    Returns:
        DataFrame indexed by model name with the columns from score_predictions.

    Raises:
        ValueError: If either frame lacks the target column.
    """
    for name, frame in (("train_df", train_df), ("test_df", test_df)):
        if target_col not in frame.columns:
            raise ValueError(f"{name} has no '{target_col}' column")

    features = select_feature_columns(train_df, ignore_cols)
    features = [c for c in features if c in test_df.columns]
    x_train = train_df[features].fillna(0).to_numpy(dtype=np.float32)
    x_test = test_df[features].fillna(0).to_numpy(dtype=np.float32)
    y_train = train_df[target_col].to_numpy(dtype=float)
    y_test = test_df[target_col].to_numpy(dtype=float)

    _log.info(
        "Baselines on %d features, %d train rows, %d test rows",
        len(features), len(x_train), len(x_test),
    )

    results = {}
    for name, fit_predict in (models or BASELINE_MODELS).items():
        results[name] = score_predictions(y_test, fit_predict(x_train, y_train, x_test))
        _log.info("%-18s r2=%+.5f edge=%+.2fpp", name, results[name]["r2"], results[name]["edge_pp"])

    return pd.DataFrame(results).T


def load_embedding_features(
    organism_folder: str,
    news_ids: pd.Series,
    prefix: str = "emb_",
) -> pd.DataFrame:
    """Load per-row news embeddings as a wide frame of ``prefix``0..N columns.

    The embeddings never appear as columns in the saved frames -- HybridDataset
    joins them at __getitem__ time via each row's news id -- so a baseline run on
    the frames alone silently omits most of what the network saw. Rows whose id
    has no stored embedding get zeros, matching HybridDataset's behaviour.

    Args:
        organism_folder: Path to a saved organism version folder.
        news_ids: Per-row news id, aligned to the frame being widened.
        prefix: Column name prefix for the embedding dimensions.

    Returns:
        DataFrame of embedding columns indexed like ``news_ids``. Empty (zero
        columns) when the organism stored no embeddings.
    """
    import pickle

    with open(os.path.join(organism_folder, "knowledge.json")) as f:
        lookup = json.load(f).get("embedding_lookup") or {}
    if not lookup:
        return pd.DataFrame(index=news_ids.index)

    wanted = {i for i in news_ids.dropna().unique() if i in lookup}
    vectors = {}
    for news_id in wanted:
        with open(os.path.join(organism_folder, lookup[news_id]), "rb") as f:
            vectors[news_id] = np.asarray(pickle.load(f), dtype=np.float32)

    dim = len(next(iter(vectors.values()))) if vectors else 0
    if dim == 0:
        return pd.DataFrame(index=news_ids.index)

    zeros = np.zeros(dim, dtype=np.float32)
    matrix = np.vstack([vectors.get(i, zeros) for i in news_ids])
    _log.info(
        "Loaded %d unique embeddings (dim %d) for %d rows", len(vectors), dim, len(news_ids)
    )
    return pd.DataFrame(
        matrix, columns=[f"{prefix}{i}" for i in range(dim)], index=news_ids.index
    )


def load_organism_frames(organism_folder: str) -> tuple:
    """Load an organism's saved train and test frames.

    Avoids re-running the data pipeline: the organism's knowledge.json maps each
    state key to the file it was serialised to, so the frames the network
    actually trained on can be read straight back.

    Args:
        organism_folder: Path to a specific saved organism version folder.

    Returns:
        Tuple of (train_df, test_df).

    Raises:
        FileNotFoundError: If the folder has no knowledge.json.
        KeyError: If knowledge.json has no train_data/test_data entries.
    """
    knowledge_path = os.path.join(organism_folder, "knowledge.json")
    if not os.path.exists(knowledge_path):
        raise FileNotFoundError(f"No knowledge.json in {organism_folder}")

    with open(knowledge_path) as f:
        knowledge = json.load(f)

    frames = []
    for key in ("train_data", "test_data"):
        if key not in knowledge:
            raise KeyError(f"knowledge.json has no '{key}' entry")
        frames.append(pd.read_csv(os.path.join(organism_folder, knowledge[key])))
    return tuple(frames)
