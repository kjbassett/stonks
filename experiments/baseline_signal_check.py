"""Run the baseline comparison against the newest saved organism.

Reads the preprocessed frames straight out of the organism folder, so this needs
no database query and no re-run of the data pipeline.
"""

import glob
import logging
import os
import sys

_HERE = os.path.dirname(os.path.abspath(__file__))
sys.path.insert(0, _HERE)
from _common import use_project_root

use_project_root()


import pandas as pd

from src.ml_diagnostics.baselines import compare_baselines, load_organism_frames

ORGANISM_GLOB = "H:/organisms/residual_v2_verification/*/knowledge.json"

logging.basicConfig(level=logging.INFO, format="%(message)s")


def newest_organism_folder() -> str:
    """Return the most recently written organism version folder."""
    hits = sorted(glob.glob(ORGANISM_GLOB), key=os.path.getmtime, reverse=True)
    if not hits:
        raise FileNotFoundError(f"No saved organism matching {ORGANISM_GLOB}")
    return os.path.dirname(hits[0])


def main() -> None:
    folder = newest_organism_folder()
    print(f"organism: {folder}\n")

    train_df, test_df = load_organism_frames(folder)
    print(f"train rows: {len(train_df):,}   test rows: {len(test_df):,}")
    print(f"test target variance: {test_df['target'].var():.6f}")
    print(f"test positive rate  : {(test_df['target'] > 0).mean():.4f}\n")

    results = compare_baselines(train_df, test_df)
    pd.set_option("display.width", 140)
    print()
    print(results.to_string(float_format=lambda v: f"{v:+.5f}"))
    print()
    best_r2 = results["r2"].drop("mean", errors="ignore").max()
    print("VERDICT:", "signal present - investigate the deep pipeline"
          if best_r2 > 0.01 else "no learnable signal in these features at this horizon")


if __name__ == "__main__":
    main()
