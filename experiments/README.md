# Experiments

Exploratory scripts that answer a question once. They are **not** tests.

The distinction matters:

- `tests/` verifies the code still works. It must always pass, it runs in CI, and
  a failure means something is broken.
- `experiments/` measures whether an idea has merit. A "failing" result here is
  a finding, not a defect — most of these scripts exist to produce a negative
  result and settle a question.

Nothing in here is discovered by `unittest discover`, and nothing in here should
be named `*_test.py`.

## Running

All scripts expect the project venv and take no arguments:

```bash
venv/Scripts/python.exe experiments/cache_raw_frame.py
```

`cache_raw_frame.py` must run first — the others read the cached frame it writes
rather than re-querying the database, which turns a ~7 minute query into a
sub-second load. Re-run it whenever the feature set changes.

## What's here

| Script | Question it answered |
| --- | --- |
| `cache_raw_frame.py` | — (builds the cache the others use) |
| `baseline_signal_check.py` | Do the features predict the target at all? No: ridge and gradient boosting both score R² < 0 against a saved organism's frames. |
| `ablate_preprocessing.py` | Is a preprocessing step destroying signal? No: raw features score R² ≈ 0 before anything touches them. |
| `scale_free_features.py` | Do scale-free bar-shape features beat raw price levels? No: every variant lands within noise of zero. |

## Results

Findings are written up at the artifact linked in the project notes rather than
duplicated here — these scripts are the reproduction, not the record.
