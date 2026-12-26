"""Compare the results of the first dataset with those of another seed."""
import pandas as pd

METRICS = ["precision", "recall", "pr_auc"]


def check_reproduced(name, expected, found, tolerance=1e-6):
    """Raise an error if a loaded model does not give the metrics saved when it was trained."""
    for metric in METRICS:
        if abs(expected[metric] - found[metric]) > tolerance:
            raise ValueError(f"{name}: {metric} is {found[metric]:.6f}, but MLflow has {expected[metric]:.6f}. "
                             "This is not the same model or not the same data.")


def compare_seeds(old, new):
    """One row per method and metric. old and new: {method: metrics}."""
    return pd.DataFrame([
        {"method": method, "metric": metric, "old_seed": old[method][metric],
         "new_seed": new[method][metric], "gap": new[method][metric] - old[method][metric]}
        for method in old for metric in METRICS])
