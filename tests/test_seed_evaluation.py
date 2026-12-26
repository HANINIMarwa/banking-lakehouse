import pytest

from src.seed_evaluation import check_reproduced, compare_seeds

OLD = {"rule": {"precision": 0.4, "recall": 0.5, "pr_auc": 0.3, "flagged": 10}}


def test_gap_is_new_minus_old():
    new = {"rule": {"precision": 0.3, "recall": 0.6, "pr_auc": 0.3, "flagged": 12}}
    table = compare_seeds(OLD, new).set_index("metric")
    assert table["gap"].round(6).to_dict() == {"precision": -0.1, "recall": 0.1, "pr_auc": 0.0}
    assert (table.loc["recall", "old_seed"], table.loc["recall", "new_seed"]) == (0.5, 0.6)


def test_a_different_model_is_refused():
    check_reproduced("rule", OLD["rule"], OLD["rule"])
    with pytest.raises(ValueError, match="rule: recall is 0.510000, but MLflow has 0.500000"):
        check_reproduced("rule", OLD["rule"], {**OLD["rule"], "recall": 0.51})
