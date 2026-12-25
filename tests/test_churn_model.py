import numpy as np
import pandas as pd
import pytest

from src.churn_model import (build_models, choose_threshold, evaluate, make_labels, pr_auc_gain,
                             rule_v2, split_clients, verdict)

CLIENTS = pd.Index([f"CL{i:04d}" for i in range(400)])
LABELS = make_labels(CLIENTS, CLIENTS[::10])


def test_labels_come_from_the_list():
    assert LABELS.sum() == 40
    assert LABELS["CL0010"] == 1 and LABELS["CL0011"] == 0


def test_no_client_is_in_both_train_and_test():
    train, test = split_clients(LABELS)
    assert set(train).isdisjoint(test)
    assert set(train) | set(test) == set(CLIENTS)
    assert (len(test), LABELS[test].sum()) == (120, 12)


def test_split_does_not_depend_on_the_row_order():
    shuffled = LABELS.sample(frac=1, random_state=3)
    assert list(split_clients(shuffled)[1]) == list(split_clients(LABELS)[1])


def test_metrics():
    m = evaluate(pd.Series([1, 1, 0, 0]), [1, 0, 1, 0], [0.9, 0.8, 0.7, 0.1])
    assert (m["precision"], m["recall"], m["pr_auc"]) == (0.5, 0.5, 1.0)
    assert (m["flagged"], m["true_positives"]) == (2, 1)


def test_rule_ranks_the_biggest_drop_first_and_small_clients_last():
    risk = pd.DataFrame({"client_id": ["A", "B", "C", "D"], "base": [10, 10, 2, 0],
                         "var_1m": [-0.8, 0.5, -1.0, None], "niveau": ["eleve", "faible", "faible", "faible"]})
    flagged, score = rule_v2(risk, ["B", "A", "C", "D"])
    assert list(flagged) == [0, 1, 0, 0]
    assert score["A"] > score["B"] > score["C"] == score["D"]


@pytest.mark.parametrize("name", list(build_models()))
def test_models_find_an_obvious_signal(name):
    x = pd.DataFrame({"ratio": 1 - 0.8 * LABELS + np.random.default_rng(0).normal(0, 0.05, 400)})
    train, test = split_clients(LABELS)
    model = build_models()[name]
    threshold = choose_threshold(model, x.loc[train], LABELS[train])
    probability = model.fit(x.loc[train], LABELS[train]).predict_proba(x.loc[test])[:, 1]
    metrics = evaluate(LABELS[test], (probability >= threshold).astype(int), probability)
    assert min(metrics["precision"], metrics["recall"], metrics["pr_auc"]) > 0.9


def test_same_score_is_not_a_win():
    score = np.random.default_rng(0).random(400)
    assert pr_auc_gain(LABELS, score, score) == (0.0, 0.0)
    assert "does NOT clearly beat" in verdict("model", 0.0, 0.0)


def test_verdict_says_when_the_model_loses():
    assert "does NOT beat" in verdict("model", -0.2, -0.1)
    assert "model beats" in verdict("model", 0.1, 0.2)
