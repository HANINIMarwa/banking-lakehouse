from datetime import date

import pandas as pd
import pytest

from src.churn_model import build_features

SCORING_DATE = date(2025, 10, 1)


def monthly(changes={}):
    """Client A drops to 2 transactions in September, client B is stable, client C has no activity."""
    rows = []
    for month in pd.date_range("2025-01-01", "2025-12-01", freq="MS"):
        for client, usual in [("A", 10), ("B", 10), ("C", 0)]:
            nb = 2 if (client, month.month) == ("A", 9) else usual
            nb = changes.get(month.month, nb)
            rows.append((client, month.date(), nb, nb * 100.0, month.date().replace(day=21) if nb else None))
    return pd.DataFrame(rows, columns=["client_id", "mois", "nb_tx", "total_mad", "derniere_tx"])


def test_features_of_each_client():
    f = build_features(monthly(), SCORING_DATE)
    assert list(f.index) == ["A", "B", "C"]
    assert (f.loc["A", "nb_tx_m1"], f.loc["A", "nb_tx_m2"], f.loc["A", "nb_tx_before"]) == (2, 10, 10)
    assert f.loc["A", "nb_tx_ratio_1m"] < f.loc["B", "nb_tx_ratio_1m"]
    assert f.loc["A", "days_inactive"] == 10
    assert not f.isna().any().any()


def test_months_from_the_scoring_date_do_not_change_the_features():
    changed = monthly({10: 999, 11: 999, 12: 999})
    pd.testing.assert_frame_equal(build_features(monthly(), SCORING_DATE), build_features(changed, SCORING_DATE))


def test_the_label_is_not_a_feature():
    with_label = monthly().assign(label=1)
    assert list(build_features(with_label, SCORING_DATE)) == list(build_features(monthly(), SCORING_DATE))


def test_too_little_history_is_refused():
    with pytest.raises(ValueError, match="9 months are needed"):
        build_features(monthly(), date(2025, 6, 1))
