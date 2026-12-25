"""Churn models compared with the v2 rule on the same test clients.

One row per client. The hidden list of droppers is the label, never a feature.
"""
import numpy as np
import pandas as pd
from sklearn.ensemble import GradientBoostingClassifier
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, precision_recall_curve, precision_score, recall_score
from sklearn.model_selection import StratifiedKFold, cross_val_predict, train_test_split
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import StandardScaler

SEED = 42
TEST_SHARE = 0.3
MONTHS_USED = 9


def build_features(monthly, scoring_date):
    """Features of each client, computed only from the months before scoring_date.

    monthly: one row per client and month (client_id, mois, nb_tx, total_mad, derniere_tx).
    """
    start = pd.Timestamp(scoring_date)
    past = monthly.assign(mois=pd.to_datetime(monthly["mois"]),
                          derniere_tx=pd.to_datetime(monthly["derniere_tx"]))
    past = past[past["mois"] < start]
    age = (start.year - past["mois"].dt.year) * 12 + start.month - past["mois"].dt.month   # 1 = last month
    past = past.assign(age=age)[age <= MONTHS_USED]

    nb = past.pivot(index="client_id", columns="age", values="nb_tx").astype(float)
    mad = past.pivot(index="client_id", columns="age", values="total_mad").astype(float)
    missing = set(range(1, MONTHS_USED + 1)) - set(nb.columns)
    if missing:
        raise ValueError(f"{MONTHS_USED} months are needed before {start.date()}, {len(missing)} are missing")

    features = pd.DataFrame(index=nb.index)
    for m in range(1, 7):
        features[f"nb_tx_m{m}"] = nb[m]
    features["nb_tx_before"] = nb[[4, 5, 6, 7, 8, 9]].mean(axis=1)
    # + 1 avoids a division by zero for the clients without activity
    features["nb_tx_ratio_1m"] = nb[1] / (features["nb_tx_before"] + 1)
    features["nb_tx_ratio_3m"] = nb[[1, 2, 3]].mean(axis=1) / (features["nb_tx_before"] + 1)
    features["mad_ratio_1m"] = mad[1] / (mad[[4, 5, 6, 7, 8, 9]].mean(axis=1) + 1)
    days = (start - past.groupby("client_id")["derniere_tx"].max()).dt.days
    features["days_inactive"] = days.fillna(MONTHS_USED * 31).astype(float)   # no transaction at all
    return features.sort_index()


def make_labels(client_ids, droppers):
    """1 if the client is in the hidden list, else 0."""
    return pd.Series(client_ids.isin(set(droppers)).astype(int), index=client_ids, name="label")


def split_clients(labels):
    """Return (train clients, test clients), with the same share of droppers in both."""
    ordered = labels.sort_index()   # the split must not depend on the row order
    train, test = train_test_split(ordered.index.to_numpy(dtype=object), test_size=TEST_SHARE,
                                   random_state=SEED, stratify=ordered.to_numpy())
    return sorted(train), sorted(test)


def evaluate(labels, flagged, score):
    """Metrics of one method. score is only used to rank the clients (PR-AUC)."""
    return {
        "precision": float(precision_score(labels, flagged, zero_division=0)),
        "recall": float(recall_score(labels, flagged)),
        "pr_auc": float(average_precision_score(labels, score)),
        "flagged": int(sum(flagged)),
        "true_positives": int((labels.to_numpy() * pd.Series(flagged).to_numpy()).sum()),
    }


def rule_v2(risk_v2, clients):
    """Return (flagged, score) of the v2 rule: the bigger the drop, the higher the score.

    Clients below 3 transactions per month are never flagged by v2, so they are ranked last.
    """
    risk = risk_v2.set_index("client_id").loc[clients]
    score = (-risk["var_1m"].astype(float)).where(risk["base"].astype(float) >= 3)
    return (risk["niveau"] == "eleve").astype(int), score.fillna(score.min() - 1)


def build_models():
    """The models to compare, from the simplest to the most complex."""
    return {
        "logistic_regression": make_pipeline(StandardScaler(), LogisticRegression(max_iter=1000)),
        "gradient_boosting": GradientBoostingClassifier(
            n_estimators=150, learning_rate=0.05, max_depth=3, subsample=0.8, random_state=SEED),
    }


def choose_threshold(model, x_train, y_train):
    """Probability with the best F1 in cross-validation. The test clients are not used."""
    folds = StratifiedKFold(n_splits=5, shuffle=True, random_state=SEED)
    probability = cross_val_predict(model, x_train, y_train, cv=folds, method="predict_proba")[:, 1]
    precision, recall, thresholds = precision_recall_curve(y_train, probability)
    f1 = 2 * precision * recall / (precision + recall + 1e-12)
    return float(thresholds[f1[:-1].argmax()])


def pr_auc_gain(labels, score, rule_score, draws=1000):
    """95 % interval of PR-AUC(model) - PR-AUC(rule), by drawing the test clients again."""
    y, a, b = (np.asarray(v, dtype=float) for v in (labels, score, rule_score))
    rng = np.random.default_rng(SEED)
    gains = []
    for _ in range(draws):
        i = rng.integers(0, len(y), len(y))
        if y[i].any():
            gains.append(average_precision_score(y[i], a[i]) - average_precision_score(y[i], b[i]))
    low, high = np.percentile(gains, [2.5, 97.5])
    return float(low), float(high)


def verdict(name, low, high):
    """Say in one sentence if the model beats the v2 rule on the test clients."""
    interval = f"PR-AUC gain between {low:+.3f} and {high:+.3f}"
    if low > 0:
        return f"{name} beats the v2 rule ({interval})."
    if high < 0:
        return f"{name} does NOT beat the v2 rule, it is worse ({interval})."
    return f"{name} does NOT clearly beat the v2 rule ({interval})."
