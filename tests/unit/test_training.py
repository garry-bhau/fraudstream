import json

import numpy as np
import pandas as pd
import pytest

from conftest import feature_input
from core.features import CardState, compute_features
from core.model import FraudModel
from core.schemas import Decision
from generator.history import HistoryConfig, write_history
from training import backfill, train


@pytest.fixture(scope="module")
def trained(tmp_path_factory):
    root = tmp_path_factory.mktemp("train")
    cfg = HistoryConfig(seed=5, n_cards=300, n_payments=60_000, fraud_rate=0.02)
    write_history(cfg, root / "history")
    frame = backfill.read_transactions(root / "history" / "transactions.parquet")
    features, states = backfill.build_features(frame)
    (root / "features").mkdir()
    features.to_parquet(root / "features" / "training_features.parquet")
    backfill.write_states(states, root / "features" / "card_states.parquet")
    results = train.run(root / "history", root / "features", root / "model", root / "report.md")
    return root, features, results


def test_split_uses_the_planned_days(trained):
    root, features, _ = trained
    labels = pd.read_parquet(root / "history" / "labels.parquet")
    splits = train.split_by_time(features, labels)
    day = dict(zip(features.transaction_id, features.event_ms // train.DAY_MS, strict=True))
    first = min(day.values())
    days = {name: {day[i] - first + 1 for i in s.ids} for name, s in splits.items()}
    assert (min(days["train"]), max(days["train"])) == (1, 60)
    assert (min(days["validation"]), max(days["validation"])) == (61, 75)
    assert (min(days["test"]), max(days["test"])) == (76, 90)
    assert sum(len(s.y) for s in splits.values()) == len(features)


def test_missing_labels_are_an_error(trained):
    root, features, _ = trained
    labels = pd.read_parquet(root / "history" / "labels.parquet")
    with pytest.raises(ValueError, match="no label"):
        train.split_by_time(features, labels.iloc[1:])


def test_threshold_respects_the_false_positive_limit():
    rng = np.random.default_rng(1)
    y = rng.random(5000) < 0.1
    score = np.round(np.clip(rng.normal(0.3 + 0.3 * y, 0.15), 0, 1), 2)  # many ties
    for limit in (0.05, 0.01):
        threshold = train.threshold_at_fpr(y, score, limit)
        assert (score[~y] >= threshold).mean() <= limit
        lower = score[score < threshold].max()
        assert (score[~y] >= lower).mean() > limit
    with pytest.raises(ValueError, match="no threshold"):
        train.threshold_at_fpr(np.array([False, True]), np.array([0.9, 0.1]), 0.5)


def test_test_period_cannot_influence_the_model(trained, tmp_path):
    """Scrambling every test label changes the report but not the model or thresholds."""
    root, features, _ = trained
    labels = pd.read_parquet(root / "history" / "labels.parquet")
    day = features.event_ms // train.DAY_MS
    is_test = set(features.transaction_id[day - day.min() >= train.VALIDATION_DAYS])
    mask = labels.transaction_id.isin(is_test).to_numpy()
    labels.loc[mask, "is_fraud"] = labels.loc[mask, "is_fraud"].to_numpy()[::-1]
    history = tmp_path / "history"
    history.mkdir()
    labels.to_parquet(history / "labels.parquet")
    (history / "scenarios.parquet").symlink_to(root / "history" / "scenarios.parquet")
    train.run(history, root / "features", tmp_path / "model", tmp_path / "report.md")
    old, new = (json.loads((p / "model" / "metadata.json").read_text()) for p in (root, tmp_path))
    assert old["model_version"] == new["model_version"]
    assert old["test_results"] != new["test_results"]


def test_report_is_generated_and_says_data_is_synthetic(trained):
    root, _, results = trained
    report = (root / "report.md").read_text()
    assert "All data is synthetic" in report
    assert f"{results['models']['xgboost']['pr_auc']:.3f}" in report
    assert "card testing" in report


def test_saved_model_loads_and_decides(trained):
    root, _, _ = trained
    model = FraudModel.load(root / "model")
    quiet = model.score(compute_features(CardState(), feature_input()))
    assert quiet.decision is Decision.APPROVE
    assert quiet.reasons == []

    state = CardState()
    for i in range(40):
        state.apply(feature_input(1000 + i, minute=-60 * 24 * (i + 2), amount_minor=50_000))
    for i in range(12):
        state.apply(feature_input(i, minute=-3 + i / 5, amount_minor=500, merchant_id="g"))
    attack = feature_input(99, amount_minor=700, channel="online", merchant_category="gaming")
    scored = model.score(compute_features(state, attack))
    assert scored.decision is not Decision.APPROVE
    assert 1 <= len(scored.reasons) <= 3
    assert scored.fraud_score > quiet.fraud_score


def test_thresholds_map_to_decisions(trained):
    model = FraudModel.load(trained[0] / "model")
    assert model.decide(model.block_threshold) is Decision.BLOCK
    assert model.decide(model.review_threshold) is Decision.REVIEW
    assert model.decide(model.review_threshold - 1e-6) is Decision.APPROVE


@pytest.mark.parametrize(
    ("change", "message"),
    [
        ({"features": ["something_else"]}, "different features"),
        ({"review_threshold": 0.9, "block_threshold": 0.1}, "invalid thresholds"),
    ],
)
def test_model_that_does_not_match_the_code_is_refused(trained, tmp_path, change, message):
    source = trained[0] / "model"
    metadata = json.loads((source / "metadata.json").read_text()) | change
    (tmp_path / "metadata.json").write_text(json.dumps(metadata))
    (tmp_path / "model.json").write_bytes((source / "model.json").read_bytes())
    with pytest.raises(ValueError, match=message):
        FraudModel.load(tmp_path)
