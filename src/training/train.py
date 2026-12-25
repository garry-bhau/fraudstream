"""Train the baseline and XGBoost, choose thresholds, and write the evaluation report.

Days 1-60 train the models, days 61-75 choose the tree count and thresholds, and days 76-90
are used once, to report results.
"""

from __future__ import annotations

import argparse
import hashlib
import json
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import numpy.typing as npt
import pandas as pd
import xgboost as xgb
from sklearn.compose import ColumnTransformer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import average_precision_score, roc_curve
from sklearn.pipeline import make_pipeline
from sklearn.preprocessing import FunctionTransformer, OneHotEncoder, StandardScaler

from core.features import FEATURE_NAMES
from core.model import METADATA_FILE, MODEL_FILE

DAY_MS = 86_400_000
TRAIN_DAYS, VALIDATION_DAYS = 60, 75
REVIEW_FPR = 0.01  # at most 1% of genuine validation payments are held or blocked
BLOCK_FPR = 0.001  # at most 0.1% are blocked outright
SEED = 42

Array = npt.NDArray[Any]

PARAMS = {
    "objective": "binary:logistic",
    "eval_metric": "aucpr",
    "tree_method": "hist",
    "learning_rate": 0.1,
    "max_depth": 6,
    "min_child_weight": 5,
    "subsample": 0.8,
    "colsample_bytree": 0.8,
    "seed": SEED,
}


@dataclass(frozen=True)
class Split:
    x: Array
    y: Array
    ids: pd.Series
    cards: Array  # integer code per card


def split_by_time(features: pd.DataFrame, labels: pd.DataFrame) -> dict[str, Split]:
    """Split on whole UTC days counted from the first day of history."""
    data = features.merge(labels[["transaction_id", "is_fraud"]], on="transaction_id", how="left")
    if data["is_fraud"].isna().any():
        raise ValueError("some payments have no label")
    day = data["event_ms"] // DAY_MS
    day = day - day.min()
    cards = pd.factorize(data["card_id"])[0]
    masks = {
        "train": day < TRAIN_DAYS,
        "validation": (day >= TRAIN_DAYS) & (day < VALIDATION_DAYS),
        "test": day >= VALIDATION_DAYS,
    }
    return {
        name: Split(
            data.loc[mask, list(FEATURE_NAMES)].to_numpy(np.float32),
            data.loc[mask, "is_fraud"].to_numpy(bool),
            data.loc[mask, "transaction_id"].reset_index(drop=True),
            cards[mask],
        )
        for name, mask in masks.items()
    }


def train_baseline(train: Split) -> Any:
    """Logistic regression with the transforms it needs to be a fair comparison."""
    hour = FEATURE_NAMES.index("hour_of_day")
    skewed = [
        i
        for i, name in enumerate(FEATURE_NAMES)
        if name.startswith(("count_", "amount_", "distinct_", "minutes_"))
    ]
    model = make_pipeline(
        ColumnTransformer(
            [
                ("log", make_pipeline(FunctionTransformer(np.log1p), StandardScaler()), skewed),
                ("hour", OneHotEncoder(handle_unknown="ignore"), [hour]),
            ],
            remainder="passthrough",
        ),
        LogisticRegression(max_iter=1000),
    )
    return model.fit(train.x, train.y)


def train_xgboost(train: Split, validation: Split) -> Any:
    names = list(FEATURE_NAMES)
    booster = xgb.train(
        PARAMS,
        xgb.DMatrix(train.x, train.y, feature_names=names),
        num_boost_round=500,
        evals=[(xgb.DMatrix(validation.x, validation.y, feature_names=names), "validation")],
        early_stopping_rounds=30,
        verbose_eval=False,
    )
    # Keep only the best trees, so serving can't score with the overfitted ones.
    return booster[: booster.best_iteration + 1]


def recall_at_fpr(y: Array, score: Array, max_fpr: float) -> float:
    fpr, tpr, _ = roc_curve(y, score)
    return float(tpr[fpr <= max_fpr].max())


def threshold_at_fpr(y: Array, score: Array, max_fpr: float) -> float:
    """The lowest threshold that keeps the false-positive rate within max_fpr."""
    fpr, _, thresholds = roc_curve(y, score, drop_intermediate=False)
    allowed = thresholds[(fpr <= max_fpr) & np.isfinite(thresholds)]
    if not len(allowed):
        raise ValueError("no threshold meets the false-positive limit")
    return float(allowed.min())


def bootstrap_gain(test: Split, baseline: Array, model: Array, rounds: int = 200) -> list[float]:
    """95% interval for the PR-AUC gain over the baseline.

    Resamples whole cards. Fraud comes in bursts on one card, so treating payments as
    independent would make the interval look more certain than it is.
    """
    rng = np.random.default_rng(SEED)
    n_cards = int(test.cards.max()) + 1
    gains = []
    for _ in range(rounds):
        weight = np.bincount(rng.integers(0, n_cards, n_cards), minlength=n_cards)[test.cards]
        ap = [average_precision_score(test.y, s, sample_weight=weight) for s in (baseline, model)]
        gains.append(ap[1] - ap[0])
    return [float(v) for v in np.percentile(gains, [2.5, 97.5])]


def evaluate(
    splits: dict[str, Split],
    scores: dict[str, dict[str, Array]],
    review: float,
    block: float,
    scenarios: pd.DataFrame,
) -> dict[str, Any]:
    test = splits["test"]
    y, score = test.y, scores["xgboost"]["test"]
    flagged, blocked = score >= review, score >= block
    frame = pd.DataFrame({"transaction_id": test.ids, "flagged": flagged, "blocked": blocked})
    groups = frame.merge(scenarios, on="transaction_id").groupby("scenario")
    by_scenario = groups.agg(
        payments=("flagged", "size"), flagged=("flagged", "mean"), blocked=("blocked", "mean")
    )
    fraud_names = set(scenarios.loc[scenarios.transaction_id.isin(test.ids[y]), "scenario"])
    return {
        "splits": {
            name: {"payments": len(s.y), "fraud": int(s.y.sum())} for name, s in splits.items()
        },
        "models": {
            name: {
                "pr_auc": float(average_precision_score(y, s["test"])),
                "recall_at_1pct_fpr": recall_at_fpr(y, s["test"], 0.01),
            }
            for name, s in scores.items()
        },
        "pr_auc_gain_95ci": bootstrap_gain(test, scores["baseline"]["test"], score),
        "decisions": {
            "false_positive_rate_flagged": float(flagged[~y].mean()),
            "false_positive_rate_blocked": float(blocked[~y].mean()),
            "recall_flagged": float(flagged[y].mean()),
            "recall_blocked": float(blocked[y].mean()),
            "precision_blocked": float(y[blocked].mean()) if blocked.any() else None,
        },
        "by_scenario": {
            str(name): {
                "is_fraud": name in fraud_names,
                "payments": int(row.payments),
                "flagged": float(row.flagged),
                "blocked": float(row.blocked),
            }
            for name, row in by_scenario.iterrows()
        },
    }


def render_report(metadata: dict[str, Any], results: dict[str, Any], importance: Any) -> str:
    models, decisions = results["models"], results["decisions"]
    low, high = results["pr_auc_gain_95ci"]
    beats = "beats" if low > 0 else "does not clearly beat"
    lines = [
        "# Model evaluation",
        "",
        "_Generated by `make train`. Do not edit by hand._",
        "",
        "> **All data is synthetic.** These scores show how well the model finds the fraud",
        "> patterns planted by the generator. They say nothing about real card fraud.",
        "",
        f"Model version: `{metadata['model_version']}` ({metadata['trees']} trees)",
        "",
        "## Data",
        "",
        "| Split | Days | Payments | Fraud |",
        "|---|---|---|---|",
    ]
    days = {"train": "1-60", "validation": "61-75", "test": "76-90"}
    for name, s in results["splits"].items():
        share = s["fraud"] / s["payments"]
        lines.append(
            f"| {name} | {days[name]} | {s['payments']:,} | {s['fraud']:,} ({share:.2%}) |"
        )
    lines += [
        "",
        "## Test results",
        "",
        "| Model | PR-AUC | Recall at 1% false-positive rate |",
        "|---|---|---|",
        f"| Logistic regression | {models['baseline']['pr_auc']:.3f} "
        f"| {models['baseline']['recall_at_1pct_fpr']:.1%} |",
        f"| XGBoost | {models['xgboost']['pr_auc']:.3f} "
        f"| {models['xgboost']['recall_at_1pct_fpr']:.1%} |",
        "",
        f"XGBoost {beats} the baseline: the PR-AUC gain has a 95% interval of "
        f"{low:+.3f} to {high:+.3f} (bootstrap over cards).",
        "",
        "## Decisions on the test period",
        "",
        "Thresholds were chosen on validation data only.",
        "",
        "| | Review or block | Block only |",
        "|---|---|---|",
        f"| Threshold | {metadata['review_threshold']:.4f} | {metadata['block_threshold']:.4f} |",
        f"| Allowed false-positive rate (validation) | {REVIEW_FPR:.1%} | {BLOCK_FPR:.1%} |",
        f"| Actual false-positive rate (test) | {decisions['false_positive_rate_flagged']:.2%} "
        f"| {decisions['false_positive_rate_blocked']:.2%} |",
        f"| Fraud caught (test) | {decisions['recall_flagged']:.1%} "
        f"| {decisions['recall_blocked']:.1%} |",
        "",
        "## By pattern",
        "",
        "Fraud should be flagged. Innocent look-alikes should not.",
        "",
        "| Pattern | Kind | Payments | Flagged | Blocked |",
        "|---|---|---|---|---|",
    ]
    rows = sorted(results["by_scenario"].items(), key=lambda kv: (not kv[1]["is_fraud"], kv[0]))
    for name, r in rows:
        kind = "fraud" if r["is_fraud"] else "genuine"
        lines.append(
            f"| {name.replace('_', ' ')} | {kind} | {r['payments']:,} "
            f"| {r['flagged']:.1%} | {r['blocked']:.1%} |"
        )
    lines += ["", "## Most useful features", "", "| Feature | Share of gain |", "|---|---|"]
    lines += [f"| {name} | {share:.1%} |" for name, share in importance[:10]]
    return "\n".join(lines) + "\n"


def run(history: Path, features_dir: Path, out: Path, report: Path) -> dict[str, Any]:
    features = pd.read_parquet(features_dir / "training_features.parquet")
    labels = pd.read_parquet(history / "labels.parquet")
    scenarios = pd.read_parquet(history / "scenarios.parquet")
    splits = split_by_time(features, labels)
    del features

    baseline = train_baseline(splits["train"])
    booster = train_xgboost(splits["train"], splits["validation"])
    held_out = ("validation", "test")
    scores = {
        "baseline": {s: baseline.predict_proba(splits[s].x)[:, 1] for s in held_out},
        "xgboost": {s: booster.inplace_predict(splits[s].x).astype(float) for s in held_out},
    }
    y_val, val_score = splits["validation"].y, scores["xgboost"]["validation"]
    review = threshold_at_fpr(y_val, val_score, REVIEW_FPR)
    block = threshold_at_fpr(y_val, val_score, BLOCK_FPR)

    out.mkdir(parents=True, exist_ok=True)
    booster.save_model(out / MODEL_FILE)
    content = (out / MODEL_FILE).read_bytes() + f"{review!r}{block!r}".encode()
    metadata = {
        # Derived from the content, so the same model always has the same version.
        "model_version": f"xgb-{hashlib.sha256(content).hexdigest()[:12]}",
        "trees": booster.num_boosted_rounds(),
        "review_threshold": review,
        "block_threshold": block,
        "features": list(FEATURE_NAMES),
        "params": PARAMS,
        "data": "synthetic",
    }
    results = evaluate(splits, scores, review, block, scenarios)
    (out / METADATA_FILE).write_text(json.dumps({**metadata, "test_results": results}, indent=2))
    gain = booster.get_score(importance_type="total_gain")
    importance = sorted(((k, v / sum(gain.values())) for k, v in gain.items()), key=lambda i: -i[1])
    report.parent.mkdir(parents=True, exist_ok=True)
    report.write_text(render_report(metadata, results, importance))
    return results


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", type=Path, default=Path("data/history"))
    parser.add_argument("--features", type=Path, default=Path("data/features"))
    parser.add_argument("--out", type=Path, default=Path("artifacts/model"))
    parser.add_argument("--report", type=Path, default=Path("docs/results/model_report.md"))
    args = parser.parse_args()
    results = run(args.history, args.features, args.out, args.report)
    for name, m in results["models"].items():
        print(f"{name}: PR-AUC {m['pr_auc']:.3f}, recall at 1% FPR {m['recall_at_1pct_fpr']:.1%}")
    print(f"model: {args.out}\nreport: {args.report}")


if __name__ == "__main__":
    main()
