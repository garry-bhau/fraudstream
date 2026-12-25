"""The packaged model: a booster, its thresholds and its version."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import numpy as np
import xgboost as xgb

from core.features import FEATURE_NAMES, vectorize
from core.schemas import Decision

MODEL_FILE = "model.json"
METADATA_FILE = "metadata.json"

# What an analyst reads. Features that share a meaning share a reason.
REASONS = {
    "count_10m": "many_payments_10m",
    "count_1h": "many_payments_1h",
    "count_24h": "many_payments_24h",
    "amount_10m": "spend_10m",
    "amount_1h": "spend_1h",
    "amount_24h": "spend_24h",
    "distinct_merchants_1h": "many_merchants_1h",
    "amount_vs_avg": "amount_unusual_for_card",
    "minutes_since_prev": "time_since_previous_payment",
    "is_new_country": "new_country",
    "hour_of_day": "time_of_day",
}


def reason_for(feature: str) -> str:
    return REASONS.get(feature, feature.split("_", 1)[0])


@dataclass(frozen=True)
class Scored:
    fraud_score: float
    decision: Decision
    reasons: list[str]


@dataclass(frozen=True)
class FraudModel:
    booster: Any
    version: str
    review_threshold: float
    block_threshold: float
    metadata: dict[str, Any]

    @classmethod
    def load(cls, folder: Path) -> FraudModel:
        metadata = json.loads((folder / METADATA_FILE).read_text())
        if metadata["features"] != list(FEATURE_NAMES):
            raise ValueError("model was trained with different features from this code")
        review, block = metadata["review_threshold"], metadata["block_threshold"]
        if not 0 < review <= block <= 1:
            raise ValueError(f"invalid thresholds: review={review}, block={block}")
        booster = xgb.Booster(params={"nthread": 1})
        booster.load_model(folder / MODEL_FILE)
        return cls(booster, metadata["model_version"], review, block, metadata)

    def decide(self, score: float) -> Decision:
        if score >= self.block_threshold:
            return Decision.BLOCK
        if score >= self.review_threshold:
            return Decision.REVIEW
        return Decision.APPROVE

    def score(self, features: dict[str, float]) -> Scored:
        row = np.array([vectorize(features)], dtype=np.float32)
        score = float(self.booster.inplace_predict(row)[0])
        if not math.isfinite(score):
            raise ValueError("model returned a non-finite score")
        decision = self.decide(score)
        reasons = [] if decision is Decision.APPROVE else self._reasons(row)
        return Scored(score, decision, reasons)

    def _reasons(self, row: Any, limit: int = 3) -> list[str]:
        """The features that pushed this score up most (SHAP values)."""
        matrix = xgb.DMatrix(row, feature_names=list(FEATURE_NAMES), nthread=1)
        contributions = self.booster.predict(matrix, pred_contribs=True)[0][:-1]
        names = [
            reason_for(FEATURE_NAMES[i])
            for i in np.argsort(-contributions, kind="stable")
            if contributions[i] > 0
        ]
        return list(dict.fromkeys(names))[:limit]
