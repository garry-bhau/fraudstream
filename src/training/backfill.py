"""Point-in-time features for history, and the card state history leaves behind.

Payments are replayed in time order through the same code the live system uses: compute
features from state, then add the payment to state. A payment can't see itself or the future.
"""

from __future__ import annotations

import argparse
from collections.abc import Iterable, Iterator
from pathlib import Path

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from core.features import FEATURE_NAMES, CardState, FeatureInput, compute_features, vectorize


def read_transactions(path: Path) -> pd.DataFrame:
    """History in replay order. Ties in time are broken by ID so every run agrees."""
    table = pq.read_table(path)
    frame: pd.DataFrame = table.drop_columns(["amount"]).to_pandas()
    paise = pa.compute.multiply(table["amount"], pa.scalar(100, pa.decimal128(3, 0)))
    frame["amount_minor"] = paise.cast(pa.int64()).to_numpy()
    frame["event_ms"] = table["event_time"].cast(pa.int64()).to_numpy()
    return frame.sort_values(["event_ms", "transaction_id"], ignore_index=True)


def feature_inputs(frame: pd.DataFrame) -> Iterator[tuple[str, FeatureInput]]:
    columns = [frame[name].tolist() for name in FeatureInput._fields]
    yield from zip(frame["card_id"].tolist(), map(FeatureInput, *columns), strict=True)


def replay(
    events: Iterable[tuple[str, FeatureInput]], states: dict[str, CardState]
) -> Iterator[list[float]]:
    """Yield each payment's features, updating `states` as it goes."""
    for card_id, x in events:
        state = states.get(card_id)
        if state is None:
            state = states[card_id] = CardState()
        yield vectorize(compute_features(state, x))
        state.apply(x)


def build_features(frame: pd.DataFrame) -> tuple[pd.DataFrame, dict[str, CardState]]:
    states: dict[str, CardState] = {}
    values = np.empty((len(frame), len(FEATURE_NAMES)), dtype=np.float32)
    for i, row in enumerate(replay(feature_inputs(frame), states)):
        values[i] = row
    features = pd.DataFrame(values, columns=list(FEATURE_NAMES))
    features.insert(0, "transaction_id", frame["transaction_id"])
    features.insert(1, "card_id", frame["card_id"])
    features.insert(2, "event_ms", frame["event_ms"])
    return features, states


def write_states(states: dict[str, CardState], path: Path) -> None:
    table = pa.table({"card_id": list(states), "state": [s.to_bytes() for s in states.values()]})
    pq.write_table(table, path)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--history", type=Path, default=Path("data/history"))
    parser.add_argument("--out", type=Path, default=Path("data/features"))
    args = parser.parse_args()
    features, states = build_features(read_transactions(args.history / "transactions.parquet"))
    args.out.mkdir(parents=True, exist_ok=True)
    features.to_parquet(args.out / "training_features.parquet", index=False)
    write_states(states, args.out / "card_states.parquet")
    print(f"wrote features for {len(features):,} payments and state for {len(states):,} cards")


if __name__ == "__main__":
    main()
