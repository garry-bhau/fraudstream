"""The simulated cards and merchants. The same seed always builds the same world."""

from __future__ import annotations

from dataclasses import dataclass

import numpy as np
import numpy.typing as npt

from core.schemas import MERCHANT_CATEGORIES

HOME = "IN"
FOREIGN = ("US", "GB", "AE", "SG", "TH", "MY", "FR", "DE", "AU", "NP")
N_FAVOURITES = 8

# Per category: share of merchants, typical spend against the card's norm, share paid online.
_CATEGORY = {
    "grocery": (0.20, 0.8, 0.25),
    "fuel": (0.08, 1.2, 0.02),
    "restaurant": (0.18, 0.7, 0.30),
    "electronics": (0.07, 3.0, 0.60),
    "travel": (0.06, 4.0, 0.80),
    "fashion": (0.12, 1.5, 0.55),
    "utilities": (0.07, 1.3, 0.90),
    "entertainment": (0.07, 0.6, 0.70),
    "health": (0.06, 0.9, 0.20),
    "jewellery": (0.02, 6.0, 0.10),
    "gaming": (0.04, 0.4, 1.00),
    "cash": (0.03, 2.5, 0.00),
}
SPEND_FACTOR = np.array([_CATEGORY[c][1] for c in MERCHANT_CATEGORIES])
ONLINE_SHARE = np.array([_CATEGORY[c][2] for c in MERCHANT_CATEGORIES])
CASH = MERCHANT_CATEGORIES.index("cash")

IntArray = npt.NDArray[np.int64]
FloatArray = npt.NDArray[np.float64]


@dataclass(frozen=True)
class World:
    card_ids: npt.NDArray[np.str_]
    typical_spend: FloatArray  # rupees
    spend_spread: FloatArray
    activity: FloatArray  # share of all payments, sums to 1
    favourites: IntArray  # cards x N_FAVOURITES merchant indexes
    merchant_ids: npt.NDArray[np.str_]
    merchant_category: IntArray
    merchant_country: npt.NDArray[np.str_]
    domestic: IntArray
    abroad: dict[str, IntArray]
    online_friendly: IntArray  # domestic merchants that mostly sell online


def build_world(seed: int, n_cards: int, n_merchants: int = 5_000) -> World:
    rng = np.random.default_rng([seed, 1])
    # The first merchants cover every category at home and abroad, so no group is ever empty.
    n_categories = len(MERCHANT_CATEGORIES)
    fixed_country = np.repeat([HOME, *FOREIGN], n_categories)
    fixed_category = np.tile(np.arange(n_categories), len(FOREIGN) + 1)
    rest = n_merchants - len(fixed_country)
    if rest < 0:
        raise ValueError(f"need at least {len(fixed_country)} merchants")
    share = np.array([_CATEGORY[c][0] for c in MERCHANT_CATEGORIES])
    category = np.concatenate([fixed_category, rng.choice(n_categories, rest, p=share)])
    is_foreign = rng.random(rest) < 0.15
    country = np.concatenate(
        [fixed_country, np.where(is_foreign, rng.choice(FOREIGN, rest), HOME)]
    ).astype(str)
    domestic = np.flatnonzero(country == HOME)

    activity = rng.gamma(2.0, 1.0, n_cards) + 0.05
    return World(
        card_ids=np.array([f"card_{i:06d}" for i in range(n_cards)]),
        typical_spend=rng.lognormal(np.log(600), 0.7, n_cards),
        spend_spread=rng.uniform(0.5, 0.9, n_cards),
        activity=activity / activity.sum(),
        favourites=rng.choice(domestic, (n_cards, N_FAVOURITES)),
        merchant_ids=np.array([f"m_{i:05d}" for i in range(n_merchants)]),
        merchant_category=category.astype(np.int64),
        merchant_country=country,
        domestic=domestic,
        abroad={c: np.flatnonzero(country == c) for c in FOREIGN},
        online_friendly=domestic[ONLINE_SHARE[category[domestic]] >= 0.5],
    )
