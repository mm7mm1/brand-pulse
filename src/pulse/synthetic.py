"""Deterministic synthetic pageviews, for CI, scenario tests and benchmarks.

Every (article, day) gets the same value whatever window it is fetched in, so an
incremental build and a full rebuild see identical input - the property the
reconciliation tests depend on. Nothing here touches the network.
"""

from __future__ import annotations

import csv
import math
import random
from collections.abc import Callable
from datetime import date, timedelta
from pathlib import Path

from pulse.config import Brand

CATEGORIES = ("sportswear", "streaming", "ai_assistants")

# (article, day, views) -> views; lets a test restate or correct chosen days
Adjust = Callable[[str, date, int], int]


class SyntheticClient:
    """Drop-in for WikiClient.daily_views: weekly seasonality, noise and rare spikes."""

    def __init__(self, seed: int = 0, adjust: Adjust | None = None):
        self.seed = seed
        self.adjust = adjust

    def views(self, article: str, day: date) -> int:
        base = random.Random(f"{self.seed}:{article}").randint(500, 20_000)
        rng = random.Random(f"{self.seed}:{article}:{day.isoformat()}")
        weekly = 1 + 0.15 * math.sin(2 * math.pi * day.toordinal() / 7)
        value = base * weekly * rng.uniform(0.9, 1.1)
        if rng.random() < 0.01:
            value *= 6  # a buzz day
        views = int(value)
        return self.adjust(article, day, views) if self.adjust else views

    def daily_views(self, project: str, article: str, start: date, end: date) -> list[dict]:
        days = (end - start).days + 1
        return [
            {
                "timestamp": f"{start + timedelta(days=i):%Y%m%d}00",
                "views": self.views(article, start + timedelta(days=i)),
            }
            for i in range(days)
        ]


def synthetic_brands(count: int) -> list[Brand]:
    """`count` brands spread over the registry's categories, for scaling experiments."""
    return [
        Brand(
            brand_id=f"brand_{i:05d}",
            brand_name=f"Brand {i}",
            category=CATEGORIES[i % len(CATEGORIES)],
            wiki_project="en.wikipedia",
            articles=f"Synthetic_brand_{i}",
        )
        for i in range(count)
    ]


def write_registry(brands: list[Brand], path: Path) -> None:
    """The registry CSV in the seed's format, so dbt and ingestion read the same brands."""
    with open(path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(
            ["brand_id", "brand_name", "category", "wiki_project", "articles", "is_active"]
        )
        for b in brands:
            writer.writerow(
                [b.brand_id, b.brand_name, b.category, b.wiki_project, b.articles, "true"]
            )
