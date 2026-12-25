"""Settings, read from environment variables."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from core.names import TOPIC_SCORED


@dataclass(frozen=True)
class Settings:
    project: str
    model_dir: Path
    topic: str = TOPIC_SCORED
    # A slow dependency must not hold the customer at the till, so timeouts are short.
    store_timeout_s: float = 0.4
    store_attempts: int = 2
    publish_timeout_s: float = 2.0

    @classmethod
    def from_env(cls) -> Settings:
        env = os.environ
        return cls(
            project=env["GOOGLE_CLOUD_PROJECT"],
            model_dir=Path(env.get("MODEL_DIR", "artifacts/model")),
            topic=env.get("SCORED_TOPIC", cls.topic),
            store_timeout_s=float(env.get("STORE_TIMEOUT_S", cls.store_timeout_s)),
            store_attempts=int(env.get("STORE_ATTEMPTS", cls.store_attempts)),
            publish_timeout_s=float(env.get("PUBLISH_TIMEOUT_S", cls.publish_timeout_s)),
        )
