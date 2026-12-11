"""Central configuration, loaded from environment variables / a local `.env` file.

Every secret and tunable lives here so no credentials are ever hard-coded in
source files. Copy `.env.example` to `.env` and fill in your own values.
"""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from pathlib import Path

from dotenv import load_dotenv

PROJECT_ROOT = Path(__file__).resolve().parent.parent
load_dotenv(PROJECT_ROOT / ".env")


def _env(name: str, default: str | None = None, *, required: bool = False) -> str:
    value = os.getenv(name, default)
    if required and not value:
        raise RuntimeError(
            f"Missing required environment variable {name!r}. "
            "Copy .env.example to .env and fill it in."
        )
    return value or ""


def _csv(name: str, default: str) -> list[str]:
    return [item.strip() for item in _env(name, default).split(",") if item.strip()]


@dataclass(frozen=True)
class RedditConfig:
    client_id: str = field(default_factory=lambda: _env("REDDIT_CLIENT_ID", required=True))
    client_secret: str = field(default_factory=lambda: _env("REDDIT_CLIENT_SECRET", required=True))
    user_agent: str = field(
        default_factory=lambda: _env("REDDIT_USER_AGENT", "reddit-kafka-elk/1.0")
    )
    subreddits: list[str] = field(default_factory=lambda: _csv("REDDIT_SUBREDDITS", "technology"))


@dataclass(frozen=True)
class KafkaConfig:
    bootstrap_servers: str = field(
        default_factory=lambda: _env("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
    )
    comments_topic: str = field(
        default_factory=lambda: _env("KAFKA_COMMENTS_TOPIC", "reddit-comments")
    )
    entities_topic: str = field(
        default_factory=lambda: _env("KAFKA_ENTITIES_TOPIC", "reddit-entities")
    )


@dataclass(frozen=True)
class SparkConfig:
    checkpoint_dir: str = field(
        default_factory=lambda: _env(
            "SPARK_CHECKPOINT_DIR", str(PROJECT_ROOT / ".checkpoints" / "ner")
        )
    )
    spacy_model: str = field(default_factory=lambda: _env("SPACY_MODEL", "en_core_web_sm"))
    entity_labels: list[str] = field(
        default_factory=lambda: _csv(
            "ENTITY_LABELS", "PERSON,ORG,GPE,NORP,PRODUCT,EVENT,LOC,FAC,WORK_OF_ART,LAW"
        )
    )
    trigger_seconds: int = field(
        default_factory=lambda: int(_env("SPARK_TRIGGER_SECONDS", "10"))
    )
