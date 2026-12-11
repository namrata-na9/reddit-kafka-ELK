"""Reddit -> Kafka producer.

Pulls comments from one or more subreddits with PRAW and publishes them to a
Kafka topic as JSON events (keyed by comment id).

Two modes:
  * batch  - walk the current hot/new/top posts and publish their comments, then exit
  * stream - follow new comments live, forever (Ctrl+C to stop)

Examples:
  python src/producer.py --mode batch --limit 25
  python src/producer.py --mode stream --subreddits technology,worldnews
"""

from __future__ import annotations

import argparse
import json
import logging
import signal
import sys
from collections.abc import Iterator
from typing import Any

import praw
from kafka import KafkaProducer
from kafka.errors import KafkaError
from praw.models import Comment, Submission

from config import KafkaConfig, RedditConfig

log = logging.getLogger("producer")

SKIP_BODIES = {"[deleted]", "[removed]", ""}
SKIP_AUTHORS = {"AutoModerator"}


def to_event(comment: Comment, submission: Submission | None = None) -> dict[str, Any]:
    """Flatten a PRAW comment into a JSON-serialisable event."""
    submission = submission or comment.submission
    return {
        "id": comment.id,
        "subreddit": str(comment.subreddit),
        "post_id": submission.id,
        "post_title": submission.title,
        "author": str(comment.author) if comment.author else None,
        "body": comment.body,
        "score": comment.score,
        "created_utc": int(comment.created_utc),
        "permalink": f"https://reddit.com{comment.permalink}",
    }


def is_useful(comment: Comment) -> bool:
    body = (comment.body or "").strip()
    author = str(comment.author) if comment.author else ""
    return body not in SKIP_BODIES and author not in SKIP_AUTHORS


class RedditCommentSource:
    def __init__(self, cfg: RedditConfig, subreddits: list[str]):
        self.reddit = praw.Reddit(
            client_id=cfg.client_id,
            client_secret=cfg.client_secret,
            user_agent=cfg.user_agent,
        )
        self.reddit.read_only = True
        # "a+b+c" lets PRAW fetch several subreddits in one listing.
        self.subreddit = self.reddit.subreddit("+".join(subreddits))

    def batch(self, sort: str, limit: int, top_level_only: bool) -> Iterator[dict[str, Any]]:
        listing = getattr(self.subreddit, sort)(limit=limit)
        for submission in listing:
            submission.comments.replace_more(limit=0)  # skip "load more" stubs
            comments = submission.comments if top_level_only else submission.comments.list()
            for comment in comments:
                if isinstance(comment, Comment) and is_useful(comment):
                    yield to_event(comment, submission)

    def stream(self) -> Iterator[dict[str, Any]]:
        for comment in self.subreddit.stream.comments(skip_existing=False):
            if is_useful(comment):
                yield to_event(comment)


class CommentPublisher:
    def __init__(self, cfg: KafkaConfig):
        self.topic = cfg.comments_topic
        self.producer = KafkaProducer(
            bootstrap_servers=cfg.bootstrap_servers.split(","),
            key_serializer=lambda k: k.encode("utf-8"),
            value_serializer=lambda v: json.dumps(v, ensure_ascii=False).encode("utf-8"),
            acks="all",
            linger_ms=50,  # small batching window instead of flushing per message
            compression_type="gzip",
            retries=5,
        )
        self.sent = 0
        self.failed = 0

    def publish(self, event: dict[str, Any]) -> None:
        future = self.producer.send(self.topic, key=event["id"], value=event)
        future.add_callback(self._on_success).add_errback(self._on_error)

    def _on_success(self, _metadata) -> None:
        self.sent += 1

    def _on_error(self, exc: KafkaError) -> None:
        self.failed += 1
        log.error("Failed to deliver message: %s", exc)

    def close(self) -> None:
        self.producer.flush()
        self.producer.close()
        log.info("Delivered %d messages to '%s' (%d failed)", self.sent, self.topic, self.failed)


def parse_args(default_subreddits: list[str]) -> argparse.Namespace:
    p = argparse.ArgumentParser(description="Stream Reddit comments into Kafka.")
    p.add_argument("--mode", choices=["batch", "stream"], default="batch")
    p.add_argument(
        "--subreddits",
        default=",".join(default_subreddits),
        help="Comma-separated subreddit names (default from REDDIT_SUBREDDITS)",
    )
    p.add_argument("--sort", choices=["hot", "new", "top", "rising"], default="hot",
                   help="Listing to read posts from in batch mode")
    p.add_argument("--limit", type=int, default=25, help="Posts to read in batch mode")
    p.add_argument("--max-comments", type=int, default=0,
                   help="Stop after publishing this many comments (0 = no limit)")
    p.add_argument("--top-level-only", action="store_true",
                   help="Only publish top-level comments (batch mode)")
    p.add_argument("--verbose", "-v", action="store_true")
    return p.parse_args()


def main() -> int:
    reddit_cfg, kafka_cfg = RedditConfig(), KafkaConfig()
    args = parse_args(reddit_cfg.subreddits)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    subreddits = [s.strip() for s in args.subreddits.split(",") if s.strip()]
    source = RedditCommentSource(reddit_cfg, subreddits)
    publisher = CommentPublisher(kafka_cfg)

    stop = False

    def handle_signal(*_):
        nonlocal stop
        stop = True
        log.info("Shutting down...")

    signal.signal(signal.SIGINT, handle_signal)
    signal.signal(signal.SIGTERM, handle_signal)

    events = (
        source.batch(args.sort, args.limit, args.top_level_only)
        if args.mode == "batch"
        else source.stream()
    )
    log.info("Reading r/%s in %s mode -> topic '%s'",
             "+".join(subreddits), args.mode, kafka_cfg.comments_topic)

    published = 0
    try:
        for event in events:
            publisher.publish(event)
            published += 1
            log.debug("[%s] %s", event["subreddit"], event["body"][:80].replace("\n", " "))
            if published % 100 == 0:
                log.info("Published %d comments", published)
            if stop or (args.max_comments and published >= args.max_comments):
                break
    finally:
        publisher.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
