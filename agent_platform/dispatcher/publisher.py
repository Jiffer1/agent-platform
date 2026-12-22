"""Publish committed Outbox events to Redis Streams."""
import logging
import time

from redis import Redis
from redis.exceptions import RedisError
from sqlalchemy.exc import SQLAlchemyError

from agent_platform.contracts import OutboxStore

logger = logging.getLogger(__name__)


class OutboxDispatcher:
    def __init__(self, store: OutboxStore, redis: Redis, stream: str, lease_seconds: int):
        self.store = store
        self.redis = redis
        self.stream = stream
        self.lease_seconds = lease_seconds

    def dispatch_once(self) -> bool:
        """Claim one event and return whether it was durably marked published."""
        claims = self.store.claim_pending(limit=1, lease_seconds=self.lease_seconds)
        if not claims:
            return False

        claim = claims[0]
        event = claim.event
        try:
            self.redis.xadd(self.stream, {
                "run_id": str(event.run_id),
                "event_id": str(event.id),
            })
        except RedisError:
            # Even if Redis accepted the command before the connection failed,
            # a subsequent delivery is safe because the Worker claims atomically.
            self.store.release(event.id, claim.token)
            logger.warning("Redis publication failed for event %s", event.id)
            return False

        # A crash or database failure here leaves the event eligible for
        # redelivery once its lease expires.
        published = self.store.mark_published(event.id, claim.token)
        if not published:
            logger.warning("Publication lease expired for event %s", event.id)
        return published

    def run_forever(self) -> None:
        """Drain the pending Outbox and back off when idle or unavailable."""
        while True:
            try:
                if self.dispatch_once():
                    continue
            except SQLAlchemyError:
                logger.warning("Outbox database operation failed; will retry")
            time.sleep(1)
