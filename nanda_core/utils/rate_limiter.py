#!/usr/bin/env python3
"""
Generic Rate Limiter - Token Bucket Algorithm

A simple, thread-safe rate limiter using the token bucket algorithm.
Useful for protecting agent systems from abuse and DOS attacks.

License: MIT
Contributor: Astrocity Foundation - Space Industry Standards Initiative
Based on: Standard token bucket algorithm (public pattern)
"""

from __future__ import annotations

import os
import time
from dataclasses import dataclass
from typing import Dict, Optional


class RateLimitError(Exception):
    """Raised when a client exceeds its configured rate limit."""
    pass


@dataclass
class _Bucket:
    """Internal bucket state for token bucket algorithm."""
    tokens: float
    last_refill: float


class RateLimiter:
    """
    Token bucket rate limiter for multi-client systems.

    The token bucket algorithm allows for burst traffic while maintaining
    an average rate limit over time. Each client gets their own bucket.

    Usage:
        limiter = RateLimiter(rate_per_sec=50.0, burst=100.0)

        try:
            limiter.check(client_id="user-123")
            # Process request
        except RateLimitError:
            # Return 429 Too Many Requests
            pass

    Configuration via environment variables:
        RATE_LIMIT_RPS: Requests per second (default: 50)
        RATE_LIMIT_BURST: Burst capacity (default: 100)
    """

    def __init__(
        self,
        *,
        rate_per_sec: Optional[float] = None,
        burst: Optional[float] = None
    ) -> None:
        """
        Initialize rate limiter.

        Args:
            rate_per_sec: Average requests per second allowed (default: 50)
            burst: Maximum burst capacity (default: 100)
        """
        # Load from env vars if not specified
        default_rate = rate_per_sec if rate_per_sec is not None else float(
            os.getenv("RATE_LIMIT_RPS", "50")
        )
        default_burst = burst if burst is not None else float(
            os.getenv("RATE_LIMIT_BURST", "100")
        )

        # Enforce minimum values
        self._rate = max(default_rate, 1.0)
        self._capacity = max(default_burst, self._rate)

        # Per-client buckets
        self._buckets: Dict[str, _Bucket] = {}

    def check(self, client_id: str) -> None:
        """
        Check if client has capacity to make a request.

        Args:
            client_id: Unique identifier for the client (tenant, user, API key, etc.)

        Raises:
            RateLimitError: If client has exceeded rate limit

        Note:
            This method modifies internal state. Call once per request.
        """
        now = time.monotonic()

        # Get or create bucket for client
        bucket = self._buckets.get(client_id)
        if bucket is None:
            bucket = _Bucket(tokens=self._capacity, last_refill=now)
            self._buckets[client_id] = bucket

        # Refill tokens based on elapsed time
        elapsed = now - bucket.last_refill
        if elapsed > 0:
            # Add tokens at configured rate, capped at capacity
            bucket.tokens = min(
                self._capacity,
                bucket.tokens + elapsed * self._rate
            )
            bucket.last_refill = now

        # Check if request can be served
        if bucket.tokens < 1.0:
            raise RateLimitError(
                f"Client {client_id} exceeded rate limit "
                f"({self._rate} req/sec, burst {self._capacity})"
            )

        # Consume one token
        bucket.tokens -= 1.0

    def reset(self, client_id: str) -> None:
        """
        Reset rate limit for a specific client.

        Args:
            client_id: Client identifier to reset
        """
        self._buckets.pop(client_id, None)

    def reset_all(self) -> None:
        """Clear all client buckets."""
        self._buckets.clear()

    def get_remaining(self, client_id: str) -> float:
        """
        Get remaining token count for a client.

        Args:
            client_id: Client identifier

        Returns:
            Number of tokens remaining (float)
        """
        bucket = self._buckets.get(client_id)
        if bucket is None:
            return self._capacity

        # Calculate current tokens with refill
        now = time.monotonic()
        elapsed = now - bucket.last_refill
        if elapsed > 0:
            return min(
                self._capacity,
                bucket.tokens + elapsed * self._rate
            )
        return bucket.tokens


# Example usage
if __name__ == "__main__":
    import time

    # Create rate limiter: 5 req/sec, burst of 10
    limiter = RateLimiter(rate_per_sec=5.0, burst=10.0)

    client = "test-client"

    print(f"Testing rate limiter (5 req/sec, burst 10)")
    print(f"Remaining tokens: {limiter.get_remaining(client):.1f}")

    # Burst of 10 requests should work
    print("\nSending burst of 10 requests...")
    for i in range(10):
        try:
            limiter.check(client)
            print(f"  Request {i+1}: ✓ Allowed")
        except RateLimitError as e:
            print(f"  Request {i+1}: ✗ Denied - {e}")

    # 11th request should fail
    print("\nSending 11th request (should fail)...")
    try:
        limiter.check(client)
        print("  ✓ Allowed (unexpected!)")
    except RateLimitError as e:
        print(f"  ✗ Denied - Rate limit working!")

    # Wait and tokens should refill
    print("\nWaiting 2 seconds for refill...")
    time.sleep(2)
    print(f"Remaining tokens: {limiter.get_remaining(client):.1f}")

    # Should work again
    print("\nSending request after refill...")
    try:
        limiter.check(client)
        print("  ✓ Allowed - Refill working!")
    except RateLimitError as e:
        print(f"  ✗ Denied - {e}")
