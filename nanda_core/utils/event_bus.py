#!/usr/bin/env python3
"""
Generic Event Bus - Async Pub/Sub System

A lightweight, async publish/subscribe event dispatcher with pluggable
transport connectors (NATS, webhooks, etc.) for agent-to-agent communication.

License: MIT
Contributor: Astrocity Foundation - Space Industry Standards Initiative
Based on: Standard pub-sub pattern
"""

from __future__ import annotations

import asyncio
import json
import os
from typing import Any, AsyncIterator, Dict, Iterable, List, Optional, Protocol, Set

try:
    import httpx
except ImportError:
    httpx = None  # Optional dependency

try:
    import anyio
except ImportError:
    anyio = None  # Optional dependency

try:
    import nats
except ImportError:
    nats = None  # Optional dependency


class EventConnector(Protocol):
    """Protocol for pluggable event transport connectors."""

    async def send(self, event: Dict[str, Any]) -> None:
        """Send event to external system."""
        ...


class NATSConnector:
    """
    NATS connector for distributed event streaming.

    Requires: pip install nats-py
    Configuration:
        NATS_URL: NATS server URL (e.g., nats://localhost:4222)
        NATS_SUBJECT: Subject to publish to (default: events)
    """

    def __init__(self, url: str, subject: str = "events") -> None:
        if nats is None:
            raise RuntimeError(
                "nats-py is not installed. Install with: pip install nats-py"
            )
        self._url = url
        self._subject = subject
        self._client: Optional[nats.aio.client.Client] = None
        self._lock = asyncio.Lock()

    async def send(self, event: Dict[str, Any]) -> None:
        """Publish event to NATS."""
        async with self._lock:
            if self._client is None:
                try:
                    self._client = await nats.connect(
                        self._url,
                        allow_reconnect=False
                    )
                except Exception:
                    self._client = None
                    return
            client = self._client

        if not client:
            return

        payload = json.dumps(event, default=str).encode("utf-8")
        try:
            await client.publish(self._subject, payload)
        except Exception:
            # Swallow errors to avoid breaking event dispatch
            pass

    async def close(self) -> None:
        """Close NATS connection."""
        if self._client:
            await self._client.close()


class WebhookConnector:
    """
    Webhook connector for HTTP event delivery.

    Requires: pip install httpx
    Configuration:
        EVENT_WEBHOOKS: Comma-separated webhook URLs
        EVENT_WEBHOOK_TIMEOUT: Timeout in seconds (default: 5.0)
    """

    def __init__(self, urls: Iterable[str], *, timeout: float = 5.0) -> None:
        if httpx is None:
            raise RuntimeError(
                "httpx is not installed. Install with: pip install httpx"
            )
        self._urls = [url.strip() for url in urls if url and url.strip()]
        self._timeout = timeout
        self._client: Optional[httpx.AsyncClient] = None
        self._client_lock = asyncio.Lock()

    async def _ensure_client(self) -> Optional[httpx.AsyncClient]:
        """Lazily create HTTP client."""
        async with self._client_lock:
            if self._client is None:
                self._client = httpx.AsyncClient(timeout=self._timeout)
            return self._client

    async def send(self, event: Dict[str, Any]) -> None:
        """POST event to all configured webhooks."""
        if not self._urls:
            return

        client = await self._ensure_client()
        if client is None:
            return

        payload = json.dumps(event, default=str)
        for url in self._urls:
            try:
                await client.post(
                    url,
                    content=payload,
                    headers={"content-type": "application/json"},
                )
            except Exception:
                # Continue to next webhook on failure
                continue

    async def close(self) -> None:
        """Close HTTP client."""
        if self._client:
            await self._client.aclose()


class EventBus:
    """
    Async publish/subscribe event bus with pluggable transports.

    Features:
    - In-memory subscribers via async iterators
    - Pluggable external connectors (NATS, webhooks, etc.)
    - Automatic backpressure handling (drops old events if queue full)
    - Environment variable configuration

    Usage:
        # Publisher
        bus = EventBus()
        await bus.publish({"type": "agent.registered", "agent_id": "foo"})

        # Subscriber
        async for event in bus.subscribe():
            print(f"Got event: {event}")

    Environment Variables:
        NATS_URL: Enable NATS connector
        NATS_SUBJECT: NATS subject (default: events)
        EVENT_WEBHOOKS: Comma-separated webhook URLs
        EVENT_WEBHOOK_TIMEOUT: Webhook timeout seconds (default: 5.0)
    """

    def __init__(self) -> None:
        """Initialize event bus with default configuration."""
        self._subscribers: Set[asyncio.Queue[Dict[str, Any]]] = set()
        self._lock = asyncio.Lock()
        self._connectors: List[EventConnector] = []
        self._configure_default_connectors()

    def _configure_default_connectors(self) -> None:
        """Auto-configure connectors from environment variables."""
        # NATS connector
        nats_url = os.getenv("NATS_URL")
        if nats_url:
            subject = os.getenv("NATS_SUBJECT", "events")
            try:
                self._connectors.append(NATSConnector(nats_url, subject))
            except RuntimeError:
                # nats-py not installed, skip
                pass

        # Webhook connectors
        webhook_urls = os.getenv("EVENT_WEBHOOKS", "")
        if webhook_urls:
            timeout = float(os.getenv("EVENT_WEBHOOK_TIMEOUT", "5.0"))
            self._connectors.append(
                WebhookConnector(webhook_urls.split(","), timeout=timeout)
            )

    async def subscribe(self) -> AsyncIterator[Dict[str, Any]]:
        """
        Subscribe to events.

        Yields events as they are published. Automatically unsubscribes
        when the async iterator is closed.

        Usage:
            async for event in bus.subscribe():
                print(event)
        """
        queue: asyncio.Queue[Dict[str, Any]] = asyncio.Queue(maxsize=256)

        async with self._lock:
            self._subscribers.add(queue)

        try:
            while True:
                event = await queue.get()
                yield event
        finally:
            async with self._lock:
                self._subscribers.discard(queue)

    async def publish(self, event: Dict[str, Any]) -> None:
        """
        Publish event to all subscribers and connectors.

        Args:
            event: Event dictionary (must be JSON-serializable)

        Note:
            If a subscriber's queue is full, the oldest event is dropped.
            External connector errors are silently caught to avoid blocking.
        """
        async with self._lock:
            subscribers = list(self._subscribers)
            connectors = list(self._connectors)

        # Publish to in-memory subscribers
        for queue in subscribers:
            if queue.full():
                # Drop oldest event to make room
                try:
                    queue.get_nowait()
                except asyncio.QueueEmpty:
                    pass
            queue.put_nowait(event)

        # Publish to external connectors (don't block on errors)
        if connectors:
            await asyncio.gather(
                *(connector.send(event) for connector in connectors),
                return_exceptions=True
            )

    def publish_sync(self, event: Dict[str, Any]) -> None:
        """
        Publish event from synchronous code.

        This method bridges sync/async worlds. If called from async context,
        schedules as a task. Otherwise, attempts to run via anyio or asyncio.

        Args:
            event: Event dictionary
        """
        try:
            # Check if we're in an async context
            loop = asyncio.get_running_loop()
        except RuntimeError:
            # Not in async context, try anyio bridge or create new loop
            if anyio:
                try:
                    anyio.from_thread.run(self.publish, event)
                    return
                except RuntimeError:
                    pass
            # Last resort: create new event loop
            asyncio.run(self.publish(event))
        else:
            # In async context: schedule as task
            loop.create_task(self.publish(event))

    async def register_connector(self, connector: EventConnector) -> None:
        """
        Register a custom event connector.

        Args:
            connector: Object implementing EventConnector protocol
        """
        async with self._lock:
            self._connectors.append(connector)

    async def close(self) -> None:
        """Close all connectors and clear subscribers."""
        for connector in self._connectors:
            if hasattr(connector, 'close'):
                await connector.close()
        self._connectors.clear()
        self._subscribers.clear()


# Global event bus instance (optional convenience)
event_bus = EventBus()


# Example usage
if __name__ == "__main__":
    async def publisher():
        """Example publisher."""
        for i in range(5):
            await event_bus.publish({
                "type": "test.event",
                "seq": i,
                "message": f"Event {i}"
            })
            await asyncio.sleep(0.5)

    async def subscriber(name: str):
        """Example subscriber."""
        async for event in event_bus.subscribe():
            print(f"{name} received: {event}")
            if event.get("seq", -1) >= 4:
                break

    async def main():
        """Run example."""
        print("Starting event bus example...")
        print("Publisher will send 5 events, 2 subscribers will receive them\n")

        # Start subscribers
        sub1 = asyncio.create_task(subscriber("Sub1"))
        sub2 = asyncio.create_task(subscriber("Sub2"))

        # Give subscribers time to register
        await asyncio.sleep(0.1)

        # Publish events
        await publisher()

        # Wait for subscribers to finish
        await asyncio.gather(sub1, sub2)

        print("\nExample complete!")

    asyncio.run(main())
