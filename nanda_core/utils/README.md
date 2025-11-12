# NANDA Infrastructure Utilities

Generic infrastructure utilities for NANDA agents, providing rate limiting and event coordination capabilities.

## Overview

This package provides two key utilities for building robust, production-ready NANDA agents:

1. **Rate Limiter** - Token bucket algorithm for DOS protection and request throttling
2. **Event Bus** - Async pub/sub system for agent event coordination

## Rate Limiter

### Purpose

Protect NANDA agents from abuse, DOS attacks, and message floods using the industry-standard token bucket algorithm. Supports per-client rate limiting for multi-tenant systems.

### Features

- **Token Bucket Algorithm** - Allows burst traffic while maintaining average rate
- **Per-Client Tracking** - Separate buckets for each client/tenant
- **Configurable Limits** - Set rate and burst capacity via constructor or environment variables
- **Zero Dependencies** - Uses only Python standard library

### Usage

#### Basic Usage

```python
from nanda_core.utils import RateLimiter, RateLimitError

# Create rate limiter: 50 requests/sec, burst of 100
limiter = RateLimiter(rate_per_sec=50.0, burst=100.0)

# Check if client can make request
try:
    limiter.check(client_id="user-123")
    # Process request
except RateLimitError:
    # Return 429 Too Many Requests
    print("Rate limit exceeded")
```

#### Environment Variable Configuration

```bash
# Set via environment variables
export RATE_LIMIT_RPS=50      # Requests per second
export RATE_LIMIT_BURST=100   # Burst capacity
```

```python
from nanda_core.utils import RateLimiter

# Uses env vars automatically
limiter = RateLimiter()
```

#### Integration with NANDA Agent Bridge

```python
from nanda_core.core.agent_bridge import SimpleAgentBridge
from nanda_core.utils import RateLimiter, RateLimitError
from python_a2a import Message

class RateLimitedAgentBridge(SimpleAgentBridge):
    def __init__(self, agent_id, agent_logic, **kwargs):
        super().__init__(agent_id, agent_logic, **kwargs)
        self.rate_limiter = RateLimiter()

    def handle_message(self, msg: Message) -> Message:
        # Extract sender from message
        sender = msg.metadata.custom_fields.get('from_agent_id', 'anonymous')

        # Check rate limit
        try:
            self.rate_limiter.check(sender)
        except RateLimitError:
            return self._create_response(
                msg,
                msg.conversation_id or str(uuid.uuid4()),
                "⚠️ Rate limit exceeded. Please slow down."
            )

        # Continue normal processing
        return super().handle_message(msg)
```

#### Utility Methods

```python
# Check remaining tokens for a client
remaining = limiter.get_remaining("user-123")
print(f"Client has {remaining:.1f} tokens remaining")

# Reset rate limit for specific client
limiter.reset("user-123")

# Clear all client buckets
limiter.reset_all()
```

### Configuration

| Parameter | Default | Environment Variable | Description |
|-----------|---------|---------------------|-------------|
| `rate_per_sec` | 50 | `RATE_LIMIT_RPS` | Average requests per second |
| `burst` | 100 | `RATE_LIMIT_BURST` | Maximum burst capacity |

---

## Event Bus

### Purpose

Lightweight async pub/sub event dispatcher for agent-to-agent event coordination. Supports in-memory subscribers and pluggable external transports (NATS, webhooks).

### Features

- **Async Pub/Sub** - Async iterator-based subscription pattern
- **Pluggable Transports** - NATS, webhooks, or custom connectors
- **Backpressure Handling** - Drops old events if subscriber queue full
- **Sync/Async Bridge** - `publish_sync()` for non-async code
- **Environment Configuration** - Auto-configures from env vars

### Usage

#### Basic Pub/Sub

```python
from nanda_core.utils import EventBus
import asyncio

bus = EventBus()

# Publisher
async def publish_events():
    await bus.publish({
        "type": "agent.registered",
        "agent_id": "compliance-advisor",
        "timestamp": "2025-11-12T10:30:00Z"
    })

# Subscriber
async def monitor_events():
    async for event in bus.subscribe():
        print(f"Event: {event['type']}")
        if event['type'] == 'shutdown':
            break

# Run
asyncio.run(asyncio.gather(publish_events(), monitor_events()))
```

#### Using Global Event Bus

```python
from nanda_core.utils import event_bus

# Publish from anywhere in your code
await event_bus.publish({"type": "test.event"})

# Subscribe from anywhere
async for event in event_bus.subscribe():
    handle_event(event)
```

#### Sync/Async Bridge

```python
from nanda_core.utils import event_bus

# Call from synchronous code
def sync_function():
    event_bus.publish_sync({
        "type": "metric.collected",
        "value": 42
    })
```

#### Integration with NANDA Telemetry

```python
from nanda_core.telemetry.telemetry_system import TelemetrySystem
from nanda_core.utils import event_bus

class EventPublishingTelemetry(TelemetrySystem):
    def log_message_sent(self, to_agent_id: str, conversation_id: str):
        # Existing telemetry logging
        super().log_message_sent(to_agent_id, conversation_id)

        # Publish event for monitoring
        event_bus.publish_sync({
            "type": "telemetry.message.sent",
            "from_agent_id": self.agent_id,
            "to_agent_id": to_agent_id,
            "conversation_id": conversation_id,
            "timestamp": datetime.now(timezone.utc).isoformat()
        })
```

#### Integration with NANDA Adapter

```python
from nanda_core.core.adapter import NANDA
from nanda_core.utils import event_bus
from datetime import datetime, timezone

class EventPublishingNANDA(NANDA):
    def _register(self):
        # Existing registration logic
        response = super()._register()

        if response.status_code == 200:
            # Publish registration event
            event_bus.publish_sync({
                "type": "agent.registered",
                "agent_id": self.agent_id,
                "registry_url": self.registry_url,
                "timestamp": datetime.now(timezone.utc).isoformat()
            })

        return response
```

### External Connectors

#### NATS Connector

Publish events to NATS for distributed systems.

**Installation:**
```bash
pip install nest[events]  # Installs nats-py
```

**Configuration:**
```bash
export NATS_URL=nats://localhost:4222
export NATS_SUBJECT=agent-events
```

**Usage:**
```python
from nanda_core.utils import EventBus

# Auto-configures NATS from env vars
bus = EventBus()

# Events are published to both in-memory subscribers and NATS
await bus.publish({"type": "agent.heartbeat"})
```

#### Webhook Connector

Send events to HTTP webhooks.

**Configuration:**
```bash
export EVENT_WEBHOOKS=https://webhook1.com,https://webhook2.com
export EVENT_WEBHOOK_TIMEOUT=5.0
```

**Usage:**
```python
from nanda_core.utils import EventBus

# Auto-configures webhooks from env vars
bus = EventBus()

# Events are POSTed to all configured webhooks
await bus.publish({"type": "alert", "severity": "high"})
```

#### Custom Connector

```python
from nanda_core.utils import EventBus, EventConnector
from typing import Dict, Any

class CustomConnector:
    async def send(self, event: Dict[str, Any]) -> None:
        # Your custom logic (database, queue, etc.)
        print(f"Custom connector received: {event}")

bus = EventBus()
await bus.register_connector(CustomConnector())
```

### Configuration

#### Environment Variables

| Variable | Default | Description |
|----------|---------|-------------|
| `NATS_URL` | None | NATS server URL (e.g., nats://localhost:4222) |
| `NATS_SUBJECT` | "events" | NATS subject to publish to |
| `EVENT_WEBHOOKS` | None | Comma-separated webhook URLs |
| `EVENT_WEBHOOK_TIMEOUT` | 5.0 | Webhook timeout in seconds |

#### Event Bus Methods

```python
# Subscribe to events
async for event in bus.subscribe():
    process(event)

# Publish event (async)
await bus.publish({"type": "event"})

# Publish event (sync)
bus.publish_sync({"type": "event"})

# Register custom connector
await bus.register_connector(my_connector)

# Close all connectors
await bus.close()
```

---

## Use Cases

### 1. Protect A2A Messages from Floods

```python
from nanda_core.utils import RateLimiter, RateLimitError

limiter = RateLimiter(rate_per_sec=10.0, burst=20.0)

def handle_a2a_message(sender_id, message):
    try:
        limiter.check(sender_id)
        return process_message(message)
    except RateLimitError:
        return {"error": "Rate limit exceeded"}
```

### 2. Monitor Agent Lifecycle Events

```python
from nanda_core.utils import event_bus

# Publisher (in adapter)
def register_agent(agent_id):
    # ... registration logic ...
    event_bus.publish_sync({
        "type": "agent.registered",
        "agent_id": agent_id
    })

# Subscriber (monitoring service)
async def monitor():
    async for event in event_bus.subscribe():
        if event['type'] == 'agent.registered':
            log_registration(event['agent_id'])
```

### 3. Telemetry and Metrics Collection

```python
from nanda_core.utils import event_bus

# Publish metrics
event_bus.publish_sync({
    "type": "metric.collected",
    "metric": "message_latency_ms",
    "value": 42.5,
    "agent_id": "compliance-advisor"
})

# Collect metrics
async def metrics_collector():
    metrics = []
    async for event in event_bus.subscribe():
        if event['type'] == 'metric.collected':
            metrics.append(event)
            if len(metrics) >= 100:
                flush_to_database(metrics)
                metrics.clear()
```

### 4. Distributed Agent Coordination

```bash
# Set up NATS for multi-agent coordination
export NATS_URL=nats://nats.example.com:4222
export NATS_SUBJECT=agent-coordination
```

```python
from nanda_core.utils import event_bus

# Agent 1: Publish task completion
await event_bus.publish({
    "type": "task.completed",
    "task_id": "compliance-check-123",
    "agent_id": "compliance-advisor"
})

# Agent 2: Subscribe to task completions (via NATS)
async for event in event_bus.subscribe():
    if event['type'] == 'task.completed':
        start_dependent_task(event['task_id'])
```

---

## Testing

### Test Rate Limiter

```python
import pytest
from nanda_core.utils import RateLimiter, RateLimitError

def test_rate_limiter_burst():
    limiter = RateLimiter(rate_per_sec=5.0, burst=10.0)
    client = "test-client"

    # Burst should work
    for i in range(10):
        limiter.check(client)

    # 11th should fail
    with pytest.raises(RateLimitError):
        limiter.check(client)
```

### Test Event Bus

```python
import pytest
import asyncio
from nanda_core.utils import EventBus

@pytest.mark.asyncio
async def test_event_bus():
    bus = EventBus()
    received = []

    async def subscriber():
        async for event in bus.subscribe():
            received.append(event)
            if len(received) >= 2:
                break

    sub_task = asyncio.create_task(subscriber())
    await asyncio.sleep(0.1)

    await bus.publish({"type": "test1"})
    await bus.publish({"type": "test2"})

    await sub_task
    assert len(received) == 2
```

---

## Dependencies

### Rate Limiter
- **Required**: None (stdlib only)

### Event Bus
- **Required**: `httpx` (for webhook connector)
- **Optional**: `nats-py` (for NATS connector) - install with `pip install nest[events]`
- **Optional**: `anyio` (for sync/async bridge improvements)

---

## Contributor

**Astrocity Foundation - Space Industry Standards Initiative**

- License: MIT
- Contact: standards@astrocity.foundation
- Based on: Standard algorithms (token bucket, pub/sub pattern)

---

## Examples

See the examples in each utility's module docstring for additional usage patterns:

```python
# Run rate limiter example
python -m nanda_core.utils.rate_limiter

# Run event bus example
python -m nanda_core.utils.event_bus
```
