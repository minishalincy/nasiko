"""
In-memory cache, per-agent queueing, and runtime stats for router traffic.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from io import BytesIO
from typing import Any, AsyncIterator, Dict, List, Tuple

from router.src.config import settings
from router.src.entities import UserRequest


FileTuple = Tuple[str, Tuple[str, BytesIO, str]]


@dataclass
class CacheEntry:
    value: str
    created_at: float
    expires_at: float
    latency_ms: float


class ResponseCache:
    """Small TTL cache for completed agent responses."""

    def __init__(self, ttl_seconds: int):
        self.ttl_seconds = ttl_seconds
        self._entries: Dict[str, CacheEntry] = {}
        self._lock = asyncio.Lock()
        self.hits = 0
        self.misses = 0
        self.sets = 0
        self.evictions = 0

    async def get(self, key: str) -> str | None:
        async with self._lock:
            entry = self._entries.get(key)
            now = time.time()
            if not entry:
                self.misses += 1
                return None
            if entry.expires_at <= now:
                self.evictions += 1
                self.misses += 1
                self._entries.pop(key, None)
                return None
            self.hits += 1
            return entry.value

    async def set(self, key: str, value: str, latency_ms: float) -> None:
        if not value:
            return
        now = time.time()
        async with self._lock:
            self._entries[key] = CacheEntry(
                value=value,
                created_at=now,
                expires_at=now + self.ttl_seconds,
                latency_ms=latency_ms,
            )
            self.sets += 1

    async def clear(self) -> Dict[str, int]:
        async with self._lock:
            cleared = len(self._entries)
            self._entries.clear()
            return {"cleared_entries": cleared}

    async def stats(self) -> Dict[str, Any]:
        async with self._lock:
            total = self.hits + self.misses
            hit_rate = self.hits / total if total else 0.0
            now = time.time()
            return {
                "entries": len(self._entries),
                "ttl_seconds": self.ttl_seconds,
                "hits": self.hits,
                "misses": self.misses,
                "sets": self.sets,
                "evictions": self.evictions,
                "hit_rate": round(hit_rate, 4),
                "oldest_entry_age_seconds": round(
                    max((now - entry.created_at for entry in self._entries.values()), default=0),
                    3,
                ),
            }


@dataclass
class AgentLimitState:
    max_concurrent: int
    queue_timeout_seconds: float
    active: int = 0
    queued: int = 0
    completed: int = 0
    rejected: int = 0
    total_wait_ms: float = 0.0
    max_wait_ms: float = 0.0
    condition: asyncio.Condition = field(default_factory=asyncio.Condition)

    def snapshot(self) -> Dict[str, Any]:
        average_wait_ms = self.total_wait_ms / self.completed if self.completed else 0.0
        return {
            "max_concurrent": self.max_concurrent,
            "queue_timeout_seconds": self.queue_timeout_seconds,
            "active": self.active,
            "queued": self.queued,
            "completed": self.completed,
            "rejected": self.rejected,
            "average_queue_wait_ms": round(average_wait_ms, 3),
            "max_queue_wait_ms": round(self.max_wait_ms, 3),
        }


class AgentRateLimiter:
    """Adaptive per-agent concurrency limiter with bounded queue waiting."""

    def __init__(self, default_limit: int, default_queue_timeout_seconds: float):
        self.default_limit = default_limit
        self.default_queue_timeout_seconds = default_queue_timeout_seconds
        self._states: Dict[str, AgentLimitState] = {}
        self._states_lock = asyncio.Lock()

    async def configure(
        self,
        agent_id: str,
        max_concurrent: int | None = None,
        queue_timeout_seconds: float | None = None,
    ) -> Dict[str, Any]:
        state = await self._state(agent_id)
        async with state.condition:
            if max_concurrent is not None:
                state.max_concurrent = max(1, max_concurrent)
            if queue_timeout_seconds is not None:
                state.queue_timeout_seconds = max(0.1, queue_timeout_seconds)
            state.condition.notify_all()
            return state.snapshot()

    @asynccontextmanager
    async def acquire(self, agent_id: str) -> AsyncIterator[float]:
        state = await self._state(agent_id)
        wait_started = time.perf_counter()
        async with state.condition:
            state.queued += 1
            try:
                await asyncio.wait_for(
                    self._wait_for_slot(state),
                    timeout=state.queue_timeout_seconds,
                )
            except asyncio.TimeoutError as exc:
                state.rejected += 1
                raise RateLimitExceeded(
                    f"Agent {agent_id} is overloaded. Queue wait exceeded "
                    f"{state.queue_timeout_seconds:.1f}s."
                ) from exc
            finally:
                state.queued = max(0, state.queued - 1)

            state.active += 1
            wait_ms = (time.perf_counter() - wait_started) * 1000
            state.total_wait_ms += wait_ms
            state.max_wait_ms = max(state.max_wait_ms, wait_ms)

        try:
            yield wait_ms
        finally:
            async with state.condition:
                state.active = max(0, state.active - 1)
                state.completed += 1
                state.condition.notify()

    async def stats(self) -> Dict[str, Any]:
        async with self._states_lock:
            states = dict(self._states)
        return {agent_id: state.snapshot() for agent_id, state in states.items()}

    async def _state(self, agent_id: str) -> AgentLimitState:
        async with self._states_lock:
            if agent_id not in self._states:
                self._states[agent_id] = AgentLimitState(
                    max_concurrent=self.default_limit,
                    queue_timeout_seconds=self.default_queue_timeout_seconds,
                )
            return self._states[agent_id]

    async def _wait_for_slot(self, state: AgentLimitState) -> None:
        while state.active >= state.max_concurrent:
            await state.condition.wait()


class RateLimitExceeded(Exception):
    """Raised when an agent queue cannot accept a request in time."""


class TrafficController:
    """Unified facade used by the router and operational endpoints."""

    def __init__(self):
        self.cache = ResponseCache(settings.RESPONSE_CACHE_TTL_SECONDS)
        self.rate_limiter = AgentRateLimiter(
            settings.AGENT_RATE_LIMIT_DEFAULT_CONCURRENCY,
            settings.AGENT_QUEUE_TIMEOUT_SECONDS,
        )
        self.started_at = time.time()

    def cache_key(
        self,
        request: UserRequest,
        files: List[FileTuple],
        agent_url: str,
    ) -> str:
        payload = {
            "agent_url": agent_url,
            "query": " ".join(request.query.lower().split()),
            "route": request.route or "",
            "files": self._file_fingerprints(files),
        }
        raw = json.dumps(payload, sort_keys=True, separators=(",", ":"))
        return hashlib.sha256(raw.encode("utf-8")).hexdigest()

    async def stats(self) -> Dict[str, Any]:
        return {
            "uptime_seconds": round(time.time() - self.started_at, 3),
            "cache": await self.cache.stats(),
            "rate_limits": await self.rate_limiter.stats(),
        }

    def _file_fingerprints(self, files: List[FileTuple]) -> List[Dict[str, str]]:
        fingerprints = []
        for _, file_info in files:
            filename, handle, content_type = file_info
            current_pos = handle.tell()
            content = handle.read()
            handle.seek(current_pos)
            fingerprints.append(
                {
                    "filename": filename,
                    "content_type": content_type,
                    "sha256": hashlib.sha256(content).hexdigest(),
                }
            )
        return fingerprints


traffic_controller = TrafficController()
