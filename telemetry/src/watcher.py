from __future__ import annotations

import asyncio
import logging
from collections import OrderedDict

import httpx

from nexgen_shared.schemas import Alert

from .anomaly import severity
from .drain import Drain
from .es import LogStore, utcnow
from .forecast import evaluate, novel_alert

logger = logging.getLogger(__name__)


def field(source: dict, dotted: str, default=None):
    if dotted in source:
        return source[dotted]
    node = source
    for part in dotted.split("."):
        if not isinstance(node, dict) or part not in node:
            return default
        node = node[part]
    return node


class AlertBook:
    def __init__(self, capacity: int = 200, webhook: str = "") -> None:
        self.alerts: OrderedDict[str, Alert] = OrderedDict()
        self.capacity = capacity
        self.webhook = webhook

    def add(self, alert: Alert) -> bool:
        if alert.alert_id in self.alerts:
            return False
        self.alerts[alert.alert_id] = alert
        while len(self.alerts) > self.capacity:
            self.alerts.popitem(last=False)
        if self.webhook:
            asyncio.get_event_loop().create_task(self._notify(alert))
        return True

    def latest(self, limit: int = 50) -> list[Alert]:
        return sorted(self.alerts.values(), key=lambda a: a.detected_at, reverse=True)[:limit]

    async def _notify(self, alert: Alert) -> None:
        icon = ":rotating_light:" if alert.severity == "critical" else ":warning:"
        try:
            async with httpx.AsyncClient(timeout=5) as client:
                await client.post(self.webhook, json={"text": f"{icon} NexGen: {alert.message}"})
        except httpx.HTTPError as exc:
            logger.warning("alert webhook failed: %s", exc)


class Watcher:
    def __init__(self, store: LogStore, drain: Drain, book: AlertBook, interval: float, window: int) -> None:
        self.store = store
        self.drain = drain
        self.book = book
        self.interval = interval
        self.window = window
        self.last_run = None

    async def run(self) -> None:
        while True:
            try:
                if await self.store.ping():
                    await self.tick()
            except Exception as exc:
                logger.debug("watch tick skipped: %s", exc)
            await asyncio.sleep(self.interval)

    async def tick(self) -> list[Alert]:
        fresh: list[Alert] = []
        data = await self.store.timeline(minutes=self.window, levels=("ERROR", "FATAL"))
        for service, series in data["series"].items():
            for alert in evaluate(service, series["total"], utcnow()):
                if self.book.add(alert):
                    fresh.append(alert)
        if self.drain.total >= 1000:
            for source in await self.store.recent(minutes=max(2, int(self.interval // 60) + 1), min_level=("ERROR", "FATAL")):
                message = field(source, "message", "") or ""
                if self.drain.match(message) is None:
                    level = (field(source, "log.level", "ERROR") or "ERROR").upper()
                    cluster, _ = self.drain.add(message, severity(level))
                    alert = novel_alert(field(source, "service.name", "unknown"), cluster.template, level, utcnow())
                    if self.book.add(alert):
                        fresh.append(alert)
        self.last_run = utcnow()
        return fresh
