from __future__ import annotations

import math
import zlib
from datetime import datetime, timezone

import numpy as np

from nexgen_shared.schemas import Alert


def holt(series: list[float], alpha: float = 0.5, beta: float = 0.3) -> tuple[float, float]:
    level, trend = series[0], 0.0
    for value in series[1:]:
        previous = level
        level = alpha * value + (1 - alpha) * (level + trend)
        trend = beta * (level - previous) + (1 - beta) * trend
    return level, trend


def threshold(history: list[float], sigmas: float = 4.0, floor: float = 5.0) -> float:
    if not history:
        return floor
    median = float(np.median(history))
    mad = float(np.median(np.abs(np.array(history) - median))) * 1.4826
    spread = max(mad, math.sqrt(median) + 1.0)
    return max(floor, median + sigmas * spread)


def evaluate(
    service: str,
    counts: list[float],
    bucket_end: datetime | None = None,
    bucket_minutes: float = 1.0,
    horizon_minutes: int = 15,
    min_history: int = 10,
) -> list[Alert]:
    if len(counts) < min_history:
        return []
    now = bucket_end or datetime.now(timezone.utc)
    history, recent = counts[:-3], counts[-3:]
    limit = threshold(history)
    current = max(recent)
    stamp = now.strftime("%Y%m%d%H%M")
    alerts = []
    if current >= limit:
        severity = "critical" if current >= 2 * limit else "warning"
        alerts.append(Alert(
            alert_id=f"{service}:spike:{stamp}", service=service, kind="spike", severity=severity,
            message=f"{service} errors spiked to {current:.0f}/{bucket_minutes:g}min (normal ≤ {limit:.0f})",
            value=current, threshold=round(limit, 1), detected_at=now,
        ))
        return alerts
    level, trend = holt(counts)
    if trend > 0.05 and level > 0:
        eta = math.ceil((limit - level) / trend * bucket_minutes)
        if 0 < eta <= horizon_minutes:
            alerts.append(Alert(
                alert_id=f"{service}:trend:{stamp}", service=service, kind="trend", severity="warning",
                message=f"{service} error rate is rising (+{trend:.1f}/{bucket_minutes:g}min) and is projected "
                        f"to breach {limit:.0f} in ~{eta} min",
                value=round(level, 1), threshold=round(limit, 1), detected_at=now, eta_minutes=eta,
            ))
    return alerts


def novel_alert(service: str, template: str, level: str, when: datetime) -> Alert:
    return Alert(
        alert_id=f"{service}:novel:{zlib.crc32(template.encode()):08x}", service=service, kind="novel",
        severity="critical" if level == "FATAL" else "warning",
        message=f"New {level} pattern in {service}: {template[:140]}",
        value=1, threshold=0, detected_at=when,
    )
