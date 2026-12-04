from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Literal

SourceType = Literal["runbook", "jira", "slack", "github"]


@dataclass(slots=True)
class RawDocument:

    doc_id: str
    source_type: SourceType
    source_uri: str
    title: str
    raw_text: str
    created_at: datetime
    updated_at: datetime
    author: str
    metadata: dict[str, object] = field(default_factory=dict)


class BaseConnector(ABC):

    @abstractmethod
    async def fetch(self, since: datetime | None) -> list[RawDocument]:
        pass

    @abstractmethod
    def source_type(self) -> SourceType:
        pass


def ensure_utc(value: datetime) -> datetime:

    if value.tzinfo is None:
        return value.replace(tzinfo=UTC)
    return value.astimezone(UTC)
