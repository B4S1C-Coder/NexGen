from __future__ import annotations


from qdrant_client.http import models

from nexgen_shared.schemas import KnowledgeRequest


class TemporalFilter:

    def build_qdrant_filter(self, request: KnowledgeRequest) -> models.Filter:
        return models.Filter(
            must=[
                models.FieldCondition(
                    key="created_at",
                    range=models.DatetimeRange(
                        lte=request.time_window.not_after.isoformat()
                    ),
                )
            ]
        )
