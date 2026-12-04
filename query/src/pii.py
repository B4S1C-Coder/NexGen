from __future__ import annotations

import re
import logging

logger = logging.getLogger(__name__)


_PATTERNS: list[tuple[re.Pattern, str]] = [
    (re.compile(r"eyJ[A-Za-z0-9_-]+\.eyJ[A-Za-z0-9_-]+\.[A-Za-z0-9_-]+"), "<JWT_TOKEN>"),

    (re.compile(r"AKIA[0-9A-Z]{16}"), "<AWS_KEY>"),

    (re.compile(r"[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}"), "<EMAIL>"),

    (re.compile(r"\b\d{4}[\s-]?\d{4}[\s-]?\d{4}[\s-]?\d{1,7}\b"), "<CREDIT_CARD>"),

    (re.compile(r"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b"), "<IP_ADDRESS>"),

    (re.compile(r"\b([0-9a-fA-F]{1,4}:){7}[0-9a-fA-F]{1,4}\b"), "<IP_ADDRESS>"),

    (re.compile(r"\b[a-fA-F0-9]{64}\b"), "<HASH>"),

    (re.compile(r"\b[a-fA-F0-9]{32}\b"), "<HASH>"),

    (re.compile(r"\+\d{1,3}[\s-]?\d{6,14}"), "<PHONE>"),
]


class PIIMasker:

    def mask(self, hits: list[dict]) -> list[dict]:
        masked = [self._mask_dict(hit) for hit in hits]
        logger.debug("Masked PII in %d hits.", len(masked))
        return masked

    def _mask_dict(self, d: dict) -> dict:
        result = {}
        for key, value in d.items():
            if isinstance(value, str):
                result[key] = self._mask_string(value)
            elif isinstance(value, dict):
                result[key] = self._mask_dict(value)
            elif isinstance(value, list):
                result[key] = [
                    self._mask_dict(item) if isinstance(item, dict)
                    else self._mask_string(item) if isinstance(item, str)
                    else item
                    for item in value
                ]
            else:
                result[key] = value
        return result

    def _mask_string(self, text: str) -> str:
        for pattern, replacement in _PATTERNS:
            text = pattern.sub(replacement, text)
        return text