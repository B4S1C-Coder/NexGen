from __future__ import annotations

import logging

from nexgen_shared.errors import E002KqlSyntaxError

from .few_shot import FewShotExample
from .generator import KQLGenerator
from .schema_linker import SchemaContext
from .validator import KQLValidator, ValidationResult

logger = logging.getLogger(__name__)

MAX_REPAIR_ATTEMPTS = 3

REPAIR_PREFIX = (
    "The KQL you produced was invalid. "
    "Fix the following errors and output ONLY the corrected KQL:\n"
)


class RepairAgent:

    def __init__(
        self,
        generator: KQLGenerator,
        validator: KQLValidator,
        max_attempts: int = MAX_REPAIR_ATTEMPTS,
    ) -> None:
        self._generator = generator
        self._validator = validator
        self._max_attempts = max_attempts

    async def repair(
        self,
        natural_language: str,
        schema_ctx: SchemaContext,
        examples: list[FewShotExample],
    ) -> str:
        kql, _ = await self.repair_with_count(natural_language, schema_ctx, examples)
        return kql

    async def repair_with_count(
        self,
        natural_language: str,
        schema_ctx: SchemaContext,
        examples: list[FewShotExample],
    ) -> tuple[str, int]:
        current_query = natural_language
        last_result: ValidationResult | None = None

        for attempt in range(1, self._max_attempts + 1):
            logger.info(
                "RepairAgent attempt %d/%d. query=%r",
                attempt,
                self._max_attempts,
                current_query[:80],
            )

            try:
                kql = await self._generator.generate(
                    current_query, schema_ctx, examples
                )
            except Exception as exc:
                logger.error(
                    "Generator failed on attempt %d: %s", attempt, exc
                )
                current_query = (
                    f"{REPAIR_PREFIX}- Generator error: {exc}\n\n"
                    f"Original request: {natural_language}"
                )
                continue

            if not kql.strip():
                logger.warning(
                    "Generator returned empty KQL on attempt %d", attempt
                )
                current_query = (
                    f"{REPAIR_PREFIX}- Empty KQL returned\n\n"
                    f"Original request: {natural_language}"
                )
                continue

            result = self._validator.validate(kql, schema_ctx)
            last_result = result

            if result.valid:
                logger.info(
                    "RepairAgent succeeded on attempt %d. kql=%r",
                    attempt,
                    kql,
                )
                return kql, attempt

            error_summary = "\n".join(f"- {e}" for e in result.errors)
            current_query = (
                f"{REPAIR_PREFIX}{error_summary}\n\n"
                f"Original request: {natural_language}"
            )
            logger.warning(
                "Attempt %d produced invalid KQL. errors=%s",
                attempt,
                result.errors,
            )

        errors = last_result.errors if last_result else ["Generator failed on all attempts"]
        last_kql = last_result.kql if last_result else ""
        raise E002KqlSyntaxError(
            f"KQL generation failed after {self._max_attempts} attempts. "
            f"Last KQL: {last_kql!r}. "
            f"Errors: {errors}"
        )