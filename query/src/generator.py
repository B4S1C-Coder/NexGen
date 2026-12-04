from __future__ import annotations

import asyncio
import logging
from pathlib import Path

from openai import OpenAI
from pydantic_settings import BaseSettings, SettingsConfigDict

from .few_shot import FewShotExample
from .rules import rule_based_kql
from .schema_linker import SchemaContext

logger = logging.getLogger(__name__)

PROMPT_PATH = Path(__file__).parent.parent / "prompts" / "generator.txt"


class GeneratorSettings(BaseSettings):

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    groq_api_key: str = ""
    groq_base_url: str = "https://api.groq.com/openai/v1"
    groq_model: str = "llama-3.3-70b-versatile"
    generator_temperature: float = 0.05
    generator_max_tokens: int = 200
    rule_fallback: bool = True
    llm_timeout_seconds: float = 45.0


class KQLGenerator:

    def __init__(self) -> None:
        self._settings = GeneratorSettings()
        self._system_prompt: str = _load_system_prompt(PROMPT_PATH)
        self._client: OpenAI | None = None
        self._started = False

    @property
    def llm_configured(self) -> bool:
        return bool(self._settings.groq_api_key) or "groq.com" not in self._settings.groq_base_url


    def startup(self) -> None:
        self._started = True
        if not self.llm_configured:
            logger.warning("No LLM configured (GROQ_API_KEY empty): using rule-based KQL")
            return
        self._client = OpenAI(
            api_key=self._settings.groq_api_key or "local",
            base_url=self._settings.groq_base_url,
            timeout=self._settings.llm_timeout_seconds,
            max_retries=2,
        )
        logger.info("KQLGenerator started. model=%s base_url=%s", self._settings.groq_model, self._settings.groq_base_url)

    def shutdown(self) -> None:
        self._client = None
        self._started = False


    async def generate(
        self,
        natural_language: str,
        schema_ctx: SchemaContext,
        examples: list[FewShotExample],
    ) -> str:
        if self._client is None and not self._started:
            raise RuntimeError(
                "KQLGenerator.startup() must be called before generate()."
            )
        if self._client is None:
            return rule_based_kql(natural_language, schema_ctx)

        user_message = _build_user_message(
            natural_language, schema_ctx, examples
        )
        logger.debug("Generator user message:\n%s", user_message)

        last_exc: Exception | None = None

        models = [m.strip() for m in self._settings.groq_model.split(",") if m.strip()]
        attempts = models if len(models) > 1 else models * 2
        for attempt, model in enumerate(attempts):
            try:
                response = await asyncio.to_thread(
                    self._client.chat.completions.create,
                    model=model,
                    messages=[
                        {"role": "system", "content": self._system_prompt},
                        {"role": "user", "content": user_message},
                    ],
                    temperature=self._settings.generator_temperature,
                    max_tokens=self._settings.generator_max_tokens,
                )
                raw = response.choices[0].message.content or ""
                kql = raw.strip().strip("`").strip().removeprefix("kql").strip()
                kql = kql.removeprefix("KQL:").strip()

                if kql:
                    logger.info(
                        "Generated KQL (attempt %d): %s", attempt + 1, kql
                    )
                    return kql

                logger.warning(
                    "Empty response on attempt %d — retrying.", attempt + 1
                )

            except Exception as exc:
                last_exc = exc
                logger.warning(
                    "Groq API call failed on attempt %d: %s", attempt + 1, exc
                )

        if self._settings.rule_fallback:
            logger.warning("LLM unavailable after %d attempts (%s): using rule-based KQL", len(attempts), last_exc)
            return rule_based_kql(natural_language, schema_ctx)
        raise RuntimeError(
            f"KQLGenerator failed after 2 attempts. "
            f"model='{self._settings.groq_model}'. "
            f"Last error: {last_exc}"
        )


def _load_system_prompt(path: Path) -> str:
    if not path.exists():
        raise FileNotFoundError(
            f"Generator system prompt not found at {path}. "
            "Ensure prompts/generator.txt exists."
        )
    return path.read_text(encoding="utf-8").strip()


def _build_user_message(
    natural_language: str,
    schema_ctx: SchemaContext,
    examples: list[FewShotExample],
) -> str:
    field_lines = "\n".join(
        f"  - {f.name} ({f.es_type})"
        for f in schema_ctx.relevant_fields[:20]
    )
    schema_section = (
        f"Available fields in indices {schema_ctx.selected_indices}:\n"
        f"{field_lines}"
        if field_lines
        else "No schema available — use common ECS field names."
    )

    example_lines = "\n\n".join(
        f"NL: {ex.nl}\nKQL: {ex.kql}"
        for ex in examples
    )
    examples_section = (
        f"Examples:\n{example_lines}"
        if example_lines
        else "No examples available."
    )

    return (
        f"{schema_section}\n\n"
        f"{examples_section}\n\n"
        f"NL: {natural_language}\n"
        f"KQL:"
    )