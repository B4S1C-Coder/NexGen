from __future__ import annotations

import logging
import re
from dataclasses import dataclass

logger = logging.getLogger(__name__)

_TAG_PATTERN = re.compile(r"<(?:IP_ADDR|TRACE_ID|HASH|PATH|ERROR_CODE):[^>]+>")


@dataclass(slots=True)
class _TokenEntry:

    text: str
    preserve_probability: float = 0.5
    is_tag_token: bool = False


class LLMLingua2Compactor:

    _MAX_ITERATIONS = 10
    _TOLERANCE = 0.05

    def __init__(self, model_name: str | None = None) -> None:
        self._model = None
        self._tokenizer = None
        self._model_name = (
            model_name
            or "microsoft/llmlingua-2-bert-base-multilingual-cased-meetingbank"
        )
        self._model_available = False
        self._load_model()


    def _load_model(self) -> None:
        try:
            from transformers import AutoModelForTokenClassification, AutoTokenizer  # type: ignore[import-untyped]

            self._tokenizer = AutoTokenizer.from_pretrained(self._model_name)
            self._model = AutoModelForTokenClassification.from_pretrained(
                self._model_name
            )
            self._model.eval()
            self._model_available = True
            logger.info("LLMLingua-2 model loaded: %s", self._model_name)
        except Exception:
            logger.warning(
                "LLMLingua-2 model unavailable; falling back to extractive compaction"
            )
            self._model_available = False


    def compress(self, chunks: list[str], budget_tokens: int) -> str:
        if not chunks:
            return ""

        concatenated = "\n\n".join(chunks)
        tokens = _tokenise(concatenated)

        if not tokens:
            return ""

        if len(tokens) <= budget_tokens:
            return _reconstruct(tokens)

        _mark_tag_tokens(tokens)

        if self._model_available:
            try:
                return self._model_compress(tokens, budget_tokens)
            except Exception as exc:
                logger.warning("LLMLingua-2 compression failed, using extractive: %s", exc)
        return self._extractive_compress(tokens, budget_tokens)


    def _model_compress(
        self,
        tokens: list[_TokenEntry],
        budget_tokens: int,
    ) -> str:
        import torch  # type: ignore[import-untyped]

        text = _reconstruct(tokens)
        inputs = self._tokenizer(  # type: ignore[union-attr]
            text,
            return_tensors="pt",
            truncation=True,
            max_length=512,
            return_offsets_mapping=True,
        )
        offset_mapping = inputs.pop("offset_mapping")[0].tolist()

        with torch.no_grad():
            outputs = self._model(**inputs)  # type: ignore[misc]
            logits = outputs.logits[0]
            probs = torch.softmax(logits, dim=-1)[:, 1].tolist()

        _map_subword_probs_to_tokens(tokens, text, offset_mapping, probs)

        return self._iterative_select(tokens, budget_tokens)


    def _extractive_compress(
        self,
        tokens: list[_TokenEntry],
        budget_tokens: int,
    ) -> str:
        text = _reconstruct(tokens)
        sentences = _split_sentences(text)

        if not sentences:
            return ""

        all_tags: set[str] = set()
        for token in tokens:
            for match in _TAG_PATTERN.finditer(token.text):
                all_tags.add(match.group())

        scored: list[tuple[float, int, str]] = []
        for idx, sentence in enumerate(sentences):
            s_tokens = sentence.split()
            tag_count = sum(1 for t in s_tokens if _TAG_PATTERN.search(t))
            density = tag_count / max(len(s_tokens), 1)
            position_bias = 1.0 / (1.0 + idx * 0.1)
            scored.append((density + position_bias, idx, sentence))

        scored.sort(key=lambda x: x[0], reverse=True)

        selected: list[tuple[int, str]] = []
        used_tokens = 0
        covered_tags: set[str] = set()

        uncovered_tag_tokens = sum(
            len(tag.split()) for tag in all_tags
        )
        effective_budget = budget_tokens - uncovered_tag_tokens

        for _score, idx, sentence in scored:
            s_tokens = sentence.split()
            s_len = len(s_tokens)

            new_covered: set[str] = set()
            for tag in all_tags - covered_tags:
                if tag in sentence:
                    new_covered.add(tag)

            freed = sum(len(t.split()) for t in new_covered)

            if used_tokens + s_len > effective_budget + freed:
                continue

            selected.append((idx, sentence))
            used_tokens += s_len
            covered_tags |= new_covered
            effective_budget += freed

        selected.sort(key=lambda x: x[0])

        result = " ".join(s for _, s in selected)

        result = _ensure_tags(tokens, result)

        return result


    def _iterative_select(
        self,
        tokens: list[_TokenEntry],
        budget_tokens: int,
    ) -> str:
        lo, hi = 0.0, 1.0
        best_result = ""
        best_count = 0

        for _ in range(self._MAX_ITERATIONS):
            threshold = (lo + hi) / 2.0
            selected = [
                t for t in tokens
                if t.is_tag_token or t.preserve_probability >= threshold
            ]
            count = len(selected)

            if count <= 0:
                hi = threshold
                continue

            ratio = count / budget_tokens
            if abs(ratio - 1.0) <= self._TOLERANCE:
                return _reconstruct(selected)

            if count > budget_tokens:
                lo = threshold
            else:
                hi = threshold

            if count <= budget_tokens * (1 + self._TOLERANCE):
                if count > best_count:
                    best_result = _reconstruct(selected)
                    best_count = count

        if best_result:
            return best_result

        ranked = sorted(
            tokens,
            key=lambda t: (t.is_tag_token, t.preserve_probability),
            reverse=True,
        )
        return _reconstruct(ranked[:budget_tokens])


def _tokenise(text: str) -> list[_TokenEntry]:
    return [_TokenEntry(text=t) for t in text.split() if t]


def _reconstruct(tokens: list[_TokenEntry]) -> str:
    return " ".join(t.text for t in tokens)


def _mark_tag_tokens(tokens: list[_TokenEntry]) -> None:
    for token in tokens:
        if _TAG_PATTERN.search(token.text):
            token.is_tag_token = True
            token.preserve_probability = 1.0


def _split_sentences(text: str) -> list[str]:
    parts = re.split(r"(?<=[.!?\n])\s+", text)
    return [p.strip() for p in parts if p.strip()]


def _ensure_tags(
    original_tokens: list[_TokenEntry],
    compressed: str,
) -> str:
    original_tags = set()
    for token in original_tokens:
        for match in _TAG_PATTERN.finditer(token.text):
            original_tags.add(match.group())

    missing = [tag for tag in original_tags if tag not in compressed]
    if missing:
        compressed = compressed.rstrip() + " " + " ".join(sorted(missing))

    return compressed


def _map_subword_probs_to_tokens(
    tokens: list[_TokenEntry],
    text: str,
    offset_mapping: list[list[int]],
    probs: list[float],
) -> None:
    char_spans: list[tuple[int, int]] = []
    pos = 0
    for token in tokens:
        idx = text.find(token.text, pos)
        if idx == -1:
            idx = pos
        char_spans.append((idx, idx + len(token.text)))
        pos = idx + len(token.text)

    for tok_idx, (tok_start, tok_end) in enumerate(char_spans):
        if tokens[tok_idx].is_tag_token:
            continue
        max_prob = 0.0
        for sw_idx, (sw_start, sw_end) in enumerate(offset_mapping):
            if sw_start == 0 and sw_end == 0:
                continue
            if sw_end > tok_start and sw_start < tok_end:
                max_prob = max(max_prob, probs[sw_idx])
        tokens[tok_idx].preserve_probability = max_prob
