"""Detached save inputs, recovery schema and save-only completion of pending work."""
import asyncio
from dataclasses import dataclass
import re
from typing import Literal
import time
import uuid

from pydantic import BaseModel, Field
from typing_extensions import TypedDict

from src.server.orchestrator import (MAX_QUESTIONS, NotePart, QAPair, answer_prompt,
                                     parse_relevance, relevance_prompt)
from src.server.final_assembly import assemble_unfinished
from src.server.text_processing import model_text
from src.utils.screens.vision_processor import VisionProcessor


class DraftEntry(TypedDict):
    text: str
    source: Literal['audio', 'manual']
    at: float

class DraftBlock(DraftEntry):
    id: int

class DraftSlide(TypedDict):
    id: int
    title: str
    description: str
    status: Literal['ready', 'error']

class LectureSnapshot(BaseModel):
    # Existing unversioned drafts can be retried without a full transcript review.
    version: Literal[1, 2] = 1
    cache: dict[str, str] = Field(default_factory=dict)
    unanswered: list[tuple[str, str]] = Field(default_factory=list)
    candidates: list[tuple[str, str]] = Field(default_factory=list)
    recent: str = ''
    labels: tuple[str, str] | None = None
    cutoff: float = 0
    media_pending: bool = False
    # Legacy inline audio. New snapshots reference immutable PCM blocks by SHA-256.
    audio_chunks: list[tuple[float, str]] = Field(default_factory=list)
    audio_files: list[str] = Field(default_factory=list)
    audio_done: int = Field(default=0, ge=0)
    audio_rate: int = Field(default=16000, gt=0)
    id: str = Field(pattern=r'^[0-9a-f]{32}$')
    title: str
    topic: str
    raw_entries: list[str]
    blocks: list[DraftBlock]
    parts: list[NotePart]
    pending: list[DraftEntry]
    tail: str
    tail_at: float
    slides: list[DraftSlide]
    pairs: list[QAPair]

    @classmethod
    def capture(cls, o, title, topic, media_pending):
        # Pydantic copies containers, but not every dataclass. Detach both.
        return cls(version=2, id=uuid.uuid4().hex, title=title, topic=topic,
                   raw_entries=[], blocks=o.blocks, parts=o.parts,
                   pending=sorted(o.deferred + o.pending, key=lambda e: e['at']),
                   tail=o.tail, tail_at=o.tail_at,
                   slides=[s for s in o.slides if s['status'] == 'ready'],
                   pairs=o.qa_pairs, unanswered=list(o.unanswered.values()),
                   candidates=o.candidates, recent=o._recent,
                   media_pending=media_pending, cutoff=time.perf_counter() - o.started_at).model_copy(deep=True)

    def inputs(self):
        items = [dict(b, normalized=True) for b in self.blocks]
        if self.tail:
            items.append({'text': self.tail, 'source': 'audio', 'at': self.tail_at})
        items.extend(self.pending)
        return sorted(items, key=lambda e: e['at'])

    def has_material(self):
        return bool(self.parts or self.inputs() or self.slides or self.pairs or
                    self.unanswered or self.candidates or self.media_pending or self.audio_files or self.audio_chunks)

    async def assemble(self, runner):
        inputs = self.inputs()
        additions = await assemble_unfinished(runner.ai, self.parts, inputs, runner)
        parts = self.parts + [NotePart([(e['source'], e['text'])], e['at']) for e in additions]
        parts.sort(key=lambda p: p.at)
        body = '\n\n'.join(p.markdown() for p in parts)
        pairs = await self.complete_questions(runner, additions)
        if not (body.strip() or pairs or self.slides):
            raise ValueError('Модель пропустила весь материал. Сборку можно повторить.')
        review = 'not_applicable'
        if any(origin == 'audio' for p in parts for origin, _ in p.sections):
            review = 'inline' if runner.ai.provider != 'mock' else 'mock'
            if self.version == 1 and self.parts:
                review = 'legacy'
        return body, pairs, review

    async def complete_questions(self, runner, additions):
        pairs = list(self.pairs)
        # Questions that passed the relevance filter keep their exact previous context.
        for question, context in self.unanswered:
            if len(pairs) >= MAX_QUESTIONS:
                break
            answer = await runner.request(answer_prompt(question, context), model_text)
            pairs.append(QAPair(question, answer, 'ready'))

        candidates = list(self.candidates)
        previous = self.recent
        slide = self.slides[-1]['description'][:4000] if self.slides else ''
        for e in additions:
            if e['source'] != 'audio' or e.get('normalized'):
                continue
            # A save can precede the very first normalisation. Only examine
            # previously unprocessed speech, never manual notes or finished cards.
            for sentence in re.split(r'(?<=[.!?])\s+|\n+', e['text']):
                if sentence.rstrip().endswith('?'):
                    candidates.append((sentence.strip(), (slide + '\n' + previous).strip()))
                else:
                    previous = (previous + '\n' + sentence)[-6000:]
        seen = {' '.join(p.question.casefold().split()) for p in pairs}
        for question, context in candidates:
            if len(pairs) >= MAX_QUESTIONS:
                break
            key = ' '.join(question.casefold().split())
            if key in seen:
                continue
            seen.add(key)
            if await runner.request(relevance_prompt(question, context), parse_relevance):
                answer = await runner.request(answer_prompt(question, context), model_text)
                pairs.append(QAPair(question, answer, 'ready'))
        return pairs


@dataclass
class PendingFrame:
    """Only RAM, including the private summary index. Never part of the JSON draft."""
    image: bytes
    source: str
    tracker: object
    summaries: dict
    slide_id: int
    retry: bool = False
    inspected: bool = False

    async def complete(self, ai):
        if not self.inspected:
            if self.retry:
                sig = await asyncio.to_thread(self.tracker.identify, self.image)
                if not self.tracker.similar(self.tracker.failed_frames[self.slide_id][1], sig[1]):
                    return None
            else:
                status, _, _ = await asyncio.to_thread(self.tracker.inspect, self.image, self.source)
                if status != 'new':
                    return None
            self.inspected = True
        result = await VisionProcessor(ai).describe_slide(self.image, self.summaries)
        if result.duplicate_of is not None:
            return None
        title = result.description.splitlines()[0].lstrip('# ').strip()[:100]
        return dict(id=self.slide_id, status='ready', description=result.description,
                    title=title or f'Слайд {self.slide_id}')
