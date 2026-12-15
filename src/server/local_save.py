"""Publish locally, then enrich a detached lecture without rewriting live sections."""
import logging
import re
from collections import Counter

from src.server.conspect_storage import clean_label
from src.server.final_assembly import Generations
from src.server.note_builder import NoteBuilder
from src.server.orchestrator import NotePart
from src.server.text_processing import chunks, edit_prompt, plausible_edit

log = logging.getLogger(__name__)


def sections(snap):
    # Stable sort keeps the arrival order of legacy entries with identical times.
    items = [(p.at, False, p.markdown()) for p in snap.parts]
    for e in snap.inputs():
        source, text = e['source'], e['text']
        items.append((e['at'], source == 'audio', NotePart([(source, text)], e['at']).markdown()))
    speech = []
    for _, editable, text in sorted(items, key=lambda item: item[0]):
        if editable:
            speech.append(text)
            continue
        if speech:
            yield True, ' '.join(speech)
            speech.clear()
        yield False, text
    if speech:
        yield True, ' '.join(speech)


def local_note(snap):
    body = '\n\n'.join(text for _, text in sections(snap))
    pairs = [p for p in snap.pairs if p.status == 'ready' and p.answer.strip()]
    if not (body.strip() or pairs or snap.slides):
        body = '\n\n'.join(q for q, _ in snap.unanswered + snap.candidates)
    if not (body.strip() or pairs or snap.slides):
        if not (snap.audio_files or snap.audio_chunks):
            raise ValueError('Нет текста или слайдов для сохранения')
        body = 'Речь не обнаружена.' if snap.audio_done else 'Аудио сохранено. Идёт распознавание…'
    return NoteBuilder.render(body, snap.slides, pairs, clean_label(snap.title, 'Лекция'),
                              clean_label(snap.topic, 'Без темы'),
                              'legacy' if snap.version == 1 else 'not_applicable')


def numbers(text):
    return Counter(re.findall(r'\d+(?:[.,]\d+)?', text))


async def enrich(snap, frame, builder, original):
    storage, ai = builder.storage, builder.ai
    if frame:
        try:
            slide = await frame.complete(ai)
            if slide:
                snap.slides.append(slide)
                snap.slides.sort(key=lambda s: s['id'])
        except Exception:
            log.warning('Could not complete final slide')
    body = []
    for editable, text in sections(snap):
        if not editable:
            body.append(text)
            continue
        edits = []
        for piece in chunks(text, 2800):
            try:
                edit = await ai.chat(edit_prompt(piece))
                if (plausible_edit(piece, edit) and not numbers(piece) - numbers(edit)
                        and len(edit.strip()) >= len(piece.strip()) * .55
                        and not edit.lstrip().startswith(('{', '[TASK:', '~~~json', '```json'))):
                    edits.append(edit.strip())
                    continue
            except Exception:
                log.warning('Keeping original speech after editing failure')
            body.append(text)
            break
        else:
            body.append('\n\n'.join(edits))
    pairs = [p for p in snap.pairs if p.status == 'ready' and p.answer.strip()]
    snap.pairs = pairs
    try:
        pairs = await snap.complete_questions(Generations(ai), snap.inputs())
    except Exception:
        log.warning('Keeping completed question cards')
    if not (body or pairs or snap.slides):
        return
    prepared = await builder.prepare('\n\n'.join(body), snap.slides, pairs, snap.title, snap.topic,
                                     original['review'])
    # Do not overwrite an external edit made while the model was running.
    if storage.read(snap.id) == original['full']:
        meta = storage.metadata(snap.id)
        storage.write_mode(snap.id, 'full', prepared['full'])
        meta.update(title=prepared['title'], topic=prepared['topic'])
        storage.write_meta(snap.id, meta)
