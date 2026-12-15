"""Regression cases for the cutoff between committed work and unfinished input."""
import asyncio
import json
import queue
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.server import server
from src.server.orchestrator import AppState, BACKLOG_THRESHOLD
from src.llm.client import LLMError
from tests.test_v2 import ScriptAI


def payload(prompt):
    return json.loads(prompt.split('DATA_JSON:\n', 1)[1])


class FeedbackTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with patch.object(server, 'DEFAULT_DIR', Path(tmp.name)), patch.object(server, 'LLMClient', ScriptAI):
            self.s = server.Session()
        self.o = self.s.orch
        await self.s.start(audio=False)
        self.addAsyncCleanup(self.s.cancel)

    async def test_clean_text_inline_review_and_no_extra_final(self):
        s, o = self.s, self.o
        clean = 'При нагревании металлический стержень удлиняется.'
        await o.ingest_text(clean + ' Удлиняется, и вот этот, э…')
        s.ai.replies = [json.dumps({'num_normalised': 1, 'normalised': {clean: False},
                                    'leftover': {'вот этот': 'left'}})]
        await o.process_now()
        self.assertEqual(o.note_parts, [clean])
        await o.format_now()
        await o.format_now()
        self.assertEqual([p.splitlines()[0] for p in s.ai.calls], ['[TASK:normalise]', '[TASK:edit]'])
        result = await s.save('Физика', 'Занятие')
        self.assertEqual(result['content'].strip(), '# Физика\n\n' + clean)
        self.assertFalse(any(p.startswith(('[TASK:review]', '[TASK:final]')) for p in s.ai.calls))
        self.assertIn('проверь факты', s.ai.calls[1])
        self.assertEqual(o.raw_entries, [])

    async def test_direct_save_of_raw_sample_with_dangling_phrase(self):
        await self.o.ingest_text('При нагревании металл расширяется. И вот если мы…')
        result = await self.s.save('Физика', 'Теплота')
        self.assertEqual(result['content'].strip(), '# Физика\n\nПри нагревании металл расширяется.')
        self.assertFalse(any(p.startswith('[TASK:normalise]') for p in self.s.ai.calls))

    async def test_context_before_queue_and_only_ready_cards(self):
        s, o = self.s, self.o
        events = []
        o.on_qa_update(events.append)
        await o.ingest_text('При нагревании металл расширяется.')
        await o.process_now()
        await o.format_now()
        original = s.ai.chat
        gate, entered = asyncio.Event(), asyncio.Event()
        async def hold_answer(prompt, image=None):
            if prompt.startswith('[TASK:answer]'):
                self.assertIn('металл расширяется', payload(prompt)['context'])
                self.assertEqual(payload(prompt)['question'], 'А почему так?')
                entered.set()
                await gate.wait()
                return 'Среднее расстояние между атомами увеличивается.'
            return await original(prompt, image)
        s.ai.chat = hold_answer
        await o.ingest_text('Чё как жизнь? А почему так?')
        await o.process_now()
        await asyncio.wait_for(entered.wait(), 1)
        self.assertEqual(len(o._answers), 1)
        self.assertEqual(s.snapshot()['pairs'], [])
        self.assertEqual(events, [])
        self.assertNotIn('Чё как жизнь?', o.note_parts)
        gate.set()
        await asyncio.gather(*o._answers)
        self.assertEqual([p['question'] for p in events[0]], ['А почему так?'])
        self.assertEqual(events[0][0]['status'], 'ready')
        self.assertTrue(events[0][0]['answer'])
        normal = [payload(p) for p in s.ai.calls if p.startswith('[TASK:normalise]')]
        self.assertIn('металл расширяется', normal[1]['previous'])
        self.assertEqual(len([p for p in s.ai.calls if p.startswith('[TASK:question_context]')]), 2)

    async def test_periodic_worker_only_edits_new_blocks(self):
        s, o = self.s, self.o
        await s.cancel()
        with patch.dict('os.environ', {'FORMAT_INTERVAL': '45'}):
            self.assertEqual(type(o)(s.ai).format_interval, 45)
        o.format_interval = 0.02
        await s.start(audio=False)
        edited = asyncio.Queue()
        def note_update(_):
            if o.parts and not o.blocks:
                edited.put_nowait(o.parts[-1].markdown())
        o.on_note_update(note_update)
        for text in ('Первое определение.', 'Следующее утверждение.'):
            await o.ingest_text(text)
            await o.process_now()
            while await asyncio.wait_for(edited.get(), 1) != text:
                pass
        await asyncio.sleep(.06)
        calls = [payload(p)['source'] for p in s.ai.calls if p.startswith('[TASK:edit]')]
        self.assertEqual(calls, ['Первое определение.', 'Следующее утверждение.'])
        self.assertFalse(any(p.startswith('[TASK:review]') for p in s.ai.calls))

    async def test_fresh_speech_precedes_isolated_retry_and_success_releases_inputs(self):
        o, ai = self.o, self.s.ai
        first, second = 'Первая фраза.', 'Вторая фраза.'
        await o.ingest_text(first)
        await o.process_now()
        ai.replies = [LLMError('temporary')]
        await o.format_now()
        await o.ingest_text(second)
        await o.process_now()
        await o.format_now()
        await o.format_now()
        edits = [payload(p)['source'] for p in ai.calls if p.startswith('[TASK:edit]')]
        self.assertEqual(edits, [first, second, first])
        self.assertEqual(o.note_parts, [first, second])
        self.assertFalse(o.blocks)
        self.assertFalse(o.raw_entries)

    async def test_rejected_edit_logs_reason_and_sizes_without_lecture_text(self):
        line = 'Приватная запись содержит число 42.'
        await self.o.ingest_text(line)
        await self.o.process_now()
        with self.assertLogs('src.server.orchestrator', level='WARNING') as logs:
            self.s.ai.replies = ['Приватный ответ без числа.', LLMError('Приватная ошибка')]
            await self.o.format_now()
            await self.o.format_now()
        output = '\n'.join(logs.output)
        self.assertIn('reason=missing_numbers', output)
        self.assertIn('reason=LLMError', output)
        self.assertIn('attempt=2', output)
        self.assertIn('blocks=1', output)
        self.assertIn('prompt_chars=', output)
        self.assertIn('reply_chars=', output)
        self.assertNotIn('Приватн', output)

    async def test_invalid_output_is_deferred_once_and_following_question_survives(self):
        s, o = self.s, self.o
        invalid = ['', '{"num_normalised":1,"normalised":{"x":false,"x":true},"leftover":null}',
                   LLMError('Пустой, оборванный или некорректный ответ модели'),
                   RuntimeError('Соединение прервано')]
        lines = []
        for i, reply in enumerate(invalid):
            lines.append(f'Значение равно {i}.')
            await o.ingest_text(lines[-1])
            s.ai.replies = [reply]
            await o.process_now()
            await o.process_now()
            self.assertFalse(o.pending)
            self.assertFalse(o.blocks)
        await o.ingest_text('Что такое вектор?')
        await o.process_now()
        await asyncio.gather(*o._answers)
        self.assertEqual(o.qa_pairs[0].question, 'Что такое вектор?')
        self.assertEqual(len({p for p in s.ai.calls if p.startswith('[TASK:normalise]')}), 5)
        self.assertEqual(len([p for p in s.ai.calls if p.startswith('[TASK:normalise]')]), 5)
        s.ai.replies = [' ']
        await o.format_now()
        self.assertTrue(o.blocks)
        self.assertIn('Что такое вектор?', o.raw_entries)
        await o.format_now()
        self.assertEqual(len([p for p in s.ai.calls if p.startswith('[TASK:edit]')]), 2)
        self.assertFalse(o.blocks)
        s.ai.replies = ['{"audio":{"0":" "}}'] * 2
        with self.assertRaises(RuntimeError):
            await s.save()
        self.assertTrue(s.storage.draft_path.exists())
        self.assertEqual([e['text'] for e in json.loads(s.storage.draft_path.read_text())['pending']], lines)
        saved = await s.save('Математика', 'Тема')
        for line in lines:
            self.assertEqual(saved['content'].count(line), 1)
            self.assertLess(saved['content'].index(line), saved['content'].index('Что такое вектор?'))

    async def test_backlog_wakes_normaliser_and_coalesces_publications(self):
        s, o = self.s, self.o
        ready, events = asyncio.Event(), []
        def observe(snapshot):
            events.append(snapshot)
            if len(o.blocks) == BACKLOG_THRESHOLD:
                ready.set()
        o.on_note_update(observe)
        lines = [f'Фраза {i}.' for i in range(BACKLOG_THRESHOLD)]
        for line in lines:
            s.incoming.put_nowait((line, 'audio'))
        await asyncio.wait_for(ready.wait(), 1)
        self.assertEqual(o.note_parts, lines)
        self.assertEqual(len(events), 2)  # one intake snapshot, one normalised snapshot
        self.assertEqual([payload(p)['source'].splitlines() for p in s.ai.calls], [lines])

    async def test_live_worker_recovers_while_more_speech_is_arriving(self):
        s, o = self.s, self.o
        entered, release, answered = asyncio.Event(), asyncio.Event(), asyncio.Event()
        original = s.ai.chat
        seen = []

        async def delayed(prompt, image=None):
            if prompt.startswith('[TASK:normalise]'):
                seen.append(payload(prompt)['source'])
                if len(seen) == 1:
                    entered.set()
                    await release.wait()
                    raise LLMError('Пустой, оборванный или некорректный ответ модели')
            return await original(prompt, image)
        s.ai.chat = delayed
        o.on_qa_update(lambda _: answered.set())
        first = [f'Первый блок {i}.' for i in range(BACKLOG_THRESHOLD)]
        second = ['Матрица состоит из строк.', 'Что такое ранг?']
        for line in first:
            s.incoming.put_nowait((line, 'audio'))
        await asyncio.wait_for(entered.wait(), 1)
        for line in second:
            s.incoming.put_nowait((line, 'audio'))
        await s.incoming.join()
        release.set()
        await asyncio.wait_for(answered.wait(), 1)
        self.assertEqual([p.splitlines() for p in seen], [first, second])
        self.assertEqual(o.note_parts, second)
        self.assertEqual([e['text'] for e in o.deferred], first)
        self.assertEqual(o.state, AppState.CONSPECTING)
        await o.format_now()
        saved = await s.save('Алгебра', 'Матрицы')
        positions = [saved['content'].index(line) for line in first + second]
        self.assertEqual(positions, sorted(positions))

    async def test_failed_question_check_does_not_discard_its_neighbours(self):
        s, o = self.s, self.o
        line = 'Ось направлена вверх. Что такое ось? Что такое вектор?'
        await o.ingest_text(line)
        normal = json.dumps({'num_normalised': 3, 'normalised': {'Ось направлена вверх.': False,
                             'Что такое ось?': True, 'Что такое вектор?': True}, 'leftover': None})
        s.ai.replies = [normal, 'broken json']
        await o.process_now()
        await asyncio.gather(*o._answers)
        self.assertEqual(o.note_parts, ['Ось направлена вверх.', 'Что такое вектор?'])
        self.assertEqual([p.question for p in o.qa_pairs], ['Что такое вектор?'])
        self.assertFalse(o.deferred)

    async def test_semantic_slide_history_is_private_and_scoped_to_recording(self):
        from tests.test_v2 import SlideTests
        s = self.s
        await s.cancel()
        await s.start(audio=False, screen=True)
        s.tracker.stable_frames = 1
        images = SlideTests()
        a, b, c = images.image(), images.image(cursor=True), images.image(extra=True)
        first = {'description': '## Матрицы', 'summary': 'PRIVATE: определение матрицы', 'duplicate_of': None}
        second = dict(first, description='## Другое оформление', summary='Другими словами', duplicate_of=1)
        third = dict(first, description='## Ранг матрицы', summary='PRIVATE: ранг')
        s.ai.replies = [json.dumps(r) for r in (first, second, third)]
        with patch.object(s, 'broadcast', wraps=s.broadcast) as broadcast:
            self.assertEqual((await s.accept_slide(a, 'window'))['status'], 'ready')
            self.assertEqual(await s.accept_slide(b, 'window'), {'status': 'known', 'slide_id': 1})
            self.assertEqual((await s.accept_slide(b, 'window'))['status'], 'known')
            self.assertEqual((await s.accept_slide(c, 'window'))['slide_id'], 2)
            public = [call.args[0]['slide'] for call in broadcast.await_args_list if call.args[0]['type']=='slide']
        self.assertEqual([slide['description'] for slide in public], [first['description'], third['description']])
        self.assertNotIn('PRIVATE', str(s.snapshot()))
        self.assertEqual([payload(p) for p in s.ai.calls], [[], [{'id': 1, 'summary': first['summary']}],
                                                              [{'id': 1, 'summary': first['summary']}]])
        await self.o.ingest_text('Исходная речь.')
        s.ai.replies = ['invalid final'] * 2
        with self.assertRaises(RuntimeError):
            await s.save()
        self.assertFalse(s.slide_summaries)
        self.assertNotIn('PRIVATE', s.storage.draft_path.read_text())
        saved = await s.save()
        for file in s.storage.bundle(saved['id']).iterdir():
            self.assertNotIn('PRIVATE', file.read_text())
        await s.start(audio=False, screen=True)
        s.tracker.stable_frames = 1
        s.ai.replies = [json.dumps(first)]
        await s.accept_slide(a, 'window')
        self.assertEqual(payload(s.ai.calls[-1]), [])
        await s.cancel()
        self.assertFalse(s.slide_summaries)

    async def test_retry_of_failed_frame_can_resolve_to_existing_slide(self):
        from tests.test_v2 import SlideTests
        s = self.s
        await s.cancel()
        await s.start(audio=False, screen=True)
        s.tracker.stable_frames = 1
        images = SlideTests()
        a, b = images.image(), images.image(extra=True)
        ready = {'description': 'Текст', 'summary': 'Идея', 'duplicate_of': None}
        s.ai.replies = [json.dumps(ready), json.dumps(dict(ready, duplicate_of=100)),
                        json.dumps(dict(ready, duplicate_of=1))]
        await s.accept_slide(a, 'window')
        self.assertEqual((await s.accept_slide(b, 'window'))['status'], 'error')
        self.assertEqual((await s.accept_slide(b, 'window'))['status'], 'known')
        self.assertEqual(s.slide_summaries, {1: 'Идея'})
        with patch.object(s, 'broadcast', wraps=s.broadcast) as broadcast:
            self.assertEqual(await s.retry_slide(2, b, 'window'), {'status': 'known', 'slide_id': 1})
            broadcast.assert_awaited_with({'type': 'slide_removed', 'id': 2})
        self.assertEqual([sld['id'] for sld in s.orch.slides], [1])
        self.assertEqual((await s.accept_slide(b, 'window'))['slide_id'], 1)
        self.assertEqual(len(s.ai.calls), 3)

    async def test_long_final_assembly_preserves_manual_note_and_audio(self):
        s, o = self.s, self.o
        entries = [f'Фрагмент {i}. ' + 'Текст занятия. ' * 520 for i in range(4)]
        manual = 'Личная заметка. ' * 600
        for line in entries:
            await o.ingest_text(line)
        await o.ingest_text(manual, 'manual')
        result = await s.save('Длинная лекция', 'Тема')
        for i in range(len(entries)):
            self.assertEqual(result['content'].count(f'Фрагмент {i}.'), 1)
        self.assertEqual(result['content'].count('Текст занятия.'), 520 * len(entries))
        self.assertEqual(result['content'].count(manual.strip()), 1)
        calls = [payload(p) for p in s.ai.calls if p.startswith('[TASK:final]')]
        self.assertGreater(len(calls), 1)
        self.assertEqual(''.join(e['text'] for call in calls for e in call['unformatted']),
                         ''.join(line.strip() for line in entries))

    async def test_all_null_audio_result_retains_recoverable_draft(self):
        await self.o.ingest_text('Полезная фраза.')
        self.s.ai.replies = ['{"audio":{"0":null}}'] * 2
        with self.assertRaisesRegex(RuntimeError, 'Черновик сохранён'):
            await self.s.save()
        self.assertIn('Полезная фраза.', self.s.storage.draft_path.read_text(encoding='utf-8'))

    async def _hold_work(self, tags):
        """Simulate a provider returning successfully *after* observing cancellation."""
        original = self.s.ai.chat
        entered = {tag: asyncio.Event() for tag in tags}
        release = asyncio.Event()
        async def delayed(prompt, image=None):
            tag = prompt.splitlines()[0]
            if tag in entered:
                entered[tag].set()
                try:
                    await release.wait()
                except asyncio.CancelledError:
                    await release.wait()
            return await original(prompt, image)
        self.s.ai.chat = delayed
        return entered, release

    async def test_cancel_during_normalise_starts_new_session_before_old_result(self):
        s, o = self.s, self.o
        await o.ingest_text('Старая лекция.')
        entered, release = await self._hold_work(['[TASK:normalise]'])
        worker = asyncio.create_task(o.process_now())
        await asyncio.wait_for(entered['[TASK:normalise]'].wait(), 1)
        try:
            await asyncio.wait_for(s.cancel(), 1)
            self.assertFalse(worker.done())
            self.assertFalse(s.storage.list_all())
            self.assertFalse(s.ai.calls)
            await s.start(audio=False)
            await o.ingest_text('Новая лекция.')
        finally:
            release.set()
            await asyncio.gather(worker, return_exceptions=True)
        self.assertEqual(o.state, AppState.CONSPECTING)
        self.assertFalse(o.blocks)
        self.assertEqual([p['text'] for p in o.pending], ['Новая лекция.'])
        self.assertFalse(any(p.startswith(('[TASK:final]', '[TASK:review]')) for p in s.ai.calls))

    async def test_save_while_normalising_and_formatting_has_exactly_one_copy(self):
        s, o = self.s, self.o
        committed, editing, pending = 'Готовая часть.', 'Второй фрагмент.', 'Третья реплика.'
        await o.ingest_text(committed)
        await o.process_now()
        await o.format_now()
        await o.ingest_text(editing)
        await o.process_now()
        await o.ingest_text(pending)
        entered, release = await self._hold_work(['[TASK:edit]', '[TASK:normalise]'])
        workers = [asyncio.create_task(o.format_now()), asyncio.create_task(o.process_now())]
        await asyncio.wait_for(asyncio.gather(*(gate.wait() for gate in entered.values())), 1)
        # Recognised on the audio thread, callback not yet dispatched on the event loop.
        inbox = s.stt_inbox = queue.SimpleQueue()
        inbox.put('Четвёртая реплика.')
        await s.incoming.put(('Ручная пометка', 'manual'))
        try:
            result = await asyncio.wait_for(s.save('Занятие', 'Тема'), 1)
            self.assertTrue(all(not task.done() for task in workers))
            prompt, = [payload(p) for p in s.ai.calls if p.startswith('[TASK:final]')]
            self.assertEqual(prompt['context'], committed)
            self.assertEqual([e['text'] for e in prompt['unformatted']],
                             [editing, pending, 'Четвёртая реплика.'])
            for marker in (committed, editing, pending, 'Ручная пометка', 'Четвёртая реплика.'):
                self.assertEqual(result['content'].count(marker), 1)
            await s.start(audio=False)
            inbox.put('Поздний результат Whisper.')
            s._drain_stt(inbox)
        finally:
            release.set()
            await asyncio.gather(*workers, return_exceptions=True)
        self.assertFalse(o.snapshot()['text'])
        self.assertTrue(s.incoming.empty())
