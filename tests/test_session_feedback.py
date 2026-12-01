"""Regression cases for the cutoff between committed work and unfinished input."""
import asyncio
import json
import queue
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from src.server import server
from src.server.orchestrator import AppState, NormalizationError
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

    async def test_clean_text_and_one_review_at_save(self):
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
        self.assertEqual(sum(p.startswith('[TASK:review]') for p in s.ai.calls), 1)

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

    async def test_invalid_output_leaves_inputs_for_retry(self):
        s, o = self.s, self.o
        await o.ingest_text('Значение равно 42.')
        for reply in ('', json.dumps({'num_normalised': 1, 'normalised': {'Вот готовый конспект:': False},
                                      'leftover': None}), '{"num_normalised":1,"normalised":{"x":false,"x":true},"leftover":null}'):
            s.ai.replies = [reply]
            with self.assertRaises(NormalizationError):
                await o.process_now()
            self.assertEqual(len(o.pending), 1)
            self.assertFalse(o.blocks)
        await o.process_now()
        s.ai.replies = [' ']
        with self.assertRaises(ValueError):
            await o.format_now()
        self.assertEqual(len(o.blocks), 1)
        self.assertFalse(o.parts)
        s.ai.replies = ['{"audio":{"0":" "}}']
        with self.assertRaises(RuntimeError):
            await s.save()
        self.assertTrue(s.storage.draft_path.exists())
        saved = await s.save('Математика', 'Тема')
        self.assertEqual(saved['content'].count('Значение равно 42.'), 1)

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
                         ''.join(line.strip() for line in entries) + manual.strip())

    async def test_all_null_audio_result_retains_recoverable_draft(self):
        await self.o.ingest_text('Полезная фраза.')
        self.s.ai.replies = ['{"audio":{"0":null}}']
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
            self.assertEqual(prompt['formatted'], [committed])
            self.assertEqual([e['text'] for e in prompt['unformatted']],
                             [editing, pending, 'Ручная пометка', 'Четвёртая реплика.'])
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
