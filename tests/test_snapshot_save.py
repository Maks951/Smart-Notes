"""Regressions for saving a frozen lecture. No network, microphone or Whisper download."""
import asyncio
import json
import os
from pathlib import Path
import queue
import tempfile
import threading
import time
import unittest
from unittest.mock import patch

import httpx
import numpy as np

from src.llm.client import LLMClient, LLMError, InvalidReply, OutputLimit
from src.server import server, conspect_storage
from src.server.orchestrator import AppState, QAPair
from src.server.final_assembly import Generations, assemble_unfinished
from src.utils.audio.stt_engine import STTEngine
from tests.test_v2 import ScriptAI


def payload(p):
    return json.loads(p.split('DATA_JSON:\n', 1)[1])


class SnapshotSaveTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        for setting in (patch.object(server, 'DEFAULT_DIR', Path(tmp.name)),
                        patch.object(server, 'LLMClient', ScriptAI)):
            setting.start()
            self.addCleanup(setting.stop)
        self.s = server.Session()
        self.o = self.s.orch
        await self.s.start(audio=False)
        self.addAsyncCleanup(self.s.cancel)

    async def test_checkpoint_restores_inbox_and_pending_pcm_once(self):
        self.s.stt_inbox = queue.SimpleQueue()
        self.s.stt_inbox.put(('Получено.', 'audio', 0.0))
        self.s.stt = STTEngine()
        self.s.stt.feed_audio(np.ones(400, dtype=np.float32))
        await self.s.checkpoint()
        pcm, = self.s.storage.base_dir.glob('.smart-notes-audio-*/*.pcm')
        first_write = pcm.stat().st_mtime_ns
        await self.s.checkpoint()
        self.assertEqual(pcm.stat().st_mtime_ns, first_write)
        self.assertFalse(json.loads(self.s.storage.draft_path.read_text(encoding='utf8'))['audio_chunks'])
        recovered = server.Session()
        self.assertEqual(recovered.orch.state, AppState.STOPPED)
        with patch.object(STTEngine, 'transcribe_buffer', return_value='Остаток.') as decode:
            result = await recovered.save('Тест', 'Тема')
            await asyncio.gather(*recovered.jobs.values())
            result['content'] = recovered.storage.read(result['id'])
        self.assertFalse(pcm.exists())
        self.assertEqual(len(decode.call_args.args[0]), 400)
        self.assertEqual(result['content'].count('Получено.'), 1)
        self.assertEqual(result['content'].count('Остаток.'), 1)
        self.assertFalse(recovered.storage.draft_path.exists())
        await asyncio.gather(*recovered.jobs.values())

    async def test_old_pcm_draft_can_finish_without_recording_again(self):
        import base64
        snap = server.LectureSnapshot.capture(self.o, 'Тест', 'Тема', True)
        raw = np.linspace(-1, 1, 240, dtype=np.float32)
        snap.audio_chunks = [(2., base64.b64encode(raw).decode('ascii'))]
        self.s.storage.draft_path.write_text(snap.model_dump_json(), encoding='utf8')
        recovered = server.Session()
        with patch.object(STTEngine, 'transcribe_buffer', return_value='Фраза.') as decode:
            result = await recovered.save()
            await asyncio.gather(*recovered.jobs.values())
        np.testing.assert_array_equal(decode.call_args.args[0], raw)
        self.assertIn('Фраза.', recovered.storage.read(result['id']))

    async def test_blocked_audio_is_readable_and_restart_recovers_it(self):
        await self.o.ingest_text('Раньше.')
        engine = self.s.stt = STTEngine()
        engine.feed_audio(np.ones(250))
        release = threading.Event()
        entered = threading.Event()

        def wait_for_audio(_):
            entered.set()
            release.wait(5)
            return 'Поздний результат.'

        try:
            with patch.object(STTEngine, 'transcribe_buffer', side_effect=wait_for_audio):
                result = await asyncio.wait_for(self.s.save('Курс', 'Тема'), 2)
                self.assertTrue(await asyncio.to_thread(entered.wait, 2))
                self.assertIn('Раньше.', self.s.storage.read(result['id']))
                task = self.s.jobs[result['id']]
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        finally:
            release.set()
        restarted = server.Session()
        with patch.object(STTEngine, 'transcribe_buffer', return_value='Остаток.'):
            restarted.resume_audio()
            await asyncio.gather(*restarted.jobs.values())
        text = restarted.storage.read(result['id'])
        self.assertEqual(text.count('Раньше.'), 1)
        self.assertEqual(text.count('Остаток.'), 1)

    async def test_blocked_edit_does_not_block_local_save_or_lose_numbers(self):
        entered, release = asyncio.Event(), asyncio.Event()
        previous = self.s.ai.chat

        async def edit(prompt):
            if prompt.startswith('[TASK:edit]'):
                entered.set()
                await release.wait()
                return 'Скорость без чисел.'
            return await previous(prompt)

        self.s.ai.chat = edit
        await self.o.ingest_text('Скорость 120 км/ч.')
        result = await asyncio.wait_for(self.s.save('Курс', 'Тема'), 2)
        await asyncio.wait_for(entered.wait(), 2)
        self.assertEqual(self.s.storage.read(result['id']), result['content'])
        self.assertEqual(self.s.storage.metadata(result['id'])['available_modes'], ['full'])
        release.set()
        await asyncio.gather(*self.s.jobs.values())
        self.assertIn('120 км/ч.', self.s.storage.read(result['id']))
        self.assertEqual(self.s.storage.metadata(result['id'])['status'], 'ready')

    async def test_same_text_arrives_during_edit_only_old_id_released(self):
        o = self.o
        await o.ingest_text('Одинаковые слова.')
        await o.process_now()
        previous = self.s.ai.chat

        async def edit(prompt):
            self.assertIn('проверь факты', prompt)
            await o.ingest_text('Одинаковые слова.')
            return await previous(prompt)

        self.s.ai.chat = edit
        await o.format_now()
        self.assertEqual(list(o._raw), [2])
        self.assertEqual(o.raw_entries, ['Одинаковые слова.'])
        self.s.ai.chat = previous
        await o.process_now()
        await o.format_now()
        self.assertFalse(o.raw_entries)
        self.assertEqual(o.note_parts, ['Одинаковые слова.'] * 2)

    async def test_tail_and_shared_raw_survive_until_committed(self):
        o = self.o
        await o.ingest_text('Начало. Следующее')
        await o.process_now()
        await o.format_now()
        self.assertEqual(o.raw_entries, ['Начало. Следующее'])
        await o.ingest_text('предложение.')
        await o.process_now()
        self.assertEqual(len(o.raw_entries), 2)
        await o.format_now()
        self.assertEqual(o.raw_entries, [])
        self.assertEqual(' '.join(' '.join(o.note_parts).split()), 'Начало. Следующее предложение.')

    async def test_deferred_survives_later_success(self):
        o = self.o
        await o.ingest_text('Старая фраза.')
        self.s.ai.replies = ['broken']
        await o.process_now()
        await o.ingest_text('Новое утверждение.')
        await o.process_now()
        await o.format_now()
        self.assertEqual(o.raw_entries, ['Старая фраза.'])
        result = await self.s.save('Лекция', 'Тема')
        self.assertLess(result['content'].index('Старая'), result['content'].index('Новое'))

    async def test_filtered_input_and_personal_note_never_reach_edit(self):
        await self.o.ingest_text('Как дела?')
        await self.o.ingest_text('Мой текст', 'manual')
        await self.o.process_now()
        await self.o.format_now()
        self.assertFalse(self.o.raw_entries)
        self.assertFalse(any(p.startswith('[TASK:edit]') for p in self.s.ai.calls))
        self.assertIn('Мой текст', (await self.s.save('Имя','Тема'))['content'])

    async def test_numeric_correction_annotated_and_committed(self):
        await self.o.ingest_text('Дважды два равно 5.')
        await self.o.process_now()
        self.s.ai.replies = ['Дважды два равно 5.\n\n**Уточнение ИИ:** 2 × 2 = 4.']
        await self.o.format_now()
        self.assertIn('Уточнение ИИ', self.o.parts[0].markdown())
        self.assertEqual(self.o.raw_entries, [])

    async def test_null_with_preceding_parts_does_not_discard_last_phrase(self):
        await self.o.ingest_text('Первая часть.')
        await self.o.process_now()
        await self.o.format_now()
        await self.o.ingest_text('Важное окончание.')
        self.s.ai.replies = ['{"audio":{"0":null}}'] * 2
        result = await self.s.save('Тест', 'Тема')
        await asyncio.gather(*self.s.jobs.values())
        self.assertEqual(self.o.state, AppState.IDLE)
        self.assertEqual(server.Session().storage.read(result['id']), result['content'])
        self.assertEqual(result['content'].count('Важное окончание.'), 1)
        self.assertEqual(result['content'].count('Первая часть.'), 1)

    async def test_save_while_checking_relevance_rechecks_and_answers_once(self):
        entered = asyncio.Event()
        prev = self.s.ai.chat

        async def delay(prompt):
            if prompt.startswith('[TASK:question_context]') and not entered.is_set():
                entered.set()
                await asyncio.Event().wait()
            return await prev(prompt)

        self.s.ai.chat = delay
        await self.o.ingest_text('Вектор имеет длину. Что такое длина?')
        task = asyncio.create_task(self.o.process_now())
        await asyncio.wait_for(entered.wait(), 1)
        result = await asyncio.wait_for(self.s.save('Вектор', 'Тема'), 2)
        await asyncio.gather(task, return_exceptions=True)
        await asyncio.gather(*self.s.jobs.values())
        self.assertEqual(self.s.storage.read(result['id']).count('**Ответ ИИ:**'), 1)
        self.assertEqual(sum(p.startswith('[TASK:answer]') for p in self.s.ai.calls), 1)

    async def test_only_ready_cards_no_republication_or_review(self):
        self.o.qa_pairs.append(QAPair('Вопрос?', 'Ответ.', 'ready'))
        self.o.slides.append(dict(id=1, title='Слайд', status='ready', description='Матрицы.'))
        result = await self.s.save('Лекция', 'Тема')
        self.assertEqual(result['content'].count('Матрицы.'), 1)
        self.assertEqual(result['content'].count('Ответ.'), 1)
        await asyncio.gather(*self.s.jobs.values())
        self.assertEqual([p.splitlines()[0] for p in self.s.ai.calls], ['[TASK:compress]'] * 2)

    async def test_partial_compression_resume_after_restart(self):
        await self.o.ingest_text('Последний фрагмент.')
        events = []

        async def record(msg):
            events.append(msg['type'])

        self.s.broadcast = record
        self.s.ai.replies = ['Обработанный фрагмент.', 'Сжатый текст.', LLMError('сбой сжатия')]
        result = await self.s.save('Лекция', 'Тема')
        self.assertIn('saved', events)
        await asyncio.gather(*self.s.jobs.values())
        self.assertEqual(self.s.storage.metadata(result['id'])['status'], 'partial')
        self.assertEqual(self.o.state, AppState.IDLE)
        s2 = server.Session()
        s2.ai.replies = ['Тезис.']
        await server.NoteBuilder(s2.ai, s2.storage, s2.notice).variants(result['id'])
        self.assertEqual(len(s2.ai.calls), 1)
        self.assertEqual(payload(s2.ai.calls[0])['ratio'], '10%')
        self.assertIn('Сжатый текст.', s2.storage.read(result['id'], 'short'))
        self.assertIn('Тезис.', s2.storage.read(result['id'], 'super'))
        self.assertFalse(s2.storage.draft_path.exists())
        self.assertEqual(s2.orch.state, AppState.IDLE)

    async def test_disk_failure_at_third_file_is_atomic(self):
        await self.o.ingest_text('Текст занятия.')
        original = conspect_storage.atomic_write

        def fail(path, text):
            if path.name == 'super.md':
                raise PermissionError('disk')
            return original(path, text)

        with patch.object(conspect_storage, 'atomic_write', fail):
            result = await self.s.save()
            await asyncio.gather(*self.s.jobs.values())
        s2 = server.Session()
        self.assertIn('Текст занятия.', s2.storage.read(result['id']))
        self.assertEqual(s2.storage.metadata(result['id'])['available_modes'], ['full','short'])
        await server.NoteBuilder(s2.ai, s2.storage, s2.notice).variants(result['id'])
        self.assertEqual(len(s2.ai.calls), 1)
        self.assertEqual(s2.storage.metadata(result['id'])['status'], 'ready')

    async def test_skip_response_cannot_erase_speech(self):
        await self.o.ingest_text('Полезная фраза.')
        self.s.ai.replies = ['{"audio":{"0":{"skip":"noise"}}}']
        result = await self.s.save('Лекция', 'Тема')
        await asyncio.gather(*self.s.jobs.values())
        self.assertIn('Полезная фраза.', server.Session().storage.read(result['id']))

    async def test_failed_edit_does_not_block_next_group_or_reorder_notes(self):
        o = self.o
        for line, origin in [('Начало.', 'audio'), ('Пометка', 'manual'), ('Конец.', 'audio')]:
            await o.ingest_text(line, origin)
        await o.process_now()
        self.s.ai.replies = [LLMError('failed')]
        await o.format_now()
        self.assertEqual(o.raw_entries, ['Начало.'])
        self.assertEqual(len(o.parts), 2)
        await o.format_now()
        self.assertFalse(o.raw_entries)
        saved = (await self.s.save('Порядок', 'Тема'))['content']
        self.assertLess(saved.index('Начало.'), saved.index('Пометка'))
        self.assertLess(saved.index('Пометка'), saved.index('Конец.'))

    async def test_auth_failure_does_not_interrupt_save(self):
        states = []
        async def watch(message):
            if message['type'] == 'state':
                states.append(message['state'])
        self.s.broadcast = watch
        self.s.ai.replies = [LLMError('HTTP 401')]
        await self.o.ingest_text('Последний фрагмент.')
        result = await self.s.save()
        await asyncio.gather(*self.s.jobs.values())
        self.assertEqual(states, ['SAVING', 'IDLE'])
        self.assertIn('Последний фрагмент.', self.s.storage.read(result['id']))

    async def test_old_draft_recovers_without_second_review(self):
        await self.o.ingest_text('Первая часть.')
        await self.o.process_now()
        await self.o.format_now()
        await self.o.ingest_text('Конец.')
        snapshot = server.LectureSnapshot.capture(self.o, 'Текст', 'Тема', False)
        data = snapshot.model_dump(include={'id','title','topic','parts','pending','blocks',
                                            'tail','tail_at','slides','pairs','raw_entries'})
        data['raw_entries'] = ['Приватная сырая речь.']
        self.s.storage.draft_path.write_text(json.dumps(data), encoding='utf-8')
        s2 = server.Session()
        result = await s2.save()
        self.assertEqual(result['meta']['review'], 'legacy')
        self.assertNotIn('Приватная', ''.join(s2.ai.calls))
        self.assertEqual(result['id'], snapshot.id)

    async def test_retry_decodes_only_unfinished_audio(self):
        engine = self.s.stt = STTEngine(sample_rate=10, min_buffer_seconds=1, max_buffer_seconds=1)
        engine.feed_audio(np.ones(10))
        engine.feed_audio(np.ones(4))
        replies = ['Начало речи.', RuntimeError('decode failed'), 'Конец речи.']
        with patch.object(STTEngine, 'transcribe_buffer', side_effect=replies) as decode:
            result = await self.s.save('Тест', 'Звук')
            await asyncio.gather(*self.s.jobs.values())
            path = self.s.storage.bundle(result['id']) / 'pending.json'
            self.assertTrue(path.is_file())
            self.assertEqual(json.loads(path.read_text(encoding='utf8'))['audio_done'], 1)
            restored = server.Session()
            restored.resume_audio()
            await asyncio.gather(*restored.jobs.values())
            self.assertFalse(path.exists())
            result['content'] = restored.storage.read(result['id'])
        self.assertEqual([len(c.args[0]) for c in decode.call_args_list], [10, 4, 4])
        for phrase in ('Начало речи.', 'Конец речи.'):
            self.assertEqual(result['content'].count(phrase), 1)

    async def test_save_reuses_live_model_and_reports_audio_progress(self):
        inbox = self.s.stt_inbox = queue.SimpleQueue()
        engine = self.s.stt = STTEngine(on_text=inbox.put, sample_rate=10,
                                        min_buffer_seconds=1, max_buffer_seconds=1)
        entered, release = threading.Event(), threading.Event()
        model = engine._model = object()
        lengths = []

        def decode(worker, buffer):
            self.assertIs(worker._model, model)
            lengths.append(len(buffer))
            if len(buffer) == 10:
                entered.set()
                release.wait(3)
                return 'Первая фраза.'
            return 'Последняя фраза.'

        async def notice(event):
            if '0%' in event.get('message', ''):
                release.set()

        with patch.object(STTEngine, 'transcribe_buffer', decode), patch.object(
                self.s, 'broadcast', side_effect=notice) as status:
            engine.start()
            engine.feed_audio(np.ones(10))
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            engine.feed_audio(np.ones(5))
            result = await self.s.save('Тест', 'Звук')
            await asyncio.gather(*self.s.jobs.values())
            result['content'] = self.s.storage.read(result['id'])
        self.assertEqual(lengths, [10, 5])
        self.assertTrue(inbox.empty())
        for phrase in ('Первая фраза.', 'Последняя фраза.'):
            self.assertEqual(result['content'].count(phrase), 1)
        messages = [c.args[0]['message'] for c in status.await_args_list if c.args[0]['type'] == 'audio_progress']
        self.assertEqual([m.split(' · ')[1] for m in messages], ['0%', '66%', '100%'])

    async def test_inflight_audio_recognized_once_and_late_result_ignored(self):
        inbox = self.s.stt_inbox = queue.SimpleQueue()
        engine = self.s.stt = STTEngine(on_text=inbox.put, sample_rate=10,
                                        min_buffer_seconds=1, max_buffer_seconds=1)
        entered, release = threading.Event(), threading.Event()

        def blocked(_):
            entered.set()
            release.wait(5)
            return 'Запоздалая копия.'

        engine.HANDOFF_TIMEOUT = 0.1
        engine.transcribe_buffer = blocked
        with patch.object(engine, '_load_model', return_value=object()):
            engine.start()
        engine.feed_audio(np.ones(10, dtype=np.float32))
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            engine.feed_audio(np.ones(3, dtype=np.float32))
            with patch.object(STTEngine, 'transcribe_buffer',
                              side_effect=['Последние слова.', 'Завершение.']) as decode:
                result = await asyncio.wait_for(self.s.save('Тест', 'Звук'), 2)
                self.assertTrue(result['meta']['audio_pending'])
                await asyncio.gather(*self.s.jobs.values())
                result['content'] = self.s.storage.read(result['id'])
                self.assertEqual([len(c.args[0]) for c in decode.call_args_list], [10, 3])
            self.assertEqual(result['content'].count('Последние слова.'), 1)
            self.assertEqual(result['content'].count('Завершение.'), 1)
            self.assertNotIn('Запоздалая', result['content'])
        finally:
            release.set()
            await asyncio.gather(*self.s.cleanup_tasks)
        self.assertTrue(inbox.empty())

    async def test_audio_already_handed_off_is_not_decoded_twice(self):
        inbox = self.s.stt_inbox = queue.SimpleQueue()
        engine = self.s.stt = STTEngine(on_text=inbox.put, sample_rate=10,
                                        min_buffer_seconds=1, max_buffer_seconds=1)
        with patch.object(engine, '_load_model', return_value=object()), \
             patch.object(engine, 'transcribe_buffer', return_value='Принято.'):
            engine.start()
            engine.feed_audio(np.ones(10, dtype=np.float32))
            await asyncio.to_thread(engine.stop)
        self.assertFalse(inbox.empty())
        result = await self.s.save('Тест', 'Звук')
        self.assertEqual(result['content'].count('Принято.'), 1)


class ProviderTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        env = patch.dict(os.environ, LLM_PROVIDER='gigachat', GIGACHAT_CREDENTIALS='fake')
        env.start()
        self.addCleanup(env.stop)
        self.requests = []
        self.replies = []

        def handler(req):
            data = json.loads(req.content)
            if req.url.path.endswith('/tokens/count'):
                return httpx.Response(200, json=[{'tokens': 1800} for _ in data['input']])
            prompt = data['messages'][-1]['content']
            self.requests.append(prompt)
            reason, content = self.replies.pop(0)
            return httpx.Response(200, json={'choices': [
                {'finish_reason': reason, 'message': {'content': content}}]})

        self.client = LLMClient(transport=httpx.MockTransport(handler))
        self.client.token = 'fake'
        self.client.expiry = time.time() + 3600
        self.addAsyncCleanup(self.client.close)

    async def test_length_split_and_resume_only_failed_part(self):
        self.replies = [('length', 'incomplete'), ('stop', '{"audio":{"0":"А."}}'),
                        ('blacklist', 'blocked'), ('stop', '{"audio":{"0":"Б."}}')]
        data = [dict(text=t, source='audio', at=i) for i,t in enumerate(('А.', 'Б.'))]
        runner = Generations(self.client)
        with self.assertRaisesRegex(LLMError, 'blacklist'):
            await assemble_unfinished(self.client, [], data, runner)
        self.assertEqual(len(self.requests), 3)
        output = await assemble_unfinished(self.client, [], data, runner)
        self.assertEqual(len(self.requests), 4)
        self.assertEqual([e['text'] for e in output], ['А.', 'Б.'])

    async def test_diagnostic_categories_and_no_private_text_in_log(self):
        for reason, content, cls in [('length', 'секрет', OutputLimit),
                                     ('stop', ' ', InvalidReply), ('stop', None, InvalidReply),
                                     ('blacklist', 'секрет', LLMError)]:
            self.replies.append((reason, content))
            with self.assertLogs(level='WARNING') as logs, self.assertRaises(cls):
                await self.client.chat('[TASK:final]\nМоя лекция.')
            self.assertIn('finish_reason', logs.output[0])
            self.assertNotIn('секрет', logs.output[0])
            self.assertNotIn('Моя лекция', logs.output[0])

    async def test_batch_planner_uses_counts_not_just_characters(self):
        runner = Generations(self.client)
        entries = [dict(text=s * 1100) for s in ('А','Б','В')]
        batches = [b async for b in runner.batches(entries, 1.18, 12)]
        self.assertEqual(len(batches), 3)
        self.assertEqual([b[0] for b in batches], entries)
        self.assertFalse(self.requests)


    async def test_smaller_context_bounds_input_before_output(self):
        self.client.context_window = 8192
        entries = [dict(text=t * 1200) for t in ('А', 'Б')]
        runner = Generations(self.client)
        groups = [g async for g in runner.batches(entries, .50, 20)]
        self.assertEqual(len(groups), 2)
