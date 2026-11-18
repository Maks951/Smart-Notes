import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from fastapi.testclient import TestClient

from src.server import server, user_profile
from src.server.orchestrator import AppState, FORMAT_CHARS, MAX_QUESTIONS
from tests.test_v2 import ScriptAI


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with patch.object(server, 'DEFAULT_DIR', Path(tmp.name)), patch.object(server, 'LLMClient', ScriptAI):
            self.session = server.Session()
        self.addAsyncCleanup(self.session.orch.cancel)
        self.addAsyncCleanup(self.session.stop_capture)

    async def test_save_waits_for_accepted_slide_question_and_queue(self):
        s = self.session
        await s.start(audio=False, screen=True)
        slide_seen, release_slide = asyncio.Event(), asyncio.Event()
        question_seen, release_answer = asyncio.Event(), asyncio.Event()
        original_chat = s.ai.chat
        async def answer(prompt, image=None):
            if prompt.startswith('[TASK:answer]'):
                question_seen.set()
                await release_answer.wait()
                return 'Готовый ответ'
            return await original_chat(prompt, image)
        async def describe(_self, _image):
            slide_seen.set()
            await release_slide.wait()
            return 'Готовый слайд'
        s.ai.chat = answer
        with patch.object(s.tracker, 'inspect', return_value=('new', None, [1])), \
             patch.object(server.VisionProcessor, 'describe_slide', describe):
            slide = asyncio.create_task(s.accept_slide(b'frame', 'window'))
            await asyncio.wait_for(slide_seen.wait(), 2)
            await s.incoming.put(('Что такое вектор?', 'audio'))
            await s.incoming.put(('Личная пометка', 'manual'))
            save = asyncio.create_task(s.save())
            await asyncio.sleep(0)
            self.assertFalse(save.done())
            self.assertEqual(s.storage.list_all(), [])
            release_slide.set()
            await slide
            await asyncio.wait_for(question_seen.wait(), 2)
            self.assertFalse(save.done())
            self.assertEqual(s.storage.list_all(), [])
            release_answer.set()
            result = await asyncio.wait_for(save, 3)
        for value in ('Что такое вектор?', 'Готовый ответ', 'Готовый слайд', 'Личная пометка'):
            self.assertIn(value, result['content'])
        review = next(p for p in s.ai.calls if p.startswith('[TASK:review]'))
        self.assertNotIn('Личная пометка', review)
        self.assertNotIn('Готовый слайд', review)
        self.assertNotIn('Готовый ответ', review)

    async def test_normalization_error_can_retry_after_stop(self):
        s = self.session
        await s.start(audio=False)
        await s.incoming.put(('Новая речь.', 'audio'))
        s.ai.replies = ['invalid json']
        with self.assertRaises(RuntimeError):
            await s.save()
        self.assertEqual(s.orch.state, AppState.STOPPED)
        self.assertEqual(s.storage.list_all(), [])
        with self.assertRaises(ValueError): await s.start(audio=False)
        result = await s.save()
        self.assertIn('Новая речь.', result['content'])
        self.assertEqual(len(s.storage.list_all()), 1)

    async def test_session_publishes_processed_text_and_reviews_only_voice(self):
        s = self.session
        await s.start(audio=False)
        raw, normalized, corrected = 'RAW исходная речь.', 'Нормализованное значение.', 'Уточнённое значение.'
        s.ai.replies = [
            json.dumps(dict(num_normalised=1, normalised={normalized: False}, leftover=None)),
            json.dumps({'corrections': {'0': corrected}}),
            json.dumps({'title':'Значение', 'category':'Тема'}),
        ]
        await s.incoming.put((raw, 'audio'))
        await s.incoming.put(('Личная запись.', 'manual'))
        result = await s.save()
        for mode in ('full', 'short', 'super'):
            content = s.storage.read(result['id'], mode)
            self.assertIn(corrected, content)
            self.assertIn('Личная запись.', content)
            self.assertNotIn(raw, content)
        labels = next(p for p in s.ai.calls if p.startswith('[TASK:labels]'))
        self.assertIn(corrected, labels)
        self.assertNotIn(raw, labels)
        review = next(p for p in s.ai.calls if p.startswith('[TASK:review]'))
        self.assertIn(raw, review)
        self.assertIn(normalized, review)
        self.assertNotIn('Личная запись.', review)

    async def test_disk_retry_keeps_prepared_review(self):
        s = self.session
        await s.start(audio=False)
        await s.incoming.put(('Текст для сверки.', 'audio'))
        with patch.object(s.storage, 'create', side_effect=OSError('disk')):
            with self.assertRaises(OSError): await s.save()
        await s.save()
        self.assertEqual(sum(p.startswith('[TASK:review]') for p in s.ai.calls), 1)
        self.assertEqual(len(s.storage.list_all()), 1)

    async def test_large_batch_pair_merges_and_no_second_edit(self):
        s = self.session
        await s.start(audio=False)
        o = s.orch
        # Distinct markers expose lost, reordered or duplicated passages.
        single = ''.join(chr(65 + i) * FORMAT_CHARS for i in range(16))
        o._add_block(single, 'audio', 0)
        await o.format_now()
        self.assertEqual(''.join(p.markdown().replace('\n', '') for p in o.parts), single)
        self.assertTrue(any(p.level >= 2 for p in o.parts))
        prompts = [json.loads(p.split('DATA_JSON:\n')[1])['source'] for p in s.ai.calls]
        self.assertEqual(len(prompts), 16)
        self.assertTrue(all(len(p) <= FORMAT_CHARS for p in prompts))
        before = '\n\n'.join(o.note_parts)
        await o.format_now()
        self.assertEqual(len(s.ai.calls), 16)
        o._add_block('Ещё один блок.', 'audio', 1)
        await o.format_now()
        self.assertEqual('\n\n'.join(o.note_parts), before+'\n\nЕщё один блок.')

    async def test_question_and_slide_boundaries(self):
        s = self.session
        await s.start(audio=False, screen=True)
        self.assertEqual((MAX_QUESTIONS, server.MAX_SLIDES), (100, 50))
        for i in range(101): s.orch._queue_question(f'Вопрос {i}?')
        self.assertEqual(len(s.orch.qa_pairs), 100)
        await asyncio.gather(*tuple(s.orch._answers))
        with patch.object(s.tracker, 'inspect', return_value=('new', None, [1])), \
             patch.object(server.VisionProcessor, 'describe_slide', new=AsyncMock(return_value='Слайд')) as describe:
            for _ in range(50):
                self.assertEqual((await s.accept_slide(b'frame','window'))['status'], 'ready')
            self.assertEqual((await s.accept_slide(b'frame','window'))['status'], 'limit')
            self.assertEqual(describe.await_count, 50)
        self.assertEqual(len(s.orch.slides), 50)

    async def test_deadline_auto_saves_and_new_session_has_own_timer(self):
        self.assertEqual(server.MAX_LECTURE_SECONDS, 7200)
        s = self.session
        with patch.object(server, 'MAX_LECTURE_SECONDS', 0.04):
            await s.start(audio=False)
            await s.incoming.put(('Последняя реплика.', 'audio'))
            await asyncio.wait_for(s.deadline_task, 2)
        self.assertFalse(s.recording())
        self.assertEqual(s.orch.state, AppState.IDLE)
        self.assertEqual(len(s.storage.list_all()), 1)
        await s.start(audio=False)
        self.assertTrue(s.recording())


class LibraryTests(unittest.TestCase):
    def test_profile_restart_delete_and_personal_markdown(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(server,'LLMClient',ScriptAI), \
             patch.object(server,'DEFAULT_DIR',Path(tmp)/'notes'), \
             patch.object(user_profile,'PROFILE_PATH',Path(tmp)/'settings'/'profile.json'):
            profile = dict(surname=' Иванов ', first_name='Иван', nickname='@ivan')
            with TestClient(server.app) as client:
                self.assertEqual(client.post('/api/profile',json=profile).status_code, 200)
                self.assertEqual(user_profile.USER_SURNAME, 'Иванов')
                self.assertEqual(user_profile.USER_FIRST_NAME, 'Иван')
                self.assertEqual(user_profile.USER_NICKNAME, '@ivan')
                s = server.app.state.session.storage
                name = s.create('# Конспект\n\nТекст.')
                path = s.bundle(name)
                meta = path / 'metadata.md'
                with meta.open('a', encoding='utf-8') as file: file.write('- Личное дополнение\n')
                self.assertEqual(client.post(f'/api/conspects/{name}/variants').status_code, 200)
                self.assertEqual(client.post(f'/api/conspects/{name}/labels',
                                             json={'title':'Название','topic':'Тема'}).status_code, 200)
                self.assertIn('- Личное дополнение', meta.read_text(encoding='utf-8'))
                self.assertEqual(client.delete('/api/conspects/'+name).status_code, 200)
                self.assertFalse(path.exists())
                self.assertEqual(client.get('/api/conspects').json(), [])
                self.assertEqual(client.get('/api/conspects/'+name).status_code, 404)
                self.assertEqual(client.delete('/api/conspects/'+name).status_code, 404)
            user_profile.USER_NICKNAME = ''
            with TestClient(server.app) as client:
                self.assertEqual(client.get('/api/profile').json(), dict(profile, surname='Иванов'))
