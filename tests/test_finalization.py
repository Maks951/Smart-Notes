import asyncio
import json
import tempfile
import unittest
from pathlib import Path
from unittest.mock import AsyncMock, patch
from fastapi.testclient import TestClient

from src.llm.client import LLMError
from src.server import server, user_profile
from src.server.orchestrator import AppState, FORMAT_CHARS, MAX_QUESTIONS
from tests.test_v2 import ScriptAI
from src.utils.screens.vision_processor import SlideDescription


class SessionTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        with patch.object(server, 'DEFAULT_DIR', Path(tmp.name)), patch.object(server, 'LLMClient', ScriptAI):
            self.session = server.Session()
        self.addAsyncCleanup(self.session.orch.cancel)
        self.addAsyncCleanup(self.session.stop_capture)

    async def test_save_interrupts_slide_and_question_and_keeps_received_text(self):
        s = self.session
        await s.start(audio=False, screen=True)
        slide_seen, answer_seen = asyncio.Event(), asyncio.Event()
        release = asyncio.Event()
        original = s.ai.chat

        async def late_result(started):
            started.set()
            try:
                await release.wait()
            except asyncio.CancelledError:
                await release.wait()
            return 'Запоздалый результат'

        async def chat(prompt, image=None):
            if prompt.startswith('[TASK:answer]') and not answer_seen.is_set():
                return await late_result(answer_seen)
            return await original(prompt, image)

        s.ai.chat = chat
        async def describe(*_):
            if not slide_seen.is_set():
                return await late_result(slide_seen)
            return SlideDescription('Координаты вектора', 'Вектор', None)
        with patch.object(s.tracker, 'inspect', return_value=('new', None, (b'frame', [1]))), \
             patch.object(server.VisionProcessor, 'describe_slide', describe):
            slide = asyncio.create_task(s.accept_slide(b'frame', 'window'))
            await asyncio.wait_for(slide_seen.wait(), 2)
            await s.orch.ingest_text('Что такое вектор?')
            await s.orch.process_now()
            await asyncio.wait_for(answer_seen.wait(), 2)
            answers = tuple(s.orch._answers)
            await s.incoming.put(('Личная пометка', 'manual'))
            try:
                result = await asyncio.wait_for(s.save('Занятие', 'Алгебра'), 2)
                self.assertIn('Что такое вектор?', result['content'])
                self.assertIn('Личная пометка', result['content'])
                self.assertNotIn('Запоздалый результат', result['content'])
                await asyncio.gather(*s.jobs.values())
                self.assertIn('Координаты вектора', s.storage.read(result['id']))
                self.assertIn('## Вопросы', s.storage.read(result['id']))
                await s.start(audio=False)
            finally:
                release.set()
                await asyncio.gather(slide, *answers, return_exceptions=True)
            self.assertFalse(s.orch.qa_pairs)
            self.assertFalse(s.orch.slides)

    async def test_offline_save_keeps_original_speech(self):
        s = self.session
        await s.start(audio=False)
        await s.incoming.put(('Новая речь.', 'audio'))
        s.ai.replies = [LLMError('offline')] * 4
        result = await s.save()
        self.assertEqual(s.orch.state, AppState.IDLE)
        await asyncio.gather(*s.jobs.values())
        self.assertIn('Новая речь.', s.storage.read(result['id']))
        self.assertEqual(len(s.storage.list_all()), 1)
        self.assertFalse(s.storage.draft_path.exists())

    async def test_write_failure_keeps_draft_in_memory(self):
        s = self.session
        await s.start(audio=False)
        await s.incoming.put(('Новая речь.', 'audio'))
        with patch.object(server, 'atomic_write', side_effect=PermissionError('read-only')):
            with self.assertRaisesRegex(RuntimeError, 'Черновик остался в памяти'):
                await s.save()
        self.assertEqual(s.orch.state, AppState.STOPPED)
        self.assertFalse(s.storage.draft_path.exists())
        result = await s.save()
        self.assertIn('Новая речь.', result['content'])

    async def test_final_checks_only_unfinished_voice_inline(self):
        s = self.session
        await s.start(audio=False)
        raw, corrected = 'RAW исходная речь.', 'Уточнённое значение.'
        s.ai.replies = [
            corrected,
            json.dumps({'title':'Значение', 'category':'Тема'}),
        ]
        await s.incoming.put((raw, 'audio'))
        await s.incoming.put(('Личная запись.', 'manual'))
        result = await s.save()
        self.assertIn(raw, result['content'])
        await asyncio.gather(*s.jobs.values())
        for mode in ('full', 'short', 'super'):
            content = s.storage.read(result['id'], mode)
            self.assertIn(corrected, content)
            self.assertIn('Личная запись.', content)
            self.assertNotIn(raw, content)
        backup = s.storage.bundle(result['id']) / 'original.md'
        self.assertEqual(backup.read_text(encoding='utf-8'), result['content'])
        labels = next(p for p in s.ai.calls if p.startswith('[TASK:labels]'))
        self.assertIn(corrected, labels)
        self.assertNotIn(raw, labels)
        final = next(p for p in s.ai.calls if p.startswith('[TASK:edit]'))
        self.assertIn('проверь факты', final)
        self.assertIn(raw, final)
        self.assertNotIn('Личная запись.', final)
        self.assertFalse(any('[TASK:review]' in p for p in s.ai.calls))

    async def test_disk_retry_publishes_before_model_requests(self):
        s = self.session
        await s.start(audio=False)
        await s.incoming.put(('Текст для сверки.', 'audio'))
        with patch.object(s.storage, 'create', side_effect=OSError('disk')):
            with self.assertRaisesRegex(RuntimeError, 'disk'): await s.save()
        self.assertEqual(s.orch.state, AppState.STOPPED)
        self.assertTrue(s.storage.draft_path.is_file())
        calls = list(s.ai.calls)
        await s.save()
        self.assertEqual(s.ai.calls, calls)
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
        for i in range(101): s.orch._queue_question(f'Вопрос {i}?', 'Пределы')
        self.assertEqual(len(s.orch.qa_pairs), 0)
        await asyncio.gather(*tuple(s.orch._answers))
        self.assertEqual(len(s.orch.qa_pairs), 100)
        with patch.object(s.tracker, 'inspect', return_value=('new', None, (b'frame', [1]))), \
             patch.object(server.VisionProcessor, 'describe_slide', new=AsyncMock(side_effect=[SlideDescription(f'Слайд {i}', str(i), None) for i in range(50)])) as describe:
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
    def test_failed_publication_restores_draft_over_websocket_after_restart(self):
        origin = 'http://127.0.0.1:8000'

        def receive_until(ws, kind):
            while True:
                message = ws.receive_json()
                if message['type'] in (kind, 'error'):
                    return message

        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(server, 'DEFAULT_DIR', Path(tmp) / 'default'), \
             patch.object(user_profile, 'PROFILE_PATH', Path(tmp) / 'profile.json'):
            chosen_folder = Path(tmp) / 'chosen'
            chosen_folder.mkdir()
            ai = ScriptAI([LLMError('Авторизация GigaChat: HTTP 401')])
            with patch.object(server, 'LLMClient', return_value=ai), TestClient(server.app) as client:
                self.assertEqual(client.post('/api/set-folder', json={'path': str(chosen_folder)}).status_code, 200)
                with client.websocket_connect('/ws', headers={'origin': origin}) as ws:
                    ws.receive_json()
                    ws.send_json({'command': 'start', 'audio': False})
                    self.assertEqual(receive_until(ws, 'started')['type'], 'started')
                    client.post('/api/text', json={'text': 'Моя запись', 'source': 'manual'}).raise_for_status()
                    client.post('/api/text', json={'text': 'Черновая реплика.', 'source': 'audio'}).raise_for_status()
                    with patch.object(server.app.state.session.storage, 'create', side_effect=OSError('disk')):
                        ws.send_json({'command': 'save', 'title': 'Матрицы', 'topic': 'Математика'})
                        error = receive_until(ws, 'error')
                    self.assertIn('disk', error['message'])
                    self.assertIn('Черновик сохранён на диске', error['message'])
                self.assertEqual(client.get('/api/conspects').json(), [])
                draft_path = server.app.state.session.storage.draft_path
                saved_draft = draft_path.read_text(encoding='utf-8')

            processed = json.dumps({'audio': {'0': 'Готовая реплика.'}})
            with patch.object(server, 'LLMClient', return_value=ScriptAI([processed])), TestClient(server.app) as client:
                with client.websocket_connect('/ws', headers={'origin': origin}) as ws:
                    self.assertEqual(ws.receive_json()['state'], 'IDLE')
                    self.assertEqual(client.post('/api/set-folder', json={'path': str(chosen_folder)}).status_code, 200)
                    restored = receive_until(ws, 'snapshot')
                    self.assertEqual(restored['state'], 'STOPPED')
                    self.assertEqual(restored['save_title'], 'Матрицы')
                    self.assertIn('Моя запись', restored['text'])
                    self.assertIn('Черновая реплика.', [entry['text'] for entry in restored['draft']])
                    ws.send_json({'command': 'save'})
                    saved = receive_until(ws, 'saved')
                    self.assertEqual(saved['title'], 'Матрицы')
                    self.assertEqual(saved['meta']['topic'], 'Математика')
                    self.assertIn('Черновая реплика.', saved['content'])
                    self.assertIn('Моя запись', saved['content'])
                    self.assertEqual(saved['content'].count('Черновая реплика.'), 1)
                self.assertFalse(draft_path.exists())
                self.assertEqual(saved['id'], json.loads(saved_draft)['id'])

            # Simulate interruption between publishing the full note and removing the draft.
            draft_path.write_text(saved_draft, encoding='utf-8')
            with patch.object(server, 'DEFAULT_DIR', chosen_folder), \
                 patch.object(server, 'LLMClient', ScriptAI), TestClient(server.app) as client:
                with client.websocket_connect('/ws', headers={'origin': origin}) as ws:
                    self.assertEqual(ws.receive_json()['state'], 'IDLE')
                self.assertFalse(draft_path.exists())
                self.assertEqual(len(client.get('/api/conspects').json()), 1)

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
