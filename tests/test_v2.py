import asyncio
import json
import os
import tempfile
import unittest
from io import BytesIO
from pathlib import Path
from unittest.mock import patch, AsyncMock
from PIL import Image, ImageDraw
from fastapi.testclient import TestClient
from src.server import server
from src.server.orchestrator import Orchestrator, AppState, NotePart
from src.server.text_processing import parse_normalised, plausible_edit
from src.server.conspect_storage import ConspectStorage
from src.server.note_builder import NoteBuilder
from src.llm.client import LLMClient, LLMError
from src.utils.screens.slide_tracker import SlideTracker

class ScriptAI:
    provider='mock'
    credentials=''
    def __init__(self, replies=None): self.replies=list(replies or []);self.calls=[]
    async def chat(self,prompt,image=None):
        self.calls.append(prompt)
        if self.replies:
            reply=self.replies.pop(0)
            if isinstance(reply,Exception): raise reply
            return reply
        return LLMClient._mock(prompt) if not image else '## Матрицы\n\nМатрица A.'
    async def close(self): pass

class SchemaTests(unittest.TestCase):
    def test_contract_and_boolean_validation(self):
        result=parse_normalised(json.dumps({'num_normalised':2,'normalised':{'Матрица A.':False,'Что такое ранг?':True},'leftover':{'Это максимальное':'right'}}))
        self.assertEqual(result.utterances[1],('Что такое ранг?',True))
        self.assertEqual(result.right,'Это максимальное')
        for data in [
            {'num_normalised':1,'normalised':{'x':'false'},'leftover':None},
            {'num_normalised':2,'normalised':{'x':True},'leftover':None},
            {'num_normalised':0,'normalised':None,'leftover':None},
        ]:
            with self.assertRaises(ValueError):parse_normalised(json.dumps(data))
    def test_short_edit_expansion_and_numeric_loss_rejected(self):
        self.assertFalse(plausible_edit('I = 12 / 3.', 'Выдуманное объяснение. '*60))
        self.assertFalse(plausible_edit('Результат равен 42.', 'Результат равен 43.'))
        self.assertTrue(plausible_edit('Результат равен 42.', '**Результат:** 42.'))

class PipelineTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.ai=ScriptAI();self.o=Orchestrator(self.ai);self.o.start()
    async def asyncTearDown(self):await self.o.cancel()
    async def test_json_question_isolated_from_paragraph_and_tail_merged(self):
        self.ai.replies=[json.dumps({'num_normalised':2,'normalised':{'Матрица A.':False,'Что такое ранг?':True},'leftover':{'Ранг равен':'right'}})]
        await self.o.ingest_text('Матрица A. Что такое ранг? Ранг равен')
        self.assertFalse(self.ai.calls)
        self.assertIn('Матрица A.',self.o.snapshot()['draft'][0]['text'])
        await self.o.process_now()
        await asyncio.gather(*tuple(self.o._answers))
        self.assertEqual(self.o.qa_pairs[0].question,'Что такое ранг?')
        self.assertEqual(self.o.state,AppState.CONSPECTING)
        await self.o.ingest_text('числу независимых строк.')
        await self.o.process_now()
        self.assertIn('Ранг равен числу независимых строк.', ' '.join(self.o.note_parts).replace('\n',' '))
        self.assertEqual(len(self.o.qa_pairs),1)
    async def test_slow_answer_does_not_block_next_speech_or_manual_input(self):
        gate=asyncio.Event();started=asyncio.Event()
        original=self.ai.chat
        async def slow(prompt,image=None):
            if '[TASK:answer]' in prompt:
                started.set();await gate.wait();return 'Ответ'
            return await original(prompt,image)
        self.ai.chat=slow
        await self.o.ingest_text('Что такое матрица?')
        await self.o.process_now();await started.wait()
        await asyncio.wait_for(self.o.ingest_text('Следующая реплика.'),.2)
        await asyncio.wait_for(self.o.ingest_text('Мой пример.','manual'),.2)
        self.assertNotIn('Мой пример.', self.o.transcript())
        self.assertEqual(self.o.state,AppState.CONSPECTING)
        gate.set();await asyncio.gather(*tuple(self.o._answers))
        await self.o.process_now()
        self.assertIn('Следующая реплика.', '\n'.join(self.o.note_parts))
    async def test_manual_note_does_not_split_unfinished_audio(self):
        await self.o.ingest_text('Что такое')
        await self.o.process_now()
        await self.o.ingest_text('Не забыть эту тему','manual')
        await self.o.process_now()
        self.assertEqual(self.o.tail,'Что такое')
        await self.o.ingest_text('ранг матрицы?')
        await self.o.process_now()
        await asyncio.gather(*tuple(self.o._answers))
        self.assertEqual(' '.join(self.o.qa_pairs[0].question.split()),'Что такое ранг матрицы?')
        self.assertNotIn('Не забыть эту тему',self.o.transcript())

    async def test_bad_json_preserves_source_without_guessing_questions(self):
        self.ai.replies=['not json']
        await self.o.ingest_text('Что такое ранг? Число независимых строк.')
        await self.o.process_now()
        self.assertEqual(self.o.qa_pairs, [])
        self.assertEqual(self.o.note_parts, [])
        self.assertFalse(self.o.pending)
        self.assertEqual(len(self.o.deferred), 1)
        await self.o.finalize()
        self.assertIn('Число независимых строк.', '\n'.join(self.o.note_parts))

    async def test_final_tail_can_be_skipped_and_manual_note_is_retained(self):
        await self.o.ingest_text('Незаконченный важный')
        await self.o.process_now()
        await self.o.ingest_text('Не забыть доказательство','manual')
        self.ai.replies = [json.dumps({'audio': {'0': None}})]
        result=await self.o.finalize()
        self.assertNotIn('Незаконченный важный',result)
        self.assertIn('Моя заметка',result)
        self.assertIn('Не забыть доказательство',result)
    async def test_formatting_never_reprocesses_committed_blocks(self):
        await self.o.ingest_text('Матрица состоит из элементов. '*12)
        await self.o.process_now();await self.o.format_now()
        before=len(self.ai.calls)
        await self.o.format_now()
        self.assertEqual(before,len(self.ai.calls))
        await self.o.ingest_text('Новая реплика.')
        await self.o.process_now()
        self.assertIn('Новая реплика.',self.o.note_parts[-1])
    async def test_cancel_clears_everything_and_can_restart(self):
        await self.o.ingest_text('Секрет старой лекции.')
        await self.o.cancel();self.o.start()
        self.assertEqual(self.o.transcript(),'');self.assertFalse(self.o.snapshot()['draft'])

class BundleTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tmp=tempfile.TemporaryDirectory();self.s=ConspectStorage(self.tmp.name);self.ai=ScriptAI();self.notice=AsyncMock()
        self.builder=NoteBuilder(self.ai,self.s,self.notice)
    async def asyncTearDown(self):self.tmp.cleanup()
    async def test_exactly_one_review_and_three_persisted_variants(self):
        body='Закон Ома: I = U / R.'
        parts=[NotePart([('audio', body)], 0)]
        prepared=await self.builder.prepare(body,parts,body,[],[],title='Закон Ома',topic='Физика')
        name=self.s.create(**prepared)
        await self.builder.variants(name)
        self.assertEqual(sum('[TASK:review]' in p for p in self.ai.calls),1)
        self.assertEqual(self.s.metadata(name)['available_modes'],['full','short','super'])
        before=len(self.ai.calls)
        for _ in range(3):
            for mode in ('full','short','super'):self.assertIn('Закон Ома',self.s.read(name,mode))
        await self.builder.variants(name)
        self.assertEqual(len(self.ai.calls),before)
        self.assertEqual({p.name for p in self.s.bundle(name).iterdir()}, {'metadata.md','full.md','short.md','super.md'})
        restarted=ConspectStorage(self.tmp.name)
        self.assertEqual(restarted.list_all()[0]['topic'],'Физика')
    async def test_slide_only_note_uses_descriptions_for_auto_title(self):
        prepared=await self.builder.prepare('',[],'',[{'description':'Матрицы и определители.','status':'ready'}],[])
        name=self.s.create(**prepared)
        prompt=next(p for p in self.ai.calls if '[TASK:labels]' in p)
        self.assertIn('Матрицы и определители.',prompt)
        self.assertEqual(sum('[TASK:review]' in p for p in self.ai.calls),0)
        self.assertIn('Матрицы и определители.',self.s.read(name))

    async def test_failed_compression_retries_only_missing_mode(self):
        name=self.s.create('# Лекция\nИсточник.')
        self.ai.replies=[LLMError('down'),'Суперкратко.']
        await self.builder.variants(name)
        self.assertEqual(self.s.metadata(name)['available_modes'],['full','super'])
        self.ai.replies=['Кратко.'];before=len(self.ai.calls)
        await self.builder.variants(name)
        self.assertEqual(len(self.ai.calls)-before,1)
        self.assertEqual(self.s.metadata(name)['status'],'ready')
    async def test_review_and_label_failures_preserve_processed_body(self):
        body='Оформленное определение.'; raw='Сырая речь.'
        self.ai.replies=[LLMError('no review'), LLMError('no labels')]
        prepared=await self.builder.prepare(body,[NotePart([('audio',body)],0)],raw,[],[])
        name=self.s.create(**prepared)
        self.assertEqual(self.s.metadata(name)['review'],'failed')
        self.assertIn(body,self.s.read(name))
        self.assertNotIn(raw,self.s.read(name))
        labels=json.loads(self.ai.calls[-1].split('DATA_JSON:\n')[1])
        self.assertEqual(labels['source'],body)

    async def test_previous_formats_are_ignored(self):
        old=Path(self.tmp.name)/('a'*32)
        old.mkdir()
        (old/'full.md').write_text('Old',encoding='utf-8')
        (old/'metadata.json').write_text('{}',encoding='utf-8')
        old.with_suffix('.md').write_text('Flat',encoding='utf-8')
        self.assertEqual(self.s.list_all(),[])
        with self.assertRaises(FileNotFoundError): self.s.read(old.name)
        with self.assertRaises(FileNotFoundError): self.s.delete(old.name)
        self.assertTrue(old.is_dir())

    async def test_labels_update_all_modes_without_requests(self):
        name=self.s.create('# Старое\nA')
        await self.builder.variants(name);before=len(self.ai.calls)
        self.s.update_labels(name,'Новое','Алгебра')
        for mode in ('full','short','super'):self.assertTrue(self.s.read(name,mode).startswith('# Новое'))
        self.assertEqual(len(self.ai.calls),before)
        self.assertEqual(self.s.metadata(name)['topic'],'Алгебра')
    async def test_bundle_symlink_rejected(self):
        name='a'*32
        with tempfile.TemporaryDirectory() as out:
            (Path(self.tmp.name)/name).symlink_to(out,target_is_directory=True)
            with self.assertRaises(ValueError):self.s.read(name)

class SlideTests(unittest.TestCase):
    def image(self,extra=False,cursor=False):
        im=Image.new('RGB',(1280,720),'white');draw=ImageDraw.Draw(im)
        draw.rectangle((100,100,900,180),fill='black')
        if extra:draw.rectangle((100,300,900,390),fill='black')
        if cursor:draw.rectangle((1100,600,1103,603),fill='black')
        out=BytesIO();im.save(out,'PNG');return out.getvalue()
    def test_stability_all_history_and_small_cursor_change(self):
        t=SlideTracker()
        a,b=self.image(),self.image(extra=True)
        self.assertEqual(t.inspect(a,'window:1')[0],'unstable')
        t.inspect(a,'window:1');kind,_,sig=t.inspect(a,'window:1');self.assertEqual(kind,'new');t.remember(sig,1)
        for _ in range(3):result=t.inspect(b,'window:1')
        self.assertEqual(result[0],'new');t.remember(result[2],2)
        for _ in range(3):result=t.inspect(self.image(cursor=True),'window:1')
        self.assertEqual(result[0], 'new')  # a changed image needs semantic comparison
        t.remember(result[2], 1)
        self.assertEqual(t.inspect(self.image(cursor=True),'window:1')[:2], ('known', 1))
        for _ in range(3): result=t.inspect(a,'window:1')
        self.assertEqual(result[:2], ('known', 1))
    def test_blank_frames_rejected(self):
        im=Image.new('RGB',(1280,720),'black');out=BytesIO();im.save(out,'PNG')
        with self.assertRaises(ValueError):SlideTracker.signature(out.getvalue())

class CacheAPITests(unittest.TestCase):
    def test_get_modes_never_calls_provider_and_invalid_mode_rejected(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(server,'DEFAULT_DIR',Path(tmp)), patch.object(server,'LLMClient',ScriptAI):
            with TestClient(server.app) as c:
                s=server.app.state.session
                name=s.storage.create('# Полный\nИсточник')
                s.storage.write_mode(name,'short','# Краткий');s.storage.write_mode(name,'super','# Очень краткий')
                for _ in range(4):
                    for mode in ('full','short','super'):
                        self.assertEqual(c.get(f'/api/conspects/{name}?mode={mode}').status_code,200)
                self.assertEqual(s.ai.calls,[])
                self.assertEqual(c.get(f'/api/conspects/{name}?mode=bad').status_code,400)
    def test_empty_save_allows_new_session(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(server,'DEFAULT_DIR',Path(tmp)), patch.object(server,'LLMClient',ScriptAI):
            with TestClient(server.app) as c:
                with c.websocket_connect('/ws',headers={'origin':'http://127.0.0.1:8000'}) as ws:
                    ws.receive_json();ws.send_json({'command':'start','audio':False})
                    while ws.receive_json().get('type')!='started':pass
                    ws.send_json({'command':'save'})
                    while ws.receive_json().get('type')!='error':pass
                    self.assertEqual(server.app.state.session.orch.state,AppState.IDLE)
                    ws.send_json({'command':'start','audio':False})
                    while ws.receive_json().get('type')!='started':pass
                    self.assertTrue(server.app.state.session.accepting)

if __name__=='__main__':unittest.main()
