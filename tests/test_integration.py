import asyncio
import json
import os
from pathlib import Path
import tempfile
import time
import unittest
from unittest.mock import patch
import httpx
from fastapi.testclient import TestClient
from src.server.conspect_storage import ConspectStorage
from src.server.orchestrator import Orchestrator, NormaliseResult, AppState
from src.llm.client import LLMClient, LLMError
from src.server import server

class StorageTests(unittest.TestCase):
    def test_roundtrip_and_same_title(self):
        with tempfile.TemporaryDirectory() as d:
            s=ConspectStorage(d); a=s.save('# Title\nA'); b=s.save('# Title\nB')
            self.assertNotEqual(a,b); self.assertEqual(s.read(a.name),'# Title\nA')
            self.assertEqual(len(ConspectStorage(d).list_all()),2)
    def test_paths_rejected(self):
        with tempfile.TemporaryDirectory() as d:
            for name in ['../secret.md','/tmp/x.md','a/../../b','..\\x','anything.md']:
                with self.assertRaises(ValueError): ConspectStorage(d).read(name)
    def test_symlink_rejected(self):
        with tempfile.TemporaryDirectory() as d, tempfile.TemporaryDirectory() as outside:
            target=Path(outside)/'x';target.write_text('secret')
            link=Path(d)/('a'*32+'.md')
            try:link.symlink_to(target)
            except OSError:self.skipTest('Symlinks unavailable')
            with self.assertRaises(ValueError):ConspectStorage(d).read(link.name)

class LLMTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.env=patch.dict(os.environ,{'LLM_PROVIDER':'gigachat','GIGACHAT_CREDENTIALS':'test'})
        self.env.start();self.calls=[]
    async def asyncTearDown(self):self.env.stop()
    def client(self, handler):return LLMClient(transport=httpx.MockTransport(handler))
    async def test_token_reused_for_concurrent_calls(self):
        def handler(r):
            self.calls.append(r.url.path)
            if 'oauth' in r.url.path:return httpx.Response(200,json={'access_token':'test','expires_at':(time.time()+3600)*1000})
            return httpx.Response(200,json={'choices':[{'finish_reason':'stop','message':{'content':'ok'}}]})
        c=self.client(handler)
        try:
            self.assertEqual(await asyncio.gather(c.chat('a'),c.chat('b')),['ok','ok'])
            self.assertEqual(sum('oauth' in x for x in self.calls),1)
        finally:await c.close()
    async def test_401_refresh(self):
        count={'auth':0,'chat':0}
        def handler(r):
            if 'oauth' in r.url.path:
                count['auth']+=1;return httpx.Response(200,json={'access_token':str(count['auth']),'expires_at':time.time()+3600})
            count['chat']+=1
            if count['chat']==1:return httpx.Response(401)
            return httpx.Response(200,json={'choices':[{'finish_reason':'stop','message':{'content':'ok'}}]})
        c=self.client(handler)
        try:self.assertEqual(await c.chat('a'),'ok');self.assertEqual(count['auth'],2)
        finally:await c.close()
    async def test_cleanup_on_truncated_image_reply(self):
        def handler(r):
            self.calls.append(r.method+' '+r.url.path)
            if 'oauth' in r.url.path:return httpx.Response(200,json={'access_token':'test','expires_at':time.time()+3600})
            if r.url.path.endswith('/delete'):return httpx.Response(200,json={})
            if r.url.path.endswith('/files'):return httpx.Response(200,json={'id':'image1'})
            return httpx.Response(200,json={'choices':[{'finish_reason':'length','message':{'content':'truncated'}}]})
        c=self.client(handler)
        try:
            with self.assertRaises(LLMError):await c.chat('a',image=b'\xff\xd8x')
            self.assertTrue(any(x.endswith('/files/image1/delete') for x in self.calls))
        finally:await c.close()
    async def test_timeout_not_retried(self):
        def handler(r):
            self.calls.append(r.url.path)
            if 'oauth' in r.url.path:return httpx.Response(200,json={'access_token':'test','expires_at':time.time()+3600})
            raise httpx.ReadTimeout('test')
        c=self.client(handler)
        try:
            with self.assertRaises(LLMError):await c.chat('a')
            self.assertEqual(len(self.calls),2)
        finally:await c.close()

class QueueTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        class AI:
            async def chat(self,prompt):return 'answer'
        self.o=Orchestrator(AI());self.o.start()
    async def asyncTearDown(self):await self.o.cancel()
    async def test_question_pause_continue(self):
        await self.o.ingest(NormaliseResult({'is_question':True},'Why?'));await self.o.process_now()
        self.assertEqual(self.o.state,AppState.ANSWERING)
        await self.o.ingest(NormaliseResult({},'Later speech'))
        self.assertFalse(self.o.note_parts)
        await self.o.continue_conspecting()
        self.assertIn('Later speech',self.o.note_parts)
    async def test_finalize_preserves_pending(self):
        await self.o.ingest(NormaliseResult({},'Tail of lecture'))
        self.assertIn('Tail of lecture',await self.o.finalize())
    async def test_cancel_reset(self):
        await self.o.ingest(NormaliseResult({},'Discard me'));await self.o.cancel();self.o.start()
        self.assertFalse(self.o.note_parts);self.assertFalse(self.o.pending)

class APITests(unittest.TestCase):
    def setUp(self):
        self.tmp=tempfile.TemporaryDirectory()
        self.env=patch.dict(os.environ,{'LLM_PROVIDER':'mock','CAPTURE_MODE':'text','CAPTURE_SCREEN':'false'})
        self.env.start();self.folder=patch.object(server,'DEFAULT_DIR',Path(self.tmp.name));self.folder.start()
        self.client=TestClient(server.app);self.client.__enter__()
    def tearDown(self):
        self.client.__exit__(None,None,None);self.folder.stop();self.env.stop();self.tmp.cleanup()
    def test_real_api_ws_save_list_read(self):
        self.assertEqual(self.client.get('/health').json()['provider'],'mock')
        self.assertEqual(self.client.get('/').status_code,200)
        with self.client.websocket_connect('/ws',headers={'origin':'http://127.0.0.1:8000'}) as ws:
            self.assertEqual(ws.receive_json()['type'],'snapshot');ws.send_json({'command':'start'})
            while ws.receive_json().get('type')!='status':pass
            self.assertEqual(self.client.post('/api/text',json={'text':'Закон Ома: I = U / R.'}).status_code,200)
            ws.send_json({'command':'save','title':'Physics'})
            for _ in range(20):
                m=ws.receive_json()
                if m['type']=='saved':break
            else:self.fail('No saved event')
            self.assertIn('Закон Ома',m['content'])
            notes=self.client.get('/api/conspects').json();self.assertEqual(len(notes),1)
            self.assertEqual(self.client.get('/api/conspects/'+notes[0]['id']).json()['content'],m['content'])
    def test_origins_and_invalid_mode(self):
        self.assertEqual(self.client.post('/api/text',json={'text':'x'},headers={'origin':'https://evil.test'}).status_code,403)
        self.assertEqual(self.client.get('/api/conspects/x?mode=../../bad').status_code,400)
    def test_input_requires_session(self):
        self.assertEqual(self.client.post('/api/text',json={'text':'x'}).status_code,409)
