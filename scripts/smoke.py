"""Exercise a RUNNING localhost server in mock mode; creates one test note."""
import asyncio
import json
import httpx
import websockets

async def main():
    async with httpx.AsyncClient(base_url='http://127.0.0.1:8000',trust_env=False) as http:
        h=(await http.get('/health')).json()
        assert h['provider']=='mock' and h['capture']=='text', 'Use mock + text mode for smoke'
        async with websockets.connect('ws://127.0.0.1:8000/ws',origin='http://127.0.0.1:8000',proxy=None) as ws:
            async def receive_until(kind):
                async with asyncio.timeout(20):
                    while True:
                        m=json.loads(await ws.recv())
                        if m['type']=='error':raise RuntimeError(m['message'])
                        if m['type']==kind:return m
            await receive_until('snapshot')
            await ws.send(json.dumps({'command':'start'}))
            await receive_until('status')
            r=await http.post('/api/text',json={'text':'Тест: сила тока I = U / R.'});r.raise_for_status()
            await ws.send(json.dumps({'command':'save','title':'Smoke test'}))
            saved=await receive_until('saved')
            stored=(await http.get('/api/conspects/'+saved['id'])).json()
            assert 'I = U / R' in stored['content']
            assert any(n['id']==saved['id'] for n in (await http.get('/api/conspects')).json())
            print('PASS: live Uvicorn -> WebSocket -> text -> save -> list -> read')
if __name__=='__main__':asyncio.run(main())
