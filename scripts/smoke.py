"""Check a running localhost server. Creates one test note in the selected folder."""
import argparse
import asyncio
import json

import httpx
import websockets

BASE = 'http://127.0.0.1:8000'


def require(condition, message):
    if not condition:
        raise RuntimeError(message)


async def main(live=False):
    async with httpx.AsyncClient(base_url=BASE, trust_env=False) as http:
        async def get(url, **params):
            response = await http.get(url, params=params)
            response.raise_for_status()
            return response.json()

        health = await get('/health')
        provider = 'gigachat' if live else 'mock'
        require(health['provider'] == provider and health['configured'],
                f'Expected configured {provider} server. Use --gigachat only for real API requests.')
        async with websockets.connect('ws://127.0.0.1:8000/ws', origin=BASE, proxy=None) as ws:
            async def receive_until(kind):
                async with asyncio.timeout(30):
                    while True:
                        event = json.loads(await ws.recv())
                        if event['type'] == 'error':
                            raise RuntimeError(event['message'])
                        if event['type'] == kind:
                            return event

            require((await receive_until('snapshot'))['state'] == 'IDLE', 'Session is not idle')
            await ws.send(json.dumps({'command': 'start', 'audio': False, 'screen': False}))
            await receive_until('started')
            speech = 'Закон Ома связывает силу тока, напряжение и сопротивление.'
            response = await http.post('/api/text', json={'text': speech, 'source': 'audio'})
            response.raise_for_status()
            phrase = 'Сила тока I = U / R.'
            response = await http.post('/api/text', json={'text': phrase, 'source': 'manual'})
            response.raise_for_status()
            await ws.send(json.dumps({'command': 'save', 'title': 'Smoke test', 'topic': 'Физика'}))
            require((await receive_until('state'))['state'] == 'SAVING', 'Expected SAVING')
            saved = await receive_until('saved')
            require(saved['meta']['available_modes'] == ['full'] and
                    saved['meta']['status'] == 'processing' and
                    speech in saved['content'] and phrase in saved['content'],
                    'Local publication failed')
            require((await receive_until('state'))['state'] == 'IDLE', 'Expected IDLE')

        url = '/api/conspects/' + saved['id']
        async with asyncio.timeout(240 if live else 20):
            while True:
                note = await get(url)
                meta = note['meta']
                if not meta['busy']:
                    break
                await asyncio.sleep(.2)
        require(phrase in note['content'], 'Manual note missing')
        require(meta['status'] == 'ready' and not meta['audio_pending'] and
                set(meta['available_modes']) == {'full', 'short', 'super'},
                f"Incomplete background job: {meta['status']} {meta['available_modes']}")
        for mode in ('short', 'super'):
            text = (await get(url, mode=mode))['content']
            require(text.partition('\n')[2].strip(), f'Empty {mode} body')
        require(any(n['id'] == saved['id'] for n in await get('/api/conspects')), 'Missing note')
        print(f'PASS: {provider} | WebSocket -> saved -> background -> list -> read')


if __name__ == '__main__':
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--gigachat', action='store_true', help='Allow real, potentially billed model calls')
    asyncio.run(main(parser.parse_args().gigachat))
