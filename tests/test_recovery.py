import json
from unittest import IsolatedAsyncioTestCase
from unittest.mock import AsyncMock

from src.server.final_assembly import assemble_unfinished
from src.utils.screens.vision_processor import VisionProcessor


class RecoveryTests(IsolatedAsyncioTestCase):
    async def test_missing_ids(self):
        class AI:
            sizes = []

            async def chat(self, prompt):
                group = json.loads(prompt.split('DATA_JSON:\n')[1])['unformatted']
                self.sizes.append(len(group))
                if len(group) > 6 or group[0]['text'] == '12':
                    return '{"audio":{}}'
                return json.dumps({'audio': {str(i): 'edited ' + e['text']
                                             for i, e in enumerate(group)}})

        entries = [dict(at=i, text=str(i), source='audio') for i in range(13)]
        result = await assemble_unfinished(AI(), [], entries)
        self.assertEqual(AI.sizes, [12, 12, 6, 6, 1, 1])
        self.assertEqual([e['text'] for e in result], [f'edited {i}' for i in range(12)] + ['12'])

    async def test_slide_metadata(self):
        ai = AsyncMock()
        ai.chat.return_value = json.dumps(dict(description='Full', summary='a'*220, duplicate_of='null'))
        slide = await VisionProcessor(ai).describe_slide(b'image', {1: 'a'*180})
        self.assertEqual(slide.description, 'Full')
        self.assertEqual(len(slide.summary), 180)
        self.assertIsNone(slide.duplicate_of)
