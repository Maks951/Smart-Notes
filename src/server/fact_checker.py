"""Model self-review is not verification against independent sources."""
import json

class FactChecker:
    def __init__(self, ai):
        self.ai = ai

    async def avalidate_conspect(self, conspect, source_text=None):
        raw = await self.ai.chat('Сверь конспект с источником. Не добавляй фактов. '
            'Верни JSON {"is_valid": true, "corrected_text": null} либо '
            '{"is_valid": false, "corrected_text": "полный исправленный текст"}.\n' +
            json.dumps({'conspect': conspect, 'source': source_text}, ensure_ascii=False))
        return self._parse_result(raw, conspect)

    @staticmethod
    def _parse_result(raw, original):
        result = json.loads(raw)
        if not isinstance(result, dict) or set(result) != {'is_valid', 'corrected_text'} or type(result['is_valid']) is not bool:
            raise ValueError('Неверный формат проверки')
        if result['is_valid'] and result['corrected_text'] is None:
            return original
        if not result['is_valid'] and isinstance(result['corrected_text'], str) and result['corrected_text'].strip():
            return result['corrected_text']
        raise ValueError('Неверный результат проверки')
