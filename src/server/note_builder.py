"""Build labelled Markdown. Also repair missing modes of older bundles."""
import json
from src.server.text_processing import chunks, parse_json
from src.server.conspect_storage import clean_label
from src.server.final_assembly import COMPRESS_RULES, compressed_text

class NoteBuilder:
    def __init__(self, ai, storage, notify):
        self.ai, self.storage, self.notify = ai, storage, notify

    async def prepare(self, body, slides, pairs, title='', topic='', review='not_applicable'):
        existing_topics = sorted({n['topic'] for n in self.storage.list_all()} - {'Без темы'})
        label_source = body or '\n\n'.join(s['description'] for s in slides if s['status'] == 'ready')
        if not label_source:
            label_source = '\n'.join(p.question for p in pairs)
        if len(label_source) > 10000:
            # Sample the beginning, middle and end for a long multi-topic lecture.
            middle = len(label_source) // 2
            label_source = '\n…\n'.join((label_source[:3300], label_source[middle-1650:middle+1650],
                                          label_source[-3300:]))
        if label_source and (not title or not topic):
            try:
                raw = await self.ai.chat('[TASK:labels]\nПредложи короткое точное название лекции и категорию библиотеки. '
                    'Выбирай category из existing_categories, если она подходит; иначе предложи новую. '
                    'При недостатке материала используй «Без темы». Не выдумывай содержание. '
                    'Верни только JSON {"title":"...", "category":"..."}.\nDATA_JSON:\n' +
                    json.dumps({'source': label_source, 'existing_categories': existing_topics}, ensure_ascii=False))
                labels = parse_json(raw)
                if not isinstance(labels, dict) or not all(isinstance(labels.get(k), str) for k in ('title','category')):
                    raise ValueError('Неверные название/категория')
                title = title or labels['title']; topic = topic or labels['category']
            except Exception:
                await self.notify('Автоматическое название недоступно; его можно изменить в библиотеке.')
        title, topic = clean_label(title, 'Лекция'), clean_label(topic, 'Без темы')
        # Case-insensitive reuse avoids creating a second category differing only in case.
        topic = next((t for t in existing_topics if t.casefold()==topic.casefold()), topic)
        return self.render(body, slides, pairs, title, topic, review)

    @staticmethod
    def render(body, slides, pairs, title, topic, review):
        full = '# '+title+'\n\n'+body
        if slides:
            full += '\n\n## Слайды\n\n'+'\n\n'.join(
                f"### Слайд {i+1}\n\n" + (s.get('description') or 'Описание не получено.') for i,s in enumerate(slides))
        if pairs:
            full += '\n\n## Вопросы и ответы ИИ\n\n> Ответы ИИ не являются словами преподавателя.\n\n' + '\n\n'.join(
                f"**Вопрос:** {p.question}\n\n**Ответ ИИ:** {p.answer}" for p in pairs)
        return dict(full=full, title=title, topic=topic, review=review)

    async def variants(self, name):
        meta = self.storage.metadata(name)
        full = self.storage.read(name)
        for mode, ratio in [('short','30%'), ('super','10%')]:
            if mode in self.storage.metadata(name)['available_modes']:
                continue
            await self.notify('Готовится '+('сжатый' if mode=='short' else 'суперсжатый')+' вариант…')
            try:
                parts = []
                for part in chunks(full):
                    response = await self.ai.chat('[TASK:compress]\n' + COMPRESS_RULES +
                        'Сожми примерно до ' + ratio + '. Верни Markdown.\nDATA_JSON:\n' +
                        json.dumps({'source': part, 'ratio': ratio}, ensure_ascii=False))
                    parts.append(compressed_text(response))
                self.storage.write_mode(name, mode, '# '+meta['title']+'\n\n'+'\n\n'.join(parts))
            except Exception:
                await self.notify('Один из сжатых вариантов не создан. Готовые файлы сохранены; повтор доступен в библиотеке.')
        meta['status'] = 'ready' if len(self.storage.metadata(name)['available_modes']) == 3 else 'partial'
        self.storage.write_meta(name, meta)
