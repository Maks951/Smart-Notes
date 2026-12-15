"""Local Markdown bundles for the current Smart Notes format."""
import os
import re
import shutil
import uuid
from pathlib import Path
from datetime import datetime
from tempfile import TemporaryDirectory

MODES = ('full', 'short', 'super')
FIELDS = {'title': 'Название', 'topic': 'Тема', 'created_at': 'Дата',
          'status': 'Состояние', 'review': 'Проверка фактов'}
PERSONAL_HEADING = '## Дополнения пользователя'
STATES = {'processing': 'Создаются варианты', 'ready': 'Готово', 'partial': 'Есть неполные варианты',
          'inline': 'Проверка ИИ при оформлении', 'mock': 'Демонстрация без проверки',
          'legacy': 'Часть материала из предыдущей версии', 'passed': 'Выполнена', 'failed': 'Не удалась', 'not_applicable': 'Нет речи для сверки'}


def atomic_write(path, text):
    temp = path.parent / ('.' + uuid.uuid4().hex + '.tmp')
    try:
        with temp.open('x', encoding='utf-8') as file:
            file.write(text)
            file.flush()
            os.fsync(file.fileno())
        os.replace(temp, path)
    finally:
        temp.unlink(missing_ok=True)


class ConspectStorage:
    def __init__(self, base_dir):
        self.base_dir = Path(base_dir).resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)
        self.draft_path = self.base_dir / '.smart-notes-draft.json'

    def bundle(self, name):
        if not re.fullmatch(r'[0-9a-f]{32}', name):
            raise ValueError('Недопустимый идентификатор конспекта')
        path = self.base_dir / name
        if path.is_symlink() or path.resolve().parent != self.base_dir:
            raise ValueError('Недопустимая папка конспекта')
        return path

    def _file(self, name, filename):
        directory = self.bundle(name)
        path = directory / filename
        if path.is_symlink() or path.resolve().parent != directory:
            raise ValueError('Недопустимый путь в конспекте')
        return path

    @staticmethod
    def _meta_text(meta):
        lines = ['# Метаданные конспекта', '']
        for key, label in FIELDS.items():
            value = meta[key]
            if key in ('status', 'review'):
                value = STATES[value]
            lines.append(f'- {label}: {value}')
        return '\n'.join(lines) + '\n\n' + PERSONAL_HEADING + '\n' + meta.get('additions', '\n')

    def create(self, full, title='Лекция', topic='Без темы', review='not_applicable', *, name=None, variants=None, pending=None):
        name = uuid.uuid4().hex if name is None else name
        destination = self.bundle(name)
        meta = dict(title=clean_label(title, 'Лекция'), topic=clean_label(topic, 'Без темы'),
                    created_at=datetime.now().isoformat(timespec='seconds'), status='processing', review=review)
        if variants is not None:
            if set(variants) != {'short', 'super'}:
                raise ValueError('Нужны оба режима сжатия')
            for text in [full, *variants.values()]:
                if not isinstance(text, str) or not text.partition('\n')[2].strip():
                    raise ValueError('Пустой вариант конспекта')
            meta['status'] = 'ready'
        # Publish one directory on the same filesystem; no visible half-written bundle.
        with TemporaryDirectory(dir=self.base_dir) as temp:
            staged = Path(temp) / 'note'
            staged.mkdir()
            if pending is not None:
                atomic_write(staged / 'pending.json', pending)
            atomic_write(staged / 'full.md', full)
            if variants is None:
                atomic_write(staged / 'original.md', full)
            for mode, text in (variants or {}).items():
                atomic_write(staged / (mode + '.md'), text)
            atomic_write(staged / 'metadata.md', self._meta_text(meta))
            staged.rename(destination)
        return name

    def metadata(self, name):
        text = self._file(name, 'metadata.md').read_text(encoding='utf-8')
        header, marker, additions = text.partition('\n' + PERSONAL_HEADING + '\n')
        fields = dict(line[2:].split(': ', 1) for line in header.splitlines() if line.startswith('- ') and ': ' in line)
        if 'Сверка с речью' in fields:
            fields.setdefault('Проверка фактов', fields['Сверка с речью'])
        if not marker or any(label not in fields for label in FIELDS.values()):
            raise ValueError('Повреждены метаданные конспекта')
        meta = {key: fields[label] for key, label in FIELDS.items()}
        codes = {value: key for key, value in STATES.items()}
        for key in ('status', 'review'):
            if meta[key] not in codes: raise ValueError('Неизвестное состояние конспекта')
            meta[key] = codes[meta[key]]
        available = [m for m in MODES if self._file(name, m+'.md').is_file()]
        if 'full' not in available: raise FileNotFoundError('Полный конспект отсутствует')
        return dict(meta, id=name, available_modes=available, additions=additions)

    def write_meta(self, name, meta):
        # Preserve user-written Markdown when updating machine-managed fields.
        meta = dict(meta, additions=self.metadata(name)['additions'])
        atomic_write(self._file(name, 'metadata.md'), self._meta_text(meta))

    def write_mode(self, name, mode, text):
        if mode not in MODES: raise ValueError('Неизвестный режим')
        atomic_write(self._file(name, mode+'.md'), text)

    def read(self, name, mode='full'):
        if mode not in MODES: raise ValueError('Неизвестный режим')
        self.metadata(name)
        return self._file(name, mode+'.md').read_text(encoding='utf-8')

    def delete(self, name):
        self.metadata(name)
        shutil.rmtree(self.bundle(name))

    def update_labels(self, name, title, topic):
        meta = self.metadata(name)
        meta['title'] = clean_label(title, 'Лекция')
        meta['topic'] = clean_label(topic, 'Без темы')
        for mode in meta['available_modes']:
            text = self.read(name, mode)
            lines = text.splitlines()
            if lines and lines[0].startswith('# '): lines = lines[1:]
            self.write_mode(name, mode, '# '+meta['title']+'\n\n'+'\n'.join(lines).lstrip())
        self.write_meta(name, meta)
        return meta

    def list_all(self):
        notes = []
        for path in self.base_dir.iterdir():
            if not re.fullmatch(r'[0-9a-f]{32}', path.name) or not path.is_dir(): continue
            try:
                meta = self.metadata(path.name)
                meta['date'] = meta['created_at'][:10]
                notes.append(meta)
            except (ValueError, OSError): continue
        return sorted(notes, key=lambda n:n['created_at'], reverse=True)


def clean_label(value, fallback):
    return re.sub(r'[\x00-\x1f#*`<>]', '', ' '.join(str(value or '').split()))[:120].strip() or fallback
