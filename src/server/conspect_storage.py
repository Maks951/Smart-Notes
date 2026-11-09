"""Atomic per-lecture bundles, with read-only compatibility for v1 flat .md files."""
import json
import os
import re
import uuid
from pathlib import Path
from datetime import datetime

MODES = ('full', 'short', 'super')

class ConspectStorage:
    def __init__(self, base_dir):
        self.base_dir = Path(base_dir).resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def path(self, name):
        if not re.fullmatch(r'[0-9a-f]{32}\.md', name): raise ValueError('Недопустимое имя файла')
        path = (self.base_dir / name).resolve()
        if path.parent != self.base_dir: raise ValueError('Недопустимый путь')
        return path

    def bundle(self, name, create=False):
        self.path(name)
        path = self.base_dir / name[:-3]
        if path.is_symlink() or path.resolve().parent != self.base_dir:
            raise ValueError('Недопустимая папка конспекта')
        if create: path.mkdir(exist_ok=True)
        return path

    def _file(self, name, filename, create=False):
        directory = self.bundle(name, create)
        path = directory / filename
        if path.is_symlink() or path.resolve().parent != directory:
            raise ValueError('Недопустимый путь в конспекте')
        return path

    @staticmethod
    def _write(path, text):
        temp = path.parent / ('.' + uuid.uuid4().hex + '.tmp')
        try:
            with temp.open('x', encoding='utf-8') as f:
                f.write(text); f.flush(); os.fsync(f.fileno())
            os.replace(temp, path)
        finally: temp.unlink(missing_ok=True)

    def create(self, source, full, title='Лекция', topic='Без темы'):
        name = uuid.uuid4().hex + '.md'
        self.bundle(name, create=True)
        self._write(self._file(name, 'source.md'), source)
        self._write(self._file(name, 'full.md'), full)
        self.write_meta(name, {'id': name, 'title': title, 'topic': topic,
            'created_at': datetime.now().isoformat(timespec='seconds'),
            'status': 'processing', 'review': 'pending', 'modes': {'full': 'ready', 'short': 'pending', 'super': 'pending'}})
        return name

    def save(self, markdown, topic=None):
        """v1-compatible flat file helper; the app uses create() for v2 bundles."""
        path = self.path(uuid.uuid4().hex + '.md')
        self._write(path, markdown)
        return path

    def write_mode(self, name, mode, text):
        if mode not in MODES: raise ValueError('Неизвестный режим')
        self._write(self._file(name, mode+'.md', create=True), text)

    def write_meta(self, name, meta):
        self._write(self._file(name, 'metadata.json', create=True), json.dumps(meta, ensure_ascii=False, indent=2))

    def metadata(self, name):
        path = self._file(name, 'metadata.json')
        if path.exists():
            data = json.loads(path.read_text(encoding='utf-8'))
            if not isinstance(data, dict): raise ValueError('Повреждены метаданные')
            # A failed write/restart must never advertise a missing variant as ready.
            data['available_modes'] = [m for m in MODES if self._file(name, m+'.md').is_file()]
            return data
        path = self.path(name)
        text = path.read_text(encoding='utf-8')
        return {'id': name, 'title': text.splitlines()[0].lstrip('# ').strip() if text else 'Лекция',
                'topic': 'Без темы', 'created_at': datetime.fromtimestamp(path.stat().st_mtime).isoformat(),
                'status': 'legacy', 'review': 'unknown', 'modes': {'full':'ready'}, 'available_modes':['full']}

    def read(self, name, mode='full'):
        if mode not in MODES: raise ValueError('Неизвестный режим')
        path = self._file(name, mode+'.md')
        if path.is_file(): return path.read_text(encoding='utf-8')
        if mode == 'full': return self.path(name).read_text(encoding='utf-8')
        raise FileNotFoundError('Этот вариант ещё не подготовлен')

    def read_source(self, name):
        path = self._file(name, 'source.md')
        return path.read_text(encoding='utf-8') if path.is_file() else self.read(name)

    def update_labels(self, name, title, topic):
        meta = self.metadata(name)
        meta['title'] = clean_label(title, 'Лекция')
        meta['topic'] = clean_label(topic, 'Без темы')
        # Migrates only metadata/variants for a legacy file; keeps its original bytes.
        for mode in meta['available_modes']:
            text = self.read(name, mode)
            lines = text.splitlines()
            if lines and lines[0].startswith('# '): lines = lines[1:]
            self.write_mode(name, mode, '# '+meta['title']+'\n\n'+'\n'.join(lines).lstrip())
        self.write_meta(name, meta)
        return meta

    def list_all(self):
        names = {p.name for p in self.base_dir.glob('*.md') if re.fullmatch(r'[0-9a-f]{32}\.md',p.name)}
        names.update(p.name+'.md' for p in self.base_dir.iterdir() if p.is_dir() and re.fullmatch(r'[0-9a-f]{32}',p.name))
        notes = []
        for name in names:
            try:
                meta = self.metadata(name)
                meta['date'] = meta.get('created_at','')[:10]
                notes.append(meta)
            except (ValueError, OSError): continue
        return sorted(notes, key=lambda n:n.get('created_at',''), reverse=True)


def clean_label(value, fallback):
    # Labels are never used as filesystem paths.
    return re.sub(r'[\x00-\x1f#*`<>]', '', ' '.join(str(value or '').split()))[:120].strip() or fallback
