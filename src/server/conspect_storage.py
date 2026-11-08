import os
import re
import uuid
from pathlib import Path
from datetime import datetime

class ConspectStorage:
    def __init__(self, base_dir):
        self.base_dir = Path(base_dir).resolve()
        self.base_dir.mkdir(parents=True, exist_ok=True)

    def path(self, name):
        if not re.fullmatch(r'[0-9a-f]{32}\.md', name):
            raise ValueError('Недопустимое имя файла')
        path = (self.base_dir / name).resolve()
        if path.parent != self.base_dir:
            raise ValueError('Недопустимый путь')
        return path

    def save(self, markdown, topic=None):
        name = uuid.uuid4().hex + '.md'
        path = self.path(name)
        temp = path.with_suffix('.tmp')
        try:
            with temp.open('x', encoding='utf-8') as f:
                f.write(markdown)
                f.flush()
                os.fsync(f.fileno())
            os.replace(temp, path)
        finally:
            temp.unlink(missing_ok=True)
        return path

    def read(self, name):
        return self.path(name).read_text(encoding='utf-8')

    def list_all(self):
        notes = []
        for path in sorted(self.base_dir.glob('*.md'), key=lambda p: p.stat().st_mtime, reverse=True):
            try:
                text = self.read(path.name)
            except (ValueError, OSError):
                continue
            title = text.splitlines()[0].lstrip('# ').strip() if text else path.stem
            notes.append({'id': path.name, 'title': title, 'topic': 'МОИ ЛЕКЦИИ',
                'date': datetime.fromtimestamp(path.stat().st_mtime).strftime('%Y-%m-%d')})
        return notes
