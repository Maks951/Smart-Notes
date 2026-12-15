"""Immutable float32 blocks. Publish references only after the PCM is durable."""
import base64
import hashlib
import itertools
import os
import re
import struct
import tempfile

HEADER = struct.Struct('<dI')


def directory(storage, name):
    storage.bundle(name)  # validates the id
    root = storage.base_dir / ('.smart-notes-audio-' + name)
    if root.is_symlink() or root.resolve().parent != storage.base_dir:
        raise ValueError('Недопустимый путь аудио')
    return root


def block_path(root, key):
    if not re.fullmatch('[a-f0-9]{64}', key):
        raise ValueError('Неверный идентификатор звука')
    path = root / (key + '.pcm')
    if path.is_symlink() or path.resolve().parent != root:
        raise ValueError('Недопустимый путь аудио')
    return path


def persist(storage, snap, audio, started):
    if not audio:
        return
    root = directory(storage, snap.id)
    root.mkdir(exist_ok=True)
    keys = []
    # Fixed capture windows keep filenames stable as the live queue advances.
    for _, group in itertools.groupby(audio, lambda x: int(x[0] // 5)):
        data = bytearray()
        for when, chunk in group:
            data.extend(HEADER.pack(max(0., when - started), chunk.nbytes))
            data.extend(memoryview(chunk).cast('B'))
        key = hashlib.sha256(data).hexdigest()
        path = block_path(root, key)
        if not path.exists() or path.stat().st_size != len(data):
            temp = tempfile.NamedTemporaryFile(dir=root, delete=False)
            try:
                with temp:
                    temp.write(data)
                    temp.flush()
                    os.fsync(temp.fileno())
                os.replace(temp.name, path)
            finally:
                if os.path.exists(temp.name):
                    os.unlink(temp.name)
        keys.append(key)
    snap.audio_files = keys


def discard_unused(storage, name, keep=()):
    root = directory(storage, name)
    if not root.is_dir():
        return
    retained = set(keep)
    for path in root.glob('*.pcm'):
        if re.fullmatch('[a-f0-9]{64}', path.stem) and path.stem not in retained:
            path.unlink(missing_ok=True)
    if not retained and not any(root.iterdir()):
        root.rmdir()


def load(storage, snap):
    import numpy as np
    # Support the old self-contained draft without changing its sample boundaries.
    items = [(at, np.frombuffer(base64.b64decode(raw, validate=True), dtype=np.float32))
             for at, raw in snap.audio_chunks]
    root = directory(storage, snap.id)
    for key in snap.audio_files:
        data = block_path(root, key).read_bytes()
        if hashlib.sha256(data).hexdigest() != key:
            raise ValueError('Повреждён фрагмент звука')
        pos = 0
        while pos < len(data):
            at, size = HEADER.unpack_from(data, pos)
            pos += HEADER.size
            if not size or size % 4 or pos + size > len(data):
                raise ValueError('Неверная длина аудиофрагмента')
            items.append((at, np.frombuffer(data, dtype=np.float32, count=size // 4, offset=pos)))
            pos += size
    if not items or snap.audio_done > len(items):
        raise ValueError('Неполная очередь звука')
    return items
