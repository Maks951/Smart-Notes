"""Profile shared by the single-user backend, independent of the notes folder."""
import json
import logging
from pathlib import Path
from src.server.conspect_storage import atomic_write

PROFILE_PATH = Path.home() / '.smart-notes' / 'profile.json'
USER_SURNAME = ''
USER_FIRST_NAME = ''
USER_NICKNAME = ''


def current():
    return dict(surname=USER_SURNAME, first_name=USER_FIRST_NAME, nickname=USER_NICKNAME)


def _assign(data):
    global USER_SURNAME, USER_FIRST_NAME, USER_NICKNAME
    USER_SURNAME, USER_FIRST_NAME, USER_NICKNAME = (data[k] for k in ('surname', 'first_name', 'nickname'))


def load():
    try:
        data = json.loads(PROFILE_PATH.read_text(encoding='utf-8'))
        if not isinstance(data, dict) or not all(isinstance(data.get(k), str) for k in current()):
            raise ValueError('Неизвестный формат профиля')
        _assign(data)
    except FileNotFoundError:
        _assign(dict(surname='', first_name='', nickname=''))
    except (ValueError, OSError):
        logging.getLogger(__name__).warning('Не удалось загрузить профиль', exc_info=True)
        _assign(dict(surname='', first_name='', nickname=''))


def save(surname, first_name, nickname):
    data = dict(surname=surname.strip(), first_name=first_name.strip(), nickname=nickname.strip())
    PROFILE_PATH.parent.mkdir(parents=True, exist_ok=True)
    atomic_write(PROFILE_PATH, json.dumps(data, ensure_ascii=False, indent=2))
    _assign(data)
    return current()
