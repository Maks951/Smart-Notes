import sqlite3
import threading
from datetime import datetime


class SQLiteTextStorage:
    def __init__(
        self,
        db_path: str = "transcriptions.db",
        chunk_chars: int = 100,
    ) -> None:
        self.chunk_chars = chunk_chars
        self.buffer = ""
        self.lock = threading.Lock()

        self.conn = sqlite3.connect(
            db_path,
            check_same_thread=False,
        )

        self.conn.execute("""
            CREATE TABLE IF NOT EXISTS transcriptions (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                created_at TEXT NOT NULL,
                text TEXT NOT NULL
            )
        """)

        # Очищаем записи при запуске программы
        self.conn.execute("DELETE FROM transcriptions")

        # Сбрасываем счётчик ID
        self.conn.execute(
            "DELETE FROM sqlite_sequence WHERE name = 'transcriptions'"
        )

        self.conn.commit()

    def add_text(self, text: str) -> None:
        """Добавить распознанный текст в буфер."""
        text = text.strip()
        if not text:
            return

        with self.lock:
            if self.buffer:
                self.buffer += " "
            self.buffer += text

            if len(self.buffer) >= self.chunk_chars:
                self._save_buffer()

    def _save_buffer(self) -> None:
        """Записать накопленный текст в SQLite."""
        if not self.buffer.strip():
            return

        self.conn.execute(
            """
            INSERT INTO transcriptions (created_at, text)
            VALUES (?, ?)
            """,
            (datetime.now().isoformat(timespec="seconds"), self.buffer),
        )
        self.conn.commit()
        self.buffer = ""

    def close(self) -> None:
        """Сохранить остаток текста и закрыть базу."""
        with self.lock:
            self._save_buffer()
            self.conn.close()
