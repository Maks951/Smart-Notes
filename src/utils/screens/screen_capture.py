import time
from io import BytesIO
from gigachat import GigaChat
from gigachat.models import Chat, Messages, MessagesRole


class VisionProcessor:
    def __init__(self, credentials: str):
        """credentials: Авторизационные данные (Ключ API / Токен авторизации Сбера)"""
        # ⚡ ИСПРАВЛЕНИЕ: Добавляем увеличенный таймаут сети (60 секунд) для стабильности при плохом интернете
        self.client = GigaChat(
            credentials=credentials,
            verify_ssl_certs=False,
            timeout=60.0
        )
        self.model_name = "GigaChat-2-Max"

    def describe_slide(self, slide_bytes: bytes) -> str:
        """Загружает сжатый JPEG файл в облако Сбера и запрашивает описание слайда."""

        # Генерируем уникальное имя с расширением .jpg
        unique_filename = f"slide_{int(time.time())}.jpg"
        # Передаем правильный MIME-тип image/jpeg
        file_tuple = (unique_filename, BytesIO(slide_bytes), "image/jpeg")

        # Загружаем файл во временное хранилище
        uploaded_file = self.client.upload_file(file_tuple, purpose="general")

        # Достаем ID файла
        target_file_id = getattr(uploaded_file, "id_", None)
        if not target_file_id and isinstance(uploaded_file, dict):
            target_file_id = uploaded_file.get("id_") or uploaded_file.get("id")

        if not target_file_id:
            raise AttributeError(f"Не удалось извлечь ID файла. Ответ сервера: {uploaded_file}")

        # Формируем строгий текстовый промпт
        prompt = (
            "Ты — ассистент исследователя. Перед тобой снимок экрана, который прикреплен к этому сообщению. "
            "Внимательно изучи изображение. Подробно и по факту опиши текстовое содержимое этого слайда, "
            "перечисли ключевые тезисы, код или графики, если они там присутствуют. "
            "Сделай структурированную выжимку сути того, что находится на экране. "
            "Не придумывай посторонние темы, пиши только то, что реально отображено на картинке."
        )

        # Связываем файл с сообщением пользователя
        message_with_vision = Messages(
            role=MessagesRole.USER,
            content=prompt,
            attachments=[target_file_id]
        )

        # Собираем итоговый запрос
        chat_request = Chat(
            model=self.model_name,
            messages=[message_with_vision]
        )

        # Отправляем запрос в API
        response = self.client.chat(chat_request)

        # Принудительно удаляем файл из облака сразу после получения ответа
        try:
            self.client.delete_file(target_file_id)
        except Exception:
            pass

            # Безопасно возвращаем текстовый ответ
        if hasattr(response, "choices") and len(response.choices) > 0:
            return response.choices[0].message.content

        if isinstance(response, dict):
            choices = response.get("choices", [])
            if choices:
                return choices[0].get("message", {}).get("content", "")

        raise ValueError(f"Не удалось извлечь текст ответа из ответа API: {response}")
