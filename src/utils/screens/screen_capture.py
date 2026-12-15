import time
from io import BytesIO
import mss
import numpy as np
from PIL import Image


class ScreenCapture:

    def __init__(self, change_threshold=2.0, check_interval=1.0, required_stability_count=3):
        """
        change_threshold: Эмпирический порог изменения пикселей (среднее отклонение).
                          Если изменение выше этого порога, на экране динамика (видео/анимация).
        check_interval: Таймаут между проверками экрана (в секундах).
        required_stability_count: Сколько кадров подряд экран должен быть статичным,
                                  чтобы мы зафиксировали финальный слайд.
        """
        self.mss_instance = mss.mss()
        self.monitor = self.mss_instance.monitors[1]  # Основной монитор

        self.change_threshold = change_threshold
        self.check_interval = check_interval
        self.required_stability_count = required_stability_count

        self.previous_np_frame = None
        self.stability_counter = 0
        self.last_saved_slide_np = None

    def to_png(self, np_array: np.ndarray) -> bytes:
        """
        ⚡ ОПТИМИЗАЦИЯ: Конвертирует массив в легковесный JPEG вместо тяжелого PNG.
        Это уменьшает размер файла в разы и предотвращает ошибку 10060.
        """
        # Скриншоты mss идут в RGBA/BGRA. Переводим в стандартный RGB для JPEG
        img = Image.fromarray(np_array[:, :, [2, 1, 0]], "RGB").convert("RGB")

        # Если разрешение экрана огромное (например, 2K/4K), можно пропорционально сжать его в 1.5 раза
        if img.width > 1920:
            img.thumbnail((1920, 1080))

        bytes_io = BytesIO()
        # Сохраняем как JPEG с оптимизацией и качеством 75-80% (этого с головой хватает для ИИ)
        img.save(bytes_io, format="JPEG", quality=75, optimize=True)
        return bytes_io.getvalue()

    def capture_if_slide(self) -> bytes | None:
        """
        Захватывает скриншот, сравнивает его с предыдущим.
        Возвращает PNG в байтах только тогда, когда картинка стабилизировалась (слайд),
        и это НОВЫЙ слайд, а не тот же самый.
        """
        time.sleep(self.check_interval)

        # 1. Захват текущего кадра
        screenshot = self.mss_instance.grab(self.monitor)  #
        # Превращаем в массив numpy для быстрой математики
        current_np_frame = np.array(screenshot)

        # Если это самый первый запуск программы
        if self.previous_np_frame is None:
            self.previous_np_frame = current_np_frame
            return None

        # 2. Вычисляем разницу между кадрами (поканально по пикселям)
        # Используем abs diff, чтобы изменения не гасили друг друга
        pixel_diff = np.abs(
            current_np_frame.astype(np.int16)
            - self.previous_np_frame.astype(np.int16)
        )
        mean_change = np.mean(pixel_diff)  # Среднее изменение на пиксель

        self.previous_np_frame = current_np_frame

        # 3. Оценка: слайд или динамика (видео)
        if mean_change < self.change_threshold:
            # Картинка стабильна (не меняется)
            self.stability_counter += 1
        else:
            # На экране движение (динамика/анимация переезда слайда/видео)
            self.stability_counter = 0

        # Если картинка стабильна на протяжении N проверок, значит это зафиксировавшийся слайд
        if self.stability_counter >= self.required_stability_count:
            # Сверяем с последним сохраненным слайдом, чтобы не возвращать дубликаты одного и того же слайда
            if self.last_saved_slide_np is not None:
                slide_diff = np.mean(
                    np.abs(
                        current_np_frame.astype(np.int16)
                        - self.last_saved_slide_np.astype(np.int16)
                    )
                )
                if slide_diff < self.change_threshold:
                    # Это тот же самый слайд, который мы уже отдавали
                    return None

            # Фиксируем новый слайд
            self.last_saved_slide_np = current_np_frame
            self.stability_counter = 0  # Сбрасываем счетчик для ожидания следующего изменения
            return self.to_png(current_np_frame)

        return None

    def close(self):
        """Завершение жизненного цикла созданных объектов (закрытие mss контекста)."""
        if self.mss_instance:
            self.mss_instance.close()
