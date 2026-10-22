from screen_capture import ScreenCapture
from vision_processor import VisionProcessor
import time


def main():
    # Инициализируем захват экрана
    # Эмпирические настройки: проверяем экран раз в секунду.
    # Если 3 секунды (3 проверки) экран статичен — фиксируем слайд.
    capture_engine = ScreenCapture(
        change_threshold=2.5, check_interval=1.0, required_stability_count=3
    )

    # Инициализируем обработчик GigaChat Vision (подставьте ваш токен доступа)
    # Токен можно получить в личном кабинете разработчика Сбера
    GIGACHAT_TOKEN = "MDFhMGRjYmItMTVkYS03ZjFlLWExNDktZDlkZmM0ZTMwOTYyOjM0YzlkYzNhLWY1NDgtNGI3MS04MjNlLWRkYTU0NTQ1MzBlNw=="
    vision_engine = VisionProcessor(credentials=GIGACHAT_TOKEN)

    print("Запуск системы отслеживания слайдов. Нажмите Ctrl+C для выхода...")

    try:
        while True:
            # Функция сама делает паузу внутри (check_interval)
            slide_png_bytes = capture_engine.capture_if_slide()

            if slide_png_bytes is not None:
                print(
                    f"\n[📸 {time.strftime('%H:%M:%S')}] Обнаружен новый стабильный слайд! Отправка в ИИ..."
                )

                # Отправляем в GigaChat Vision
                try:
                    description = vision_engine.describe_slide(
                        slide_png_bytes
                    )
                    print("=== ОПИСАНИЕ СЛАЙДА ===")
                    print(description)
                    print("=======================")
                except Exception as ex:
                    print(f"Ошибка при взаимодействии с GigaChat API: {ex}")

    except KeyboardInterrupt:
        print("\nОстановка процесса пользователем.")
    finally:
        # Корректно закрываем mss подключение
        capture_engine.close()
        print("Ресурсы успешно освобождены.")


if __name__ == "__main__":
    main()
