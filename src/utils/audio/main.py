from __future__ import annotations

import logging
import signal
import threading

from src.utils.audio.audio_capture import SystemAudioCapture
from src.utils.audio.stt_engine import STTEngine
from src.utils.audio.text_storage import SQLiteTextStorage


def main() -> None:
    # logging.basicConfig(
    #     level=logging.INFO,
    #     format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    # )
    logging.basicConfig(level=logging.CRITICAL)
    shutdown = threading.Event()

    storage = SQLiteTextStorage(
    db_path="transcriptions.db",
    chunk_chars=100,)

    stt = STTEngine(
    on_text=storage.add_text,
    model_size="small",       # tiny, base, small, medium, large-v3
    language="ru",            # set to None for automatic language detection
    device="cpu",             # "cuda" when CUDA/cuDNN are configured
    compute_type="int8",      # good starting point for CPU
    sample_rate=16_000,
    min_buffer_seconds=2.0,
    max_buffer_seconds=6.0,
    silence_seconds=0.8,
    beam_size=5,
    )
    capture = SystemAudioCapture(
        on_audio=stt.feed_audio,
        sample_rate=16_000,
        channels=1,
        chunk_ms=100,
    )

    def request_shutdown(*_args) -> None:
        shutdown.set()

    signal.signal(signal.SIGINT, request_shutdown)
    if hasattr(signal, "SIGTERM"):
        signal.signal(signal.SIGTERM, request_shutdown)

    try:
        # Start consumer before producer so the queue is ready.
        stt.start()
        capture.start()
        print("Захват системного звука запущен. Для остановки нажмите Ctrl+C.")
        while not shutdown.wait(0.25):
            if not capture.is_running:
                print("Захват аудио завершился; останавливаем распознавание.")
                break
    except (KeyboardInterrupt, Exception):
        logging.exception("Application interrupted or failed")
    finally:
        capture.stop()
        stt.stop()
        storage.close()
        print("Работа завершена.")


if __name__ == "__main__":
    main()
