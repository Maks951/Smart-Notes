from __future__ import annotations

import logging
import threading
from typing import Callable, Optional

import numpy as np
from pysysaudio import SystemAudioRecorder

log = logging.getLogger(__name__)


class SystemAudioCapture:
    """Captures Windows system-output audio and emits NumPy chunks.

    pysysaudio's stream() yields chunks with shape (frames, channels).
    The callback is invoked synchronously for each chunk in the capture thread.
    """

    def __init__(
        self,
        on_audio: Callable[[np.ndarray], None],
        sample_rate: int = 16_000,
        channels: int = 1,
        chunk_ms: int = 100,
    ) -> None:
        if chunk_ms <= 0:
            raise ValueError("chunk_ms must be positive")
        self.on_audio = on_audio
        self.sample_rate = sample_rate
        self.channels = channels
        self.chunk_ms = chunk_ms
        self._recorder: Optional[SystemAudioRecorder] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._started = False

    def start(self) -> None:
        """Start system-audio capture in a background thread."""
        if self._started:
            return
        self._stop_event.clear()
        # pysysaudio buffer_size is a count of buffered chunks, not milliseconds.
        self._recorder = SystemAudioRecorder(
            sample_rate=self.sample_rate,
            channels=self.channels,
            format="numpy",
            dtype="float32",
            buffer_size=100,
        )
        self._recorder.start_recording()
        self._started = True
        self._thread = threading.Thread(
            target=self.capture_loop, name="system-audio-capture", daemon=True
        )
        self._thread.start()
        log.info("System audio capture started (%s Hz, %s channel(s))",
                 self.sample_rate, self.channels)

    def capture_loop(self) -> None:
        """Forward audio chunks to the consumer until stop() is called."""
        assert self._recorder is not None
        try:
            for chunk in self._recorder.stream(timeout=0.1):
                if self._stop_event.is_set():
                    break
                audio = np.asarray(chunk, dtype=np.float32)
                if audio.size == 0:
                    continue
                if audio.ndim == 1:
                    audio = audio.reshape(-1, 1)
                # The STT pipeline expects a predictable (frames, channels) shape.
                self.on_audio(np.ascontiguousarray(audio))
        except Exception:
            if not self._stop_event.is_set():
                log.exception("Error while capturing system audio")
        finally:
            self._started = False

    def stop(self) -> None:
        """Request capture shutdown and release the recorder."""
        if not self._started and self._recorder is None:
            return
        self._stop_event.set()
        thread = self._thread
        if thread and thread.is_alive():
            thread.join(timeout=3.0)
        recorder, self._recorder = self._recorder, None
        if recorder is not None:
            try:
                recorder.stop_recording()
            except Exception:
                log.exception("Failed to stop audio recorder cleanly")
        self._started = False
        log.info("System audio capture stopped")

    @property
    def is_running(self) -> bool:
        return self._started and not self._stop_event.is_set()
