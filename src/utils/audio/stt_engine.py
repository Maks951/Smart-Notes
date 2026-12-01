from __future__ import annotations

import logging
import queue
import threading
import time
from typing import Callable, Optional

import numpy as np
from faster_whisper import WhisperModel

log = logging.getLogger(__name__)


class STTEngine:
    """Consumes NumPy audio chunks and transcribes accumulated speech.

    Audio is expected to be float32 in [-1, 1], mono, at sample_rate Hz.
    """

    _SENTINEL = object()

    def __init__(
        self,
        on_text: Optional[Callable[[str], None]] = None,
        model_size: str = "small",
        language: Optional[str] = "ru",
        device: str = "cpu",
        compute_type: str = "int8",
        sample_rate: int = 16_000,
        min_buffer_seconds: float = 2.0,
        max_buffer_seconds: float = 4.0,
        silence_seconds: float = 0.8,
        silence_rms_threshold: float = 0.008,
        beam_size: int = 5,
    ) -> None:
        if not 0 < min_buffer_seconds <= max_buffer_seconds:
            raise ValueError("Expected 0 < min_buffer_seconds <= max_buffer_seconds")
        self.on_text = on_text or (lambda text: print(text, flush=True))
        self.model_size = model_size
        self.language = language
        self.device = device
        self.compute_type = compute_type
        self.sample_rate = sample_rate
        self.min_buffer_seconds = min_buffer_seconds
        self.max_buffer_seconds = max_buffer_seconds
        self.silence_seconds = silence_seconds
        self.silence_rms_threshold = silence_rms_threshold
        self.beam_size = beam_size

        self.audio_queue: queue.Queue = queue.Queue()
        self._model: Optional[WhisperModel] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._abort = threading.Event()
        self._started = False
        self.last_error: Optional[Exception] = None

    def _load_model(self) -> WhisperModel:
        if self._model is None:
            log.info("Loading Faster-Whisper model '%s' (%s/%s)",
                     self.model_size, self.device, self.compute_type)
            self._model = WhisperModel(
                self.model_size, device=self.device, compute_type=self.compute_type
            )
        return self._model

    def feed_audio(self, audio: np.ndarray) -> None:
        """Queue a chunk received from SystemAudioCapture."""
        if self._stop_event.is_set():
            return
        chunk = np.asarray(audio, dtype=np.float32)
        if chunk.ndim == 2:
            # Convert stereo/multichannel input to mono.
            chunk = chunk.mean(axis=1)
        elif chunk.ndim != 1:
            raise ValueError("Audio chunk must be a 1D or 2D NumPy array")
        if chunk.size:
            self.audio_queue.put(np.ascontiguousarray(chunk))

    def transcribe_buffer(self, audio_buffer: np.ndarray) -> str:
        """Transcribe a complete mono float32 buffer and return Python str."""
        audio = np.asarray(audio_buffer, dtype=np.float32).reshape(-1)
        if audio.size == 0:
            return ""
        segments, _info = self._load_model().transcribe(
            audio,
            language=self.language,
            beam_size=self.beam_size,
            vad_filter=True,
            condition_on_previous_text=False,
        )
        # segments is a generator; consume it before returning.
        return " ".join(segment.text.strip() for segment in segments).strip()

    def transcribe_loop(self) -> None:
        chunks: list[np.ndarray] = []
        buffered_samples = 0
        silence_samples = 0
        last_activity = time.monotonic()

        while True:
            try:
                item = self.audio_queue.get(timeout=0.1)
            except queue.Empty:
                item = None

            if self._abort.is_set() or item is self._SENTINEL:
                break
            if item is not None:
                chunks.append(item)
                buffered_samples += item.size
                rms = float(np.sqrt(np.mean(np.square(item, dtype=np.float64))))
                if rms < self.silence_rms_threshold:
                    silence_samples += item.size
                else:
                    silence_samples = 0
                    last_activity = time.monotonic()

            if not chunks:
                if self._stop_event.is_set() and self.audio_queue.empty():
                    break
                continue

            duration = buffered_samples / self.sample_rate
            silence_duration = silence_samples / self.sample_rate
            should_transcribe = (
                duration >= self.max_buffer_seconds
                or (
                    duration >= self.min_buffer_seconds
                    and silence_duration >= self.silence_seconds
                )
            )
            # During shutdown, flush the remaining audio.
            if self._stop_event.is_set() and self.audio_queue.empty():
                should_transcribe = True

            if should_transcribe:
                audio_buffer = np.concatenate(chunks)
                chunks.clear()
                buffered_samples = 0
                silence_samples = 0
                try:
                    text = self.transcribe_buffer(audio_buffer)
                    if text and not self._abort.is_set():
                        self.on_text(text)
                except Exception as exc:
                    self.last_error = exc
                    log.exception("Transcription failed; continuing with next buffer")

        # A final flush protects audio queued just before shutdown.
        if chunks and not self._abort.is_set():
            try:
                text = self.transcribe_buffer(np.concatenate(chunks))
                if text and not self._abort.is_set():
                    self.on_text(text)
                    pass
            except Exception as exc:
                self.last_error = exc
                log.exception("Final transcription failed")

    def start(self) -> None:
        """Load the model and start the worker thread."""
        if self._started:
            return
        self._stop_event.clear()
        self._abort.clear()
        self.last_error = None
        self._load_model()
        self._thread = threading.Thread(
            target=self.transcribe_loop, name="stt-transcription", daemon=True
        )
        self._started = True
        self._thread.start()
        log.info("STT engine started")

    def request_abort(self) -> None:
        """Drop queued audio; an already running native decode may return later."""
        self._abort.set()
        self._stop_event.set()
        self.audio_queue.put(self._SENTINEL)

    def stop(self) -> None:
        """Stop accepting chunks and flush queued audio before exiting."""
        if not self._started:
            return
        self._stop_event.set()
        self.audio_queue.put(self._SENTINEL)
        thread = self._thread
        if thread and thread.is_alive():
            thread.join()
        self._started = False
        log.info("STT engine stopped")

    @property
    def is_running(self) -> bool:
        return self._started and not self._stop_event.is_set()
