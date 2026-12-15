from __future__ import annotations

import logging
import queue
import threading
import time
from typing import TYPE_CHECKING, Callable, Optional

import numpy as np

if TYPE_CHECKING:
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
        # The worker may already have taken a chunk out of audio_queue.
        # Keep the same array by reference until its text is handed off.
        self._handoff = threading.Lock()
        self._unconfirmed = {}
        self.capture_times = {}
        self.current_start = None
        self._pending_samples = 0
        self._backlogged = False
        self._frozen = False
        self._finished_buffer = None
        self._sequence = 0
        self._model: Optional[WhisperModel] = None
        self._thread: Optional[threading.Thread] = None
        self._stop_event = threading.Event()
        self._abort = threading.Event()
        self._started = False
        self.last_error: Optional[Exception] = None

    def _load_model(self) -> WhisperModel:
        if self._model is None:
            from faster_whisper import WhisperModel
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
            with self._handoff:
                if self._stop_event.is_set():
                    return
                self._sequence += 1
                self._unconfirmed[self._sequence] = np.array(chunk, copy=True, order="C")
                self.capture_times[self._sequence] = time.perf_counter() - chunk.size / self.sample_rate
                self._pending_samples += chunk.size
                if not self._backlogged and self._pending_samples >= 30 * self.sample_rate:
                    self._backlogged = True
                    log.warning("Speech recognition backlog reached 30 seconds")
                self.audio_queue.put((self._sequence, self._unconfirmed[self._sequence]))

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

    def _buffers(self, items):
        """Use identical silence and duration boundaries for live and detached audio."""
        chunks, ids = [], []
        count = silence = 0
        for key, item in items:
            chunks.append(item)
            ids.append(key)
            count += item.size
            rms = float(np.sqrt(np.mean(np.square(item, dtype=np.float64))))
            silence = silence + item.size if rms < self.silence_rms_threshold else 0
            duration = count / self.sample_rate
            if (duration >= self.max_buffer_seconds or
                    (duration >= self.min_buffer_seconds and
                     silence / self.sample_rate >= self.silence_seconds)):
                yield ids, np.concatenate(chunks)
                chunks, ids = [], []
                count = silence = 0
        if chunks and not self._abort.is_set():
            yield ids, np.concatenate(chunks)

    def _items(self):
        while not self._abort.is_set():
            item = self.audio_queue.get()
            if item is self._SENTINEL or self._abort.is_set():
                break
            yield item

    def transcribe_loop(self) -> None:
        for ids, buffer in self._buffers(self._items()):
            if self._abort.is_set():
                return
            try:
                text = self.transcribe_buffer(buffer)
                with self._handoff:
                    if self._abort.is_set():
                        if self._frozen:
                            self._finished_buffer = (ids, text)
                        return
                    if text:
                        self.current_start = self.capture_times[ids[0]]
                        self.on_text(text)
                    for key in ids:
                        self.capture_times.pop(key, None)
                        self._pending_samples -= self._unconfirmed.pop(key).size
                    if self._pending_samples < 10 * self.sample_rate:
                        self._backlogged = False
            except Exception as exc:
                self.last_error = exc
                log.exception("Transcription failed; audio retained for save")

    @property
    def pending_seconds(self):
        with self._handoff:
            return round(self._pending_samples / self.sample_rate)

    def checkpoint(self, drain):
        # A chunk belongs either to the inbox or to this snapshot, never both.
        with self._handoff:
            drain()
            return [(self.capture_times[k], v) for k, v in self._unconfirmed.items()]

    def freeze_audio(self):
        """Close the text handoff and atomically detach all unacknowledged chunks."""
        with self._handoff:
            self._frozen = True
            self.request_abort()
            pending, self._unconfirmed = self._unconfirmed, {}
        if not pending:
            return None
        return self, pending

    # Saving no longer waits for the live decoder. Give it time to finish a
    # slow CPU segment instead of competing with a second instance of Whisper.
    HANDOFF_TIMEOUT = 15.

    def save_decoder(self):
        """Transfer model ownership only after the live worker has exited."""
        thread = self._thread
        if thread:
            thread.join(timeout=self.HANDOFF_TIMEOUT)
        decoder = STTEngine(model_size=self.model_size, language=self.language,
                            device=self.device, compute_type=self.compute_type,
                            sample_rate=self.sample_rate, min_buffer_seconds=self.min_buffer_seconds,
                            max_buffer_seconds=self.max_buffer_seconds, silence_seconds=self.silence_seconds,
                            silence_rms_threshold=self.silence_rms_threshold, beam_size=self.beam_size)
        if not thread or not thread.is_alive():
            decoder._model = self._model
            decoder._finished_buffer = self._finished_buffer
        else:
            log.warning("Live decode still busy; using independent save decoder")
        return decoder

    def decode_pending(self, ids, buffer):
        if self._finished_buffer and self._finished_buffer[0] == ids:
            return self._finished_buffer[1]
        return self.transcribe_buffer(buffer)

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
