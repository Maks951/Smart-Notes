"""Core orchestration for Smart Notes.

AI integrations are intentionally placeholders until the team agrees on their API
contracts. Call start() before ingesting lecture utterances.
"""

'''Изменения

_handle_question при except Exception и is notinstance добавляет qapairs.append(QAPair(question=question, answer=None))
чтобы веб-сервер по answer=None отдавал на клиента команду отрисовать "Не удалось сгенерировать ответ",
в остальном все остается также (состояния QUESTION_DETECTED и ANSWERING, кнопка Конспектировать дальше)

подключить апи к generate_answer

note_parts???

'''
from __future__ import annotations

import asyncio
import inspect
import json
import logging
import re
from collections import deque
from dataclasses import dataclass
from enum import Enum, auto
from typing import Any, Callable

logger = logging.getLogger(__name__)


class AppState(Enum):
    IDLE = auto()
    CONSPECTING = auto()
    QUESTION_DETECTED = auto()
    ANSWERING = auto()
    FINALIZING = auto()
    DONE = auto()


@dataclass
class NormaliseResult:
    # TODO: align payload fields with the final stt_engine.py contract.
    payload: dict[str, Any]
    raw_text: str = ""
    used_fallback: bool = False


@dataclass
class QAPair:
    question: str
    answer: str


Callback = Callable[..., Any]


class Orchestrator:
    _TRANSITIONS = {
        AppState.IDLE: {AppState.CONSPECTING},
        AppState.CONSPECTING: {
            AppState.QUESTION_DETECTED, AppState.FINALIZING, AppState.IDLE,
        },
        AppState.QUESTION_DETECTED: {
            AppState.ANSWERING, AppState.CONSPECTING,
            AppState.FINALIZING, AppState.IDLE,
        },
        AppState.ANSWERING: {
            AppState.CONSPECTING, AppState.FINALIZING, AppState.IDLE,
        },
        AppState.FINALIZING: {AppState.DONE, AppState.IDLE},
        AppState.DONE: {AppState.IDLE},
    }

    def __init__(self) -> None:
        self.state = AppState.IDLE
        self.pending: deque[NormaliseResult] = deque()
        self.leftover: list[NormaliseResult] = []
        self.note_parts: list[str] = []
        self.qa_pairs: list[QAPair] = []
        self.current_question: str | None = None
        self.current_answer: str | None = None

        self._pending_lock = asyncio.Lock()
        self._processing_lock = asyncio.Lock()
        self._processing_task: asyncio.Task[None] | None = None
        self._stop_event = asyncio.Event()
        self._accepting_input = False

        self._state_callbacks: list[Callback] = []
        self._note_callbacks: list[Callback] = []
        self._qa_callbacks: list[Callback] = []

    # Session and state
    def start(self) -> None:
        """Start a new lecture session. Use reset() or cancel() first if needed."""
        if self.state != AppState.IDLE:
            raise RuntimeError(f"Нельзя начать лекцию из состояния {self.state.name}")
        self._stop_event.clear()
        self._accepting_input = True
        self._set_state(AppState.CONSPECTING)
        logger.info("Сессия Smart Notes началась")

    def on_state_change(self, callback: Callback) -> None:
        self._state_callbacks.append(callback)

    # Note and Q&A subscriptions
    def on_note_update(self, callback: Callback) -> None:
        self._note_callbacks.append(callback)

    def on_qa_update(self, callback: Callback) -> None:
        self._qa_callbacks.append(callback)

    def _set_state(self, new_state: AppState) -> None:
        if new_state == self.state:
            return
        if new_state not in self._TRANSITIONS[self.state]:
            raise ValueError(f"Недопустимый переход: {self.state.name} -> {new_state.name}")

        old_state = self.state
        self.state = new_state
        logger.debug("Состояние: %s -> %s", old_state.name, new_state.name)
        for callback in tuple(self._state_callbacks):
            try:
                result = callback(old_state, new_state)
                if inspect.isawaitable(result):
                    try:
                        asyncio.get_running_loop()
                    except RuntimeError:
                        if inspect.iscoroutine(result):
                            result.close()
                        logger.error("Асинхронный callback состояния требует event loop")
                    else:
                        asyncio.ensure_future(self._run_state_callback(result))
            except Exception:
                logger.exception("Ошибка callback состояния")

    async def _run_state_callback(self, result: Any) -> None:
        try:
            await result
        except Exception:
            logger.exception("Ошибка асинхронного callback состояния")

    #вызов функций в массиве коллбеков
    async def _emit(self, callbacks: list[Callback], data: Any) -> None:
        for callback in tuple(callbacks):
            try:
                result = callback(data)
                if inspect.isawaitable(result):
                    await result
            except Exception:
                logger.exception("Ошибка callback обновления")

    async def _emit_note(self) -> None:
        await self._emit(self._note_callbacks, list(self.note_parts))

    async def _emit_qa(self) -> None:
        await self._emit(self._qa_callbacks, list(self.qa_pairs))

    #добавление реплик и leftover в pending -> _spawn_processing
    async def ingest(self, data: NormaliseResult) -> None:
        if not isinstance(data, NormaliseResult):
            raise TypeError("ingest() ожидает NormaliseResult")

        # Recheck intake while holding the same lock used by finalize(). This avoids
        # accepting a new item just after finalization has drained the queue.
        async with self._pending_lock:
            if not self._accepting_input or self._stop_event.is_set():
                raise RuntimeError("Оркестратор сейчас не принимает реплики")
            if self.state not in {
                AppState.CONSPECTING, AppState.QUESTION_DETECTED, AppState.ANSWERING,
            }:
                raise RuntimeError(f"Нельзя принять реплику в состоянии {self.state.name}")
            if self.leftover:
                self.pending.extendleft(reversed(self.leftover))
                self.leftover.clear()
            self.pending.append(data)
            queue_size = len(self.pending)

        logger.debug("Получена реплика; очередь: %d", queue_size)
        self._spawn_processing()

    #проверка на незавершенную задачу -> отсутствует -> создаем новую _process_pending
    def _spawn_processing(self) -> None:
        # Do not drain the queue while answering; wait for continue_conspecting().
        if (
            not self._accepting_input
            or self._stop_event.is_set()
            or self.state != AppState.CONSPECTING
        ):
            return
        if self._processing_task is not None and not self._processing_task.done():
            return
        self._processing_task = asyncio.create_task(self._process_pending())

    #хуйня для веб сервера
    async def process_now(self) -> None:
        """Retry queued/failed items explicitly; failed items are not hot-looped."""
        if self.state != AppState.CONSPECTING or self._stop_event.is_set():
            return
        async with self._pending_lock:
            if self.leftover:
                self.pending.extendleft(reversed(self.leftover))
                self.leftover.clear()
        self._spawn_processing()
        task = self._processing_task
        if task is not None and task is not asyncio.current_task():
            await task

    #переброс и очистка очереди -> закид всего в _process_batch -> при наличии pending
    #и отсутствия leftover -> _spawn_processing (по новой короче)
    #иначе _spawn_processing тупо запуститься при первом следующем ingest
    async def _process_pending(self) -> None:
        batch: list[NormaliseResult] = []
        try:
            async with self._processing_lock:
                while not self._stop_event.is_set() and self.state == AppState.CONSPECTING:
                    async with self._pending_lock:
                        if not self.pending:
                            break
                        batch = list(self.pending)
                        self.pending.clear()
                    should_continue = await self._process_batch(batch)
                    batch = []
                    if not should_continue:
                        break
        except asyncio.CancelledError:
            # cancel()/reset() intentionally discard the current session afterwards.
            raise
        except Exception:
            logger.exception("Непредвиденная ошибка обработки очереди")
            if batch:
                await self._store_leftover(batch)
        finally:
            if self._processing_task is asyncio.current_task():
                self._processing_task = None

            # An ingest may have happened as the worker was about to exit. Start a
            # new worker only when there is work and no failed older item to hot-loop.
            if (
                not self._stop_event.is_set()
                and self._accepting_input
                and self.state == AppState.CONSPECTING
            ):
                async with self._pending_lock:
                    restart = bool(self.pending) and not self.leftover
                if restart:
                    self._spawn_processing()

    #перекидка списка в leftover с проверками
    async def _store_leftover(self, items: list[NormaliseResult]) -> None:
        if not items:
            return
        async with self._pending_lock:
            self.leftover.extend(items)
        logger.warning("Отложено необработанных реплик: %d", len(items))

    #обработка пачки реплик (batch), если не было вопроса и ошибок -> True
    #(ошибка -> False, найден вопрос -> False + дальнейшая его обработка) и запись оставшегося batch в leftover
    async def _process_batch(self, batch: list[NormaliseResult]) -> bool:
        """Process in order. Return False when the worker must pause."""
        normal_speech: list[NormaliseResult] = []

        for index, item in enumerate(batch):
            if self._stop_event.is_set():
                await self._store_leftover(normal_speech + batch[index:])
                return False

            question = self._extract_question(item)
            if question is None:
                normal_speech.append(item)
                continue

            # Save earlier speech before pausing on a question.
            if normal_speech:
                failed = await self._append_batch_to_note(normal_speech)
                if failed:
                    await self._store_leftover(failed + batch[index:])
                    return False
                normal_speech = []
                if self._stop_event.is_set():
                    await self._store_leftover(batch[index:])
                    return False

            if self._is_duplicate_question(question):
                logger.debug("Пропущен повторный вопрос: %s", question)
                continue

            self.current_question = question
            self.current_answer = None
            self._set_state(AppState.QUESTION_DETECTED)
            answer_ready = await self._handle_question(question)
            if not answer_ready:
                await self._store_leftover(batch[index:])
                return False

            # The question is in Q&A; preserve all later utterances for after Continue.
            await self._store_leftover(batch[index + 1:])
            return False

        if normal_speech:
            failed = await self._append_batch_to_note(normal_speech)
            if failed:
                await self._store_leftover(failed)
                return False
        return True

    # Question handling

    #возвращение вопроса при его наличии, иначе None
    #второй if для покрытия ситуации, где payload.get("question") пустой, но
    #вопрос найден и raw_text не пустой, тогда выводим raw_text
    def _extract_question(self, item: NormaliseResult) -> str | None:
        """TODO: replace field names when the STT schema is agreed."""
        payload = item.payload
        question = payload.get("question")
        if isinstance(question, str) and question.strip():
            return question.strip()
        if payload.get("is_question") is True and item.raw_text.strip():
            return item.raw_text.strip()
        return None

    #верим регулярным выражениям наслово: вопрос уже был -> True, иначе False
    #я не шарю и шарить в регулярках не хочу, так что удачи, Максон
    def _is_duplicate_question(self, question: str) -> bool:
        words = set(re.findall(r"\w+", question.casefold(), flags=re.UNICODE))
        if not words:
            return True
        for pair in self.qa_pairs[-5:]:
            previous = set(re.findall(r"\w+", pair.question.casefold(), flags=re.UNICODE))
            if previous and len(words & previous) / len(words | previous) >= 0.8:
                return True
        return False

    #попытка запустить _generate_answer, получилось -> закидываем вопрос с ответом в QAPair
    #с запуском _emit_qa и возвращаем True, иначе при ошибке или остановке -> False
    async def _handle_question(self, question: str) -> bool:
        try:
            answer = await self._generate_answer(question)
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Не удалось сгенерировать ответ на вопрос")
            if not self._stop_event.is_set():
                self._set_state(AppState.CONSPECTING)
            return False

        if self._stop_event.is_set():
            return False
        if not isinstance(answer, str) or not answer.strip():
            logger.warning("Пустой ответ модели; вопрос сохранён для повтора")
            self._set_state(AppState.CONSPECTING)
            return False

        self.current_answer = answer.strip()
        self.qa_pairs.append(QAPair(question=question, answer=self.current_answer))
        self._set_state(AppState.ANSWERING)
        await self._emit_qa()
        return True

    #народная мудрость
    async def _generate_answer(self, question: str) -> str:
        """Demo stub; replace with the team's real answer API."""
        await asyncio.sleep(0)
        return f"[Тестовый ответ на вопрос: {question}]"

    # Note handling
    #добавление batch в note_parts -> возвращение необработанного остатка
    async def _append_batch_to_note(
        self, batch: list[NormaliseResult]
    ) -> list[NormaliseResult]:
        """Local placeholder: append raw speech; return items not handled."""
        if not batch or self._stop_event.is_set():
            return batch

        text_parts = [
            item.raw_text.strip()
            for item in batch
            if isinstance(item.raw_text, str) and item.raw_text.strip()
        ]
        if not text_parts:
            # No text to note locally; do not retry these items forever.
            return []

        new_part = "\n".join(text_parts)
        if self._is_duplicate_note(new_part):
            logger.debug("Пропущен повторный фрагмент конспекта")
            return []

        # No await between this check and append, so finalize() cannot interleave here.
        if self._stop_event.is_set():
            return batch
        self.note_parts.append(new_part)
        await self._emit_note()
        logger.debug("Добавлен фрагмент конспекта: %d символов", len(new_part))
        return []

    #ПОКА НИГДЕ НЕ ИСПОЛЬЗУЕТСЯ, НО БУДЕТ В _append_batch_to_note
    #проверка на грамотно построенный json, все гуд -> возвращаем original_batch, иначе -> None
    #Пока что без эльэльэм
    def _parse_batch_response(
        self, response: Any, original_batch: list[NormaliseResult]
    ) -> str | None:
        """Validate the provisional JSON shape {"note": "..."}; not yet wired to AI."""
        if not original_batch:
            return None
        try:
            parsed = json.loads(response) if isinstance(response, str) else response
        except json.JSONDecodeError:
            logger.warning("Ответ модели не является корректным JSON")
            return None
        if not isinstance(parsed, dict) or set(parsed) != {"note"}:
            logger.warning('Ожидался JSON с единственным полем "note"')
            return None
        note = parsed.get("note")
        if not isinstance(note, str) or not note.strip():
            logger.warning('Поле "note" должно быть непустой строкой')
            return None
        return note.strip()

    def _is_duplicate_note(self, note: str) -> bool:
        normalized = " ".join(note.casefold().split())
        if not normalized:
            return True
        return any(
            normalized == " ".join(part.casefold().split())
            for part in self.note_parts[-3:]
        )

    # Continue, cancel, reset
    async def continue_conspecting(self) -> None:
        if self.state != AppState.ANSWERING:
            raise RuntimeError("Продолжить можно только после готового ответа")
        self._set_state(AppState.CONSPECTING)
        logger.info("Конспектирование продолжено")
        await self.process_now()

    async def _cancel_processing(self) -> None:
        task = self._processing_task
        if task is None:
            return
        if task is asyncio.current_task():
            raise RuntimeError("Нельзя отменить задачу обработки из неё самой")
        if not task.done():
            task.cancel()
        try:
            await task
        except asyncio.CancelledError:
            pass
        finally:
            if self._processing_task is task:
                self._processing_task = None

    async def _stop_and_clear(self) -> None:
        self._accepting_input = False
        self._stop_event.set()
        await self._cancel_processing()
        async with self._pending_lock:
            self.pending.clear()
            self.leftover.clear()
        self.note_parts.clear()
        self.qa_pairs.clear()
        self.current_question = None
        self.current_answer = None
        if self.state != AppState.IDLE:
            self._set_state(AppState.IDLE)

    async def cancel(self) -> None:
        """Cancel a session and discard its data. start() can start a new one."""
        await self._stop_and_clear()
        logger.info("Сессия отменена")

    async def reset(self) -> None:
        """Cancel and clear the current session; call start() to begin again."""
        await self._stop_and_clear()
        self._stop_event.clear()
        logger.info("Оркестратор сброшен")

    def reset_data(self) -> None:
        """Synchronous clear for use only when no processing task is active."""
        if self._processing_task is not None and not self._processing_task.done():
            raise RuntimeError("Сначала остановите обработчик очереди")
        self.pending.clear()
        self.leftover.clear()
        self.note_parts.clear()
        self.qa_pairs.clear()
        self.current_question = None
        self.current_answer = None
        if self.state != AppState.IDLE:
            self._set_state(AppState.IDLE)

    # Finalization
    async def finalize(self) -> str:
        if self.state in {AppState.IDLE, AppState.DONE, AppState.FINALIZING}:
            raise RuntimeError(f"Нельзя завершить лекцию из состояния {self.state.name}")
        if self._processing_task is asyncio.current_task():
            raise RuntimeError("Нельзя вызвать finalize() из задачи обработки")

        # Stop accepting input atomically with respect to ingest().
        async with self._pending_lock:
            self._accepting_input = False
            self._stop_event.set()

        task = self._processing_task
        if task is not None:
            try:
                await task
            except asyncio.CancelledError:
                pass

        async with self._pending_lock:
            remaining = list(self.leftover) + list(self.pending)
            self.leftover.clear()
            self.pending.clear()

        try:
            self._set_state(AppState.FINALIZING)
            # Last-resort fallback ensures queued raw speech is not silently lost.
            text_parts = [
                item.raw_text.strip()
                for item in remaining
                if isinstance(item.raw_text, str) and item.raw_text.strip()
            ]
            if text_parts:
                fallback = "\n".join(text_parts)
                if not self._is_duplicate_note(fallback):
                    self.note_parts.append(fallback)
                    await self._emit_note()
                logger.warning("В Markdown добавлен fallback из %d реплик", len(text_parts))

            markdown = await self._build_markdown()
            self._set_state(AppState.DONE)
            logger.info("Лекция завершена")
            return markdown
        except asyncio.CancelledError:
            raise
        except Exception:
            logger.exception("Ошибка финализации")
            raise
