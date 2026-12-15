"""Single-user localhost API; run exactly one worker."""
import asyncio
import base64
import time
import importlib.util
import logging
import os
import queue
import uuid
from contextlib import asynccontextmanager
from copy import copy
from pathlib import Path
from typing import Literal
from fastapi import FastAPI, HTTPException, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles
from starlette.middleware.trustedhost import TrustedHostMiddleware
from pydantic import BaseModel, Field
from src.config import DEFAULT_DIR
from src.llm.client import LLMClient
from src.server.orchestrator import BACKLOG_THRESHOLD, AppState, Orchestrator
from src.server.lecture_snapshot import LectureSnapshot, PendingFrame
from src.server.final_assembly import Generations, compress_both
from src.server.conspect_storage import ConspectStorage, atomic_write
from src.server.note_builder import NoteBuilder
from src.server import user_profile
from src.utils.screens.vision_processor import VisionProcessor

log = logging.getLogger(__name__)
STATIC = Path(__file__).resolve().parents[1] / 'static'
ALLOWED_ORIGINS = {'http://127.0.0.1:8000', 'http://localhost:8000'}

MAX_LECTURE_SECONDS = 7200
MAX_SLIDES = 50

class Session:
    def __init__(self):
        self.ai = LLMClient()
        self.storage = ConspectStorage(DEFAULT_DIR)
        self.orch = Orchestrator(self.ai)
        self.clients = set()
        self.lock = asyncio.Lock()
        self.slide_lock = asyncio.Lock()
        self.audio = self.stt = None
        self.tracker = None
        self.slide_summaries = {}
        self.incoming = asyncio.Queue()
        self.consumer = None
        self.stt_inbox = None
        self.cleanup_tasks = set()
        self.accepting = False
        self.saving = False
        self.deadline_task = None
        self.deadline = 0.0
        self.frozen = None
        self.pending_frame = None
        self.saved_frame = None
        self.saved_audio = None
        self.prepared = None
        self.draft_id = None
        self.save_title = self.save_topic = ''
        self.capture_audio = False
        self.source_name = ''
        self.screen_enabled = False
        self.restore_draft()
        # Broadcast transitions in command order, never as background callbacks.
        self.orch.on_note_update(lambda data: self.broadcast({'type':'note_update', **data}))
        self.orch.on_qa_update(lambda pairs: self.broadcast({'type':'qa','pairs':pairs}))
        self.orch.on_warning(self.notice)

    def ui_state(self): return 'SAVING' if self.saving else self.orch.state.name

    def snapshot(self):
        return {'type':'snapshot', 'state':self.ui_state(), **self.orch.snapshot(),
                'slides':self.orch.slides, 'pairs':[vars(p) for p in self.orch.qa_pairs],
                'audio':self.capture_audio, 'screen':self.screen_enabled, 'source_name':self.source_name,
                'save_title':self.save_title, 'save_topic':self.save_topic,
                'lost_media': bool(self.frozen and self.frozen.media_pending
                                   and not (self.saved_audio or self.saved_frame))}

    def restore_draft(self):
        path = self.storage.draft_path
        try:
            if path.is_symlink():
                raise OSError('Recovery draft must be a local file')
            draft = LectureSnapshot.model_validate_json(path.read_bytes())
            if self.storage.bundle(draft.id).is_dir():
                if self.complete_bundle(draft.id):
                    self.draft_id = draft.id
                    self.remove_saved_draft()
                    return
                # Preserve a partial old bundle and the recoverable input.
                draft.id = uuid.uuid4().hex
        except FileNotFoundError:
            return
        except (OSError, ValueError):
            log.warning('Could not restore lecture draft in %s', self.storage.base_dir)
            return
        self.draft_id = draft.id
        self.save_title, self.save_topic = draft.title, draft.topic
        draft.slides = [item for item in draft.slides if item['status'] == 'ready']
        draft.pairs = [q for q in draft.pairs if q.status == 'ready' and q.answer.strip()]
        draft.raw_entries.clear()
        self.frozen = draft
        self.orch.restore_stopped(draft.model_copy(deep=True))

    def complete_bundle(self, name):
        try:
            meta = self.storage.metadata(name)
            return (meta['status'] == 'ready' and
                    all(self.storage.read(name, mode).partition('\n')[2].strip()
                        for mode in ('full', 'short', 'super')))
        except (OSError, ValueError):
            return False

    def write_draft(self):
        path = self.storage.draft_path
        if path.is_symlink():
            raise OSError('Recovery draft must be a local file')
        if path.exists() and self.draft_id is None:
            previous = LectureSnapshot.model_validate_json(path.read_bytes())
            if not self.complete_bundle(previous.id):
                raise OSError('Обнаружен другой несохранённый черновик')
        atomic_write(path, self.frozen.model_dump_json())
        self.draft_id = self.frozen.id

    def remove_saved_draft(self):
        if self.draft_id is None:
            return
        try:
            self.storage.draft_path.unlink(missing_ok=True)
        except OSError:
            # Restoration also checks the final ID, so a stale draft cannot create a second note.
            log.warning('Could not remove the draft of published note %s', self.draft_id)
        self.draft_id = None

    def recording(self):
        return self.accepting and time.perf_counter() < self.deadline

    async def _finish_at_deadline(self):
        await asyncio.sleep(max(0, self.deadline - time.perf_counter()))
        async with self.lock:
            if self.accepting:
                try:
                    await self.save()
                except Exception as exc:
                    log.exception('Automatic save failed')
                    await self.notice(str(exc) if isinstance(exc, (RuntimeError, ValueError)) else
                                      'Автосохранение не удалось. Повторите сохранение.')

    async def notice(self, message): await self.broadcast({'type':'status','message':message})

    async def broadcast(self, message):
        for ws in tuple(self.clients):
            try: await asyncio.wait_for(ws.send_json(message), 3)
            except Exception: self.clients.discard(ws)

    async def consume(self):
        incoming = self.incoming
        while True:
            entries = [await incoming.get()]
            if len(entries) + incoming.qsize() >= BACKLOG_THRESHOLD:
                for _ in range(min(incoming.qsize(), 31)):
                    entries.append(incoming.get_nowait())
            try:
                await self.orch.ingest_batch(entries)
            except Exception:
                log.exception('Transcript intake failed')
                await self.notice('Ошибка приёма текста; проверьте журнал')
            finally:
                for _ in entries:
                    incoming.task_done()

    async def start(self, audio=None, screen=False, source_name=''):
        if self.accepting or self.orch.state != AppState.IDLE:
            raise ValueError('Сначала сохраните или отмените текущую лекцию')
        if self.ai.provider != 'mock' and not self.ai.credentials: raise ValueError('Задайте GIGACHAT_CREDENTIALS в .env')
        if audio is None: audio = os.getenv('CAPTURE_MODE','text') == 'system'
        if audio and os.name != 'nt': raise ValueError('Системный звук поддерживается на Windows')
        await self.orch.reset()
        self.frozen = self.saved_frame = self.saved_audio = self.pending_frame = None
        self.save_title = self.save_topic = ''
        self.prepared = None
        self.capture_audio = audio
        self.screen_enabled = screen
        self.source_name = source_name
        if screen:
            from src.utils.screens.slide_tracker import SlideTracker
            self.tracker = SlideTracker()
        else: self.tracker = None
        self.incoming = asyncio.Queue()
        self.slide_lock = asyncio.Lock()
        self.orch.start()
        self.consumer = asyncio.create_task(self.consume())
        self.accepting = True
        self.deadline = self.orch.started_at + MAX_LECTURE_SECONDS
        self.deadline_task = asyncio.create_task(self._finish_at_deadline())
        try:
            await self.broadcast({'type': 'state', 'state': self.ui_state()})
            if audio:
                from src.utils.audio.stt_engine import STTEngine
                from src.utils.audio.audio_capture import SystemAudioCapture
                loop = asyncio.get_running_loop()
                if self.cleanup_tasks:
                    await asyncio.gather(*tuple(self.cleanup_tasks))
                self.stt_inbox = inbox = queue.SimpleQueue()
                def recognized(text):
                    inbox.put(text)
                    loop.call_soon_threadsafe(self._drain_stt, inbox)
                self.stt = STTEngine(on_text=recognized,
                                     model_size=os.getenv('WHISPER_MODEL','small'))
                stt, cutoff = self.stt, self.deadline
                def feed_audio(chunk):
                    if time.perf_counter() < cutoff:
                        stt.feed_audio(chunk)
                self.audio = SystemAudioCapture(on_audio=feed_audio)
                await self.notice('Подготовка распознавания звука… При первом запуске загружается модель.')
                await asyncio.to_thread(self.stt.start)
                await asyncio.to_thread(self.audio.start)
            await self.broadcast({'type':'started', 'audio':audio, 'screen':screen})
            await self.notice('Сессия началась. Свои заметки можно добавлять во время записи.')
        except Exception:
            await self.stop_capture()
            await self.orch.cancel()
            await self.broadcast({'type': 'state', 'state': self.ui_state()})
            raise

    def _drain_stt(self, inbox):
        if inbox is not self.stt_inbox:
            return
        while True:
            try:
                self.incoming.put_nowait((inbox.get_nowait(), 'audio'))
            except queue.Empty:
                return

    async def stop_capture(self, *, keep_text=False):
        self.accepting = False
        # freeze_audio synchronises with the callback BEFORE we drain the inbox.
        if keep_text and self.stt:
            self.saved_audio = self.stt.freeze_audio()
        if keep_text:
            self.saved_frame = self.pending_frame
        self.pending_frame = None
        self.slide_summaries.clear()
        self.tracker = None
        timer, self.deadline_task = self.deadline_task, None
        if timer and timer is not asyncio.current_task():
            timer.cancel()
        if self.stt_inbox is not None:
            if keep_text:
                self._drain_stt(self.stt_inbox)
            self.stt_inbox = None
        if self.consumer:
            self.consumer.cancel()
            self.consumer = None
        while not self.incoming.empty():
            entry = self.incoming.get_nowait()
            if keep_text and entry is not None:
                self.orch.receive_text(*entry)
            self.incoming.task_done()
        audio, stt = self.audio, self.stt
        self.audio = self.stt = None
        if stt and not keep_text:
            stt.request_abort()
        for device in (audio, stt):
            if device:
                task = asyncio.create_task(asyncio.to_thread(device.stop))
                self.cleanup_tasks.add(task)
                task.add_done_callback(self.cleanup_tasks.discard)
                task.add_done_callback(self.orch._observe)

    async def cancel(self):
        await self.stop_capture()
        await self.orch.cancel()
        if self.draft_id is not None:
            self.storage.draft_path.unlink(missing_ok=True)
            self.draft_id = None
        self.frozen = self.saved_frame = self.saved_audio = self.pending_frame = None
        self.prepared = None
        if not self.saving:
            await self.broadcast({'type': 'state', 'state': self.ui_state()})

    async def accept_slide(self, image, source):
        if not self.recording() or not self.screen_enabled: raise ValueError('Захват слайдов не включён')
        if self.slide_lock.locked(): return {'status':'busy'}
        return await self._run_slide(self._describe_new, image, source)

    async def _run_slide(self, operation, *args):
        generation = self.orch.generation
        try:
            with self.orch.live_operation():
                async with self.slide_lock:
                    self.orch.check_generation(generation)
                    try:
                        return await operation(generation, *args)
                    finally:
                        if self.orch.generation == generation:
                            self.pending_frame = None
        except asyncio.CancelledError:
            if generation == self.orch.generation:
                raise
            return {'status': 'stopped'}

    async def _describe_new(self, generation, image, source):
        if not self.accepting: return {'status':'stopped'}
        if len(self.orch.slides) >= MAX_SLIDES: return {'status': 'limit'}
        slide_id = max((s['id'] for s in self.orch.slides), default=0) + 1
        self.pending_frame = PendingFrame(image, source, copy(self.tracker), dict(self.slide_summaries), slide_id)
        status, known, signature = await asyncio.to_thread(self.tracker.inspect, image, source)
        self.orch.check_generation(generation)
        if status != 'new': return {'status':status,'slide_id':known}
        slide = {'id': slide_id, 'title': f'Слайд {slide_id}'}
        return await self._describe_frame(generation, image, signature, slide)

    async def retry_slide(self, slide_id, image, source):
        if not self.recording(): raise ValueError('Повтор доступен во время записи')
        return await self._run_slide(self._describe_retry, slide_id, image, source)

    async def _describe_retry(self, generation, slide_id, image, source):
        slide = next((s for s in self.orch.slides if s['id'] == slide_id), None)
        if slide is None: raise ValueError('Слайд не найден')
        if slide['status'] != 'error': return {'status': slide['status']}
        self.pending_frame = PendingFrame(image, source, copy(self.tracker), dict(self.slide_summaries),
                                          slide_id, retry=True)
        signature = await asyncio.to_thread(self.tracker.identify, image)
        self.orch.check_generation(generation)
        old_signature = self.tracker.failed_frames[slide_id]
        if not self.tracker.similar(old_signature[1], signature[1]):
            raise ValueError('В выбранном окне открыт другой слайд')
        return await self._describe_frame(generation, image, signature, slide)

    async def _describe_frame(self, generation, image, signature, slide):
        slide_id = slide['id']
        retry = slide.get('status') == 'error'
        self.pending_frame.inspected = True
        try:
            result = await VisionProcessor(self.ai).describe_slide(image, dict(self.slide_summaries))
        except Exception:
            self.orch.check_generation(generation)
            log.exception('Slide description failed')
            self.tracker.failed_frames[slide_id] = signature
            slide.update(status='error', description='Описание не получено. Откройте этот слайд и нажмите «Повторить описание».')
        else:
            self.orch.check_generation(generation)
            self.tracker.failed_frames.pop(slide_id, None)
            if result.duplicate_of is not None:
                self.tracker.remember(signature, result.duplicate_of)
                if retry:
                    self.tracker.redirect(slide_id, result.duplicate_of)
                    self.orch.slides.remove(slide)
                    self.pending_frame = None
                    await self.broadcast({'type': 'slide_removed', 'id': slide_id})
                return {'status': 'known', 'slide_id': result.duplicate_of}
            self.slide_summaries[slide_id] = result.summary
            heading = result.description.splitlines()[0].lstrip('# ').strip()
            slide.update(status='ready', description=result.description, title=heading[:100] or slide['title'])
        self.tracker.remember(signature, slide_id)
        if not retry:
            self.orch.slides.append(slide)
        self.pending_frame = None
        await self.broadcast({'type': 'slide', 'slide': dict(slide)})
        return {'status': slide['status'], 'slide_id': slide_id}

    async def _finish_media(self):
        snap = self.frozen
        if snap.media_pending and not (self.saved_audio or self.saved_frame):
            await self.notice('После перезапуска доступен текст. Необработанные звук и кадр хранились только в памяти.')
            snap.media_pending = False
        if self.saved_audio:
            engine, pending = self.saved_audio
            total = remaining = sum(chunk.size for chunk in pending.values())

            async def progress():
                percent = 100 if not remaining else (total - remaining) * 100 // total
                seconds = (remaining + engine.sample_rate - 1) // engine.sample_rate
                await self.notice(f'Распознаём оставшийся звук · {percent}% · осталось {seconds} с аудио')

            await progress()
            engine = await asyncio.to_thread(engine.save_decoder)
            self.saved_audio = engine, pending
            for ids, buffer in engine._buffers(list(pending.items())):
                text = await asyncio.to_thread(engine.decode_pending, ids, buffer)
                if text.strip():
                    snap.pending.append(dict(text=text.strip(), source='audio',
                                             at=snap.cutoff))
                for key in ids:
                    remaining -= pending.pop(key).size
                self.write_draft()
                await progress()
            self.saved_audio = None
            snap.media_pending = bool(self.saved_frame)
            self.write_draft()
        if self.saved_frame:
            await self.notice('Завершаем описание слайда…')
            slide = await self.saved_frame.complete(self.ai)
            if slide:
                snap.slides.append(slide)
                snap.slides.sort(key=lambda s: s['id'])
            self.saved_frame = None
            snap.media_pending = False
            self.write_draft()

    async def save(self, title=None, topic=None):
        if self.saving or self.orch.state not in (AppState.CONSPECTING, AppState.STOPPED):
            raise ValueError('Нет активной лекции для сохранения')
        if title is not None:
            self.save_title = title
        if topic is not None:
            self.save_topic = topic
        self.saving = True
        stage = 'Остановка записи'
        try:
            if self.frozen is None:
                # stop_capture has no suspension point. All accepted text, the
                # generation change and the deep copy share one event-loop turn.
                await self.stop_capture(keep_text=True)
                self.orch._interrupt()
                self.frozen = LectureSnapshot.capture(
                    self.orch, self.save_title, self.save_topic, bool(self.saved_frame or self.saved_audio))
            snap = self.frozen
            if (snap.title, snap.topic) != (self.save_title, self.save_topic):
                self.prepared = None
                snap.labels = None
                snap.title, snap.topic = self.save_title, self.save_topic
            self.orch._set_state(AppState.FINALIZING)
            await self.broadcast({'type': 'state', 'state': 'SAVING'})
            if not snap.has_material():
                await self.cancel()
                raise ValueError('Нет текста или слайдов для сохранения. Можно начать новую запись.')
            stage = 'Запись черновика'
            self.write_draft()
            stage = 'Завершение обработки звука и слайдов'
            await self._finish_media()
            if not snap.has_material():
                await self.cancel()
                raise ValueError('Нет текста или слайдов для сохранения. Можно начать новую запись.')
            runner = Generations(self.ai, snap.cache, self.write_draft)
            if self.prepared is None:
                stage = 'Итоговая сборка'
                await self.notice('Собираем конспект и проверяем оставшуюся речь…')
                body, pairs, review = await snap.assemble(runner)
                builder = NoteBuilder(self.ai, self.storage, self.notice)
                title, topic = snap.labels or (snap.title, snap.topic)
                self.prepared = await builder.prepare(body, snap.slides, pairs, title, topic, review)
                snap.labels = self.prepared['title'], self.prepared['topic']
                self.write_draft()
            stage = 'Создание сжатых вариантов'
            await self.notice('Готовим сжатый и суперсжатый варианты…')
            variants = await compress_both(runner, self.prepared['full'], self.prepared['title'])
            stage = 'Запись трёх вариантов'
            if not self.complete_bundle(snap.id):
                self.storage.create(**self.prepared, variants=variants, name=snap.id)
            if not self.complete_bundle(snap.id):
                raise OSError('Не удалось проверить сохранённые файлы')
            meta = self.storage.metadata(snap.id)
            result = {'id': snap.id, 'content': self.storage.read(snap.id), 'title': meta['title'], 'meta': meta}
            self.remove_saved_draft()
            await self.broadcast({'type': 'saved', **result})
            self.frozen = self.prepared = None
            await self.orch.reset()
            return result
        except Exception as error:
            if self.orch.state == AppState.IDLE:
                raise
            self.orch._set_state(AppState.STOPPED)
            if self.frozen and self.draft_id == self.frozen.id:
                recovery = 'Черновик сохранён на диске.'
            else:
                recovery = 'Черновик остался в памяти. Проверьте доступ к папке.'
            if self.saved_audio or self.saved_frame:
                recovery += ' Незавершённые звук или кадр доступны до закрытия приложения.'
            detail = str(error) if isinstance(error, (ValueError, RuntimeError, OSError)) else type(error).__name__
            detail = detail.rstrip('.')
            raise RuntimeError(f'{stage}: {detail}. {recovery} Повторите сохранение.') from error
        finally:
            self.saving = False
            await self.broadcast({'type': 'state', 'state': self.ui_state()})


@asynccontextmanager
async def lifespan(app):
    user_profile.load()
    app.state.session = Session()
    try: yield
    finally:
        s = app.state.session
        async with s.lock:
            await s.stop_capture()
            await s.orch.cancel()
            await asyncio.gather(*s.cleanup_tasks, return_exceptions=True)
            await s.ai.close()

app = FastAPI(lifespan=lifespan)
app.add_middleware(TrustedHostMiddleware, allowed_hosts=['127.0.0.1','localhost','testserver'])

@app.middleware('http')
async def check_origin(request, call_next):
    if request.headers.get('origin') and request.headers['origin'] not in ALLOWED_ORIGINS:
        return JSONResponse({'detail':'Origin запрещён'}, status_code=403)
    response = await call_next(request)
    response.headers['X-Content-Type-Options'] = 'nosniff'
    response.headers['Content-Security-Policy'] = "default-src 'self'; script-src 'self'; style-src 'self' 'unsafe-inline'; connect-src 'self'; img-src 'self' data:; font-src 'self'; object-src 'none'; frame-ancestors 'none'"
    return response

@app.get('/health')
async def health():
    s = app.state.session
    return {'status':'ok','app':'smart-notes','provider':s.ai.provider,
            'configured':s.ai.provider=='mock' or bool(s.ai.credentials),
            'capture':os.getenv('CAPTURE_MODE','text'),'folder':str(s.storage.base_dir),
            'audio_available':os.name=='nt' and all(importlib.util.find_spec(m) for m in ('pysysaudio','faster_whisper','numpy')),
            'screen_default':os.getenv('CAPTURE_SCREEN','false').lower()=='true',
            'format_interval':s.orch.format_interval, 'normalise_interval':s.orch.normalise_interval}

@app.get('/')
async def root(): return FileResponse(STATIC/'index.html')
app.mount('/static', StaticFiles(directory=STATIC), name='static')

class TextRequest(BaseModel):
    text: str = Field(min_length=1,max_length=20000)
    source: Literal['manual','audio'] = 'manual'
class FolderRequest(BaseModel): path: str
class LabelsRequest(BaseModel):
    title: str = Field(min_length=1,max_length=120)
    topic: str = Field(min_length=1,max_length=120)
class CaptureRequest(BaseModel):
    enabled: bool
    source_name: str = Field(default='',max_length=300)
class SlideRequest(BaseModel):
    image: str = Field(min_length=1,max_length=12000000)
    source: str = Field(min_length=1,max_length=300)

def decode_image(req):
    try:
        data = base64.b64decode(req.image,validate=True)
        if not (data.startswith(b'\xff\xd8') or data.startswith(b'\x89PNG')): raise ValueError()
        return data
    except (ValueError,TypeError): raise HTTPException(400,'Ожидалось изображение JPEG/PNG')

@app.post('/api/text')
async def text(req: TextRequest):
    s = app.state.session
    if not s.recording(): raise HTTPException(409,'Начните сессию')
    if not req.text.strip(): raise HTTPException(400,'Пустой текст')
    await s.incoming.put((req.text,req.source))
    return {'ok':True}

@app.post('/api/capture')
async def capture(req:CaptureRequest):
    s=app.state.session
    if not s.recording(): raise HTTPException(409,'Нет активной записи')
    if req.enabled and s.tracker is None:
        from src.utils.screens.slide_tracker import SlideTracker
        s.tracker=SlideTracker()
    s.screen_enabled=req.enabled
    s.source_name=req.source_name
    return {'ok':True}

@app.post('/api/slide')
async def slide(req: SlideRequest):
    try: return await app.state.session.accept_slide(decode_image(req),req.source)
    except ValueError as e: raise HTTPException(409,str(e))

@app.post('/api/slides/{slide_id}/retry')
async def retry_slide(slide_id:int, req:SlideRequest):
    try: return await app.state.session.retry_slide(slide_id,decode_image(req),req.source)
    except ValueError as e: raise HTTPException(409,str(e))

@app.post('/api/set-folder')
async def folder(req:FolderRequest):
    s = app.state.session
    async with s.lock:
        if s.orch.state!=AppState.IDLE: raise HTTPException(409,'Сначала завершите текущую лекцию')
        path = Path(req.path).expanduser()
        if not path.is_absolute() or not path.is_dir(): raise HTTPException(400,'Нужен абсолютный путь к существующей папке')
        s.storage = ConspectStorage(path)
        s.restore_draft()
        if s.orch.state == AppState.STOPPED:
            await s.broadcast(s.snapshot())
        return {'path':str(s.storage.base_dir)}

class ProfileRequest(BaseModel):
    surname: str = Field(max_length=120)
    first_name: str = Field(max_length=120)
    nickname: str = Field(max_length=120)

@app.get('/api/profile')
async def get_profile():
    return user_profile.current()

@app.post('/api/profile')
async def set_profile(req: ProfileRequest):
    return user_profile.save(req.surname, req.first_name, req.nickname)

@app.delete('/api/conspects/{name}')
async def delete_note(name: str):
    s = app.state.session
    async with s.lock:
        if s.orch.state != AppState.IDLE: raise HTTPException(409, 'Сначала завершите запись')
        try: s.storage.delete(name)
        except (FileNotFoundError, ValueError): raise HTTPException(404, 'Конспект не найден')
        except OSError: raise HTTPException(409, 'Не удалось удалить папку конспекта')
        return {'ok': True}

@app.get('/api/conspects')
async def notes(): return app.state.session.storage.list_all()

@app.get('/api/conspects/{name}')
async def read_note(name:str, mode:str='full'):
    if mode not in ('full','short','super'): raise HTTPException(400,'Неизвестный режим')
    try:
        s=app.state.session.storage
        return {'content':s.read(name,mode),'meta':s.metadata(name)}
    except FileNotFoundError: raise HTTPException(404,'Этот конспект или вариант ещё не подготовлен')
    except (ValueError,OSError): raise HTTPException(404,'Конспект не найден')

@app.post('/api/conspects/{name}/labels')
async def labels(name:str,req:LabelsRequest):
    s=app.state.session
    async with s.lock:
        if s.orch.state!=AppState.IDLE: raise HTTPException(409,'Сначала завершите запись')
        try: return s.storage.update_labels(name,req.title,req.topic)
        except (ValueError,OSError): raise HTTPException(404,'Конспект не найден')

@app.post('/api/conspects/{name}/variants')
async def variants(name:str):
    s=app.state.session
    async with s.lock:
        if s.orch.state!=AppState.IDLE: raise HTTPException(409,'Сначала завершите запись')
        try: s.storage.metadata(name)
        except (ValueError,OSError): raise HTTPException(404,'Конспект не найден')
        await NoteBuilder(s.ai,s.storage,s.notice).variants(name)
        return s.storage.metadata(name)

@app.websocket('/ws')
async def ws_endpoint(ws:WebSocket):
    if ws.headers.get('origin') not in ALLOWED_ORIGINS:
        await ws.close(code=1008); return
    s=app.state.session
    await ws.accept();s.clients.add(ws)
    await ws.send_json(s.snapshot())
    try:
        while True:
            data=await ws.receive_json()
            try:
                if not isinstance(data,dict): raise ValueError('Ожидалась команда')
                async with s.lock:
                    cmd=data.get('command')
                    if cmd=='start':
                        audio=data.get('audio')
                        if audio is not None and type(audio) is not bool: raise ValueError('Неверный параметр аудио')
                        await s.start(audio, data.get('screen') is True, str(data.get('source_name') or '')[:300])
                    elif cmd=='save':
                        if s.orch.state==AppState.IDLE: raise ValueError('Нет активной лекции')
                        title = str(data.get('title') or '')[:120] if 'title' in data else None
                        topic = str(data.get('topic') or '')[:120] if 'topic' in data else None
                        manual = data.get('manual', '')
                        if not isinstance(manual, str) or len(manual) > 20000:
                            raise ValueError('Заметка должна содержать не более 20 000 символов')
                        if manual.strip() and s.recording():
                            s.incoming.put_nowait((manual, 'manual'))
                        await s.save(title, topic)
                    elif cmd=='cancel':
                        await s.cancel()
                    else: raise ValueError('Неизвестная команда')
            except Exception as e:
                log.exception('Command failed')
                await ws.send_json({'type':'error','message':str(e) if isinstance(e,(ValueError,RuntimeError)) else 'Операция не завершена. Проверьте доступ к папке и повторите попытку.'})
    except WebSocketDisconnect: pass
    finally: s.clients.discard(ws)
