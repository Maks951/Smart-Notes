"""FastAPI: WebSocket + REST + статика + промпты GigaChat."""
from fastapi import FastAPI, WebSocket, WebSocketDisconnect, HTTPException
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel
import asyncio
import logging
import sys
import os
from pathlib import Path
from datetime import datetime

from config import DEFAULT_DIR
from audio_capture import SystemAudioCapture
from stt_engine import STTEngine
from orchestrator import Orchestrator, State, NormalizeResult
from screen_capture import ScreenCapture
from vision_processor import VisionProcessor
from conspect_storage import ConspectStorage

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


# ============================================================
# ПРОМПТЫ
# ============================================================

PROMPT_COMPRESS_CHUNK = """Ты — ассистент, который ведёт конспект лекции.
Ниже — фрагмент конспекта (часть {i} из {n}). Сожми его в режиме "{mode}"
(short = 30% длины, super_short = 10% длины, full = сохрани всё).
Сохрани структуру Markdown. Не добавляй ничего от себя.

Фрагмент:
{text}

Результат:"""

PROMPT_MERGE_FINAL = """Ты — ассистент, который собирает конспект лекции.
Ниже — несколько фрагментов конспекта (в правильном порядке).
Собери из них единый структурированный Markdown-конспект в режиме "{mode}".
Убери дубли, объедини близкие по смыслу части, расставь заголовки (#, ##).
Не добавляй фактов, которых нет в фрагментах.

Фрагменты:
{chunks}

Итоговый конспект:"""

PROMPT_COMPRESS_SINGLE = """Сожми следующий конспект в режиме '{mode}'
(short = 30% длины, super_short = 10% длины).
Сохрани структуру Markdown.

{text}

Результат:"""

PROMPT_SUGGEST_TITLE = """Ты — ассистент, который придумывает короткие названия
для конспектов лекций. Ниже — текст конспекта. Предложи ОДНО название:
- 3–7 слов,
- отражает главную тему,
- без кавычек, без точки в конце.

Текст конспекта:
{text}

Название:"""

PROMPT_TOPIC = """Ты — ассистент, который классифицирует конспекты лекций.
Ниже — текст конспекта. Определи ОДНУ тему из списка:
- МАТЕМАТИКА
- ФИЗИКА
- ХИМИЯ
- БИОЛОГИЯ
- ИСТОРИЯ
- ЛИТЕРАТУРА
- ПРОГРАММИРОВАНИЕ
- ЭКОНОМИКА
- ДРУГОЕ

Ответь ТОЛЬКО названием темы, без пояснений.

Текст конспекта:
{text}

Тема:"""

ALLOWED_TOPICS = {
    "МАТЕМАТИКА", "ФИЗИКА", "ХИМИЯ", "БИОЛОГИЯ",
    "ИСТОРИЯ", "ЛИТЕРАТУРА", "ПРОГРАММИРОВАНИЕ",
    "ЭКОНОМИКА", "ДРУГОЕ",
}


# ============================================================
# УТИЛИТЫ
# ============================================================

def resource_path(rel: str) -> str:
    if hasattr(sys, "_MEIPASS"):
        return os.path.join(sys._MEIPASS, rel)
    return os.path.join(os.path.abspath("."), rel)


def _estimate_tokens(text: str) -> int:
    return len(text) // 4


def _chunk_by_tokens(parts: list[str], max_tokens: int = 3000) -> list[str]:
    chunks, current, size = [], [], 0
    for part in parts:
        t = _estimate_tokens(part)
        if size + t > max_tokens and current:
            chunks.append("\n".join(current))
            current, size = [], 0
        current.append(part)
        size += t
    if current:
        chunks.append("\n".join(current))
    return chunks


def _cache_path(base: Path, name: str, mode: str) -> Path:
    return Path(base) / f"{name}.{mode}.md"


# ============================================================
# ПРОМПТ-ФУНКЦИИ
# ============================================================

async def build_final_conspect(ai, note_parts: list[str], mode: str) -> str:
    if not note_parts:
        return ""
    chunks = _chunk_by_tokens(note_parts, max_tokens=3000)
    compressed = []
    for i, chunk in enumerate(chunks, 1):
        prompt = PROMPT_COMPRESS_CHUNK.format(
            i=i, n=len(chunks), mode=mode, text=chunk
        )
        compressed.append(await ai.chat(prompt))
    if len(compressed) == 1:
        return compressed[0]
    merged = "\n\n---\n\n".join(
        f"### Часть {i+1}\n{c}" for i, c in enumerate(compressed)
    )
    prompt = PROMPT_MERGE_FINAL.format(mode=mode, chunks=merged)
    return await ai.chat(prompt)


async def suggest_title(ai, note_parts: list[str]) -> str:
    snippet = "\n".join(note_parts)[:2000]
    if not snippet.strip():
        return "Лекция " + datetime.now().strftime("%Y-%m-%d")
    try:
        prompt = PROMPT_SUGGEST_TITLE.format(text=snippet)
        title = await ai.chat(prompt)
        title = title.strip().strip('"').strip("'").strip("«").strip("»")
        title = title.strip(".").strip()
        return title[:80] or "Лекция"
    except Exception as e:
        logger.exception(f"suggest_title failed: {e}")
        return "Лекция " + datetime.now().strftime("%Y-%m-%d")


async def classify_topic(ai, text: str) -> str:
    snippet = text[:2000]
    if not snippet.strip():
        return "ДРУГОЕ"
    try:
        prompt = PROMPT_TOPIC.format(text=snippet)
        topic = (await ai.chat(prompt)).strip().upper()
        if topic in ALLOWED_TOPICS:
            return topic
        for a in ALLOWED_TOPICS:
            if a in topic:
                return a
        return "ДРУГОЕ"
    except Exception as e:
        logger.exception(f"classify_topic failed: {e}")
        return "ДРУГОЕ"


# ============================================================
# ПРИЛОЖЕНИЕ
# ============================================================

app = FastAPI()

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_methods=["*"],
    allow_headers=["*"],
)

STATIC_DIR = resource_path("static")
app.mount("/static", StaticFiles(directory=STATIC_DIR), name="static")

audio: SystemAudioCapture = None
stt: STTEngine = None
orchestrator: Orchestrator = None
screen: ScreenCapture = None
vision: VisionProcessor = None
storage: ConspectStorage = None
active_ws: set[WebSocket] = set()
slide_task: asyncio.Task = None
capture_active: bool = False


@app.on_event("startup")
async def startup():
    global audio, stt, orchestrator, screen, vision, storage

    ai = GigaChatClient() #create
    orchestrator = Orchestrator(ai)
    audio = SystemAudioCapture()
    stt = STTEngine(ai)
    screen = ScreenCapture()
    vision = VisionProcessor(ai)
    storage = ConspectStorage(DEFAULT_DIR)

    orchestrator.on_state_change(
        lambda s: asyncio.create_task(broadcast_state(s))
    )
    orchestrator.on_note_update(
        lambda text: broadcast({"type": "note_update", "text": text})
    )
    orchestrator.on_qa_update(
        lambda pair: broadcast({
            "type": "qa",
            "question": pair.question,
            "answer": pair.answer,
        })
    )
    logger.info("Сервер инициализирован")


# ============================================================
# REST
# ============================================================

class FolderRequest(BaseModel):
    path: str


class SaveRequest(BaseModel):
    title: str | None = None


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/")
async def root():
    return FileResponse(os.path.join(STATIC_DIR, "index.html"))


@app.post("/api/set-folder")
async def set_folder(req: FolderRequest):
    global storage
    new_dir = Path(req.path)
    if not new_dir.exists() or not new_dir.is_dir():
        raise HTTPException(400, "Папка не существует")
    storage = ConspectStorage(new_dir)
    return {"ok": True, "path": str(new_dir)}


@app.get("/api/conspects")
async def list_conspects():
    return storage.list_all()


@app.get("/api/suggest-title")
async def api_suggest_title():
    if not orchestrator.note_parts:
        return {"title": "Лекция " + datetime.now().strftime("%Y-%m-%d")}
    title = await suggest_title(orchestrator.ai, orchestrator.note_parts)
    return {"title": title}


@app.get("/api/conspects/{name}")
async def get_conspect(name: str, mode: str = "full"):
    if mode == "full":
        markdown = storage.read(name)
        if not markdown:
            raise HTTPException(404, "Конспект не найден")
        return {"content": markdown}

    # кэш сжатых версий
    cached = _cache_path(storage.base_dir, name, mode)
    if cached.exists():
        return {"content": cached.read_text(encoding="utf-8")}

    full = storage.read(name)
    if not full:
        raise HTTPException(404, "Конспект не найден")

    prompt = PROMPT_COMPRESS_SINGLE.format(mode=mode, text=full)
    compressed = await orchestrator.ai.chat(prompt)

    try:
        cached.write_text(compressed, encoding="utf-8")
    except Exception as e:
        logger.warning(f"cache write failed: {e}")

    return {"content": compressed}


# ============================================================
# WEBSOCKET
# ============================================================

@app.websocket("/ws")
async def ws_endpoint(websocket: WebSocket):
    await websocket.accept()
    active_ws.add(websocket)
    try:
        await websocket.send_json({
            "type": "state", "state": orchestrator.state.value,
        })
        while True:
            data = await websocket.receive_json()
            await handle_command(data)
    except WebSocketDisconnect:
        pass
    finally:
        active_ws.discard(websocket)


async def handle_command(data: dict):
    cmd = data.get("command")
    if cmd == "start":
        await start_conspecting()
    elif cmd == "continue":
        await orchestrator.continue_conspecting()
    elif cmd == "save":
        await save_conspect(data.get("title"))
    elif cmd == "cancel":
        await cancel_conspect()


# ============================================================
# ЖИЗНЕННЫЙ ЦИКЛ
# ============================================================

async def start_conspecting():
    global slide_task, capture_active

    if capture_active:
        logger.warning("start: already active")
        return

    await orchestrator.reset()

    def on_audio(chunk):
        stt.feed_audio(chunk)

    def on_text(result: NormalizeResult):
        asyncio.create_task(orchestrator.ingest(result))

    audio.start(on_audio)
    stt.start(on_text)

    orchestrator._set_state(State.CONSPECTING)
    capture_active = True

    slide_task = asyncio.create_task(slide_loop())
    await broadcast({"type": "status", "message": "Запись началась"})


async def slide_loop():
    while orchestrator.state == State.CONSPECTING and capture_active:
        try:
            png = screen.capture_if_slide()
            if png:
                desc = await vision.describe_slide(png)
                orchestrator.slides.append(desc)
                await broadcast({
                    "type": "slide",
                    "index": len(orchestrator.slides),
                    "description": desc,
                })
        except Exception as e:
            logger.exception(f"slide_loop error: {e}")
            await broadcast_error(f"Ошибка обработки слайда: {e}")
        await asyncio.sleep(12)


async def save_conspect(title: str = None):
    try:
        data = await orchestrator.finalize_data()
        note_parts = data["note_parts"]
        slides = data["slides"]
        qa = data["qa"]

        if not title:
            title = await suggest_title(orchestrator.ai, note_parts)

        body = await build_final_conspect(orchestrator.ai, note_parts, "full")
        topic = await classify_topic(orchestrator.ai, body or "\n".join(note_parts))

        slides_md = "\n\n".join(
            f"### Слайд {i+1}\n{s}" for i, s in enumerate(slides)
        )
        qa_md = "\n\n".join(
            f"**Вопрос:** {p['question']}\n\n**Ответ:** {p['answer']}"
            for p in qa
        )

        frontmatter = (
            f"---\n"
            f"title: {title}\n"
            f"topic: {topic}\n"
            f"date: {datetime.now().strftime('%Y-%m-%d')}\n"
            f"---\n\n"
        )

        markdown = frontmatter + (body or "# Конспект\n\n(пусто)")
        if slides:
            markdown += "\n\n## Слайды\n\n" + slides_md
        if qa:
            markdown += "\n\n## Вопросы и ответы\n\n" + qa_md

        path = storage.save(markdown, topic=title)
        await broadcast({
            "type": "saved",
            "path": str(path),
            "content": markdown,
            "title": title,
            "topic": topic,
        })
        orchestrator._set_state(State.DONE)
    except Exception as e:
        logger.exception(f"save failed: {e}")
        await broadcast_error(f"Не удалось сохранить конспект: {e}")
    finally:
        stop_capture()


async def cancel_conspect():
    stop_capture()
    await orchestrator.cancel()
    await broadcast({"type": "status", "message": "Конспект отменён"})


def stop_capture():
    global slide_task, capture_active
    capture_active = False
    try:
        audio.stop()
        stt.stop()
    except Exception:
        pass
    if slide_task:
        slide_task.cancel()
        slide_task = None


# ============================================================
# BROADCAST
# ============================================================

async def broadcast(message: dict):
    for ws in active_ws.copy():
        try:
            await ws.send_json(message)
        except Exception:
            active_ws.discard(ws)


async def broadcast_state(state: State):
    await broadcast({"type": "state", "state": state.value})


async def broadcast_error(text: str):
    await broadcast({"type": "error", "message": text})
