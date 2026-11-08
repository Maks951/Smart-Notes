# Localhost architecture and changes

Electron renderer -> same-origin HTTP/WebSocket -> FastAPI Session -> Orchestrator / ConspectStorage / LLMClient.
SystemAudioCapture thread -> STTEngine thread -> loop.call_soon_threadsafe -> input queue -> Orchestrator.
ScreenCapture lives on one dedicated executor thread; VisionProcessor shares the same LLMClient.
FactChecker receives LLMClient by injection; optional self-review is controlled by REVIEW_CONSPECT.

## Confirmed problems in supplied feature archive

1. requirements.txt was prose, src/main.py, ConspectStorage and app.js were empty.
2. server.py imported missing config and flat modules; imported State/NormalizeResult while actual module defined AppState/NormaliseResult.
3. Server called nonexistent finalize_data and incompatible constructors/start methods.
4. Orchestrator.finalize referenced missing _build_markdown; answer generation was a stub.
5. Frontend embedded demo data and only saved through Electron IPC; no REST/WebSocket integration.
6. Three independent LLM paths, token acquisition at import time, hardcoded credentials and disabled TLS validation.
7. Static paths depended on cwd; no unified lifecycle or installation guide.
8. Audio callbacks came from another thread, where asyncio.create_task cannot safely create event-loop work.

## Implemented

- Proper src package imports and root-relative paths.
- Central async HTTP client with token expiry handling (seconds/milliseconds), one refresh lock, one request semaphore, bounded 401/429 retry, explicit transport errors.
- Provider file cleanup via documented POST /files/{id}/delete in finally; TLS verification stays enabled.
- Secrets moved to environment, exposed files removed from delivery.
- REST/WebSocket session orchestration with command lock, input drain before finalize, cancel and continue.
- Speech source text is retained, final summaries use LLM, generation failure falls back to source explicitly.
- Real UI calls replacing demo; persistence on restart, folder selection through limited Electron bridge.
- UUID filenames, traversal/symlink protection, atomic writes, duplicate titles do not overwrite files.
- Local origin/host checks, CSP, sandboxed Electron, HTML escaped/rendered as text.
- Launcher starts Uvicorn, polls /health, opens Electron, cleans up owned children; diagnostics and smoke script.
- SQLite standalone utility no longer deletes prior transcripts at startup. Run separately with python -m src.utils.audio.main.

## Remaining limits

Single local user, in-memory active session, no crash recovery, no durable jobs, no bounded long-session queues, no authentication against other local processes. Basic question punctuation heuristic, text Markdown viewer, no cross-chunk summary merge, optional review limited to short inputs. build.spec remains an unused placeholder; this is a source launch, not a packaged installer.

## Provider references checked 2026-11-08

- https://developers.sber.ru/docs/ru/gigachat/api/reference/rest/gigachat-api
- https://developers.sber.ru/docs/ru/gigachat/guides/working-with-files
- https://pypi.org/project/pysysaudio/0.1.3/
