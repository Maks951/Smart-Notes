# Verification report — 2026-11-08

## Executed successfully

- Fresh Python 3.12 virtual environment, installation from requirements.txt.
- 13 automated tests: token reuse across concurrent calls, refresh after 401, cleanup of uploaded image after truncated reply, timeout without duplicate generation, question pause/continue, finalization tail retention, cancellation, path and symlink rejection, duplicate titles, disk readback, invalid API input/origin, API/WebSocket save/list/read integration.
- Actual Uvicorn process on localhost with HTTP + real WebSocket connection: start -> text -> save -> list -> read, then graceful shutdown through launcher.
- node --check for app.js, main.js and preload.js; Python compilation.
- npm ci --prefix src/static --ignore-scripts installed lockfile dependencies; Electron binary install subsequently completed, but GUI was not executed successfully.

## Not confirmed

- Browser UI and Electron interaction: Chromium launch blocked by runtime restrictions (`socket() ... Operation not permitted`). This is NOT a successful GUI E2E test.
- Real GigaChat/OAuth network request: no newly supplied validated credential used; secrets found in archive deliberately not used.
- Real Windows loopback capture, Whisper model download/transcription, screen permissions and model image response.
- Windows process cleanup on closing Electron and long-duration performance.

## Windows acceptance checklist

1. Start mock/text through launcher. Confirm explicit MOCK label, add text, save, close and reopen app, read saved note. Two identical titles must create two files.
2. Send a fragment ending in ?, see answer, add another fragment while paused, Continue; verify later speech reappears.
3. Cancel then start again; old text must not enter new note.
4. Switch to gigachat/text, use newly issued credentials. Verify a meaningful summary, question answer, short and super views. Check expired/invalid key and disconnected network.
5. Switch to system capture. Play a 2–3 minute known Russian recording. Check numbers/terms, save immediately after the last sentence; verify tail retained. Repeat twice.
6. Enable screen capture on a nonprivate test slide. Confirm new slides appear, unchanged ones do not repeat, temporary uploaded files are removed at provider.
7. Close Electron. Confirm /health becomes unavailable and port 8000 can be reused. Repeat during recording and model generation.
8. Start with port 8000 occupied, missing package or missing credential; confirm readable error without killing unrelated process.
9. Run a 60–90 minute lecture and monitor RAM/queue growth and total API usage; current architecture has no enforced queue bound or spending cap.

Release criterion: all applicable checks pass on the target Windows machine with real provider. Passing mocks alone is insufficient.
