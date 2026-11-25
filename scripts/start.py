"""Supervise backend and optional desktop; no shell interpolation."""
import argparse
import importlib.util
import json
import os
from pathlib import Path
import shutil
import socket
import subprocess
import sys
import time
import urllib.request
ROOT = Path(__file__).resolve().parents[1]

def electron_executable(check_only):
    package = ROOT / 'src/static/node_modules/electron'
    installer = package / 'install.js'
    if not installer.is_file():
        raise SystemExit('Run npm ci --prefix src/static --include=dev first; or use --web')
    binary = ('electron.exe' if os.name == 'nt' else
              'Electron.app/Contents/MacOS/Electron' if sys.platform == 'darwin' else 'electron')
    executable = package / 'dist' / binary
    if executable.is_file():
        return executable
    node = shutil.which('node')
    if node is None:
        raise SystemExit('Install Node.js 22.12+ and reopen the terminal; or use --web')
    if check_only:
        print('Electron executable will be downloaded on first desktop launch.')
        return executable
    print('Downloading Electron executable for the first desktop launch…', flush=True)
    try:
        subprocess.run([node, str(installer)], cwd=ROOT, check=True, timeout=180)
    except (OSError, subprocess.SubprocessError):
        raise SystemExit('Electron download failed. Check network access and retry, or use --web.') from None
    if not executable.is_file():
        raise SystemExit('Electron installer did not create the expected executable. Check its download settings.')
    return executable

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--web', action='store_true', help='Run backend only')
    parser.add_argument('--check', action='store_true')
    args = parser.parse_args()
    os.chdir(ROOT)
    if sys.version_info < (3, 11):
        raise SystemExit('Python 3.11+ required; recommended Windows x64 Python 3.12')
    missing=[n for n in ['fastapi','uvicorn','httpx','dotenv'] if importlib.util.find_spec(n) is None]
    if missing:
        raise SystemExit('Missing: '+', '.join(missing)+'. Run python -m pip install -r requirements.txt')
    from dotenv import load_dotenv
    load_dotenv(ROOT/'.env')
    if os.getenv('LLM_PROVIDER','gigachat')!='mock' and not os.getenv('GIGACHAT_CREDENTIALS'):
        raise SystemExit('Set GIGACHAT_CREDENTIALS in .env, or LLM_PROVIDER=mock for offline tests')
    if os.getenv('CAPTURE_MODE','text')=='system':
        if os.name!='nt': raise SystemExit('System audio mode requires Windows')
        missing=[n for n in ['numpy','faster_whisper','pysysaudio'] if importlib.util.find_spec(n) is None]
        if missing: raise SystemExit('Install requirements-capture.txt: '+', '.join(missing))
    if os.getenv('CAPTURE_SCREEN','false').lower()=='true':
        missing=[n for n in ['PIL','numpy'] if importlib.util.find_spec(n) is None]
        if missing: raise SystemExit('Install requirements-capture.txt: '+', '.join(missing))
    if args.check:
        if not args.web:
            electron_executable(check_only=True)
        print('Dependencies and configuration OK (devices and provider not contacted)'); return
    with socket.socket() as sock:
        try: sock.bind(('127.0.0.1',8000))
        except OSError: raise SystemExit('Port 8000 is already in use. Stop the existing process.')
    processes=[]
    try:
        electron = None if args.web else electron_executable(check_only=False)
        backend=subprocess.Popen([sys.executable,'-m','src.main'],cwd=ROOT)
        processes.append(backend)
        for _ in range(120):
            if backend.poll() is not None: raise RuntimeError('Backend exited during startup')
            try:
                with urllib.request.build_opener(urllib.request.ProxyHandler({})).open('http://127.0.0.1:8000/health',timeout=1) as response:
                    if json.load(response).get('app')=='smart-notes': break
            except OSError: pass
            time.sleep(.25)
        else: raise RuntimeError('Backend readiness timeout')
        if electron is not None:
            processes.append(subprocess.Popen([str(electron),str(ROOT/'src/static')],cwd=ROOT))
        print('Smart Notes: http://127.0.0.1:8000 ; Ctrl+C to stop')
        while all(p.poll() is None for p in processes): time.sleep(.25)
    except KeyboardInterrupt:
        pass
    finally:
        for p in reversed(processes):
            if p.poll() is None:
                p.terminate()
                try: p.wait(timeout=15)
                except subprocess.TimeoutExpired: p.kill(); p.wait()
if __name__=='__main__': main()
