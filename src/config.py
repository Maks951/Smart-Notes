import os
from pathlib import Path
from dotenv import load_dotenv
ROOT = Path(__file__).resolve().parents[1]
load_dotenv(ROOT / '.env')
DEFAULT_DIR = Path(os.getenv('NOTES_DIR', 'data/notes'))
if not DEFAULT_DIR.is_absolute():
    DEFAULT_DIR = ROOT / DEFAULT_DIR
