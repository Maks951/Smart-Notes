"""Local stability and session-wide visual deduplication. No model calls here."""
from hashlib import sha256
from io import BytesIO
import numpy as np
from PIL import Image, ImageOps

class SlideTracker:
    def __init__(self, stable_frames=3):
        self.stable_frames = stable_frames
        self.previous = None
        self.count = 0
        self.known = {}
        self.failed_frames = {}
        self.source = None

    @staticmethod
    def signature(image):
        with Image.open(BytesIO(image)) as img:
            if img.width*img.height > 16000000: raise ValueError('Слишком большое изображение')
            if img.width < 100 or img.height < 70: raise ValueError('Окно не даёт читаемого изображения')
            gray = ImageOps.grayscale(img).resize((320,180))
            result = np.asarray(gray, dtype=np.int16)
            if result.std() < 1.0: raise ValueError('Окно пустое или недоступно; разверните его')
            return result

    @staticmethod
    def similar(a, b):
        delta = np.abs(a-b)
        # A tiny cursor can change, but new text must not disappear into a single mean hash.
        return float(delta.mean()) < 1.7 and float((delta > 28).mean()) < 0.004

    def identify(self, image):
        return sha256(image).digest(), self.signature(image)

    def inspect(self, image, source):
        key, current = self.identify(image)
        if source != self.source:
            self.source, self.previous, self.count = source, None, 0
        if self.previous is not None and self.similar(current, self.previous): self.count += 1
        else: self.count = 1
        self.previous = current
        if self.count < self.stable_frames: return ('unstable', None, None)
        # Near-identical layouts can differ by a single digit. Only bypass the model
        # for an identical frame; use the approximate comparison for stability.
        if key in self.known:
            return ('known', self.known[key], None)
        return ('new', None, (key, current))

    def remember(self, signature, slide_id):
        key, _ = signature
        self.known[key] = slide_id

    def redirect(self, old_id, ready_id):
        for key, slide_id in self.known.items():
            if slide_id == old_id:
                self.known[key] = ready_id
