"""Black-box OCR engine interface, Tesseract 5 implementation, and AVX2 check."""
from __future__ import annotations

import io
from abc import ABC, abstractmethod

import pytesseract
from PIL import Image


def has_avx2() -> bool:
    """Return True if the Linux host/container CPU advertises AVX2 support."""
    try:
        with open("/proc/cpuinfo", "r", encoding="utf-8", errors="ignore") as f:
            for line in f:
                if line.lower().startswith("flags"):
                    flags = line.split(":", 1)[1].split()
                    return "avx2" in flags
    except OSError:
        pass
    return False


class OcrEngine(ABC):
    @abstractmethod
    def extract(self, image_bytes: bytes, lang: str = "eng") -> str:
        """Accept raw image bytes (PNG/JPG/TIFF/WEBP) and return extracted text."""


class TesseractEngine(OcrEngine):
    def __init__(self, default_lang: str = "eng") -> None:
        self._default_lang = default_lang

    def extract(self, image_bytes: bytes, lang: str | None = None) -> str:
        use_lang = (lang or self._default_lang).strip() or self._default_lang
        with Image.open(io.BytesIO(image_bytes)) as img:
            text = pytesseract.image_to_string(img, lang=use_lang)
        return text.strip()
