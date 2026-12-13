import os


def jpeg_quality() -> int:
    try:
        value = int(os.getenv("STORYBOARD_JPEG_QUALITY", "75"))
    except ValueError:
        value = 75
    return min(95, max(40, value))
