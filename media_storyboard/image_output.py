import os


def is_mostly_uniform_image(source) -> bool:
    """Accept a path/stream; detect >=90% pixels near the median RGB color."""
    from PIL import Image, ImageStat

    with Image.open(source) as image:
        sample = image.convert("RGB").resize((64, 64))
    median = ImageStat.Stat(sample).median
    data = sample.tobytes()
    pixels = zip(data[0::3], data[1::3], data[2::3])
    similar = sum(all(abs(value - center) <= 24 for value, center in zip(pixel, median))
                  for pixel in pixels)
    return similar >= sample.width * sample.height * 0.9


def jpeg_quality() -> int:
    try:
        value = int(os.getenv("STORYBOARD_JPEG_QUALITY", "75"))
    except ValueError:
        value = 75
    return min(95, max(40, value))
