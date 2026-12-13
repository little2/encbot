import os
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

from PIL import Image

from media_storyboard.cache import StoryboardCache
from media_storyboard.image_output import jpeg_quality


class JpegCacheTests(unittest.TestCase):
    def test_single_frame_candidates_do_not_reuse_old_preview_policies(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = StoryboardCache(directory)
            legacy_payload = dict(
                version=cache.VERSION, file_unique_id='uid', count=1, cols=1,
                width=480, theme='frames_only', lang='zh', watermark='',
                first_frame_only=True, first_frame_renderer=2,
            )
            legacy_key = hashlib.sha256(json.dumps(
                legacy_payload, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
            ).encode('utf-8')).hexdigest()
            current_key = cache.make_key(
                file_unique_id='uid', filename='', count=1, cols=1, width=480,
                theme='frames_only', lang='zh', first_frame_only=True,
            )
            self.assertNotEqual(current_key, legacy_key)
            legacy_payload.update(first_frame_renderer=3, single_frame_seek_s=15)
            old_15_key = hashlib.sha256(json.dumps(
                legacy_payload, sort_keys=True, ensure_ascii=False, separators=(',', ':'),
            ).encode('utf-8')).hexdigest()
            self.assertNotEqual(current_key, old_15_key)

    def test_jpeg_and_png_support_prune_size_and_delete(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache = StoryboardCache(root / 'cache', max_bytes=1000)
            jpeg = root / 'source.jpg'
            png = root / 'source.png'
            Image.new('RGB', (32, 32), 'blue').save(jpeg)
            Image.new('RGB', (32, 32), 'red').save(png)
            first = cache.put('a' * 64, jpeg)
            second = cache.put('b' * 64, png)
            self.assertEqual(cache.get('a' * 64), first)
            self.assertEqual(cache.get('b' * 64), second)
            self.assertEqual(cache.total_size(), jpeg.stat().st_size + png.stat().st_size)
            cache.max_bytes = png.stat().st_size
            cache.prune()
            self.assertIsNone(cache.get('a' * 64))
            self.assertEqual(cache.get('b' * 64), second)
            self.assertTrue(cache.delete('b' * 64))
            self.assertEqual(cache.total_size(), 0)

    def test_quality_changes_use_separate_cache_keys(self):
        with tempfile.TemporaryDirectory() as directory:
            cache = StoryboardCache(directory)
            options = dict(file_unique_id='uid', filename='source', count=4, cols=2,
                           width=1280, theme='frames_only', lang='zh')
            with patch.dict(os.environ, {'STORYBOARD_JPEG_QUALITY': '75'}):
                first = cache.make_key(**options)
            with patch.dict(os.environ, {'STORYBOARD_JPEG_QUALITY': '85'}):
                self.assertNotEqual(first, cache.make_key(**options))

    def test_invalid_quality_defaults_and_bounds(self):
        for raw, expected in [('bad', 75), ('10', 40), ('100', 95), ('80', 80)]:
            with self.subTest(raw=raw), patch.dict(os.environ, {'STORYBOARD_JPEG_QUALITY': raw}):
                self.assertEqual(jpeg_quality(), expected)
