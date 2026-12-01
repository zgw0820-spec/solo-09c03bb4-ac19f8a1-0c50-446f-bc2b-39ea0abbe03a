"""Pillow 实际加工：底图生成、裁切、校色、出图。"""
from __future__ import annotations

import os
import random

from PIL import Image, ImageEnhance, ImageFilter, ImageDraw

from . import config


def ensure_base_image(path: str = config.BASE_IMAGE_PATH,
                      width: int = config.BASE_WIDTH,
                      height: int = config.BASE_HEIGHT,
                      seed: int = config.BASE_SEED) -> str:
    """生成一张确定性的合成航片（农田/地块纹理 + 道路 + 河流），仅生成一次。"""
    if os.path.exists(path):
        return path
    os.makedirs(os.path.dirname(path), exist_ok=True)
    rng = random.Random(seed)

    base = Image.new("RGB", (width, height), (74, 110, 58))
    px = base.load()

    # 地块式随机纹理：分块色块 + 像素级噪声，模拟航拍地表
    block = 40
    palette = [
        (96, 132, 70), (110, 145, 82), (84, 122, 64),
        (140, 138, 92), (168, 152, 102), (72, 108, 76),
        (120, 108, 70), (92, 138, 96),
    ]
    for y in range(0, height, block):
        for x in range(0, width, block):
            color = rng.choice(palette)
            for yy in range(y, min(y + block, height)):
                for xx in range(x, min(x + block, width)):
                    n = rng.randint(-12, 12)
                    px[xx, yy] = (
                        max(0, min(255, color[0] + n)),
                        max(0, min(255, color[1] + n)),
                        max(0, min(255, color[2] + n)),
                    )

    draw = ImageDraw.Draw(base)

    # 一条蜿蜒河流
    river = [(0, int(height * 0.72))]
    for i in range(1, 9):
        x = int(width * i / 8)
        y = int(height * (0.72 + 0.06 * rng.uniform(-1, 1)))
        river.append((x, y))
    draw.line(river, fill=(58, 96, 140), width=26, joint="curve")
    draw.line(river, fill=(82, 124, 172), width=14, joint="curve")

    # 几条田间道路
    for _ in range(5):
        x0 = rng.randint(0, width)
        draw.line([(x0, 0), (x0 + rng.randint(-120, 120), height)],
                  fill=(188, 180, 150), width=8)
    draw.line([(0, int(height * 0.35)), (width, int(height * 0.4))],
              fill=(196, 188, 158), width=10)

    # 建筑斑块（白色屋顶）
    for _ in range(28):
        bx = rng.randint(0, width - 60)
        by = rng.randint(0, height - 60)
        bw = rng.randint(18, 46)
        bh = rng.randint(16, 38)
        draw.rectangle([bx, by, bx + bw, by + bh],
                       fill=(214, 212, 204), outline=(120, 118, 110))
        draw.line([(bx, by), (bx + bw, by + bh)], fill=(150, 148, 140), width=2)

    # 轻微模糊模拟镜头，再整体压暗一点模拟航拍曝光
    base = base.filter(ImageFilter.GaussianBlur(radius=0.6))
    base = ImageEnhance.Brightness(base).enhance(0.92)

    base.save(path, "JPEG", quality=90)
    return path


def _region_pixels(region_box: tuple[float, float, float, float],
                   size: tuple[int, int]) -> tuple[int, int, int, int]:
    w, h = size
    x0 = max(0, int(region_box[0] * w))
    y0 = max(0, int(region_box[1] * h))
    x1 = min(w, int(region_box[2] * w))
    y1 = min(h, int(region_box[3] * h))
    return x0, y0, x1, y1


def crop_region(base_path: str, region_box: tuple[float, float, float, float],
                out_path: str) -> str:
    """工序 1：按区域裁切航片。"""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with Image.open(base_path) as im:
        im.load()
        box = _region_pixels(region_box, im.size)
        cropped = im.crop(box)
        cropped.save(out_path, "JPEG", quality=92)
    return out_path


def color_grade(input_path: str, out_path: str) -> str:
    """工序 2：校色（自动对比度 + 色彩/锐度增强），在裁切产物上加工。"""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    with Image.open(input_path) as im:
        im.load()
        graded = ImageEnhance.Color(im).enhance(1.18)
        graded = ImageEnhance.Contrast(graded).enhance(1.12)
        graded = ImageEnhance.Brightness(graded).enhance(1.04)
        graded = ImageEnhance.Sharpness(graded).enhance(1.25)
        graded.save(out_path, "JPEG", quality=92)
    return out_path


def deliver_image(input_path: str, out_path: str, kind: str) -> str:
    """工序 3：按工单要求缩放为缩略图或预览图并交图。"""
    os.makedirs(os.path.dirname(out_path), exist_ok=True)
    max_side = (config.THUMBNAIL_MAX_SIDE if kind == "thumbnail"
                else config.PREVIEW_MAX_SIDE)
    with Image.open(input_path) as im:
        im.load()
        im = im.convert("RGB")
        im.thumbnail((max_side, max_side), Image.LANCZOS)
        im.save(out_path, "JPEG", quality=88)
    return out_path
