#!/usr/bin/env python3
"""Generate the replay-console app icons (iOS apple-touch-icon + PWA icons).

Pure stdlib: RGB PNGs (no alpha — iOS masks the corners itself), supersampled
4x for smooth edges. Design: deep teal gradient, four cyan feed bars and a
white play triangle.
"""
import struct, zlib, sys
from pathlib import Path

BG_TOP = (11, 37, 69)      # #0b2545
BG_BOT = (19, 80, 95)      # #13505f
BAR = (56, 208, 214)       # #38d0d6
PLAY = (245, 250, 255)

def render(size: int) -> bytes:
    SS = 4
    n = size * SS
    # pixel buffer as bytearray of RGB
    buf = bytearray(n * n * 3)
    # background vertical gradient
    for y in range(n):
        t = y / max(1, n - 1)
        r = round(BG_TOP[0] + (BG_BOT[0] - BG_TOP[0]) * t)
        g = round(BG_TOP[1] + (BG_BOT[1] - BG_TOP[1]) * t)
        b = round(BG_TOP[2] + (BG_BOT[2] - BG_TOP[2]) * t)
        row = bytes((r, g, b)) * n
        buf[y * n * 3:(y + 1) * n * 3] = row

    def rect(x0, y0, x1, y1, col):
        x0, y0, x1, y1 = (max(0, int(v)) for v in (x0, y0, x1, y1))
        x1, y1 = min(n, x1), min(n, y1)
        if x1 <= x0 or y1 <= y0:
            return
        px = bytes(col)
        for y in range(y0, y1):
            start = (y * n + x0) * 3
            buf[start:start + (x1 - x0) * 3] = px * (x1 - x0)

    def round_rect(x0, y0, x1, y1, r, col):
        # approximation: centre rect + side rects + 4 corner circles via distance
        for y in range(max(0, int(y0)), min(n, int(y1))):
            for x in range(max(0, int(x0)), min(n, int(x1))):
                cx = min(max(x + 0.5, x0 + r), x1 - r)
                cy = min(max(y + 0.5, y0 + r), y1 - r)
                if (x + 0.5 - cx) ** 2 + (y + 0.5 - cy) ** 2 <= r * r:
                    i = (y * n + x) * 3
                    buf[i:i + 3] = bytes(col)

    unit = n / 100.0  # design in 0..100 square coordinates

    # four vertical feed bars on the left half
    bar_cols = [BAR]
    bars = [
        (16, 34, 23, 78),
        (28, 24, 35, 78),
        (40, 14, 47, 78),
        (52, 30, 59, 78),
    ]
    for x0, y0, x1, y1 in bars:
        round_rect(x0 * unit, y0 * unit, x1 * unit, y1 * unit, 3.2 * unit, BAR)

    # play triangle on the right
    # triangle vertices in 0..100 coords
    ax, ay = 66.0, 26.0
    bx, by = 66.0, 74.0
    cx, cy = 88.0, 50.0
    # signed area helper for point-in-triangle
    def edge(px, py, qx, qy, rx, ry):
        return (qx - px) * (ry - py) - (qy - py) * (rx - px)
    ax, ay, bx, by, cx, cy = (v * unit for v in (ax, ay, bx, by, cx, cy))
    xmin, xmax = int(min(ax, bx, cx)), int(max(ax, bx, cx)) + 1
    ymin, ymax = int(min(ay, by, cy)), int(max(ay, by, cy)) + 1
    for y in range(ymin, ymax):
        for x in range(xmin, xmax):
            px, py = x + 0.5, y + 0.5
            d1 = edge(ax, ay, bx, by, px, py)
            d2 = edge(bx, by, cx, cy, px, py)
            d3 = edge(cx, cy, ax, ay, px, py)
            if (d1 >= 0 and d2 >= 0 and d3 >= 0) or (d1 <= 0 and d2 <= 0 and d3 <= 0):
                i = (y * n + x) * 3
                buf[i:i + 3] = bytes(PLAY)

    # downsample box average
    out = bytearray(size * size * 3)
    k = SS * SS
    for y in range(size):
        for x in range(size):
            rs = gs = bs = 0
            for dy in range(SS):
                base = ((y * SS + dy) * n + x * SS) * 3
                for dx in range(SS):
                    i = base + dx * 3
                    rs += buf[i]; gs += buf[i + 1]; bs += buf[i + 2]
            o = (y * size + x) * 3
            out[o] = rs // k; out[o + 1] = gs // k; out[o + 2] = bs // k
    return bytes(out)

def png(size: int) -> bytes:
    raw = render(size)
    stride = size * 3
    scan = bytearray()
    for y in range(size):
        scan.append(0)  # filter type None
        scan.extend(raw[y * stride:(y + 1) * stride])

    def chunk(tag: bytes, data: bytes) -> bytes:
        return struct.pack(">I", len(data)) + tag + data + struct.pack(">I", zlib.crc32(tag + data) & 0xFFFFFFFF)

    ihdr = struct.pack(">IIBBBBB", size, size, 8, 2, 0, 0, 0)
    return (b"\x89PNG\r\n\x1a\n" + chunk(b"IHDR", ihdr)
            + chunk(b"IDAT", zlib.compress(bytes(scan), 9)) + chunk(b"IEND", b""))

def main():
    out = Path(__file__).resolve().parent.parent / "assets"
    out.mkdir(parents=True, exist_ok=True)
    for name, size in [("apple-touch-icon.png", 180), ("icon-192.png", 192), ("icon-512.png", 512)]:
        data = png(size)
        (out / name).write_bytes(data)
        print(f"wrote {out / name} ({len(data)} bytes)")

if __name__ == "__main__":
    main()
