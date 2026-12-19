"""Render a terminal-style MP4 from a stream_watch.py --log file.

    python demo/render_recording.py demo/recordings/run1.jsonl demo/recordings/stream_count.mp4 --speed 4

This is a re-rendering of the real captured numbers (each row of the log is one query the
watcher ran), not a screen capture. Needs: pillow, imageio, imageio-ffmpeg.
"""
import argparse
import json

import imageio
from PIL import Image, ImageDraw, ImageFont

W, H, FS, LH = 1280, 720, 17, 24
BG, FG = (24, 26, 32), (212, 214, 220)
COL = {"b": (255, 255, 255), "g": (110, 220, 130), "c": (90, 200, 230), "y": (235, 200, 90), "d": (120, 124, 134), "f": FG}
BARS = "▁▂▃▄▅▆▇█"


def spark(vals):
    top = max(vals) or 1
    return "".join(BARS[min(7, round(v / top * 7))] for v in vals)


def row_segments(r):
    lag = "-" if r["lag"] is None else f"{r['lag']:5.0f}s ago"
    d = r["delta"]
    return [("f", f"{r['clock']}  rows today "), ("b", f"{r['n']:>10,}"), ("f", "  "),
            ("g" if d > 0 else "d", f"{'+' + format(d, ','):>8}"), ("f", "  "),
            ("c", f"{r['rate']:7.1f} rows/s"), ("f", " since start  "), ("y", f"last load {lag}"),
            ("f", "  "), ("g", spark(r["history"]))]


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("log"); ap.add_argument("out")
    ap.add_argument("--speed", type=float, default=4.0); ap.add_argument("--fps", type=int, default=10)
    ap.add_argument("--title", default="PS C:\\code\\beacon\\oncall> uv run python ..\\demo\\stream_watch.py")
    a = ap.parse_args()
    rows = [json.loads(l) for l in open(a.log, encoding="utf-8")]
    font = ImageFont.truetype("C:/Windows/Fonts/consola.ttf", FS)
    cw = font.getlength("M")
    head = [[("b", "beacon.bronze.quotes_raw")],
            [("d", "SELECT count(*) FROM beacon.bronze.quotes_raw WHERE trade_ts::date = current_date()")], []]
    top = 44
    maxlines = (H - top - 40) // LH
    total = rows[-1]["t"] + 3
    w = imageio.get_writer(a.out, fps=a.fps, codec="libx264", quality=8, macro_block_size=1)
    for k in range(int(total / a.speed * a.fps) + 1):
        T = k / a.fps * a.speed
        seen = [r for r in rows if r["t"] <= T]
        img = Image.new("RGB", (W, H), BG)
        d = ImageDraw.Draw(img)
        d.rectangle([0, 0, W, 34], fill=(40, 43, 52))
        d.text((14, 8), a.title, font=ImageFont.truetype("C:/Windows/Fonts/consola.ttf", 14), fill=COL["d"])
        lines = list(head)
        if seen:
            kept = [r for r in seen[:-1] if r["delta"] > 0]
            lines += [row_segments(r) for r in kept] + [row_segments(seen[-1])]
        lines = lines[-maxlines:]
        for i, segs in enumerate(lines):
            x, y = 16, top + i * LH
            for c, t in segs:
                if t and all(ch in BARS for ch in t):      # Consolas has no block glyphs: draw them
                    for ch in t:
                        h = (BARS.index(ch) + 1) / 8 * (LH - 6)
                        d.rectangle([x + 1, y + LH - 5 - h, x + cw - 2, y + LH - 5], fill=COL[c])
                        x += cw
                    continue
                d.text((x, y), t, font=font, fill=COL[c])
                x += cw * len(t)
        if a.speed != 1:
            d.text((W - 150, H - 30), f"{a.speed:g}x speed", font=font, fill=COL["d"])
        w.append_data(__import__("numpy").asarray(img))
    w.close()


if __name__ == "__main__":
    main()
