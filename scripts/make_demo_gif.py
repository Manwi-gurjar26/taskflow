"""Render docs/demo-session.json into docs/demo.gif.

The transcript is a real session captured by scripts/record_demo.py -- every command
shown was executed against a running stack and every output line is verbatim. This
script only draws it: one frame per recorded event, held for the gap that actually
elapsed before the next one.

Two deliberate rendering choices, both standard for terminal recordings:
  * Idle gaps are capped at IDLE_CAP (asciinema calls this -i / --idle-time-limit),
    so the 90-second single-worker benchmark doesn't become 90 static seconds.
  * Lines longer than the canvas wrap with a hanging indent, the way a terminal does.

Usage:
    python scripts/record_demo.py
    python scripts/make_demo_gif.py
"""

import json
import os
import re
import sys
from pathlib import Path

from PIL import Image, ImageDraw, ImageFont

SCENE_RE = re.compile(r"^# \d+\.")

PROJECT_DIR = Path(__file__).resolve().parent.parent
SESSION_PATH = PROJECT_DIR / "docs" / "demo-session.json"
OUT_PATH = PROJECT_DIR / "docs" / "demo.gif"

FONT_CANDIDATES = [
    "C:/Windows/Fonts/consola.ttf",
    "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf",
    "/Library/Fonts/Menlo.ttc",
    "/System/Library/Fonts/Menlo.ttc",
]
FONT_SIZE = 14
LINE_HEIGHT = 20
PADDING = 16
TITLEBAR_HEIGHT = 32
WIDTH = 1180
MAX_LINES = 24  # scroll cap; the canvas is sized to the tallest scene, not to this

MIN_HOLD_MS = 420
IDLE_CAP_MS = 2600
FINAL_HOLD_MS = 4000

BG = (22, 24, 32)
TITLEBAR_BG = (36, 39, 50)
DOT_COLORS = [(237, 106, 94), (245, 191, 79), (97, 197, 84)]
FG_TITLE = (150, 158, 186)
FG_PROMPT = (108, 220, 122)

KIND_COLOR = {
    "comment": (127, 178, 235),
    "cmd": (222, 226, 240),
    "out": (186, 192, 214),
    "out_ok": (108, 220, 122),
    "out_warn": (232, 191, 96),
    "out_err": (233, 113, 113),
}


def load_font():
    for path in FONT_CANDIDATES:
        if os.path.exists(path):
            return ImageFont.truetype(path, FONT_SIZE)
    sys.exit("no monospace font found -- add one to FONT_CANDIDATES")


def wrap(text, max_chars, indent="  "):
    """Hard-wrap to the canvas width, hanging-indenting continuations."""
    if len(text) <= max_chars:
        return [text]
    lines, rest = [text[:max_chars]], text[max_chars:]
    width = max_chars - len(indent)
    while rest:
        lines.append(indent + rest[:width])
        rest = rest[width:]
    return lines


def build_screens(events, max_chars):
    """Turn events into (visible_lines, hold_ms) frames.

    All wrapped rows of one event land in the same frame: a terminal prints a whole
    line at once, so revealing the wrap gradually would be a lie about the pacing.

    The screen clears at each numbered scene, which keeps every scene readable in one
    view instead of scrolling -- and since frames within a scene then only append, the
    encoder can diff them and the file stays small.
    """
    screens, revealed = [], []
    for i, event in enumerate(events):
        if event["kind"] == "comment" and SCENE_RE.match(event["text"]):
            revealed = []
        prefix = "$ " if event["kind"] == "cmd" else ""
        for row in wrap(prefix + event["text"], max_chars):
            revealed.append((event["kind"], row))

        if i + 1 < len(events):
            gap_ms = int((events[i + 1]["t"] - event["t"]) * 1000)
            hold = max(MIN_HOLD_MS, min(gap_ms, IDLE_CAP_MS))
        else:
            hold = FINAL_HOLD_MS
        screens.append((revealed[-MAX_LINES:], hold))
    return screens


def render_frame(font, visible, title, height):
    img = Image.new("RGB", (WIDTH, height), BG)
    draw = ImageDraw.Draw(img)

    draw.rectangle([0, 0, WIDTH, TITLEBAR_HEIGHT], fill=TITLEBAR_BG)
    for i, color in enumerate(DOT_COLORS):
        cx = PADDING + i * 21
        draw.ellipse([cx, 11, cx + 10, 21], fill=color)
    draw.text((WIDTH // 2, TITLEBAR_HEIGHT // 2), title, font=font, fill=FG_TITLE, anchor="mm")

    y = TITLEBAR_HEIGHT + PADDING
    for kind, text in visible:
        if kind == "cmd" and text.startswith("$ "):
            draw.text((PADDING, y), "$ ", font=font, fill=FG_PROMPT)
            draw.text((PADDING, y), "  " + text[2:], font=font, fill=KIND_COLOR["cmd"])
        else:
            draw.text((PADDING, y), text, font=font, fill=KIND_COLOR[kind])
        y += LINE_HEIGHT
    return img


def main():
    if not SESSION_PATH.exists():
        sys.exit(f"{SESSION_PATH} not found -- run scripts/record_demo.py first")
    session = json.loads(SESSION_PATH.read_text(encoding="utf-8"))
    events = session["events"]

    font = load_font()
    char_width = font.getlength("M")
    max_chars = int((WIDTH - 2 * PADDING) / char_width)

    title = f"taskflow  \u00b7  recorded session {session['recorded_at'][:10]}"
    screens = build_screens(events, max_chars)

    # Size the canvas to the tallest scene so no frame carries dead space.
    tallest = max(len(visible) for visible, _ in screens)
    height = TITLEBAR_HEIGHT + 2 * PADDING + tallest * LINE_HEIGHT

    frames = [render_frame(font, visible, title, height) for visible, _ in screens]
    durations = [hold for _, hold in screens]

    # Only ~10 colours are ever drawn; a small palette keeps the GIF a sane size.
    frames = [f.quantize(colors=32, method=Image.Quantize.MEDIANCUT, dither=Image.Dither.NONE)
              for f in frames]

    frames[0].save(
        OUT_PATH,
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
    )
    total_s = sum(durations) / 1000
    size_kb = OUT_PATH.stat().st_size / 1024
    print(f"wrote {OUT_PATH}")
    print(f"  {len(frames)} frames, {total_s:.0f}s playback, {size_kb:.0f} KB, "
          f"{WIDTH}x{height}, {max_chars} cols")


if __name__ == "__main__":
    main()
