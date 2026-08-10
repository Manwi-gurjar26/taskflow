import os

from PIL import Image, ImageDraw, ImageFont

FONT_PATH = "C:/Windows/Fonts/consola.ttf"
FONT_SIZE = 15
LINE_HEIGHT = 21
PADDING = 18
TITLEBAR_HEIGHT = 34
WIDTH = 900
HEIGHT = 520

BG = (30, 30, 30)
TITLEBAR_BG = (48, 48, 50)
FG_DEFAULT = (222, 222, 222)
FG_PROMPT = (98, 209, 150)
FG_COMMENT = (127, 178, 235)
FG_OK = (108, 220, 122)
FG_WARN = (232, 191, 96)
FG_ERR = (233, 113, 113)
DOT_COLORS = [(237, 106, 94), (245, 191, 79), (97, 197, 84)]

KIND_COLOR = {
    "comment": FG_COMMENT,
    "cmd": FG_DEFAULT,
    "out": FG_DEFAULT,
    "out_ok": FG_OK,
    "out_warn": FG_WARN,
    "out_err": FG_ERR,
}

SCRIPT = [
    ("comment", "# 1. enqueue a job", 900),
    ("cmd", "curl -X POST localhost:8000/jobs -d '{\"task\":\"send_email\",\"args\":{\"to\":\"user@example.com\"}}'", 700),
    ("out", '{"id":"e69f4fbf...","status":"queued","attempts":0,"max_attempts":5}', 700),
    ("cmd", "curl localhost:8000/jobs/e69f4fbf...", 600),
    ("out_ok", '{"status":"done","attempts":1,"result":{"sent_to":"user@example.com"}}', 1600),

    ("comment", "# 2. a failing job retries with exponential backoff + jitter", 1000),
    ("out", "[worker-1] running send_email attempt 1/3", 500),
    ("out_warn", "[worker-1] failed: missing arg 'to' -- retrying in 1.2s", 800),
    ("out", "[worker-3] running send_email attempt 2/3", 500),
    ("out_warn", "[worker-3] failed: missing arg 'to' -- retrying in 2.2s", 800),
    ("out", "[worker-2] running send_email attempt 3/3", 500),
    ("out_err", "[worker-2] failed: attempts exhausted -- moved to DLQ", 1600),

    ("comment", "# 3. inspect and replay the dead-letter queue", 1000),
    ("cmd", "curl localhost:8000/dlq", 600),
    ("out_err", '[{"status":"dead","attempts":3,"error":"missing arg \'to\'"}]', 900),
    ("cmd", "curl -X POST localhost:8000/dlq/<id>/replay", 600),
    ("out_ok", '{"status":"queued","attempts":0}', 1600),

    ("comment", "# 4. kill a worker mid-job -- crash recovery", 1000),
    ("cmd", "docker kill taskflow-worker-3", 800),
    ("out", "[worker-3] running sleep_task attempt 1/5", 600),
    ("out_warn", "[worker-1] reaped job -- visibility timeout expired, requeued", 900),
    ("out", "[worker-1] running sleep_task attempt 2/5", 600),
    ("out_ok", "[worker-1] done -- recovered, completed exactly once", 1800),

    ("comment", "# 5. throughput scales with worker count", 1000),
    ("out", "workers=1  throughput=5.6 jobs/sec", 550),
    ("out", "workers=4  throughput=22.4 jobs/sec", 550),
    ("out_ok", "workers=8  throughput=42.3 jobs/sec", 3200),
]


def render_frame(font, visible_lines):
    img = Image.new("RGB", (WIDTH, HEIGHT), BG)
    draw = ImageDraw.Draw(img)

    draw.rectangle([0, 0, WIDTH, TITLEBAR_HEIGHT], fill=TITLEBAR_BG)
    for i, color in enumerate(DOT_COLORS):
        cx = PADDING + i * 22
        draw.ellipse([cx, 12, cx + 10, 22], fill=color)
    draw.text((WIDTH // 2, 17), "taskflow -- demo", font=font, fill=(170, 170, 170), anchor="mm")

    y = TITLEBAR_HEIGHT + PADDING
    for kind, text in visible_lines:
        color = KIND_COLOR[kind]
        if kind == "cmd":
            draw.text((PADDING, y), "$ ", font=font, fill=FG_PROMPT)
            draw.text((PADDING + 18, y), text, font=font, fill=color)
        else:
            draw.text((PADDING, y), text, font=font, fill=color)
        y += LINE_HEIGHT
    return img


def main():
    font = ImageFont.truetype(FONT_PATH, FONT_SIZE)
    max_lines = (HEIGHT - TITLEBAR_HEIGHT - 2 * PADDING) // LINE_HEIGHT

    frames = []
    durations = []
    revealed = []
    for kind, text, hold_ms in SCRIPT:
        revealed.append((kind, text))
        visible = revealed[-max_lines:]
        frames.append(render_frame(font, visible))
        durations.append(hold_ms)

    out_path = os.path.join(os.path.dirname(__file__), "..", "docs", "demo.gif")
    frames[0].save(
        out_path,
        save_all=True,
        append_images=frames[1:],
        duration=durations,
        loop=0,
        optimize=True,
    )
    print(f"wrote {out_path} ({len(frames)} frames)")


if __name__ == "__main__":
    main()
