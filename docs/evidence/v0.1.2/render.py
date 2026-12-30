"""Render tmux capture-pane -e transcripts to PNG: render.py <out.png> <in.txt>."""

import re
import subprocess
import sys

from PIL import Image, ImageDraw, ImageFont

FONT = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono.ttf"
BOLD = "/usr/share/fonts/truetype/dejavu/DejaVuSansMono-Bold.ttf"
SIZE = 16
BG = (30, 30, 30)
FG = (220, 220, 220)
PALETTE = {
    30: (40, 40, 40),
    31: (224, 108, 117),
    32: (152, 195, 121),
    33: (229, 192, 123),
    34: (97, 175, 239),
    35: (198, 120, 221),
    36: (86, 182, 194),
    37: (220, 220, 220),
}
SGR = re.compile(r"\x1b\[([0-9;]*)m")

target, source = sys.argv[1], sys.argv[2]
lines = open(source, encoding="utf-8").read().rstrip("\n").split("\n")
while lines and not SGR.sub("", lines[-1]).strip():
    lines.pop()


def load(path, style):
    """The named font, else the system's monospace one where DejaVu is not installed."""
    try:
        return ImageFont.truetype(path, SIZE)
    except OSError:
        query = ["fc-match", "-f", "%{file}", f"monospace:style={style}"]
        return ImageFont.truetype(subprocess.check_output(query, text=True), SIZE)


regular = load(FONT, "Regular")
bold = load(BOLD, "Bold")
cell_w = regular.getbbox("M")[2]
cell_h = SIZE + 6
cols = max(len(SGR.sub("", line)) for line in lines)
pad = 16
image = Image.new("RGB", (cols * cell_w + 2 * pad, len(lines) * cell_h + 2 * pad), BG)
draw = ImageDraw.Draw(image)
for row, line in enumerate(lines):
    colour, heavy, col, at = FG, False, 0, 0
    for match in list(SGR.finditer(line)) + [None]:
        end = match.start() if match else len(line)
        text = line[at:end]
        if text:
            draw.text(
                (pad + col * cell_w, pad + row * cell_h),
                text,
                font=bold if heavy else regular,
                fill=colour,
            )
            col += len(text)
        if match is None:
            break
        for code in [int(c) for c in match.group(1).split(";") if c] or [0]:
            if code == 0:
                colour, heavy = FG, False
            elif code == 1:
                heavy = True
            elif code == 22:
                heavy = False
            elif code == 39:
                colour = FG
            elif code in PALETTE:
                colour = PALETTE[code]
        at = match.end()
image.save(target)
