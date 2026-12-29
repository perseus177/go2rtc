"""Draws the pictures viewers get while a battery camera does not run.

    python3 make.py <DejaVu Sans>.ttf <DejaVu Sans Bold>.ttf > standin.tar

Needs Pillow, and ffmpeg with libx264. go2rtc itself needs neither: the result is
in this folder, and is built into the binary.

Each file holds four seconds of H.264, to be repeated: a keyframe with its
parameter sets, and frames that change nothing. Every frame is preceded by its
length, and so is every unit inside a frame (AVCC).
"""

import io
import struct
import subprocess
import sys
import tarfile

from PIL import Image, ImageDraw, ImageFont

FPS = 2
FRAMES = 8
SIZES = {"1080": (1920, 1080), "720": (1280, 720)}
AWAKE = ASLEEP = (250, 204, 21)
SORRY = (148, 163, 184)
# The first line is the title.
TEXTS = {
    "en": {
        "limit": (
            "Viewing time limit reached",
            "The camera is asleep to save its battery.",
            "To go on watching, close this view and",
            "open it again, or press Allow viewing.",
        ),
        "stopped": (
            "The camera has been stopped",
            "It is asleep to save its battery.",
            "To go on watching, close this view and",
            "open it again, or press Allow viewing.",
        ),
        "starting": (
            "Starting the camera…",
            "It has to wake up first,",
            "this takes a few seconds.",
        ),
        "failed": (
            "The camera did not start",
            "Close this view and try again in a moment.",
            "Its Stream status in Home Assistant",
            "says what went wrong.",
        ),
    },
    "sk": {
        "limit": (
            "Čas na pozeranie vypršal",
            "Kamera spí, aby šetrila batériu.",
            "Ak chceš pozerať ďalej, obraz zavri",
            "a znova otvor, alebo stlač Allow viewing.",
        ),
        "stopped": (
            "Kamera je vypnutá",
            "Kamera spí, aby šetrila batériu.",
            "Ak chceš pozerať ďalej, obraz zavri",
            "a znova otvor, alebo stlač Allow viewing.",
        ),
        "starting": (
            "Kamera sa zapína…",
            "Musí sa najprv zobudiť,",
            "potrvá to pár sekúnd.",
        ),
        "failed": (
            "Kamera sa nezapla",
            "Obraz zavri a o chvíľu to skús znova.",
            "Dôvod nájdeš v Home Assistante",
            "pri kamere v Stream status.",
        ),
    },
}


def draw(what: str, texts: tuple[str, ...], regular: str, bold: str) -> Image.Image:
    """The picture in full size."""
    image = Image.new("RGB", (1920, 1080), (17, 24, 39))
    canvas = ImageDraw.Draw(image)

    if what == "starting":
        canvas.ellipse((860, 120, 1060, 320), fill=AWAKE)
    else:
        # a crescent: the camera is asleep, not broken
        colour = SORRY if what == "failed" else ASLEEP
        canvas.ellipse((860, 120, 1060, 320), fill=colour)
        canvas.ellipse((915, 95, 1105, 285), fill=(17, 24, 39))

    y = 470
    for number, text in enumerate(texts):
        title = number == 0
        path = bold if title else regular
        size = 112 if title else 76
        # Readable on a phone, where the picture is a fifth of this size.
        while (font := ImageFont.truetype(path, size)).getlength(
            text
        ) > 1760:
            size -= 2
        colour = (255, 255, 255) if title else (203, 213, 225)
        canvas.text((960, y), text, font=font, fill=colour, anchor="mm")
        y += 170 if title else 112
    return image


def encode(image: Image.Image, size: tuple[int, int]) -> bytes:
    """Annex B, one slice per frame."""
    picture = io.BytesIO()
    image.resize(size, Image.Resampling.LANCZOS).save(picture, "PNG")
    options = (
        f"keyint={FRAMES}:min-keyint={FRAMES}:scenecut=0:slices=1:threads=1:"
        "sliced-threads=0:repeat-headers=1:aud=0"
    )
    return subprocess.run(
        # fmt: off
        [
            "ffmpeg", "-hide_banner", "-loglevel", "error",
            "-f", "png_pipe", "-framerate", str(FPS), "-i", "-",
            "-vf", f"tpad=stop_mode=clone:stop={FRAMES - 1}", "-pix_fmt", "yuv420p",
            "-c:v", "libx264", "-profile:v", "baseline", "-level:v", "4.0",
            "-preset", "slow", "-crf", "30", "-tune", "stillimage",
            "-x264-params", options, "-f", "h264", "-",
        ],
        # fmt: on
        input=picture.getvalue(),
        stdout=subprocess.PIPE,
        check=True,
    ).stdout


def pack(stream: bytes) -> bytes:
    """Annex B to frames with lengths."""
    frames, units = [], b""
    for unit in stream.replace(b"\0\0\0\1", b"\0\0\1").split(b"\0\0\1")[1:]:
        kind = unit[0] & 0x1F
        if kind not in (1, 5, 7, 8):
            continue  # what x264 has to say about itself
        units += struct.pack(">I", len(unit)) + unit
        if kind in (1, 5):
            frames.append(units)
            units = b""
    assert len(frames) == FRAMES, len(frames)
    return b"".join(struct.pack(">I", len(frame)) + frame for frame in frames)


def main() -> None:
    with tarfile.open(fileobj=sys.stdout.buffer, mode="w|") as archive:
        for language, pictures in TEXTS.items():
            for what, texts in pictures.items():
                image = draw(what, texts, *sys.argv[1:3])
                for name, size in SIZES.items():
                    data = pack(encode(image, size))
                    info = tarfile.TarInfo(f"{language}-{what}-{name}.bin")
                    info.size = len(data)
                    archive.addfile(info, io.BytesIO(data))


main()
