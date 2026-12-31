"""Makes icon.icns (macOS) and icon.ico (Windows, and the tab of the browser) from icon.svg.
usage, on a Mac with Chrome: python3 dev/packaging/icon.py"""
import os, struct, subprocess, tempfile

here = os.path.dirname(os.path.abspath(__file__))
chrome = "/Applications/Google Chrome.app/Contents/MacOS/Google Chrome"
svg = open(f"{here}/icon.svg", encoding="utf-8").read()

with tempfile.TemporaryDirectory() as work:
    def picture(size, name, edge):
        """`edge`: with the empty border that icons have on macOS; elsewhere they fill the square."""
        shown = svg if edge else svg.replace('viewBox="0 0 1024 1024"', 'viewBox="96 96 832 832"')
        with open(f"{work}/i.html", "w", encoding="utf-8") as f:
            f.write(f'<body style="margin:0"><div style="width:{size}px;height:{size}px;display:flex">{shown}</div></body>')
        # A window of Chrome has a smallest size, so the picture is cut out of a larger one.
        subprocess.run([chrome, "--headless=new", f"--user-data-dir={work}/chrome", "--hide-scrollbars", "--default-background-color=00000000",
                        "--window-size=1100,1200", f"--screenshot={work}/all.png", f"file://{work}/i.html"], check=True, stderr=subprocess.DEVNULL)
        subprocess.run(["ffmpeg", "-y", "-loglevel", "error", "-i", f"{work}/all.png", "-vf", f"crop={size}:{size}:0:0", "-pix_fmt", "rgba", name], check=True)
        return name

    os.mkdir(f"{work}/icon.iconset")
    for size in (16, 32, 128, 256, 512):
        picture(size, f"{work}/icon.iconset/icon_{size}x{size}.png", True)
        picture(size * 2, f"{work}/icon.iconset/icon_{size}x{size}@2x.png", True)
    subprocess.run(["iconutil", "-c", "icns", f"{work}/icon.iconset", "-o", f"{here}/icon.icns"], check=True)

    sizes = (16, 24, 32, 48, 64, 256)
    parts = [open(picture(s, f"{work}/{s}.png", False), "rb").read() for s in sizes]
    head, at = struct.pack("<HHH", 0, 1, len(sizes)), 6 + 16 * len(sizes)
    for s, p in zip(sizes, parts):
        head += struct.pack("<BBBBHHII", s % 256, s % 256, 0, 0, 1, 32, len(p), at)
        at += len(p)
    with open(f"{here}/icon.ico", "wb") as f:
        f.write(head + b"".join(parts))
