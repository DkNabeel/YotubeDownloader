"""Isolated yt-dlp stdout worker for direct browser downloads.

Uses yt-dlp's documented CLI stdout mode instead of constructing a Python
YoutubeDL worker in an inline -c string. FFmpeg muxes separate video/audio
streams into a single Matroska stream written to stdout; no completed media
file is written to the server's download directory.
"""
import runpy
import sys

from url_guard import install_socket_guard


def main() -> None:
    if len(sys.argv) != 4:
        raise SystemExit("usage: stream_worker.py ALLOW_PRIVATE FORMAT_SELECTOR URL")

    allow_private = sys.argv[1] == "1"
    format_selector = sys.argv[2]
    url = sys.argv[3]

    # Keep the same connect-time SSRF protection used by normal download workers.
    install_socket_guard(allow_private)

    # yt-dlp's own FAQ documents -o - with the FFmpeg downloader for streaming
    # best video+audio to stdout. Use argv directly: no shell and no generated
    # Python source string, so URLs/selectors cannot break worker syntax.
    sys.argv = [
        "yt-dlp",
        "--ignore-config",
        "--no-playlist",
        "--no-progress",
        "--no-warnings",
        "--quiet",
        "--format", format_selector,
        "--output", "-",
        "--downloader", "ffmpeg",
        "--merge-output-format", "mkv",
        url,
    ]
    runpy.run_module("yt_dlp", run_name="__main__")


if __name__ == "__main__":
    main()
