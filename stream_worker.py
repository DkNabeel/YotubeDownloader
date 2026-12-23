"""Isolated yt-dlp stdout worker for direct browser downloads.

Uses parallel HTTP range prefetching fed into FFmpeg for Matroska muxing to
stdout so direct browser downloads saturate available bandwidth without writing
completed media files to the server's download directory. Falls back to yt-dlp's
FFmpeg downloader for segmented/HLS streams or non-range sources.
"""
from concurrent.futures import Future, ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
import runpy
import shutil
import subprocess
import sys
import threading
import urllib.error
import urllib.request

import yt_dlp

from url_guard import install_socket_guard

_CHUNK_SIZE = 4 * 1024 * 1024  # 4 MB range chunks bypass single-stream throttling
_PREFETCH_AHEAD = 6            # 24 MB sliding prefetch window per stream
_CHUNK_RETRIES = 3


class _ChunkedRangeStream:
    """Thread-safe parallel HTTP range prefetcher for a single media stream."""

    def __init__(self, url: str, headers: dict[str, str], total_size: int):
        self.url = url
        self.headers = dict(headers or {})
        self.total_size = total_size
        self._executor = ThreadPoolExecutor(max_workers=_PREFETCH_AHEAD)
        self._lock = threading.Lock()
        self._chunks: dict[int, Future[bytes]] = {}
        self._closed = False

    def _fetch_chunk(self, chunk_idx: int) -> bytes:
        start = chunk_idx * _CHUNK_SIZE
        end = min(self.total_size - 1, start + _CHUNK_SIZE - 1)
        req_headers = {
            **self.headers,
            'Range': f'bytes={start}-{end}',
        }
        last_err: Exception | None = None
        for attempt in range(_CHUNK_RETRIES):
            if self._closed:
                return b''
            try:
                req = urllib.request.Request(self.url, headers=req_headers)
                with urllib.request.urlopen(req, timeout=20) as resp:
                    return resp.read()
            except Exception as exc:
                last_err = exc
        raise RuntimeError(f'Chunk {chunk_idx} failed: {last_err}')

    def _ensure_prefetched(self, start_idx: int) -> None:
        max_idx = (self.total_size - 1) // _CHUNK_SIZE
        with self._lock:
            if self._closed:
                return
            # Evict old chunks behind the read cursor.
            stale = [idx for idx in self._chunks if idx < start_idx - 1]
            for idx in stale:
                self._chunks.pop(idx, None)
            for idx in range(start_idx, min(max_idx + 1, start_idx + _PREFETCH_AHEAD)):
                if idx not in self._chunks:
                    self._chunks[idx] = self._executor.submit(self._fetch_chunk, idx)

    def read_range(self, start: int, end: int):
        """Yield byte slices covering [start, end] inclusive."""
        pos = start
        while pos <= end and not self._closed:
            chunk_idx = pos // _CHUNK_SIZE
            self._ensure_prefetched(chunk_idx)
            with self._lock:
                fut = self._chunks.get(chunk_idx)
            if fut is None:
                break
            data = fut.result()
            if not data:
                break
            chunk_offset = pos - chunk_idx * _CHUNK_SIZE
            take_end = min(len(data), chunk_offset + (end - pos + 1))
            piece = data[chunk_offset:take_end]
            if not piece:
                break
            yield piece
            pos += len(piece)

    def close(self) -> None:
        with self._lock:
            self._closed = True
            self._chunks.clear()
        self._executor.shutdown(wait=False, cancel_futures=True)


def _probe_range_support(url: str, headers: dict[str, str]) -> int | None:
    """Return total byte length if the upstream supports byte-range requests."""
    req = urllib.request.Request(url, headers={**headers, 'Range': 'bytes=0-0'})
    try:
        with urllib.request.urlopen(req, timeout=15) as resp:
            if resp.status != 206:
                return None
            content_range = resp.headers.get('Content-Range', '')
            if '/' not in content_range:
                return None
            total_str = content_range.rsplit('/', 1)[-1].strip()
            if total_str.isdigit():
                total = int(total_str)
                return total if total > 0 else None
    except Exception:
        return None
    return None


def _start_local_proxy(streams: list[_ChunkedRangeStream]) -> tuple[ThreadingHTTPServer, int]:
    """Serve _ChunkedRangeStream instances on loopback with Range support."""

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def log_message(self, format: str, *args) -> None:
            return

        def do_GET(self) -> None:
            idx_str = self.path.lstrip('/').split('?', 1)[0]
            if not idx_str.isdigit():
                self.send_error(404)
                return
            idx = int(idx_str)
            if idx < 0 or idx >= len(streams):
                self.send_error(404)
                return

            stream = streams[idx]
            total = stream.total_size
            range_hdr = self.headers.get('Range')
            start = 0
            end = total - 1
            status = 200
            if range_hdr and range_hdr.startswith('bytes='):
                spec = range_hdr[6:].split(',', 1)[0].strip()
                s_part, _, e_part = spec.partition('-')
                if s_part:
                    start = max(0, int(s_part))
                    end = int(e_part) if e_part else total - 1
                elif e_part:
                    suffix = int(e_part)
                    start = max(0, total - suffix)
                end = min(end, total - 1)
                if start > end or start >= total:
                    self.send_response(416)
                    self.send_header('Content-Range', f'bytes */{total}')
                    self.send_header('Content-Length', '0')
                    self.end_headers()
                    return
                status = 206

            length = end - start + 1
            self.send_response(status)
            self.send_header('Content-Type', 'application/octet-stream')
            self.send_header('Accept-Ranges', 'bytes')
            self.send_header('Content-Length', str(length))
            if status == 206:
                self.send_header('Content-Range', f'bytes {start}-{end}/{total}')
            self.end_headers()

            try:
                for piece in stream.read_range(start, end):
                    self.wfile.write(piece)
            except (BrokenPipeError, ConnectionResetError, OSError):
                return

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    server.daemon_threads = True
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    return server, port


def _try_parallel_stream(format_selector: str, url: str) -> int | None:
    """Resolve formats and stream via parallel chunked proxy + ffmpeg to stdout."""
    ffmpeg_bin = shutil.which('ffmpeg')
    if not ffmpeg_bin:
        return None

    ydl_opts = {
        'quiet': True,
        'no_warnings': True,
        'noplaylist': True,
        'format': format_selector,
        'socket_timeout': 15,
    }
    with yt_dlp.YoutubeDL(ydl_opts) as ydl:
        info = ydl.extract_info(url, download=False)

    if not info:
        return None

    formats = info.get('requested_formats') or [info]
    if not all(
        fmt.get('url') and fmt.get('protocol') in ('http', 'https') and not fmt.get('fragments')
        for fmt in formats
    ):
        return None

    streams: list[_ChunkedRangeStream] = []
    for fmt in formats:
        headers = dict(fmt.get('http_headers') or {})
        total = _probe_range_support(fmt['url'], headers)
        if not total:
            for s in streams:
                s.close()
            return None
        streams.append(_ChunkedRangeStream(fmt['url'], headers, total))

    server, port = _start_local_proxy(streams)
    try:
        cmd = [ffmpeg_bin, '-hide_banner', '-loglevel', 'error', '-y']
        for idx in range(len(streams)):
            cmd.extend(['-i', f'http://127.0.0.1:{port}/{idx}'])
        cmd.extend(['-c', 'copy', '-f', 'matroska', 'pipe:1'])
        proc = subprocess.run(cmd)
        return proc.returncode
    finally:
        server.shutdown()
        server.server_close()
        for s in streams:
            s.close()


def main() -> None:
    if len(sys.argv) != 4:
        raise SystemExit("usage: stream_worker.py ALLOW_PRIVATE FORMAT_SELECTOR URL")

    allow_private = sys.argv[1] == "1"
    format_selector = sys.argv[2]
    url = sys.argv[3]

    # Keep the same connect-time SSRF protection used by normal download workers.
    install_socket_guard(allow_private)

    try:
        code = _try_parallel_stream(format_selector, url)
        if code is not None:
            raise SystemExit(code)
    except SystemExit:
        raise
    except Exception:
        # Fall back cleanly to yt-dlp's own ffmpeg stdout mode if probing fails.
        pass

    sys.argv = [
        "yt-dlp",
        "--ignore-config",
        "--no-playlist",
        "--no-progress",
        "--no-warnings",
        "--quiet",
        "--concurrent-fragments", "8",
        "--http-chunk-size", "10M",
        "--buffer-size", "65536",
        "--retries", "10",
        "--fragment-retries", "10",
        "--format", format_selector,
        "--output", "-",
        "--downloader", "ffmpeg",
        "--downloader-args", "ffmpeg_i:-http_persistent 1 -multiple_requests 1 -reconnect 1 -reconnect_streamed 1 -reconnect_delay_max 2",
        "--merge-output-format", "mkv",
        url,
    ]
    runpy.run_module("yt_dlp", run_name="__main__")


if __name__ == "__main__":
    main()
