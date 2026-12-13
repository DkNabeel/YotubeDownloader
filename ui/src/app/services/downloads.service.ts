import { inject, Injectable } from '@angular/core';
import { HttpClient, HttpErrorResponse } from '@angular/common/http';
import { Observable, of, Subject } from 'rxjs';
import { catchError } from 'rxjs/operators';
import { MeTubeSocket } from './metube-socket.service';
import { Download, FormatCatalog, Status, State } from '../interfaces';
import { takeUntilDestroyed } from '@angular/core/rxjs-interop';

// Maximum number of /add or /retry requests to have in flight at once when
// queuing many items (batch import, picked playlist entries, Retry failed).
// Each one is a yt-dlp metadata extraction on the server, which must not be
// hit with hundreds at a time when a list is long.
export const ADD_REQUEST_CONCURRENCY = 4;

export interface AddDownloadPayload {
  url: string;
  downloadType: string;
  codec: string;
  quality: string;
  format: string;
  folder: string;
  customNamePrefix: string;
  playlistItemLimit: number;
  autoStart: boolean;
  splitByChapters: boolean;
  sponsorblock: boolean;
  audioTags: string;
  chapterTemplate: string;
  subtitleLanguage: string;
  subtitleMode: string;
  ytdlOptionsPresets: string[];
  ytdlOptionsOverrides: string;
  clipStart?: string;
  clipEnd?: string;
  videoPassword?: string;
}

export interface ScanFormat {
  height: number;
  label: string;
  filesize: number | null;
  size_is_approximate: boolean;
  video_ext?: string | null;
  audio_ext?: string | null;
  requires_merge: boolean;
  fps?: number | null;
}

export interface BrowserMediaFormat {
  format_id: string;
  url?: string;
  direct_url?: string | null;
  relay_url?: string | null;
  protocol?: string | null;
  ext?: string | null;
  height?: number | null;
  fps?: number | null;
  vcodec?: string | null;
  acodec?: string | null;
  filesize?: number | null;
  filesize_approx?: number | null;
  // Browser-managed request headers are intentionally not exposed or overridden.
}

export interface BrowserStreams {
  video: BrowserMediaFormat[];
  audio: BrowserMediaFormat[];
  expires_at?: number | null;
}

export interface ScanResult extends Status {
  title?: string;
  duration?: number | null;
  thumbnail?: string | null;
  formats?: ScanFormat[];
  browser_streams?: BrowserStreams;
}

export interface BrowsePayload {
  url: string;
  playlistItemLimit: number;
  ytdlOptionsPresets: string[];
  ytdlOptionsOverrides: string;
}

export interface BrowseEntry {
  url: string;
  title: string;
  duration: number | null;
}

export interface BrowseResult extends Status {
  title?: string;
  entries?: BrowseEntry[];
}

@Injectable({
  providedIn: 'root'
})
export class DownloadsService {
  private http = inject(HttpClient);
  private socket = inject(MeTubeSocket);
  loading = true;
  queue = new Map<string, Download>();
  done = new Map<string, Download>();
  queueChanged = new Subject<void>();
  doneChanged = new Subject<void>();
  ytdlOptionsChanged = new Subject<Record<string, unknown>>();
  configurationChanged = new Subject<Record<string, unknown>>();
  formatsChanged = new Subject<FormatCatalog>();
  updated = new Subject<void>();

  configuration: Record<string, unknown> = {};
  // The download options the server offers; null until it sends them.
  formats: FormatCatalog | null = null;
  customDirs: Record<string, string[]> = {};

  constructor() {
    this.socket.fromEvent('all')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      this.loading = false;
      const data: [[[string, Download]], [[string, Download]]] = JSON.parse(strdata);
      this.queue.clear();
      data[0].forEach(entry => this.queue.set(...entry));
      this.done.clear();
      data[1].forEach(entry => this.done.set(...entry));
      this.queueChanged.next();
      this.doneChanged.next();
    });
    this.socket.fromEvent('added')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: Download = JSON.parse(strdata);
      this.queue.set(data.url, data);
      this.queueChanged.next();
    });
    this.socket.fromEvent('updated')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: Download = JSON.parse(strdata);
      const dl: Download | undefined  = this.queue.get(data.url);
      // An 'added' event always precedes legitimate updates. If the row is
      // gone (canceled/completed already processed), this update is stale —
      // applying it would resurrect a ghost row until the next full refresh.
      if (!dl) {
        return;
      }
      data.checked = !!dl.checked;
      data.deleting = !!dl.deleting;
      this.queue.set(data.url, data);
      this.updated.next();
    });
    this.socket.fromEvent('completed')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: Download = JSON.parse(strdata);
      this.queue.delete(data.url);
      this.done.set(data.url, data);
      this.queueChanged.next();
      this.doneChanged.next();
    });
    this.socket.fromEvent('canceled')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: string = JSON.parse(strdata);
      this.queue.delete(data);
      this.queueChanged.next();
    });
    this.socket.fromEvent('cleared')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: string = JSON.parse(strdata);
      this.done.delete(data);
      this.doneChanged.next();
    });
    this.socket.fromEvent('formats')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data: FormatCatalog = JSON.parse(strdata);
      this.formats = data;
      this.formatsChanged.next(data);
    });
    this.socket.fromEvent('configuration')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data = JSON.parse(strdata);
      console.debug("got configuration:", data);
      this.configuration = data;
      this.configurationChanged.next(data);
    });
    this.socket.fromEvent('custom_dirs')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data = JSON.parse(strdata);
      console.debug("got custom_dirs:", data);
      this.customDirs = data;
    });
    this.socket.fromEvent('ytdl_options_changed')
    .pipe(takeUntilDestroyed())
    .subscribe((strdata: string) => {
      const data = JSON.parse(strdata);
      this.ytdlOptionsChanged.next(data);
    });
  }

  handleHTTPError(error: HttpErrorResponse) {
    const msg = error.error instanceof ErrorEvent
      ? error.error.message
      : (typeof error.error === 'string'
          ? error.error
          : (error.error?.msg || error.message || 'Request failed'));
    return of({ status: 'error', msg });
  }

  public add(payload: AddDownloadPayload) {
    const body: Record<string, unknown> = {
      url: payload.url,
      download_type: payload.downloadType,
      codec: payload.codec,
      quality: payload.quality,
      format: payload.format,
      folder: payload.folder,
      custom_name_prefix: payload.customNamePrefix,
      playlist_item_limit: payload.playlistItemLimit,
      auto_start: payload.autoStart,
      split_by_chapters: payload.splitByChapters,
      sponsorblock: payload.sponsorblock,
      audio_tags: payload.audioTags,
      chapter_template: payload.chapterTemplate,
      subtitle_language: payload.subtitleLanguage,
      subtitle_mode: payload.subtitleMode,
      ytdl_options_presets: payload.ytdlOptionsPresets,
      ytdl_options_overrides: payload.ytdlOptionsOverrides,
    };
    const cs = payload.clipStart?.trim();
    const ce = payload.clipEnd?.trim();
    if (cs) body['clip_start'] = cs;
    if (ce) body['clip_end'] = ce;
    if (payload.videoPassword) body['video_password'] = payload.videoPassword;
    return this.http.post<Status>('add', body).pipe(
      catchError(this.handleHTTPError)
    );
  }

  public scan(payload: Pick<AddDownloadPayload, 'url' | 'ytdlOptionsPresets' | 'ytdlOptionsOverrides' | 'videoPassword'>): Observable<ScanResult> {
    const body: Record<string, unknown> = {
      url: payload.url,
      ytdl_options_presets: payload.ytdlOptionsPresets,
      ytdl_options_overrides: payload.ytdlOptionsOverrides,
    };
    if (payload.videoPassword) body['video_password'] = payload.videoPassword;
    return this.http.post<ScanResult>('scan', body).pipe(
      catchError(this.handleHTTPError)
    );
  }

  public browse(payload: BrowsePayload): Observable<BrowseResult> {
    return this.http.post<BrowseResult>('browse', {
      url: payload.url,
      playlist_item_limit: payload.playlistItemLimit,
      ytdl_options_presets: payload.ytdlOptionsPresets,
      ytdl_options_overrides: payload.ytdlOptionsOverrides,
    }).pipe(
      catchError(this.handleHTTPError)
    );
  }


  /**
   * Download one or more streams directly from their origin in the visitor's
   * browser. Separate DASH video/audio streams are muxed locally with FFmpeg.wasm.
   * There is intentionally no server-side media proxy or relay fallback.
   */
  public async downloadBrowserMedia(
    streams: BrowserMediaFormat[],
    filename: string,
    onProgress?: (loaded: number, total: number | null, phase: string) => void,
    signal?: AbortSignal,
  ): Promise<void> {
    if (!streams.length || streams.some(stream => !stream.url || !/^https?:\/\//i.test(stream.url))) {
      throw new Error('The scan did not provide valid direct media URLs.');
    }

    const files: { name: string; blob: Blob }[] = [];
    const declaredSizes = streams.map(stream => stream.filesize || stream.filesize_approx || 0);
    const hasCompleteSizeEstimate = declaredSizes.every(size => Number.isFinite(size) && size > 0);
    let totalBytes = hasCompleteSizeEstimate
      ? declaredSizes.reduce((sum, size) => sum + size, 0)
      : 0;
    let loadedBytes = 0;
    for (let index = 0; index < streams.length; index++) {
      if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
      const stream = streams[index];
      onProgress?.(loadedBytes, null, streams.length > 1 ? `Fetching stream ${index + 1}/${streams.length}` : 'Fetching directly from source');
      let response: Response;
      try {
        response = await fetch(stream.url!, {
          method: 'GET',
          mode: 'cors',
          credentials: 'omit',
          cache: 'no-store',
          referrerPolicy: 'no-referrer',
          signal,
        });
      } catch (error) {
        if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
        throw new Error(
          'Direct browser fetch was blocked by the source or its CORS policy. No Render relay was used.',
          { cause: error },
        );
      }
      if (!response.ok) throw new Error(`Source rejected the browser request (HTTP ${response.status}). No Render relay was used.`);
      const length = Number(response.headers.get('Content-Length'));
      const expected = Number.isFinite(length) && length > 0 ? length : null;
      if (expected && !hasCompleteSizeEstimate) totalBytes += expected;
      const reader = response.body?.getReader();
      if (!reader) {
        const blob = await response.blob();
        files.push({ name: `input${index}.${stream.ext || 'bin'}`, blob });
        loadedBytes += blob.size;
        continue;
      }
      const chunks: Uint8Array[] = [];
      try {
        while (true) {
          if (signal?.aborted) {
            await reader.cancel();
            throw new DOMException('Download cancelled', 'AbortError');
          }
          const { done, value } = await reader.read();
          if (done) break;
          chunks.push(value);
          loadedBytes += value.byteLength;
          onProgress?.(loadedBytes, totalBytes || null, 'Fetching directly from source');
        }
      } catch (error) {
        // Release the source connection promptly on network errors and cancellation.
        await reader.cancel().catch(() => undefined);
        throw error;
      } finally {
        reader.releaseLock();
      }
      // Copy streamed chunks into a concrete ArrayBuffer. TypeScript's
      // Uint8Array buffer type may be SharedArrayBuffer-backed, which BlobPart
      // does not accept in this build's DOM typings.
      const mediaBuffer = new ArrayBuffer(chunks.reduce((sum, chunk) => sum + chunk.byteLength, 0));
      const mediaBytes = new Uint8Array(mediaBuffer);
      let mediaOffset = 0;
      for (const chunk of chunks) {
        mediaBytes.set(chunk, mediaOffset);
        mediaOffset += chunk.byteLength;
      }
      const blob = new Blob([mediaBuffer], { type: response.headers.get('Content-Type') || 'application/octet-stream' });
      if (!blob.size) throw new Error('The source returned an empty media stream.');
      files.push({ name: `input${index}.${stream.ext || 'bin'}`, blob });
    }

    if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
    let output = files[0].blob;
    if (files.length > 1) {
      onProgress?.(loadedBytes, totalBytes || null, 'Muxing locally in your browser');
      const [{ FFmpeg }, { toBlobURL }] = await Promise.all([
        import('@ffmpeg/ffmpeg'),
        import('@ffmpeg/util'),
      ]);
      const ffmpeg = new FFmpeg();
      const coreBase = 'https://cdn.jsdelivr.net/npm/@ffmpeg/core@0.12.10/dist/umd';
      let coreURL: string | undefined;
      let wasmURL: string | undefined;
      const abortMux = () => { void ffmpeg.terminate(); };
      signal?.addEventListener('abort', abortMux, { once: true });
      try {
        if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
        coreURL = await toBlobURL(`${coreBase}/ffmpeg-core.js`, 'text/javascript');
        if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
        wasmURL = await toBlobURL(`${coreBase}/ffmpeg-core.wasm`, 'application/wasm');
        await ffmpeg.load({ coreURL, wasmURL });
        if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
        for (const file of files) {
          await ffmpeg.writeFile(file.name, new Uint8Array(await file.blob.arrayBuffer()));
        }
        const outputName = 'output.mkv';
        const exitCode = await ffmpeg.exec([
          '-i', files[0].name, '-i', files[1].name,
          '-map', '0:v:0', '-map', '1:a:0',
          '-c', 'copy', outputName,
        ]);
        if (signal?.aborted) throw new DOMException('Download cancelled', 'AbortError');
        if (exitCode !== 0) throw new Error('Browser-side FFmpeg could not mux these streams.');
        const data = await ffmpeg.readFile(outputName);
        if (typeof data === 'string') throw new Error('Browser-side FFmpeg returned invalid output.');
        output = new Blob([data as Uint8Array<ArrayBuffer>], { type: 'video/x-matroska' });
      } finally {
        signal?.removeEventListener('abort', abortMux);
        ffmpeg.terminate();
        if (coreURL) URL.revokeObjectURL(coreURL);
        if (wasmURL) URL.revokeObjectURL(wasmURL);
      }
    }
    if (!output.size) throw new Error('The browser produced an empty output file.');
    const objectUrl = URL.createObjectURL(output);
    const anchor = document.createElement('a');
    anchor.href = objectUrl;
    anchor.download = filename;
    anchor.style.display = 'none';
    document.body.appendChild(anchor);
    anchor.click();
    anchor.remove();
    window.setTimeout(() => URL.revokeObjectURL(objectUrl), 60_000);
    onProgress?.(output.size, output.size, 'Download ready');
  }

  public getPresets() {
    return this.http.get<{ presets: string[] }>('presets').pipe(
      catchError(() => of({ presets: [] }))
    );
  }

  public retry(id: string) {
    return this.http.post<Status>('retry', { id: id }).pipe(
      catchError(this.handleHTTPError)
    );
  }

  public startById(ids: string[]) {
    return this.http.post<Status>('start', {ids: ids}).pipe(
      catchError(this.handleHTTPError)
    );
  }

  public delById(where: State, ids: string[], deleteFiles?: boolean) {
    const map = this[where];
    if (map) {
      for (const id of ids) {
        const obj = map.get(id);
        if (obj) {
          obj.deleting = true;
        }
      }
    }
    const body: Record<string, unknown> = {where: where, ids: ids};
    if (deleteFiles !== undefined) {
      body['delete_files'] = deleteFiles;
    }
    return this.http.post<Status>('delete', body).pipe(
      catchError((err: HttpErrorResponse) => {
        // Request failed — the rows would otherwise stay disabled forever
        // with no way to retry, since nothing ever clears `deleting`.
        if (map) {
          for (const id of ids) {
            const obj = map.get(id);
            if (obj) {
              obj.deleting = false;
            }
          }
        }
        (where === 'queue' ? this.queueChanged : this.doneChanged).next();
        return this.handleHTTPError(err);
      })
    );
  }

  public startByFilter(where: State, filter: (dl: Download) => boolean) {
    const ids: string[] = [];
    this[where].forEach((dl: Download) => { if (filter(dl)) ids.push(dl.url) });
    return this.startById(ids);
  }

  public cancelAdd() {
    return this.http.post<Status>('cancel-add', {}).pipe(
      catchError(this.handleHTTPError)
    );
  }

  uploadCookies(file: File) {
    const formData = new FormData();
    formData.append('cookies', file);
    return this.http.post<{ status: string; msg?: string }>('upload-cookies', formData).pipe(
      catchError(this.handleHTTPError)
    );
  }

  deleteCookies() {
    return this.http.post<{ status: string; msg?: string }>('delete-cookies', {}).pipe(
      catchError(this.handleHTTPError)
    );
  }

  getCookieStatus() {
    return this.http.get<{ status: string; has_cookies: boolean }>('cookie-status').pipe(
      catchError(this.handleHTTPError)
    );
  }
}
