# Video Downloader

A self-hosted web application for downloading videos and audio to your own computer or server. It uses yt-dlp to retrieve media and FFmpeg to merge separate audio and video streams when needed.

The project is being customised for private, local-network use with a redesigned, mobile-friendly interface.

## Features

- **Wide website support:** Downloads from YouTube and other websites supported by yt-dlp. Available sites can change as yt-dlp is updated.
- **Video and audio:** Download video, audio-only files, subtitles and thumbnails where the source provides them.
- **Quality and formats:** Choose from the formats and resolutions actually offered by the source, including 4K or higher when available.
- **Playlists and channels:** Queue individual videos, playlists or channel content where supported.
- **Audio/video merging:** Uses FFmpeg to combine separate video and audio streams into one file when required.
- **Download queue:** Manage multiple downloads and control how many run at the same time.
- **Download organisation:** Choose a destination folder and configure file-naming templates.
- **Persistent state:** Keep download history, queue information and application state in the configured storage directory.
- **Configuration:** Adjust yt-dlp options and presets for download behaviour.

> Maximum resolution and download availability depend on the source website, the media itself and any access restrictions. A downloader cannot create a resolution that the source does not provide.

## Local installation

The application can be run with Docker.

1. Install Docker Desktop.
2. Create a folder on the computer for downloaded files.
3. Start the application:

```bash
docker run -d \
  --name video-downloader \
  --restart unless-stopped \
  -p 8081:8081 \
  -v ./downloads:/downloads \
  ghcr.io/alexta69/metube
```

4. Open the application on the computer:

```text
http://localhost:8081
```

The example stores downloads in the `downloads` folder beside the command's working directory. Change the volume path to use another storage location.

## Access from a phone

When the computer and phone are connected to the same Wi-Fi network, open the computer's local IP address on the phone:

```text
http://COMPUTER-IP:8081
```

Keep the computer running while downloads are in progress. The downloader runs on the computer; closing the phone browser does not stop an already-running server-side download.

This service is intended for trusted local-network access. Do not expose it directly to the public internet without adding appropriate authentication and network security.

## Important settings

The following application settings can be configured through Docker environment variables:

- `DOWNLOAD_DIR`: Main directory for downloaded files. Default: `/downloads`.
- `TEMP_DIR`: Temporary download directory. Default: `/downloads`.
- `STATE_DIR`: Stores queue, history, subscriptions and application state. Default: `/downloads/.metube`.
- `MAX_CONCURRENT_DOWNLOADS`: Number of downloads allowed to run simultaneously. Default: `3`.
- `DEFAULT_OPTION_PLAYLIST_ITEM_LIMIT`: Default playlist or channel item limit. Default: `0` (no item limit).
- `OUTPUT_TEMPLATE`: Filename template for downloaded videos.
- `YTDL_OPTIONS`: Global yt-dlp options in JSON format.
- `DEFAULT_THEME`: Interface theme: `light`, `dark` or `auto`.

Use persistent host folders for downloads and application state so files and history remain available after a container restart.

## Download notes

- Available resolutions, codecs, formats and audio tracks depend on each source.
- Separate high-quality video and audio streams may need to be merged by FFmpeg.
- Download speed depends on the internet connection and the source server; local hosting does not increase the source's transfer speed.
- Some websites may require updated yt-dlp versions or supported authentication cookies for content you are authorised to access.
- Keep yt-dlp and the application image updated to maintain compatibility with changing websites.

## Project status

The original download engine is being retained while the interface, local configuration and phone experience are customised. Security review and setup testing will be completed before regular use.

## License

This project contains software distributed under the GNU Affero General Public License version 3.0 (AGPL-3.0). See [LICENSE](LICENSE) for the complete license terms and required notices.
