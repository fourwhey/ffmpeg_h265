# FFmpeg H.265 Parallel Encoder

A PowerShell script for high-performance, parallel video transcoding using FFmpeg hardware acceleration (NVENC, AMF, QSV) with software fallback. This script is designed to efficiently convert large video libraries to H.265 (HEVC) format with support for concurrent processing, progress tracking, and media server integration.

## Purpose

This script automates the batch conversion of video files to H.265 format using available GPU hardware encoding. It's particularly useful for:

- **Media Library Optimization**: Reduce storage requirements by converting existing video collections to efficient H.265 encoding
- **Automated Processing**: Integrate with media management systems (Radarr/Sonarr) for seamless library maintenance
- **High-Performance Encoding**: Leverage NVIDIA NVENC, AMD AMF, or Intel QSV for fast, parallel video processing
- **Quality Control**: Maintain video quality while reducing file sizes through configurable quality settings

## Key Features

- **Parallel Processing**: Run up to 4 concurrent encoding jobs (default: 3)
- **Real-time Progress Tracking**: Per-job progress bars showing encoding speed, completion percentage, and ETA
- **Smart Video Analysis**: Automatic detection of video properties (resolution, codec, audio/subtitle streams)
- **Flexible Resizing**: Scale videos to specific resolutions with aspect ratio preservation
- **Media Server Integration**: Automatic refresh of Radarr (movies) and Sonarr (TV shows) after processing
- **Thread-safe Logging**: Detailed logging with job-specific tracking and verbose mode
- **Graceful Cancellation**: Ctrl+C handling with proper cleanup of running processes
- **Faster Test Preflight**: Per-job ffmpeg capability tests now use reduced probe settings (`-analyzeduration 64M -probesize 64M`) and a narrow video-only frame sample (`-map 0:v:0 -an -sn -dn -frames:v 48`) before full encode starts; AV1 inputs run a one-time CUDA decode capability probe per run, and when unsupported the script skips initial CUDA decode test variants and begins from a safer fallback path
- **Incremental Processing**: Skip already-converted files and resume interrupted batches
- **Cross-Run Queue Deduplication**: Uses per-file mutex locks during queue admission so simultaneous script runs do not process the same input file
- **MediaAudit Mode**: Scan video libraries and generate comprehensive MediaAudit reports with HTML visualization

## MediaAudit Mode

The script supports a MediaAudit mode (`-Analyze`) that scans video files, extracts detailed metadata, and generates reports without performing any encoding.

### Features

- **Comprehensive Metadata**: Collects file hashes, timestamps, video/audio/subtitle details, and FFprobe data
- **NDJSON Output**: Appends MediaAudit records to a newline-delimited JSON file for efficient processing
- **HTML Reports**: Generates an interactive MediaAudit dashboard with top-level filters, metric cards, and searchable metadata tables
- **Theme Toggle**: Report defaults to dark theme and allows in-browser dark/light switching
- **Automatic Compaction**: Removes entries for deleted files and maintains current state
- **Parallel Run Prevention**: Uses mutex to prevent concurrent analysis runs on the same directory
- **Hash Strategies**: Supports `size-mtime` change tracking (Analyze default, fastest) or `crc32` content hashing via the script's built-in CRC32 implementation, so it works on current PowerShell 7.5 / .NET runtimes including .NET 8

### File Size Considerations

For large video libraries, the `mediaaudit.ndjson` file can grow significantly (hundreds of MB). The script is designed for efficient streaming processing, but consider:

- **Regular Compaction**: Run `-Compact` periodically to remove entries for deleted files
- **Incremental Updates**: Use size-mtime hashing for fast incremental scans
- **Storage Planning**: Allocate sufficient disk space for metadata storage

### Usage

```powershell
# Basic analysis (default uses size+mtime change tracking for speed)
.\ffmpeg_h265.ps1 -Path "Z:\Movies" -Analyze

# Use CRC32 content hashing (faster than MD5/SHA256, works on .NET 8)
.\ffmpeg_h265.ps1 -Path "Z:\Movies" -Analyze -HashAlgorithm crc32

# Compact existing MediaAudit (remove deleted files)
.\ffmpeg_h265.ps1 -Path "Z:\Movies" -Compact

# Migrate existing NDJSON MediaAudit to SQLite database
.\ffmpeg_h265.ps1 -MigrateToSQLite

# Analyze and open the runtime report via local server helper
.\ffmpeg_h265.ps1 -Path "Z:\Movies" -Analyze -ViewReport

# Open the runtime report without running analyze/encode
.\ffmpeg_h265.ps1 -ViewReport
```

### Output Files

Analysis creates the following files in the resolved log/output directory (`log_path` / `FFENC_LOG_PATH`):

- `mediaaudit.ndjson`: Newline-delimited JSON with one MediaAudit object per line
- `mediaaudit_report.html`: HTML table visualization of library MediaAudit

### Repository Samples

The repository includes sample analysis artifacts that are intended to work standalone when opened locally:

- `mediaaudit_report_sample.html`: sample report entry point that loads `mediaaudit_sample.db` via the local server's db to NDJSON serialization handler
- `mediaaudit_sample.db`: sample SQLite database with the same sanitized data as the NDJSON sample; served as NDJSON by `serve_report.ps1`
- `mediaaudit_report_template.html`: source HTML template used to generate runtime `mediaaudit_report.html`

These sample files are examples only. Runtime Analyze output is still written to your configured output directory (`log_path` / `FFENC_LOG_PATH`).
The runtime `mediaaudit_report.html` is generated output and is intentionally not tracked in this repository.

### Viewing the HTML Report

The report loads its data via a local HTTP server — opening `mediaaudit_report.html` directly via `file://` will not work. The sample report loads from `mediaaudit_sample.db`; `serve_report.ps1` transparently serves `.db` requests as NDJSON by querying SQLite server-side.

Preferred (repo helper script):

`serve_report.ps1` starts a local HTTP server and opens the **sample report** by default (no arguments). Use `-Report runtime` to open the runtime report against your configured output directory instead.

You can also launch the runtime report viewer from the primary script by using `-ViewReport` (standalone, or combined with `-Analyze`). In standalone mode, it does not require `-Path` or config discovery.

```powershell
cd ~/scripts/ffmpeg_h265
# Open sample report (default):
.\serve_report.ps1
# Open runtime report:
.\serve_report.ps1 -Report runtime
# Optional custom port:
# .\serve_report.ps1 -Port 8000 -Report runtime
```

Fallback examples:

```powershell
# Python 3
cd ~/scripts/ffmpeg_h265
python -m http.server 8000
# Open: http://localhost:8000/mediaaudit_report.html
```

```powershell
# Node.js
cd ~/scripts/ffmpeg_h265
npx serve -l 8000
# Open: http://localhost:8000/mediaaudit_report.html
```

### MediaAudit Schema

Each NDJSON entry contains:

```json
{
  "path": "Z:/Movies/Big Buck Bunny (2008)/Big.Buck.Bunny.2008.mkv",
  "size": 734003200,
  "mtime": "2026-03-16T12:00:00Z",
  "ctime": "2026-03-16T12:00:00Z",
  "hash": "size-mtime:734003200:638777184000000000",
  "duration": 596,
  "video": {
    "codec": "h264",
    "bitrate": 8500000,
    "width": 1920,
    "height": 1080,
    "hdr": false
  },
  "audio": [
    { "lang": "eng", "codec": "ogg", "channels": 2 }
  ],
  "subtitles": ["eng"],
  "tags": ["movie", "drama"]
}
```

## Requirements

- **PowerShell 7.5 or newer**
- **FFmpeg/FFprobe**: Installed and reachable via `ffmpeg_path` (directory or full ffmpeg executable path)
- **Hardware Encoder (optional, auto-detected)**: NVIDIA NVENC, AMD AMF, or Intel QSV
- **OS**: Windows, Linux, or macOS with PowerShell 7.5+

## Configuration

There are no built-in defaults for media paths, FFmpeg path, or Arr settings.
Each required value is resolved in this order: matching environment variable, then config file value, then fail.

### Configuration Surface Policy

To keep behavior predictable and avoid drift, the script uses two distinct surfaces:

- **Command parameters**: per-run behavior (what to scan, concurrency, filters, resize, logging switches)
- **Environment/config values**: environment/deployment settings (paths, endpoints, API keys)

For environment/deployment settings, precedence is always:

1. Environment variable
2. Config file value
3. Fail fast for required settings

For `log_path`, precedence is:

1. `-LogPath` parameter (if provided)
2. `FFENC_LOG_PATH` environment variable
3. `log_path` in config
4. Discovery fallback (loaded config directory, then current directory, then script directory)

`-ConfigPath` and `-LogPath` are the configuration-related parameters. `-ConfigPath` only controls where config is loaded from and is not needed for standalone `-ViewReport`.

### Config File (Optional Fallback)

Create a `ffmpeg_h265.config.json` file with your settings. The script searches for this file in:

1. **Explicit path** - Use `-ConfigPath` parameter to specify location
2. **Current directory** - Where you run the script from
3. **Script directory** - Where the `.ps1` file is located

**Example ffmpeg_h265.config.json:**

```json
{
  "ffmpeg_path": "C:\\ffmpeg",
  "log_path": "V:\\Logs\\ffmpeg_h265",
  "processed_path": "V:\\Processed",
  "processing_path": "V:\\ProcessingTemp",
  "media_path": "V:\\Media",
  "movies_subfolder": "Movies",
  "tv_shows_subfolder": "TV Shows",
  "radarr_baseUri": "http://192.168.10.15:7878",
  "radarr_apiKey": "your-radarr-api-key-here",
  "sonarr_baseUri": "http://192.168.10.15:8989",
  "sonarr_apiKey": "your-sonarr-api-key-here",
  "arr_refresh_timeout_seconds": 60
}
```

`movies_subfolder` and `tv_shows_subfolder` are optional. They default to `Movies` and `TV Shows`.
Use them when your library uses different names, for example `films` and `series`.

`arr_refresh_timeout_seconds` controls how long the script waits for Radarr/Sonarr refresh operations to complete (default: 15 seconds). Increase this value if you have large libraries that take longer to refresh.

**Setup:**

Config file setup is optional. The default/primary configuration source is environment variables.

1. (Optional) Copy `ffmpeg_h265.config.example.json` to `ffmpeg_h265.config.json` in your folder
2. (Optional) Edit the file with your actual API keys and paths
3. Set environment variables for primary config values (see mapping below; `log_path` is optional)
4. Run the script normally; if any value is missing from env vars, the script falls back to config file discovery

Note: `*.config.example.json` files are templates. The script does not auto-load them. To use file-based config discovery, create a runtime file named `ffmpeg_h265.config.json` (copy/rename the example), or rely on environment variables.

### Environment Variable Fallback (No Defaults)

Environment variables are checked first for every required value.
You can keep values in config as fallback where env vars are not set.
If both are missing/empty, the script fails fast (except `log_path`, which has discovery-based fallback).

Mapping:

- `ffmpeg_path` → `FFENC_FFMPEG_PATH`
- `log_path` (optional) → `FFENC_LOG_PATH`
- `processed_path` → `FFENC_PROCESSED_PATH`
- `processing_path` → `FFENC_PROCESSING_PATH`
- `media_path` → `FFENC_MEDIA_PATH`
- `movies_subfolder` (optional) → `FFENC_MOVIES_SUBFOLDER`
- `tv_shows_subfolder` (optional) → `FFENC_TV_SHOWS_SUBFOLDER`
- `radarr_baseUri` → `RADARR_BASE_URI`
- `radarr_apiKey` → `RADARR_API_KEY`
- `sonarr_baseUri` → `SONARR_BASE_URI`
- `sonarr_apiKey` → `SONARR_API_KEY`
- `arr_refresh_timeout_seconds` (optional) → `FFENC_ARR_REFRESH_TIMEOUT_SECONDS`
- `-ConfigPath` parameter (optional) → `FFENC_CONFIGPATH`

### ConfigPath Parameter

Explicitly specify where to load ffmpeg_h265.config.json from:

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Videos" -ConfigPath "D:\Configs"
```

This overrides automatic discovery and only looks in the specified directory.

Standalone `-ViewReport` does not load the encoder/analyze configuration path at all, so `-ConfigPath` and `FFENC_CONFIGPATH` are ignored in that mode.

Alternatively, set the `FFENC_CONFIGPATH` environment variable to avoid passing the parameter each time:

```powershell
$env:FFENC_CONFIGPATH = "D:\Configs"
.\ffmpeg_h265.ps1 -Path "V:\Videos"
```

The `-ConfigPath` parameter takes precedence over the environment variable if both are set.

## Usage

### Basic Usage

Convert all video files in a directory using default settings. The `-Path` parameter accepts the full path to your media directory:

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Media\TV Shows"
```

The script automatically detects whether to refresh Radarr (Movies) or Sonarr (TV Shows) based on the path structure.

### Common Examples

#### Example 1: Convert with Custom Quality and Parallel Jobs

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Media\Movies" -MaxParallelJobs 4 -CQPRateControl 26
```

Converts movies with 4 parallel jobs and CQP quality level 26 (lower = higher quality).

#### Example 2: Resize Videos to 1080p

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Videos" -ResizeResolution "1920:1080" -RetainAspect -CanScaleDown
```

Resizes videos to 1080p, maintaining aspect ratio, only if the source is larger than 1080p.

#### Example 3: Force Conversion with Bitrate Control

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Media\TV Shows" -BitrateControl "6M" -ForceConvert -MaxParallelJobs 2
```

Forces re-encoding using 6 Mbps bitrate limit, even if files are already H.265 encoded.

#### Example 4: Enable Logging and Verbose Output

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Videos" -LogEnabled -LogVerbose -ShowOutputCmd
```

Enables detailed logging with verbose output and displays FFmpeg commands being executed.

#### Example 5: Process Only Recent Files

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Media\Movies" -LastRunDate (Get-Date).AddDays(-7)
```

Only processes files modified in the last 7 days.

#### Example 6: Custom Filtering and Sorting

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Videos" `
    -UserFilter { $_.Length -gt 500MB } `
    -SortExpression @{ e = 'Length'; Descending = $true }
```

Processes only files larger than 500MB, starting with the largest files first.

#### Example 7: Skip Post-Processing

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Videos" -SkipMoveOnCompletion -SkipArrRefresh
```

Converts videos but skips moving files to the processed folder and skips Radarr/Sonarr refresh.

#### Example 8: Quality Comparison with Resize

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Test" `
    -ResizeResolution "1280:720" `
    -ForceResize `
    -RetainAspect `
    -CQPRateControl 28 `
    -MaxParallelJobs 1 `
    -ShowOutputCmd
```

Single-threaded conversion with forced 720p resize for quality testing, showing the exact FFmpeg commands.

#### Example 9: Using ConfigPath for Explicit Config Location

```powershell
.\ffmpeg_h265.ps1 -Path "V:\Media\TV Shows" `
    -ConfigPath "D:\Configs"
```

Explicitly specify config file location (overrides auto-discovery search). The script loads `ffmpeg_h265.config.json` from the specified directory.

#### Example 10: ConfigPath with Environment Variables

```powershell
$env:FFMPEG_PATH = "V:\ffmpeg"
$env:FFMPEG_LOG_PATH = "V:\Logs"
$env:FFMPEG_PROCESSED_PATH = "V:\Processed"
$env:FFMPEG_PROCESSING_PATH = "V:\ProcessingTemp"
$env:FFMPEG_MEDIA_PATH = "V:\Media"

.\ffmpeg_h265.ps1 -Path "V:\Media\Movies" -ConfigPath "D:\Configs" -MaxParallelJobs 4
```

Use environment variables as primary config (checked first), with ConfigPath as fallback for any config file values. This is ideal for containerized/cloud deployments where env vars are preferred.

## Parameters

### Required Parameters

| Parameter | Type | Description |
|-----------|------|-------------|
| `-Path` | string | Required for encode and `-Analyze` runs; optional for `-Compact` and standalone `-ViewReport` |

### Optional Parameters

| Parameter | Type | Default | Description |
|-----------|------|---------|-------------|
| `-MaxParallelJobs` | int | 3 | Maximum number of concurrent encoding jobs (1-4). Values above 4 are clamped to 4. |
| `-ShowOutputCmd` | switch | false | Display FFmpeg commands being executed |
| `-NoProgress` | switch | false | Disable progress bars |
| `-ResizeResolution` | string | "" | Target resolution (e.g., "1920:1080") |
| `-ForceResize` | switch | false | Force resize even if already at target resolution |
| `-RetainAspect` | switch | false | Maintain aspect ratio when resizing |
| `-CanScaleUp` | switch | false | Allow upscaling videos |
| `-CanScaleDown` | switch | false | Allow downscaling videos |
| `-CQPRateControl` | string | "28" | Constant Quality (CQP) value (lower = higher quality, 18-32 typical) |
| `-BitrateControl` | string | "" | Target bitrate (e.g., "6M" for 6 Mbps) instead of CQP |
| `-ForceConvert` | switch | false | Re-encode files already in H.265 format |
| `-CanReprocess` | switch | false | Allow reprocessing of previously completed files |
| `-SkipMoveOnCompletion` | switch | false | Don't move files to processed folder after conversion |
| `-SkipArrRefresh` | switch | false | Skip Radarr/Sonarr refresh after completion |
| `-LogEnabled` | switch | false | Enable file logging |
| `-LogVerbose` | switch | false | Enable verbose logging |
| `-ExitOnError` | switch | false | Stop all processing if any job fails |
| `-SortExpression` | hashtable | Name, Ascending | Sort order for processing files |
| `-UserFilter` | scriptblock | All files | Custom filter for selecting files |
| `-AudioLang` | string[] | @("eng","jpn") | ISO 639-2 audio language codes to keep; supports one or many values |
| `-SubLang` | string[] | @("eng") | ISO 639-2 subtitle language codes to keep; supports one or many values |
| `-UnmappableSubtitleAction` | string | Recover | How to handle subtitle streams with an unidentifiable codec: `Recover` or `Exclude` |
| `-LastRunDate` | datetime | - | Only process files modified after this date |
| `-SkipFileLock` | switch | false | Skip file lock check (process files even if in use) |
| `-Analyze` | switch | false | Analyze metadata and generate report files without encoding |
| `-Compact` | switch | false | Compact existing metadata report data (remove deleted files) |
| `-MigrateToSQLite` | switch | false | Migrate existing NDJSON metadata to SQLite database format |
| `-HashAlgorithm` | string | "size-mtime" | Analyze hash strategy: `size-mtime` (fastest, default) or `crc32` using the script's built-in CRC32 implementation |
| `-ViewReport` | switch | false | Launch report viewer helper (`serve_report.ps1 -Report runtime`) and open the runtime report; when used alone it does not require `-Path` or config loading |
| `-ConfigPath` | string | "" | Directory containing ffmpeg_h265.config.json (overrides auto-discovery for encode/analyze/compact modes) |
| `-LogPath` | string | "" | Log output path override for the current run (accepts directory or full log file path; takes precedence over `FFENC_LOG_PATH` and config `log_path`) |
| `-Encoder` | string | "auto" | Encoder profile: `auto`, `nvenc`, `amf`, `qsv`, `software` |

When `-Encoder auto` is used (default), the script detects available HEVC encoders from ffmpeg and picks one automatically. Set `-Encoder` to a specific value to bypass detection.

### Audio and Subtitle Language Behavior

Both `-AudioLang` and `-SubLang` accept one or more [ISO 639-2](https://en.wikipedia.org/wiki/List_of_ISO_639-2_codes) three-letter language codes. Current defaults: `-AudioLang @("eng","jpn")` and `-SubLang @("eng")`.

String and array forms are both acceptable for `-AudioLang` and `-SubLang`.
Examples: `-AudioLang eng`, `-AudioLang @("eng","jpn")`, `-SubLang eng`, `-SubLang @("eng")`.

Special values are supported in either singular or array form.

| Value | Outcome |
|---|---|
| `eng` (or any single language code) | Only streams tagged with that language are kept. If no matching streams exist in the file, **all** streams of that type are kept as a fallback. |
| `@("eng","jpn")` | Streams matching any listed language are kept. Languages are applied in the order provided. If no matching streams exist, **all** streams of that type are kept as a fallback. |
| `all` | All streams of that type are kept regardless of language tag. |
| `nomap` or `none` | No streams of that type are mapped — the track is completely excluded from the output. |

If the source file contains no audio or subtitle streams at all, the map is made optional so ffmpeg does not error out.

### Unmappable Subtitle Streams

Some files carry subtitle tracks whose codec ffmpeg cannot identify. The most common real-world case is a matroska track written with the **non-standard CodecID `S_TEXT/WEBVTT`** — the Matroska spec defines WebVTT as `D_WEBVTT/SUBTITLES`, so ffmpeg's demuxer table does not recognize it and reports:

```
[matroska,webm] Unknown/unsupported AVCodecID S_TEXT/WEBVTT.
[matroska,webm] Could not find codec parameters for stream 2 (Subtitle: none): unknown codec
```

ffprobe then reports the stream with **no `codec_name`**. Copying such a stream makes the matroska muxer fail while writing the output header with `Subtitle codec none (0) is not supported`, aborting the entire encode with exit code `-40` (`Function not implemented`) — even though the video and audio are perfectly fine.

These streams still contain ordinary subtitle text, so the script recovers them rather than discarding them. Behavior is controlled by `-UnmappableSubtitleAction`:

| Value | Outcome |
|---|---|
| `Recover` (default) | Forces the `subrip` decoder on the affected **input** stream (`-c:s:<ordinal> subrip`) so ffmpeg can parse it. The subtitles are preserved in the output as `subrip` with all cues and timings intact. |
| `Exclude` | Drops the affected streams using explicit negative maps (`-map -0:<index>`) appended after the positive selector. Use this if a recovered track decodes to garbage. |

In both modes a warning naming each affected stream is written to the console and the log:

- `Recovering 1 subtitle stream(s) with an unidentified codec by forcing the 'subrip' decoder: #2 (eng)`
- `Excluding 1 subtitle stream(s) with an unidentified codec that cannot be stream-copied: #2 (eng)`

Notes:

- The decoder override is applied **per stream** by subtitle ordinal, so correctly identified subtitle tracks in the same file are never affected
- In `Exclude` mode, `-disposition:s:N` indices are computed over the kept streams only
- Video and audio streams are never affected by either mode

### Default Stream Selection

When audio/subtitle streams are mapped, the script explicitly sets a default output audio stream and default output subtitle stream via ffmpeg disposition flags.

- Default is selected from the mapped output streams (in mapped order)
- The script prefers non-commentary/non-descriptive tracks for default when possible
- If all mapped tracks look like commentary/descriptive variants, it still sets a deterministic default
- If no streams of that type are mapped, no default disposition is set for that type

## Quality Settings Guide

### CQP (Constant Quality) Values

- **18-22**: Very high quality, larger files (nearly lossless)
- **23-26**: High quality, good balance (recommended for archival)
- **27-28**: Good quality, smaller files (recommended default)
- **29-32**: Acceptable quality, significant compression

### Bitrate Recommendations

- **4K (2160p)**: 20-35 Mbps
- **1080p**: 6-12 Mbps
- **720p**: 3-6 Mbps
- **480p**: 1-3 Mbps

## Output Organization

The script uses configurable paths for file organization (customize via ffmpeg_h265.config.json):

**Example paths (in config):**
- **Processing Temp**: `V:\ProcessingTemp`
- **Processed**: `V:\Processed`
- **Media Root**: `V:\Media`
  - TV Shows: `V:\Media\TV Shows`
  - Movies: `V:\Media\Movies`

See the **Configuration** section above for how to customize these paths.

## Logging

When `-LogEnabled` is specified, logs are created in the configured log directory:

Logs are written using this precedence: `-LogPath` parameter, then `FFENC_LOG_PATH`, then config `log_path`.
If none are provided, the script uses discovery fallback (loaded config directory, then current directory, then script directory).

- **Main Log Format**: `ffmpeg_h265_YYYYMMDDHHMMSSFFFF_{PID}.log`
- **Per-Job Progress Log Format**: `ffmpeg_h265_progress_job{JobId}_YYYYMMDDHHMMSS_{PID}.log` (when `-LogVerbose` is enabled)
- **Auto-cleanup**: Logs not written to for 24 hours, or for 1 hour if smaller than 2KB, are automatically removed. Logs from other PowerShell sessions that are still open are kept for up to 7 days after the last write
- **Thread-safe**: Mutex-protected logging for parallel operations
- **Failure diagnostics**: Failed encodes and preflight attempts record the failed command and every nonblank stderr line in the main log with `-LogEnabled`; `-LogVerbose` and `-ShowOutputCmd` are not required. Console failure messages include the last eight nonblank stderr lines, rather than only the first (which may be informational). Exhausted preflight failures retain the exit code and diagnostic tail.
- **Final failure summary**: After progress bars close, each failed item is listed again with `ErrorDetails`, followed by the main log location when file logging is enabled. The script does not pause or keep an externally launched console open.

When encoding jobs are queued, the script also acquires a per-file cross-process mutex and writes lock metadata in the processing directory (including owning `PID`, process start time, and script identity). These queue locks are released and metadata files are removed on normal completion, cancellation/abort, and PowerShell engine exit handling. On the next startup, stale queue lock metadata files left by previously terminated processes are cleaned up automatically by validating whether the recorded script process is still active.

## Media Server Integration

The script integrates with Radarr and Sonarr for automatic library updates. Configure the base URLs and API keys in your `ffmpeg_h265.config.json`:

**Example configuration:**
- **Radarr**: `http://192.168.10.15:7878`
- **Sonarr**: `http://192.168.10.15:8989`

**Automatic Media Type Detection:**
The script automatically determines whether to refresh Radarr (Movies) or Sonarr (TV Shows) based on where each file is located:
- Files under `media_path\<movies_subfolder>` trigger Radarr refresh
- Files under `media_path\<tv_shows_subfolder>` trigger Sonarr refresh

**Refresh Timing and Deduplication:**
- Refresh targets are queued during file finalization and deduplicated by type + base URL + title
- The script dispatches Arr refresh requests once at end-of-run (after all file finalization completes)
- This avoids duplicate refresh calls for the same title during large batches while ensuring final library state is refreshed

This allows processing of mixed content. For example, `-Path "V:\Media"` will process both Movies and TV Shows subdirectories, with each file refreshed in the appropriate system based on its actual location.

After processing, the script triggers a refresh scan to update the media server database using the configured base URLs and API keys.

## Troubleshooting

### Script requires PowerShell 7.5 or newer

Upgrade to PowerShell 7.5+: Download from [PowerShell GitHub Releases](https://github.com/PowerShell/PowerShell/releases)

### Hardware encoding fails

- Run with `-LogEnabled` and inspect the full `ffmpeg stderr:` entries for the failed job in the main log. A line such as `ffmpeg stats and -progress period set to 0.25.` is informational, not the reason for failure.
- If the console closes too quickly, run the script from an existing PowerShell window. Use `-NoProgress` to avoid progress-bar redraws while diagnosing failures.
- Verify FFmpeg build includes your target encoder support: `ffmpeg -encoders | Select-String "hevc_nvenc|hevc_amf|hevc_qsv"`
- Verify available hardware acceleration backends on this OS: `ffmpeg -hwaccels` (for example `cuda`, `qsv`, `vaapi`, `d3d11va`, `dxva2`, `vulkan`)
- Force a specific backend when needed: `-Encoder nvenc`, `-Encoder amf`, `-Encoder qsv`, or `-Encoder software`
- Update GPU drivers to latest version

### Encode fails with exit code -40

- Exit code `-40` is `AVERROR(ENOSYS)` ("Function not implemented") and is usually raised by the muxer while writing the output header, not by the encoder.
- The most common cause is a subtitle track with an unidentifiable codec (typically the non-standard `S_TEXT/WEBVTT` matroska CodecID), which cannot be stream-copied. The script now recovers those streams automatically — look for a `Recovering N subtitle stream(s) with an unidentified codec` warning in the log. See [Unmappable Subtitle Streams](#unmappable-subtitle-streams).
- If a recovered subtitle track looks like garbage in the output, re-run with `-UnmappableSubtitleAction Exclude` to drop it instead.
- If neither warning appears, run with `-LogEnabled` and inspect the `ffmpeg stderr:` entries; a line such as `Could not write header (incorrect codec parameters ?)` identifies the offending output stream.

### Progress bars not displaying

- Run in PowerShell console (not PowerShell ISE)
- Use `-NoProgress` switch to disable progress bars and use text output instead
- When output is redirected (scheduled tasks, CI, `> file.log`), the console buffer width is unavailable; the script falls back to the host buffer size and then to a width of 120 instead of failing

### Out of memory errors

- Reduce `-MaxParallelJobs` value
- Ensure sufficient disk space in `ProcessingTemp` directory

### Files not being processed

- Check `-UserFilter` scriptblock isn't excluding files
- Verify `-LastRunDate` isn't filtering out files
- Use `-LogVerbose` to see detailed filtering decisions

## Advanced Customization

All configurable settings are set via `ffmpeg_h265.config.json`. See the **Configuration** section above for details.

**Example ffmpeg_h265.config.json with all settings:**

```json
{
  "ffmpeg_path": "C:\\ffmpeg",
  "processed_path": "V:\\Processed",
  "processing_path": "V:\\ProcessingTemp",
  "media_path": "V:\\Media",
  "radarr_baseUri": "http://192.168.10.15:7878",
  "radarr_apiKey": "your-radarr-api-key",
  "sonarr_baseUri": "http://192.168.10.15:8989",
  "sonarr_apiKey": "your-sonarr-api-key"
}
```

## Performance Tips

1. **Optimal Parallel Jobs**: Start with 3 jobs; monitor GPU usage and adjust accordingly
2. **GPU Limits**: Concurrent session limits depend on your backend and GPU model (NVENC/AMF/QSV)
3. **Storage**: Use SSD for temp directory for better I/O performance
4. **Network Shares**: Avoid encoding over network; copy files locally first
5. **Priority**: Consider lowering process priority if using PC during encoding

## License

This script is provided as-is for personal and educational use.

## Version History

- Initial release: Parallel FFmpeg NVENC H.265 encoding with progress tracking and media server integration
