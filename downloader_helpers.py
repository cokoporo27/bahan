import asyncio
import os
import re
import shutil
from functools import partial
from http.cookiejar import MozillaCookieJar
from types import SimpleNamespace
from typing import List, Optional
from urllib.parse import parse_qs, urlencode, urlparse, urlunparse

import aiofiles
import httpx
import yaml
from bs4 import BeautifulSoup
from faker import Faker

import yt_dlp
from yt_dlp import YoutubeDL

from src.logs import logger

# Path cookie seragam di seluruh project
COOKIES_FILE = "src/assets/cookies.txt"


def _is_youtube_url_value(url: str) -> bool:
    domain = urlparse(url).netloc.lower()
    return domain in (
        "www.youtube.com",
        "youtube.com",
        "youtu.be",
        "m.youtube.com",
        "ymusicapp.com",
    )


def _extract_youtube_video_id(value: str) -> str | None:
    if not isinstance(value, str) or not value:
        return None

    value = value.strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", value):
        return value

    parsed = urlparse(value)
    domain = parsed.netloc.lower()
    if domain == "youtu.be":
        candidate = parsed.path.strip("/").split("/")[0]
        return candidate if re.fullmatch(r"[A-Za-z0-9_-]{11}", candidate or "") else None
    if domain in ("www.youtube.com", "youtube.com", "m.youtube.com", "ymusicapp.com"):
        query_id = parse_qs(parsed.query).get("v", [None])[0]
        if re.fullmatch(r"[A-Za-z0-9_-]{11}", query_id or ""):
            return query_id
        parts = [part for part in parsed.path.split("/") if part]
        for marker in ("shorts", "embed", "live"):
            if marker in parts:
                index = parts.index(marker) + 1
                if index < len(parts) and re.fullmatch(r"[A-Za-z0-9_-]{11}", parts[index]):
                    return parts[index]
    return None


def _youtube_watch_url(video_id: str | None) -> str | None:
    if video_id and re.fullmatch(r"[A-Za-z0-9_-]{11}", str(video_id).strip()):
        return f"https://www.youtube.com/watch?v={str(video_id).strip()}"
    return None

def _sanitize_youtube_url(url: str) -> str:
    if not url:
        return ""

    parsed = urlparse(url)
    query = parse_qs(parsed.query)
    for param in ("list", "index", "start_radio", "pp"):
        query.pop(param, None)
    return urlunparse(parsed._replace(query=urlencode(query, doseq=True)))


def _apply_ytdlp_cookiefile(opts: dict, cookies_file_path: str) -> bool:
    """Validate and attach a cookies.txt file to yt-dlp options."""
    if not cookies_file_path or not os.path.exists(cookies_file_path):
        logger.warning(
            f"File cookies tidak ditemukan: {cookies_file_path}. "
            "YouTube mungkin memblokir request sebagai bot."
        )
        return False

    if os.path.getsize(cookies_file_path) == 0:
        logger.warning(
            f"File cookies kosong/tidak valid: {cookies_file_path}. "
            "Export ulang cookies YouTube dalam format Netscape cookies.txt."
        )
        return False

    try:
        cookie_jar = MozillaCookieJar(cookies_file_path)
        cookie_jar.load(ignore_discard=True, ignore_expires=True)
    except Exception as exc:
        logger.warning(
            f"File cookies tidak valid dan tidak dipakai: {cookies_file_path}. "
            f"Export ulang cookies YouTube dalam format Netscape cookies.txt. Error: {exc}"
        )
        return False

    cookie_count = len(cookie_jar)
    youtube_cookie_count = sum(
        1
        for cookie in cookie_jar
        if "youtube" in cookie.domain.lower() or "google" in cookie.domain.lower()
    )

    if cookie_count == 0:
        logger.warning(
            f"File cookies tidak berisi cookie yang bisa dibaca: {cookies_file_path}. "
            "Export ulang cookies YouTube dalam format Netscape cookies.txt."
        )
        return False

    if youtube_cookie_count == 0:
        logger.warning(
            f"File cookies terbaca ({cookie_count} cookie), tapi tidak ada cookie YouTube/Google: "
            f"{cookies_file_path}. Login YouTube mungkin tetap gagal."
        )
    else:
        logger.info(
            f"Menggunakan cookies: {cookies_file_path} "
            f"({youtube_cookie_count}/{cookie_count} cookie YouTube/Google)"
        )

    opts["cookiefile"] = cookies_file_path
    return True


def _score_youtube_format(fmt: dict, *, audio_only: bool = False) -> tuple:
    protocol = fmt.get("protocol") or ""
    ext = fmt.get("ext") or ""
    vcodec = fmt.get("vcodec") or ""
    acodec = fmt.get("acodec") or ""
    height = fmt.get("height") or fmt.get("quality") or 0
    bitrate = fmt.get("tbr") or fmt.get("vbr") or fmt.get("abr") or 0
    filesize = fmt.get("filesize") or 0

    if audio_only:
        return (
            protocol.startswith("http") if protocol else True,
            "dash" not in protocol,
            ext in ("m4a", "mp4", "webm"),
            acodec.startswith(("mp4a", "opus")),
            bitrate,
            filesize,
        )

    return (
        protocol.startswith("http") if protocol else True,
        "dash" not in protocol,
        height <= 720,
        min(height, 720),
        vcodec.startswith(("avc1", "h264")),
        ext in ("mp4", "webm"),
        bitrate,
        filesize,
    )


def _pick_audio_url_from_formats(info: dict) -> str:
    formats = [fmt for fmt in (info.get("formats") or []) if fmt.get("url")]
    audio_formats = [
        fmt
        for fmt in formats
        if fmt.get("acodec") not in (None, "none")
        and fmt.get("vcodec") in (None, "none")
    ]
    if audio_formats:
        return max(
            audio_formats, key=lambda fmt: _score_youtube_format(fmt, audio_only=True)
        )["url"]

    playable_formats = [
        fmt for fmt in formats if fmt.get("acodec") not in (None, "none")
    ]
    if playable_formats:
        return max(
            playable_formats, key=lambda fmt: _score_youtube_format(fmt, audio_only=True)
        )["url"]

    if info.get("url"):
        return info["url"]

    raise yt_dlp.utils.DownloadError(
        "yt-dlp tidak menemukan URL audio yang bisa diputar"
    )


def _pick_video_urls_from_formats(info: dict) -> tuple:
    formats = info.get("formats") or []
    video_formats = []
    audio_formats = []
    combined_formats = []

    for fmt in formats:
        if not fmt.get("url"):
            continue

        has_video = fmt.get("vcodec") not in (None, "none")
        has_audio = fmt.get("acodec") not in (None, "none")
        if has_video and has_audio:
            combined_formats.append(fmt)
        elif has_video:
            video_formats.append(fmt)
        elif has_audio:
            audio_formats.append(fmt)

    if video_formats:
        under_720 = [fmt for fmt in video_formats if (fmt.get("height") or 0) <= 720]
        video = max(under_720 or video_formats, key=_score_youtube_format)
        audio = (
            max(
                audio_formats,
                key=lambda fmt: _score_youtube_format(fmt, audio_only=True),
            )
            if audio_formats
            else None
        )
        return audio.get("url") if audio else None, video["url"]

    if combined_formats:
        under_720 = [fmt for fmt in combined_formats if (fmt.get("height") or 0) <= 720]
        return None, max(
            under_720 or combined_formats, key=_score_youtube_format
        )["url"]

    if info.get("url"):
        return None, info["url"]

    raise yt_dlp.utils.DownloadError(
        "yt-dlp tidak menemukan URL stream yang bisa diputar"
    )


def _ydl_youtube_stream_url(
    url: str, is_video: bool, cookies_file_path: str = COOKIES_FILE
) -> tuple:
    opts = {
        "quiet": True,
        "no_warnings": True,
        "nocheckcertificate": True,
        "noplaylist": True,
        "proxy": "",
        "remote_components": ["ejs:github"],
        "extractor_args": {
            "youtube": {
                "player_client": ["default", "ios", "android", "web"],
            },
            "youtubetab": {"skip": ["authcheck"]},
        },
    }

    _apply_ytdlp_cookiefile(opts, cookies_file_path)

    _apply_deno_runtime(opts)

    opts["format"] = "best" if is_video else "bestaudio/best"

    try:
        with YoutubeDL(opts) as ydl:
            info = ydl.extract_info(url, download=False)
    except yt_dlp.utils.DownloadError as exc:
        logger.warning(
            f"[yt-dlp] Extract with format={opts['format']} failed, "
            f"retrying without a forced format: {exc}"
        )
        raw_opts = {**opts, "format": None, "ignore_no_formats_error": True}
        with YoutubeDL(raw_opts) as ydl:
            info = ydl.extract_info(url, download=False)

    if not is_video:
        requested = info.get("requested_formats") or []
        if requested:
            requested_info = {**info, "formats": requested}
            return _pick_audio_url_from_formats(requested_info), None
        return _pick_audio_url_from_formats(info), None

    requested = info.get("requested_formats")
    if requested:
        video_url = None
        audio_url = None
        for fmt in requested:
            if video_url is None and fmt.get("vcodec") not in (None, "none"):
                video_url = fmt["url"]
            elif audio_url is None and fmt.get("acodec") not in (None, "none"):
                audio_url = fmt["url"]
        if video_url is None:
            video_url = requested[0]["url"]
        return audio_url, video_url

    return _pick_video_urls_from_formats(info)


def resolve_youtube_stream_url(
    url: str,
    is_video: bool,
    cookies_file_path: str = COOKIES_FILE,
) -> tuple:
    return _ydl_youtube_stream_url(url, is_video, cookies_file_path)


def resolve_youtube_download_url(
    url: str,
    audio_only: bool,
    cookies_file_path: str = COOKIES_FILE,
) -> str:
    audio_url, video_url = resolve_youtube_stream_url(
        url, not audio_only, cookies_file_path
    )
    return audio_url if audio_only else (video_url or audio_url)


def _youtube_format_retry_opts(base_opts: dict) -> list[dict]:
    """Build safer yt-dlp option variants for changing YouTube responses."""
    variants = []

    default_opts = dict(base_opts)
    default_opts.pop("extractor_args", None)
    variants.append(default_opts)

    web_opts = dict(base_opts)
    web_opts["extractor_args"] = {
        "youtube": {"player_client": ["default", "web", "ios"]},
        "youtubetab": {"skip": ["authcheck"]},
    }
    variants.append(web_opts)

    return variants


def _recursive_ns_to_dict(obj):
    if isinstance(obj, SimpleNamespace):
        return {k: _recursive_ns_to_dict(v) for k, v in vars(obj).items()}
    elif isinstance(obj, list):
        return [_recursive_ns_to_dict(i) for i in obj]
    return obj


def ensure_deno() -> None:
    """Pastikan Deno tersedia sebagai JS runtime untuk yt-dlp."""
    if not shutil.which("deno"):
        raise RuntimeError(
            "Missing JS runtime: yt-dlp requires Deno >= 2.0.0 untuk menghindari bot detection. "
            "Install dengan: curl -fsSL https://deno.land/install.sh | sh"
        )


def _apply_deno_runtime(opts: dict) -> None:
    """Enable Deno as yt-dlp's JavaScript runtime when it is installed."""
    try:
        ensure_deno()
    except RuntimeError as exc:
        logger.warning(f"Deno tidak ditemukan: {exc}")
        return

    opts["js_runtimes"] = {"deno": {}}


class YamlHandler:
    def __init__(self):
        super().__init__()

    def loadAndConvert(self, filePath):
        try:
            with open(filePath, "r", encoding="utf-8") as file:
                rawData = yaml.safe_load(file)
                return self._convertToNamespace(rawData)
        except FileNotFoundError:
            logger.error(f"File '{filePath}' tidak ditemukan.", exc_info=True)
        except yaml.YAMLError as e:
            logger.error(f"Kesalahan saat memproses file YAML: {e}", exc_info=True)
        return None

    def _convertToNamespace(self, data):
        if isinstance(data, dict):
            string_keyed_dict = {
                str(k): self._convertToNamespace(v) for k, v in data.items()
            }
            return SimpleNamespace(**string_keyed_dict)
        elif isinstance(data, list):
            return [self._convertToNamespace(item) for item in data]
        else:
            return data


class MediaDownloader:
    def __init__(
        self,
        cookies_file_path: str = COOKIES_FILE,
        download_path: str = "src/downloads",
        proxy: Optional[str] = None,
        speed_limit: Optional[int] = None,
        max_parallel: int = 3,
    ):
        self.download_path = download_path
        self.cookies_file_path = cookies_file_path
        self.proxy = proxy
        self.speed_limit = speed_limit
        self.semaphore = asyncio.Semaphore(max_parallel)
        self._youtube_inflight = {}
        self._youtube_inflight_lock = asyncio.Lock()

        os.makedirs(self.download_path, exist_ok=True)

        self.convert = YamlHandler()
        self.fake = Faker("id_ID")

    def _sanitize_filename(self, name: str) -> str:
        name = re.sub(r'[\\/*?:"<>|]', "", name)
        return name.strip()

    def _is_supported_social(self, url: str) -> bool:
        domain = urlparse(url).netloc.lower()
        return domain in (
            "www.instagram.com",
            "instagram.com",
            "instagr.am",
            "twitter.com",
            "www.twitter.com",
            "x.com",
            "www.x.com",
            "www.tiktok.com",
            "tiktok.com",
            "vt.tiktok.com",
        )

    def _is_youtube_url(self, url: str) -> bool:
        return _is_youtube_url_value(url)

    def _youtube_download_key(self, url: str, audio_only: bool) -> str:
        parsed = urlparse(url)
        query = parse_qs(parsed.query)
        video_id = (query.get("v") or [""])[0]
        if not video_id:
            video_id = parsed.path.strip("/").split("/")[-1]
        return f"{'audio' if audio_only else 'video'}:{video_id or url}"

    def _build_base_opts(self, progress_callback, loop):
        # State kumulatif lintas-stream: yt-dlp mengunduh video & audio sebagai
        # file terpisah (masing-masing 0->100%). Kita jumlahkan byte semua stream
        # agar progress bar bergerak monoton, bukan reset 0 di tiap stream.
        progress_state = {"downloaded": {}, "total": {}}

        def _emit(current, total):
            if progress_callback and total:
                asyncio.run_coroutine_threadsafe(
                    progress_callback(current, total),
                    loop,
                )

        def _stream_key(d):
            info = d.get("info_dict") or {}
            return (
                d.get("filename")
                or info.get("_filename")
                or info.get("format_id")
                or "file"
            )

        def _hook(d):
            if not progress_callback:
                return

            status = d.get("status")
            if status == "downloading":
                key = _stream_key(d)
                total = d.get("total_bytes") or d.get("total_bytes_estimate") or 0
                downloaded = d.get("downloaded_bytes") or 0
                progress_state["downloaded"][key] = downloaded
                if total:
                    progress_state["total"][key] = total
                current_sum = sum(progress_state["downloaded"].values())
                total_sum = sum(progress_state["total"].values())
                _emit(current_sum, total_sum)
            elif status == "finished":
                # Stream selesai: kunci byte-nya ke nilai total agar mencapai 100%
                key = _stream_key(d)
                final_bytes = (
                    d.get("total_bytes")
                    or d.get("downloaded_bytes")
                    or progress_state["total"].get(key)
                    or progress_state["downloaded"].get(key)
                    or 0
                )
                if final_bytes:
                    progress_state["downloaded"][key] = final_bytes
                    progress_state["total"][key] = final_bytes
                current_sum = sum(progress_state["downloaded"].values())
                total_sum = sum(progress_state["total"].values())
                _emit(current_sum, total_sum)

        opts = {
            "outtmpl": os.path.join(
                self.download_path,
                "%(title).50s_%(id).40s.%(ext)s",
            ),
            "restrictfilenames": True,
            "quiet": True,
            "no_warnings": True,
            "geo_bypass": True,
            "nocheckcertificate": True,
            "noplaylist": True,
            "continuedl": True,
            "remote_components": ["ejs:github"],
            "retries": 20,
            "fragment_retries": 20,
            "file_access_retries": 5,
            "retry_sleep_functions": {
                "http": lambda n: min(2**n, 30),
                "fragment": lambda n: min(2**n, 30),
                "file_access": lambda n: min(2**n, 30),
            },
            "socket_timeout": 30,
            "http_chunk_size": 1024 * 1024,
            "merge_output_format": "mkv",
            "proxy": self.proxy or "",
            "user_agent": self.fake.user_agent(),
            "extractor_args": {
                "youtube": {
                    "player_client": ["default", "ios", "android", "web"],
                },
                "youtubetab": {"skip": ["authcheck"]},
            },
        }

        # Deno JS runtime - bypass bot detection YouTube
        _apply_deno_runtime(opts)

        # Cookies dari src/assets/cookies.txt
        _apply_ytdlp_cookiefile(opts, self.cookies_file_path)

        if self.speed_limit:
            opts["ratelimit"] = self.speed_limit

        if progress_callback:
            opts["progress_hooks"] = [_hook]

        return opts

    def _select_format(self, resolution: Optional[str], audio_only: bool):
        if audio_only:
            return "bestaudio/best"

        if resolution:
            return (
                f"bv*[height<={resolution}]+ba/b[height<={resolution}]/"
                f"bestvideo[height<={resolution}]+bestaudio/best"
            )

        return "bv*+ba/bestvideo+bestaudio/best"

    def _get_referer_headers(self, url: str):
        parsed = urlparse(url)

        if parsed.netloc == "cloud.hownetwork.xyz" and parsed.path.endswith(".m3u8"):
            parts = parsed.path.strip("/").split("/")

            if len(parts) >= 2:
                base_path = f"/{parts[0]}/{parts[1]}"
            else:
                base_path = os.path.dirname(parsed.path)

            referer = f"{parsed.scheme}://{parsed.netloc}{base_path}"

            return {
                "Referer": referer,
                "Origin": f"{parsed.scheme}://{parsed.netloc}",
                "User-Agent": self.fake.user_agent(),
            }

        return None

    def _sync_extract_info(
        self,
        url: str,
        resolution: Optional[str],
        audio_only: bool,
        progress_callback,
        loop,
    ):
        opts = self._build_base_opts(progress_callback, loop)
        opts["format"] = self._select_format(resolution, audio_only)
        original_url = url
        headers = self._get_referer_headers(url)
        if headers:
            opts["http_headers"] = headers

        if audio_only:
            opts["postprocessors"] = [
                {
                    "key": "FFmpegExtractAudio",
                    "preferredcodec": "mp3",
                    "preferredquality": "192",
                }
            ]

        def _extract_with_opts(target_url: str, target_opts: dict):
            with YoutubeDL(target_opts) as ydl:
                info = ydl.extract_info(target_url, download=True)
                filepath = ydl.prepare_filename(info)
                if audio_only:
                    filepath = os.path.splitext(filepath)[0] + ".mp3"
                thumb_url = info.get("thumbnail")
                safe_id = self._sanitize_filename(info.get("id", "thumb"))
                return info, filepath, thumb_url, safe_id

        try:
            return _extract_with_opts(url, opts)
        except yt_dlp.utils.DownloadError as exc:
            error_text = str(exc)
            if (
                self._is_youtube_url(original_url)
                and "Requested format is not available" in error_text
            ):
                logger.warning(
                    "[youtube-resolver] Requested format unavailable; "
                    "retrying YouTube with progressively safer format selectors"
                )
                retry_formats = (
                    [
                        "ba[ext=m4a]/ba/best[acodec!=none]/best",
                        "bestaudio/best",
                        None,
                    ]
                    if audio_only
                    else [
                        "best[height<=720][acodec!=none][vcodec!=none]/best[acodec!=none][vcodec!=none]",
                        "b[height<=720]/best",
                        "bv*[height<=720]+ba/best[height<=720]/bv*+ba/best",
                        None,
                    ]
                )
                last_exc = exc
                for base_retry_opts in _youtube_format_retry_opts(opts):
                    for retry_format in retry_formats:
                        retry_opts = dict(base_retry_opts)
                        if retry_format is None:
                            retry_opts.pop("format", None)
                        else:
                            retry_opts["format"] = retry_format
                        if audio_only:
                            retry_opts["postprocessors"] = opts["postprocessors"]
                        try:
                            return _extract_with_opts(original_url, retry_opts)
                        except yt_dlp.utils.DownloadError as retry_exc:
                            last_exc = retry_exc
                            if "Requested format is not available" not in str(retry_exc):
                                raise
                            logger.warning(
                                "[youtube-resolver] Retry format unavailable: %s",
                                retry_format or "yt-dlp default",
                            )
                raise last_exc

            raise

    async def _fetch_thumbnail_async(self, thumb_url: str, thumb_file: str) -> Optional[str]:
        try:
            async with httpx.AsyncClient(timeout=20.0, follow_redirects=True) as client:
                async with client.stream("GET", thumb_url) as resp:
                    resp.raise_for_status()
                    async with aiofiles.open(thumb_file, "wb") as f:
                        async for chunk in resp.aiter_bytes(chunk_size=65536):
                            await f.write(chunk)
            return thumb_file
        except Exception:
            return None

    def _get_httpx_cookies(self):
        cookies_obj = httpx.Cookies()
        cookies_obj.set("age_verified", "1", domain="www.dubbindo.site")
        cookies_obj.set("is_adult", "1", domain="www.dubbindo.site")
        cookies_obj.set("age_verified", "1", domain=".dubbindo.site")

        if os.path.exists(self.cookies_file_path):
            try:
                cj = MozillaCookieJar(self.cookies_file_path)
                cj.load(ignore_discard=True, ignore_expires=True)
                for cookie in cj:
                    cookies_obj.set(
                        cookie.name,
                        cookie.value,
                        domain=cookie.domain,
                        path=cookie.path,
                    )
            except Exception:
                pass

        return cookies_obj

    async def _download_dubbindo(self, url: str, progress_callback):
        headers = {
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0.0.0 Safari/537.36",
            "Referer": url,
            "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,image/avif,image/webp,*/*;q=0.8",
        }

        cookies_obj = self._get_httpx_cookies()

        async with httpx.AsyncClient(
            follow_redirects=True,
            headers=headers,
            cookies=cookies_obj,
            timeout=30.0,
        ) as client:
            res = await client.get(url)
            res.raise_for_status()
            html = res.text

        if "Please subscribe" in html or "Log In" in html:
            raise Exception(
                "Video eksklusif (Terkunci)! Anda harus memberikan cookies.txt dari akun yang sudah berlangganan/login ke Dubbindo."
            )

        soup = BeautifulSoup(html, "html.parser")

        meta_title = soup.find("meta", property="og:title")
        title = meta_title["content"] if meta_title else "Dubbindo_Video"
        title_clean = self._sanitize_filename(title)

        meta_desc = soup.find("meta", property="og:description")
        description = meta_desc["content"] if meta_desc else ""

        meta_thumb = soup.find("meta", property="og:image")
        thumb_url = meta_thumb["content"] if meta_thumb else None

        video_url = None
        meta_video = soup.find("meta", property="og:video")
        if meta_video:
            video_url = meta_video["content"]
        else:
            cari_mp4 = re.search(r"src=[\"']([^\"']+\.mp4)[\"']", html)
            if cari_mp4:
                video_url = cari_mp4.group(1)

        if not video_url:
            raise Exception(
                "Gagal menemukan tautan video MP4 langsung. Pastikan link video tersedia and bukan link premium."
            )

        vid_path = os.path.join(self.download_path, f"{title_clean}.mp4")
        thumb_path = None

        if thumb_url:
            thumb_candidate = os.path.join(self.download_path, f"{title_clean}_thumb.jpg")
            thumb_path = await self._fetch_thumbnail_async(thumb_url, thumb_candidate)

        async with httpx.AsyncClient(
            follow_redirects=True,
            headers=headers,
            cookies=cookies_obj,
            timeout=60.0,
        ) as client:
            async with client.stream("GET", video_url) as stream:
                stream.raise_for_status()
                total_size = int(stream.headers.get("Content-Length", 0))
                downloaded = 0

                async with aiofiles.open(vid_path, "wb") as f:
                    async for chunk in stream.aiter_bytes(chunk_size=1024 * 1024):
                        await f.write(chunk)
                        downloaded += len(chunk)
                        if progress_callback and total_size > 0:
                            if asyncio.iscoroutinefunction(progress_callback):
                                await progress_callback(downloaded, total_size)
                            else:
                                progress_callback(downloaded, total_size)

        duration_sec = 0
        try:
            proc = await asyncio.create_subprocess_exec(
                "ffprobe",
                "-v", "error",
                "-show_entries", "format=duration",
                "-of", "default=noprint_wrappers=1:nokey=1",
                vid_path,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
            stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=30.0)
            if stdout:
                duration_sec = int(float(stdout.decode("utf-8").strip()))
        except Exception:
            pass

        if duration_sec == 0:
            meta_dur = soup.find("meta", property="video:duration")
            if meta_dur and meta_dur.get("content", "").isdigit():
                duration_sec = int(meta_dur["content"])

        if duration_sec == 0:
            for script in soup.find_all("script", type="application/ld+json"):
                try:
                    import json
                    data = json.loads(script.string)
                    if "@type" in data and data["@type"] == "VideoObject":
                        iso_dur = data.get("duration", "")
                        if iso_dur.startswith("PT"):
                            h = re.search(r"(\d+)H", iso_dur)
                            m = re.search(r"(\d+)M", iso_dur)
                            s = re.search(r"(\d+)S", iso_dur)
                            h_sec = int(h.group(1)) * 3600 if h else 0
                            m_sec = int(m.group(1)) * 60 if m else 0
                            s_sec = int(s.group(1)) if s else 0
                            duration_sec = h_sec + m_sec + s_sec
                            break
                except Exception:
                    continue

        result_obj = SimpleNamespace(
            id=title_clean,
            title=title,
            duration=duration_sec,
            description=description,
            downloaded_path=vid_path,
            thumbnail_path=thumb_path,
            url=video_url,
        )
        return result_obj

    async def download(
        self,
        url: str,
        resolution: Optional[str] = None,
        audio_only: bool = False,
        progress_callback=None,
    ):
        if self._is_youtube_url(url):
            return await self._download_youtube_like_streamer(
                url,
                resolution,
                audio_only,
                progress_callback,
            )

        async with self.semaphore:
            if "dubbindo.site" in url:
                return await self._download_dubbindo(url, progress_callback)

            loop = asyncio.get_running_loop()
            func = partial(
                self._sync_extract_info,
                url,
                resolution,
                audio_only,
                progress_callback,
                loop,
            )
            info, filepath, thumb_url, safe_id = await loop.run_in_executor(None, func)

            thumb_path = None
            if thumb_url:
                thumb_file = os.path.join(self.download_path, f"{safe_id}_thumb.jpg")
                thumb_path = await self._fetch_thumbnail_async(thumb_url, thumb_file)

            result_obj = self.convert._convertToNamespace(info)
            result_obj.downloaded_path = filepath
            result_obj.thumbnail_path = thumb_path
            return result_obj

    async def _download_youtube_like_streamer(
        self,
        url: str,
        resolution: Optional[str],
        audio_only: bool,
        progress_callback,
    ):
        clean_url = _sanitize_youtube_url(url)
        key = self._youtube_download_key(clean_url, audio_only)

        async with self._youtube_inflight_lock:
            if key in self._youtube_inflight:
                logger.info(f"[youtube-resolver] Deduplicating download: {key}")
                inflight = self._youtube_inflight[key]
            else:
                inflight = None

            if inflight is None:
                future = asyncio.get_running_loop().create_future()
                future.add_done_callback(
                    lambda done: None if done.cancelled() else done.exception()
                )
                self._youtube_inflight[key] = future

        if inflight is not None:
            return await inflight

        try:
            async with self.semaphore:
                ensure_deno()
                logger.info("[youtube-resolver] Downloading YouTube with yt-dlp")
                result = await self._download_with_ytdlp(
                    clean_url,
                    resolution,
                    audio_only,
                    progress_callback,
                )

                future.set_result(result)
                return result
        except Exception as exc:
            future.set_exception(exc)
            raise
        finally:
            async with self._youtube_inflight_lock:
                self._youtube_inflight.pop(key, None)

    async def _download_with_ytdlp(
        self,
        url: str,
        resolution: Optional[str],
        audio_only: bool,
        progress_callback,
    ):
        loop = asyncio.get_running_loop()
        func = partial(
            self._sync_extract_info,
            url,
            resolution,
            audio_only,
            progress_callback,
            loop,
        )
        info, filepath, thumb_url, safe_id = await loop.run_in_executor(None, func)

        thumb_path = None
        if thumb_url:
            thumb_file = os.path.join(self.download_path, f"{safe_id}_thumb.jpg")
            thumb_path = await self._fetch_thumbnail_async(thumb_url, thumb_file)

        result_obj = self.convert._convertToNamespace(info)
        result_obj.downloaded_path = filepath
        result_obj.thumbnail_path = thumb_path
        return result_obj

    async def download_batch(
        self,
        urls: List[str],
        resolution: Optional[str] = None,
        audio_only: bool = False,
    ):
        tasks = [self.download(url, resolution, audio_only) for url in urls]
        return await asyncio.gather(*tasks, return_exceptions=True)

    async def download_social(
        self,
        url: str,
        resolution: Optional[str] = None,
        audio_only: bool = False,
        progress_callback=None,
    ):
        if not self._is_supported_social(url):
            raise Exception("URL tidak didukung untuk social media")

        return await self.download(
            url,
            resolution=resolution,
            audio_only=audio_only,
            progress_callback=progress_callback,
        )

    def _normalize_youtube_search_result(self, data: dict):
        result = self.convert._convertToNamespace(data)

        video_id = (
            _extract_youtube_video_id(getattr(result, "id", None))
            or _extract_youtube_video_id(getattr(result, "url", None))
            or _extract_youtube_video_id(getattr(result, "webpage_url", None))
            or _extract_youtube_video_id(getattr(result, "original_url", None))
        )
        watch_url = (
            _youtube_watch_url(video_id)
            or getattr(result, "webpage_url", None)
            or getattr(result, "original_url", None)
            or getattr(result, "url", None)
        )

        if video_id:
            result.id = video_id
            result.vidid = video_id
        if watch_url:
            result.url = (
                _sanitize_youtube_url(watch_url)
                if _is_youtube_url_value(watch_url)
                else watch_url
            )
            result.link = result.url
        return result

    async def search_youtube(self, query: str, limit: int = 10):
        loop = asyncio.get_running_loop()

        def _search():
            opts = {
                "quiet": True,
                "no_warnings": True,
                "noplaylist": True,
                "extract_flat": "in_playlist",
                "nocheckcertificate": True,
                "geo_bypass": True,
                "remote_components": ["ejs:github"],
                "extractor_args": {
                    "youtube": {
                        "player_client": ["default", "ios", "android", "web"],
                    },
                    "youtubetab": {"skip": ["authcheck"]},
                },
            }

            _apply_ytdlp_cookiefile(opts, self.cookies_file_path)

            _apply_deno_runtime(opts)

            is_youtube_url = self._is_youtube_url(query)
            if is_youtube_url:
                opts.update(
                    {
                        "noplaylist": False,
                        "extract_flat": True,
                    }
                )
            else:
                opts["default_search"] = f"ytsearch{limit}"

            with YoutubeDL(opts) as ydl:
                result = ydl.extract_info(
                    query,
                    download=False,
                    process=not is_youtube_url,
                )
                entries = result.get("entries", [])

                if entries:
                    return [self._normalize_youtube_search_result(e) for e in entries]
                else:
                    return [self._normalize_youtube_search_result(result)]

        return await loop.run_in_executor(None, _search)
