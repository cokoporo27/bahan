import asyncio
import hashlib
import hmac
import json
import os
import re
import shutil
import time
import traceback
import urllib.parse
import uuid
from functools import wraps

import httpx
import yt_dlp

from src.config import ctx
from src.core.clients import _get_pyro_module
from src.logs import logger

from .cache_helpers import BoundedDict
from .downloader_helpers import (
    _apply_deno_runtime,
    _apply_ytdlp_cookiefile,
    resolve_youtube_stream_url,
)

# Path absolut — tidak bergantung working directory
_BASE_DIR = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
COOKIE_FILE = os.path.join(_BASE_DIR, "src", "assets", "cookies.txt")

SPOTIFY_UA = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/148.0.0.0 Safari/537.36 Edg/148.0.0.0"
)
SPOTIFY_SECRET = "376136387538459893883312310911992847112448894410210511297108"
SPOTIFY_TOTP_VERSION = 61
SPOTIFY_APP_VERSION = "1.2.92.50.g97692e81"
SPOTIFY_TOKEN_URL = "https://open.spotify.com/api/token"
SPOTIFY_CLIENT_TOKEN_URL = "https://clienttoken.spotify.com/v1/clienttoken"
SPOTIFY_PATHFINDER_URL = "https://api-partner.spotify.com/pathfinder/v1/query"
SPOTIFY_HOME_URL = "https://open.spotify.com/"
SPOTIFY_EMBED_TRACK_URL = "https://open.spotify.com/embed/track/{}"
SPOTIFY_EMBED_URL = "https://open.spotify.com/embed/{kind}/{id}"
SPOTIFY_OEMBED_URL = "https://open.spotify.com/oembed"
SPOTIFY_FALLBACK_HASHES = [
    "eff59fa0a3d026b88b56fddbcf4bdfa16a186b8175a5c1a358c072e053c2e5b0",
    "21b3fe49546912ba782db5c47e9ef5a7dbd20329520ba0c7d0fcfadee671d24e",
]
SPOTIFY_BASE_HEADERS = {
    "referer": "https://open.spotify.com/",
    "origin": "https://open.spotify.com",
    "user-agent": SPOTIFY_UA,
    "accept-language": "en",
}
SPOTIFY_NEXT_DATA_RE = re.compile(r'<script id="__NEXT_DATA__" type="application/json">([\s\S]*?)</script>')
SPOTIFY_MAIN_JS_RE = re.compile(r"https://open\.spotifycdn\.com/cdn/build/web-player/web-player\.[0-9a-f]+\.js")
SPOTIFY_SEARCH_CHUNK_RE = re.compile(
    r"https://open\.spotifycdn\.com/cdn/build/web-player/[\w.\-]*search[\w.\-]*\.js"
)
SPOTIFY_SEARCH_HASH_RE = re.compile(r'"searchDesktop","query","([a-f0-9]{64})"')
SPOTIFY_PREVIEW_RE = re.compile(r"https://p\.scdn\.co/mp3-preview/[a-zA-Z0-9]+")


def is_youtube_link(value: str) -> bool:
    if not isinstance(value, str) or not value:
        return False
    parsed = urllib.parse.urlparse(value)
    domain = parsed.netloc.lower()
    if domain in {"www.youtube.com", "youtube.com", "m.youtube.com", "youtu.be", "ymusicapp.com"}:
        return True
    return bool(re.fullmatch(r"[A-Za-z0-9_-]{11}", value.strip()))


def normalize_youtube_link(value: str, video_id: str | None = None) -> str:
    if video_id and re.fullmatch(r"[A-Za-z0-9_-]{11}", str(video_id).strip()):
        return f"https://www.youtube.com/watch?v={str(video_id).strip()}"
    if not isinstance(value, str) or not value:
        return value
    value = value.strip()
    if re.fullmatch(r"[A-Za-z0-9_-]{11}", value):
        return f"https://www.youtube.com/watch?v={value}"
    parsed = urllib.parse.urlparse(value)
    if parsed.netloc.lower() == "youtu.be":
        short_id = parsed.path.strip("/").split("/")[0]
        if short_id:
            return f"https://www.youtube.com/watch?v={short_id}"
    return value


def is_youtube_playlist_link(value: str) -> bool:
    if not is_youtube_link(value):
        return False
    parsed = urllib.parse.urlparse(str(value).strip())
    qs = urllib.parse.parse_qs(parsed.query)
    playlist_ids = qs.get("list") or []
    return any(playlist_id for playlist_id in playlist_ids)


def asyncify(sync_function):
    @wraps(sync_function)
    async def async_wrapper(*args, **kwargs):
        return await asyncio.to_thread(sync_function, *args, **kwargs)

    return async_wrapper


def format_views(views: int) -> str:
    if not views or views == 0:
        return "0"
    if views < 1000:
        return str(views)
    if views >= 1_000_000_000:
        num = views / 1_000_000_000
        suffix = "B"
    elif views >= 1_000_000:
        num = views / 1_000_000
        suffix = "M"
    elif views >= 1_000:
        num = views / 1_000
        suffix = "K"
    else:
        return str(views)
    if num >= 100:
        return f"{int(num)}{suffix}"
    elif num >= 10:
        return f"{num:.1f}{suffix}"
    else:
        return f"{num:.2f}{suffix}"


class StreamingTools:
    play_text = """
<blockquote expandable><u><b><emoji id=5258103460041096946>\U0001f3bc</emoji> {} Now Playing {} <emoji id={}>\U0001f3b6</emoji></b></u>
<b><emoji id=5346074681004801565>\U0001f3b5</emoji> Title: {}</b>
<b><emoji id=5316703005985223490>\u23f2\ufe0f\ufe0f</emoji> Duration: <code>{}</code></b>
<b><emoji id=5472239203590888751>\U0001f4e9</emoji> Request: {}</b></blockquote>"""

    def __init__(self):
        self.active_calls = BoundedDict(max_size=500, ttl_seconds=3600)
        self.queue = BoundedDict(max_size=500, ttl_seconds=1800)
        self._js_runtime_ok = None

    def ensure_js_runtime(self) -> bool:
        # Cache hasil deteksi agar tidak cek tiap kali play.
        if self._js_runtime_ok is not None:
            return self._js_runtime_ok

        runtime = shutil.which("deno") or shutil.which("node") or shutil.which("nodejs")
        if not runtime:
            logger.warning(
                "[yt-dlp] JS runtime (deno/node) TIDAK ditemukan. "
                "Resolusi URL YouTube kemungkinan besar GAGAL. "
                "Install Deno dengan: curl -fsSL https://deno.land/install.sh | sh"
            )
            self._js_runtime_ok = False
        else:
            logger.info(f"[yt-dlp] JS runtime ditemukan: {runtime}")
            self._js_runtime_ok = True
        return self._js_runtime_ok

    def is_youtube_source(self, value: str) -> bool:
        return is_youtube_link(value)

    def is_youtube_playlist_source(self, value: str) -> bool:
        return is_youtube_playlist_link(value)

    def normalize_youtube_source(self, value: str, video_id: str | None = None) -> str:
        normalized = normalize_youtube_link(value, video_id)
        return self.sanitize_url(normalized) if self.is_youtube_source(normalized) else normalized

    def sanitize_url(self, url: str) -> str:
        if not url:
            return ""
        parsed = urllib.parse.urlparse(url)
        qs = urllib.parse.parse_qs(parsed.query)
        for param in ["list", "index", "start_radio", "pp"]:
            qs.pop(param, None)
        parsed = parsed._replace(query=urllib.parse.urlencode(qs, doseq=True))
        return urllib.parse.urlunparse(parsed)

    async def resolve_stream_source(self, link, media_type):
        is_video = media_type == "Video"
        is_youtube = self.is_youtube_source(link)

        if not is_youtube:
            return link

        self.ensure_js_runtime()
        youtube_link = self.normalize_youtube_source(link)
        logger.info(f"[youtube-resolver] Resolving URL with yt-dlp: {youtube_link}")
        resolved = await asyncio.to_thread(resolve_youtube_stream_url, youtube_link, is_video)
        logger.info("[youtube-resolver] URL resolved OK")
        return resolved

    async def run_stream(self, link, media_type):
        from pytgcalls.types import AudioQuality, MediaStream, VideoQuality

        is_video = media_type == "Video"
        is_resolved_youtube = isinstance(link, tuple)
        is_youtube = self.is_youtube_source(link)

        if is_resolved_youtube or is_youtube:
            audio_url, video_url = (
                link if is_resolved_youtube else await self.resolve_stream_source(link, media_type)
            )

            if is_video and video_url:
                # Ada stream video. media_path = video; jika audio terpisah
                # tersedia, pasang sebagai audio_path. Untuk format gabungan
                # (audio_url None), pytgcalls baca audio dari file video itu sendiri.
                stream_kwargs = {
                    "media_path": video_url,
                    "video_parameters": VideoQuality.HD_720p,
                    "audio_parameters": AudioQuality.STUDIO,
                }
                if audio_url:
                    stream_kwargs["audio_path"] = audio_url
            else:
                stream_kwargs = {
                    "media_path": audio_url,
                    "audio_parameters": AudioQuality.STUDIO,
                    "video_flags": MediaStream.Flags.IGNORE,
                }
        else:
            # Non-YouTube: pass langsung, biarkan pytgcalls handle
            url = self.sanitize_url(link) if link.startswith("http") else link
            stream_kwargs = {
                "media_path": url,
                "audio_parameters": AudioQuality.STUDIO,
            }
            if is_video:
                stream_kwargs["video_parameters"] = VideoQuality.HD_720p
            else:
                stream_kwargs["video_flags"] = MediaStream.Flags.IGNORE

        return MediaStream(**stream_kwargs)

    async def cleanup_call(self, chat_id, user_id):
        key = (chat_id, user_id)
        if key in self.active_calls:
            try:
                group_call, message = self.active_calls[key]
                if message:
                    try:
                        await message.delete()
                    except Exception:
                        pass
                del self.active_calls[key]
                logger.info(f"\u2705 Cleaned up call {key}")
            except Exception as e:
                logger.warning(f"Error cleanup call: {e}")
        if key in self.queue:
            del self.queue[key]

    def get_active_call(self, chat_id, user_id):
        return self.active_calls.get((chat_id, user_id))

    def add_active_call(self, chat_id, user_id, group_call, message):
        self.active_calls[(chat_id, user_id)] = (group_call, message)

    def is_active_call(self, chat_id, user_id):
        return (chat_id, user_id) in self.active_calls

    async def _clean_local_file(self, file_path):
        if not file_path or file_path.startswith(("http://", "https://")):
            return
        try:
            if os.path.exists(file_path):
                os.remove(file_path)
                logger.info(f"✅ Cleaned local stream file: {file_path}")
        except Exception as e:
            logger.warning(f"Error cleaning local stream file {file_path}: {e}")

    def remove_active_call(self, chat_id, user_id):
        if (chat_id, user_id) in self.active_calls:
            del self.active_calls[(chat_id, user_id)]

    def get_queue(self, chat_id, user_id):
        return self.queue.get((chat_id, user_id), [])

    def add_to_queue(self, chat_id, user_id, media_info):
        if (chat_id, user_id) not in self.queue:
            self.queue[(chat_id, user_id)] = []
        self.queue[(chat_id, user_id)].append(media_info)

    def clear_queue(self, chat_id, user_id):
        if (chat_id, user_id) in self.queue:
            del self.queue[(chat_id, user_id)]

    def skip(self, chat_id, user_id):
        queue = self.get_queue(chat_id, user_id)
        if not queue:
            return None
        queue.pop(0)
        return queue[0] if queue else None

    def get_current_and_next_media(self, chat_id, user_id):
        queue = self.get_queue(chat_id, user_id)
        if not queue:
            return None, []
        return queue[0], queue[1:]

    @asyncify
    def _track(self, q):
        options = {
            "format": "bestaudio/best",
            "noplaylist": True,
            "quiet": True,
            "no_warnings": True,
            "extract_flat": "in_playlist",
            "extractor_args": {
                "youtube": {
                    "player_client": ["ios", "android", "web"],
                    "player_skip": ["webpage", "configs"],
                },
                "youtubetab": {"skip": ["authcheck"]},
            },
        }
        _apply_ytdlp_cookiefile(options, COOKIE_FILE)
        _apply_deno_runtime(options)

        with yt_dlp.YoutubeDL(options) as ydl:
            info_dict = ydl.extract_info(f"ytsearch:{q}", download=False)
            entries = info_dict.get("entries") or []
            if not entries:
                return None

            details = entries[0] or {}
            vidid = details.get("id")
            link = normalize_youtube_link(details.get("url"), vidid)
            view_count = details.get("view_count", 0)
            formatted_views = format_views(view_count)
            info = {
                "title": details.get("title") or q,
                "link": link,
                "view_count": formatted_views,
                "channel": details.get("channel") or details.get("uploader") or "Unknown Channel",
                "channel_url": details.get("channel_url") or details.get("uploader_url") or "",
                "vidid": vidid,
                "duration_min": details.get("duration") or 0,
                "thumb": f"https://i.ytimg.com/vi/{vidid}/hqdefault.jpg" if vidid else "",
            }
            return info

    @asyncify
    def youtube_playlist(self, url):
        if not self.is_youtube_playlist_source(url):
            return []

        options = {
            "format": "bestaudio/best",
            "noplaylist": False,
            "quiet": True,
            "no_warnings": True,
            "extract_flat": "in_playlist",
            "ignoreerrors": True,
            "extractor_args": {
                "youtube": {
                    "player_client": ["ios", "android", "web"],
                    "player_skip": ["webpage", "configs"],
                },
                "youtubetab": {"skip": ["authcheck"]},
            },
        }
        _apply_ytdlp_cookiefile(options, COOKIE_FILE)
        _apply_deno_runtime(options)

        with yt_dlp.YoutubeDL(options) as ydl:
            info_dict = ydl.extract_info(url, download=False)

        entries = info_dict.get("entries") or []
        tracks = []
        for entry in entries:
            if not entry:
                continue

            vidid = entry.get("id")
            link = normalize_youtube_link(entry.get("url") or entry.get("webpage_url"), vidid)
            title = entry.get("title") or "Unknown Title"
            view_count = entry.get("view_count", 0)
            tracks.append(
                {
                    "title": title,
                    "link": link,
                    "view_count": format_views(view_count),
                    "channel": entry.get("channel") or entry.get("uploader") or "Unknown Channel",
                    "channel_url": entry.get("channel_url") or entry.get("uploader_url") or "",
                    "vidid": vidid,
                    "duration_min": entry.get("duration") or 0,
                    "thumb": f"https://i.ytimg.com/vi/{vidid}/hqdefault.jpg" if vidid else "",
                }
            )
        return tracks


def spotify_entity_id(kind, value):
    match = re.search(rf"{kind}[/:]([A-Za-z0-9]+)", value or "")
    if match:
        return match.group(1)
    bare = (value or "").strip()
    return bare if re.fullmatch(r"[A-Za-z0-9]+", bare) else None


def spotify_totp(ts_ms):
    counter = int((ts_ms / 1000) / 30)
    buf = counter.to_bytes(8, byteorder="big", signed=True)
    digest = hmac.new(SPOTIFY_SECRET.encode("utf-8"), buf, hashlib.sha1).digest()
    offset = digest[-1] & 0x0F
    code = int.from_bytes(digest[offset : offset + 4], byteorder="big")
    return str((code & 0x7FFFFFFF) % 1_000_000).zfill(6)


def spotify_duration(ms):
    total = int((ms or 0) / 1000)
    return f"{total // 60}:{str(total % 60).zfill(2)}"


def spotify_dig(data, *keys):
    cur = data
    for key in keys:
        if not isinstance(cur, dict):
            return {}
        cur = cur.get(key)
    return cur if cur is not None else {}


class SpotifyScraper:
    def __init__(self):
        self._client = None
        self._token = None
        self._client_token = None
        self._expires = 0
        self._hash = None

    async def _get_client(self):
        if self._client is None or self._client.is_closed:
            self._client = httpx.AsyncClient(timeout=httpx.Timeout(20.0), follow_redirects=True)
        return self._client

    async def close(self):
        if self._client is not None and not self._client.is_closed:
            await self._client.aclose()
        self._client = None

    async def _auth(self, force=False):
        now = int(time.time() * 1000)
        if not force and self._token and now < (self._expires - 60_000):
            return

        client = await self._get_client()
        params = urllib.parse.urlencode(
            {
                "reason": "init",
                "productType": "web-player",
                "totp": spotify_totp(now),
                "totpServer": spotify_totp(now),
                "totpVer": str(SPOTIFY_TOTP_VERSION),
            }
        )
        res = await client.get(f"{SPOTIFY_TOKEN_URL}?{params}", headers=SPOTIFY_BASE_HEADERS)
        token_data = res.json()
        if not token_data or "accessToken" not in token_data:
            raise RuntimeError("spotify: token request failed")

        body = {
            "client_data": {
                "client_version": SPOTIFY_APP_VERSION,
                "client_id": token_data.get("clientId"),
                "js_sdk_data": {
                    "device_brand": "unknown",
                    "device_model": "unknown",
                    "os": "windows",
                    "os_version": "NT 10.0",
                    "device_id": str(uuid.uuid4()),
                    "device_type": "computer",
                },
            }
        }
        headers = {
            **SPOTIFY_BASE_HEADERS,
            "content-type": "application/json",
            "accept": "application/json",
        }
        res2 = await client.post(SPOTIFY_CLIENT_TOKEN_URL, headers=headers, json=body)
        granted = spotify_dig(res2.json(), "granted_token")
        if not granted or "token" not in granted:
            raise RuntimeError("spotify: client token request failed")

        self._token = token_data["accessToken"]
        self._client_token = granted["token"]
        self._expires = token_data.get("accessTokenExpirationTimestampMs") or (now + 3_000_000)

    @staticmethod
    def _pick_cover(entity):
        for container, width_key in (("coverArt", "width"), ("visualIdentity", "maxWidth")):
            obj = spotify_dig(entity, container)
            sources = obj.get("image") if container == "visualIdentity" else obj.get("sources")
            urls = [
                (s.get(width_key) or 0, s.get("url"))
                for s in (sources or [])
                if isinstance(s, dict) and s.get("url")
            ]
            if urls:
                urls.sort(key=lambda item: item[0])
                return urls[-1][1]
        return None

    async def _discover_hash(self):
        if self._hash:
            return self._hash
        client = await self._get_client()
        try:
            html = (await client.get(SPOTIFY_HOME_URL, headers={"user-agent": SPOTIFY_UA})).text
            main = SPOTIFY_MAIN_JS_RE.search(html)
            if not main:
                return None
            main_js = (
                await client.get(
                    main.group(0),
                    headers={"user-agent": SPOTIFY_UA, "referer": SPOTIFY_HOME_URL},
                )
            ).text
            for url in set(SPOTIFY_SEARCH_CHUNK_RE.findall(main_js)):
                chunk = (
                    await client.get(
                        url,
                        headers={"user-agent": SPOTIFY_UA, "referer": SPOTIFY_HOME_URL},
                    )
                ).text
                found = SPOTIFY_SEARCH_HASH_RE.search(chunk)
                if found:
                    self._hash = found.group(1)
                    return self._hash
        except Exception:
            return None
        return None

    async def _run_search_query(self, term, hash_val, limit):
        client = await self._get_client()
        params = urllib.parse.urlencode(
            {
                "operationName": "searchDesktop",
                "variables": json.dumps(
                    {
                        "searchTerm": term,
                        "offset": 0,
                        "limit": limit,
                        "numberOfTopResults": 1,
                        "includeAudiobooks": False,
                    }
                ),
                "extensions": json.dumps({"persistedQuery": {"version": 1, "sha256Hash": hash_val}}),
            }
        )
        headers = {
            **SPOTIFY_BASE_HEADERS,
            "accept": "application/json",
            "app-platform": "WebPlayer",
            "authorization": f"Bearer {self._token}",
            "client-token": self._client_token,
            "spotify-app-version": SPOTIFY_APP_VERSION,
        }
        return await client.get(f"{SPOTIFY_PATHFINDER_URL}?{params}", headers=headers)

    async def _search_data(self, term, limit):
        await self._auth(False)

        async def try_hashes(hashes):
            for hash_val in hashes:
                if not hash_val:
                    continue
                res = await self._run_search_query(term, hash_val, limit)
                if res.status_code == 401:
                    await self._auth(True)
                    res = await self._run_search_query(term, hash_val, limit)
                try:
                    payload = res.json()
                except Exception:
                    continue
                search_v2 = spotify_dig(payload, "data", "searchV2")
                if search_v2:
                    return search_v2
            return None

        primary = [self._hash] + SPOTIFY_FALLBACK_HASHES if self._hash else list(SPOTIFY_FALLBACK_HASHES)
        data = await try_hashes(primary)
        if not data:
            fresh = await self._discover_hash()
            if fresh and fresh not in primary:
                data = await try_hashes([fresh])
        return data

    @staticmethod
    def _parse_search_track(data):
        if not data:
            return None
        uri_parts = (data.get("uri") or "").split(":")
        track_id = uri_parts[2] if len(uri_parts) > 2 else None
        artist_items = spotify_dig(data, "artists", "items") or []
        artist_names = [
            spotify_dig(artist, "profile").get("name")
            for artist in artist_items
            if spotify_dig(artist, "profile").get("name")
        ]
        cover_sources = spotify_dig(data, "albumOfTrack", "coverArt", "sources") or []
        thumb = None
        if cover_sources:
            best = max(cover_sources, key=lambda source: source.get("width") or 0)
            thumb = best.get("url")
        return {
            "id": track_id,
            "artist": ", ".join(artist_names),
            "title": data.get("name"),
            "duration": spotify_duration(spotify_dig(data, "duration").get("totalMilliseconds") or 0),
            "thumb": thumb,
            "url": f"https://open.spotify.com/track/{track_id}" if track_id else None,
        }

    async def _get_preview(self, track_id):
        if not track_id:
            return None
        client = await self._get_client()
        try:
            html = (await client.get(SPOTIFY_EMBED_TRACK_URL.format(track_id), headers={"user-agent": SPOTIFY_UA})).text
            nd = SPOTIFY_NEXT_DATA_RE.search(html)
            if nd:
                try:
                    data = json.loads(nd.group(1))
                    url = spotify_dig(
                        data,
                        "props",
                        "pageProps",
                        "state",
                        "data",
                        "entity",
                        "audioPreview",
                    ).get("url")
                    if url:
                        return url
                except Exception:
                    pass
            preview = SPOTIFY_PREVIEW_RE.search(html)
            return preview.group(0) if preview else None
        except Exception:
            return None

    async def search(self, term, limit=15, with_preview=True):
        term = str(term or "").strip()
        if not term:
            return []
        try:
            data = await self._search_data(term, limit)
        except Exception:
            return []
        if not data:
            return []

        raw_items = spotify_dig(data, "tracksV2", "items") or []
        tracks = []
        for entry in raw_items:
            parsed = self._parse_search_track(spotify_dig(entry, "item", "data"))
            if parsed:
                tracks.append(parsed)
            if len(tracks) >= limit:
                break

        if with_preview and tracks:
            previews = await asyncio.gather(*[self._get_preview(track["id"]) for track in tracks])
        else:
            previews = [None] * len(tracks)

        return [
            {
                "track_id": track["id"],
                "artist": track["artist"],
                "title": track["title"],
                "duration": track["duration"],
                "thumb": track["thumb"],
                "url": track["url"],
                "preview_url": previews[index],
            }
            for index, track in enumerate(tracks)
        ]

    async def track_meta(self, track_id):
        if not track_id:
            return None
        client = await self._get_client()
        try:
            html = (await client.get(SPOTIFY_EMBED_TRACK_URL.format(track_id), headers={"user-agent": SPOTIFY_UA})).text
            nd = SPOTIFY_NEXT_DATA_RE.search(html)
            if not nd:
                return None
            entity = spotify_dig(json.loads(nd.group(1)), "props", "pageProps", "state", "data", "entity")
            title = entity.get("title") or entity.get("name")
            if not title:
                return None
            names = [artist.get("name") for artist in (entity.get("artists") or []) if artist.get("name")]
            artist = ", ".join(names) or entity.get("subtitle") or ""
            duration_ms = entity.get("duration") or entity.get("duration_ms") or 0
            try:
                duration_ms = int(duration_ms)
            except (TypeError, ValueError):
                duration_ms = 0
            return {
                "title": title,
                "artist": artist,
                "duration_min": spotify_duration(duration_ms) if duration_ms else "0:00",
                "thumb": self._pick_cover(entity),
            }
        except Exception:
            pass

        try:
            res = await client.get(
                SPOTIFY_OEMBED_URL,
                params={"url": f"https://open.spotify.com/track/{track_id}"},
                headers={"user-agent": SPOTIFY_UA},
            )
            data = res.json()
            title = data.get("title") or ""
            if not title:
                return None
            title = re.sub(r"\s*\|\s*Spotify\s*$", "", title).strip()
            track_title, _, artist = title.partition(" - ")
            artist = artist.replace("song and lyrics by", "").strip()
            return {
                "title": track_title or title,
                "artist": artist,
                "duration_min": "0:00",
                "thumb": data.get("thumbnail_url"),
            }
        except Exception:
            return None

    async def list_entity_tracks(self, kind, value, limit=None):
        entity_id = spotify_entity_id(kind, value)
        if not entity_id:
            return []
        client = await self._get_client()
        try:
            html = (
                await client.get(
                    SPOTIFY_EMBED_URL.format(kind=kind, id=entity_id), headers={"user-agent": SPOTIFY_UA}
                )
            ).text
            nd = SPOTIFY_NEXT_DATA_RE.search(html)
            if not nd:
                return []
            entity = spotify_dig(json.loads(nd.group(1)), "props", "pageProps", "state", "data", "entity")
            track_list = entity.get("trackList") or []
            results = []
            for track in track_list:
                if not isinstance(track, dict):
                    continue
                title = track.get("title") or track.get("name")
                if not title:
                    continue
                subtitle = track.get("subtitle") or ""
                results.append({"title": f"{title} {subtitle}".strip()})
                if limit and len(results) >= limit:
                    break
            return results
        except Exception:
            return []


class SpotifyAPI:
    def __init__(self):
        self.regex = r"^(https:\/\/open.spotify.com\/)(.*)$"
        self.spotify_scraper = SpotifyScraper()

    async def valid(self, link: str):
        return bool(re.search(self.regex, link or ""))

    @staticmethod
    def _track_id(link: str):
        return spotify_entity_id("track", link)

    async def _resolve_track_with_scraper(self, link: str):
        track_id = self._track_id(link)
        if not track_id:
            return None

        meta = await self.spotify_scraper.track_meta(track_id)
        if not meta:
            return None

        track_name = meta.get("title") or "Spotify Track"
        artist_text = meta.get("artist") or "Unknown Artist"
        search_queries = [
            f"{track_name} - {artist_text}" if artist_text else track_name,
            track_name,
        ]

        yt_results = None
        for search_query in search_queries:
            if not search_query:
                continue
            results = await ctx.downloader_manager.search_youtube(search_query, limit=2)
            if results:
                yt_results = results[0]
                break

        if not yt_results:
            return None

        vidid = getattr(yt_results, "vidid", None) or getattr(yt_results, "id", None)
        youtube_url = normalize_youtube_link(
            getattr(yt_results, "url", None) or getattr(yt_results, "link", None),
            vidid,
        )
        thumbnail = f"https://i.ytimg.com/vi/{vidid}/hqdefault.jpg" if vidid else meta.get("thumb", "")

        return {
            "title": getattr(yt_results, "title", track_name),
            "track_name": track_name,
            "artist": artist_text,
            "artists": [artist.strip() for artist in artist_text.split(",") if artist.strip()],
            "album": "Spotify",
            "album_name": "Spotify",
            "release_date": "",
            "track_duration": meta.get("duration_min") or "0:00",
            "duration": getattr(yt_results, "duration", 0) or 0,
            "duration_display": meta.get("duration_min") or "0:00",
            "youtube_url": youtube_url,
            "file_path": youtube_url,
            "download_url": youtube_url,
            "vidid": vidid,
            "id": vidid,
            "thumb": thumbnail,
            "thumbs": thumbnail,
            "uploader": [artist_text] if artist_text else [],
            "spotify_url": link,
        }

    async def resolve_track_to_youtube(self, link: str):
        result = await self._resolve_track_with_scraper(link)
        if result:
            return result
        logger.error("Error in resolve_track_to_youtube: unable to resolve spotify track with scraper")
        return None

    async def track(self, link: str):
        return await self.resolve_track_to_youtube(link)

    async def search(self, query: str, limit: int = 15):
        return await self.spotify_scraper.search(query, limit)

    async def playlist(self, link: str):
        return await self.spotify_scraper.list_entity_tracks("playlist", link)

    async def album(self, link: str):
        return await self.spotify_scraper.list_entity_tracks("album", link)

    async def artist(self, link: str):
        return await self.spotify_scraper.list_entity_tracks("artist", link)


class TelegramProgressBar:
    # Interval minimal antar-edit (detik). Telegram membatasi frekuensi edit,
    # jadi jangan terlalu kecil supaya tidak kena FloodWait.
    THROTTLE_SECONDS = 2.0

    def __init__(self, client, message_or_callback, task_name="Proses", labels=None):
        self.client = client
        self.message_or_callback = message_or_callback
        self.task_name = task_name
        self.labels = {
            "running": "running...",
            "processed": "Processed",
            "speed": "Speed",
            "of": "of",
            "eta": "ETA",
        }
        if labels:
            self.labels.update(labels)
        self.start_time = time.time()
        self.last_update_time = 0.0
        # Anchor untuk perhitungan kecepatan berbasis delta (bukan rata-rata sejak awal)
        self._speed_anchor_time = self.start_time
        self._speed_anchor_bytes = 0
        self._last_speed = 0.0
        # Anti-duplikat edit (mencegah MESSAGE_NOT_MODIFIED) & backoff FloodWait
        self._last_rendered = None
        self._floodwait_until = 0.0
        self._edit_func = None

        pyro = _get_pyro_module(self.client)
        types = pyro.types
        # Ambil kelas FloodWait untuk backoff bila tersedia
        self._flood_wait_exc = getattr(getattr(pyro, "errors", None), "FloodWait", None)
        if isinstance(message_or_callback, types.Message) and hasattr(message_or_callback, "edit_text"):
            self._edit_func = message_or_callback.edit_text
        elif isinstance(message_or_callback, types.CallbackQuery) and hasattr(message_or_callback, "edit_message_text"):
            self._edit_func = message_or_callback.edit_message_text
        elif hasattr(message_or_callback, "edit_text"):
            self._edit_func = message_or_callback.edit_text
        elif hasattr(message_or_callback, "edit_message_text"):
            self._edit_func = message_or_callback.edit_message_text
        else:
            raise TypeError("Objek yang diberikan bukan Message atau CallbackQuery yang bisa diedit.")

    def reset(self, new_task_name: str):
        """Reset counter/timer. Dipakai saat pindah fase (mis. download -> upload)."""
        self.task_name = new_task_name
        now = time.time()
        self.start_time = now
        self.last_update_time = 0.0
        self._speed_anchor_time = now
        self._speed_anchor_bytes = 0
        self._last_speed = 0.0
        self._last_rendered = None

    def _format_bytes(self, size):
        if not size or size < 0:
            return "0B"
        power = 1024
        n = 0
        power_labels = {0: "", 1: "K", 2: "M", 3: "G", 4: "T"}
        while size > power and n < len(power_labels) - 1:
            size /= power
            n += 1
        return f"{size:.2f} {power_labels[n]}B"

    def _format_eta(self, seconds):
        try:
            seconds = int(seconds)
        except (TypeError, ValueError):
            return "-"
        if seconds <= 0 or seconds > 86400:
            return "-"
        minutes, sec = divmod(seconds, 60)
        hours, minutes = divmod(minutes, 60)
        if hours:
            return f"{hours}:{minutes:02d}:{sec:02d}"
        return f"{minutes}:{sec:02d}"

    def _compute_speed(self, current, now):
        """Kecepatan dihitung dari selisih byte dan waktu antar-update (real-time),
        bukan dari total byte dibagi waktu sejak awal (yang bias saat multi-stream)."""
        elapsed = now - self._speed_anchor_time
        if elapsed >= 1.0:
            delta = current - self._speed_anchor_bytes
            self._last_speed = (delta / elapsed) if delta > 0 else 0.0
            self._speed_anchor_time = now
            self._speed_anchor_bytes = current
        if self._last_speed <= 0:
            total_elapsed = now - self.start_time
            if total_elapsed > 0 and current > 0:
                return current / total_elapsed
        return self._last_speed

    async def update(self, current, total):
        current = int(current or 0)
        total = int(total or 0)
        now = time.time()
        is_final = total > 0 and current >= total

        # Hormati backoff FloodWait, kecuali update final (100%)
        if now < self._floodwait_until and not is_final:
            return
        # Throttle: batasi frekuensi edit; update final selalu dirender
        if not is_final and (now - self.last_update_time) < self.THROTTLE_SECONDS:
            return
        self.last_update_time = now

        percentage = (current / total) * 100 if total else 0
        speed = self._compute_speed(current, now)
        eta_text = ""
        if speed > 0 and total and current < total:
            eta_text = f" • {self.labels['eta']} `{self._format_eta((total - current) / speed)}`"

        progress_bar_length = 10
        filled_length = int(progress_bar_length * current // total) if total else 0
        filled_length = max(0, min(progress_bar_length, filled_length))
        bar = "\u2588" * filled_length + "\u2591" * (progress_bar_length - filled_length)
        status_text = (
            f"**{self.task_name} {self.labels['running']}**\n\n"
            f"`[{bar}] {percentage:.1f}%`\n\n"
            f"**{self.labels['processed']}:** `{self._format_bytes(current)}` "
            f"{self.labels['of']} `{self._format_bytes(total)}`\n"
            f"**{self.labels['speed']}:** `{self._format_bytes(speed)}/s`{eta_text}\n"
        )

        # Jangan kirim edit bila teksnya identik (hindari MESSAGE_NOT_MODIFIED)
        if status_text == self._last_rendered:
            return
        try:
            await self._edit_func(status_text)
            self._last_rendered = status_text
        except Exception as exc:
            if self._flood_wait_exc and isinstance(exc, self._flood_wait_exc):
                wait_for = getattr(exc, "value", None) or getattr(exc, "x", None) or 5
                try:
                    wait_for = int(wait_for)
                except (TypeError, ValueError):
                    wait_for = 5
                self._floodwait_until = now + wait_for + 1
            # error lain (mis. MESSAGE_NOT_MODIFIED) diabaikan agar tidak mengganggu transfer
