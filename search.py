import asyncio
import io
import os
import re
import tempfile
import traceback
from datetime import timedelta
from html import escape, unescape
from uuid import uuid4
from urllib.parse import quote, unquote, urlencode, urljoin, urlparse

import httpx

from pyrogram_styled.enums import ButtonStyle, ParseMode
from pyrogram_styled.types import (
    InlineQueryResultAnimation,
    InlineQueryResultArticle,
    InlineQueryResultPhoto,
    InputMediaAudio,
    InputMediaDocument,
    InputMediaPhoto,
    InputMediaVideo,
    InputTextMessageContent,
)

from src.config import (
    API_NEOXR,
    LOG_BACKUP,
    OWNER_ID,
    URL_LOGO,
    ctx,
)
from src.helpers import (
    HTML,
    TelegramProgressBar,
    Tools,
    clean_emoji,
    format_views,
    ikb,
    mycmd,
)
from src.helpers.stream_helpers import normalize_youtube_link
from src.logs import logger
from src.scraper import drachin
from src.scraper import tiktoksearch as tiktok_api

from ...media.streaming import format_duration

__MODULE_ID__ = "inline"


TELEGRAM_MEDIA_CAPTION_LIMIT = 1024
FILM_THUMBNAIL_HEADERS = {"Accept": "image/avif,image/webp,image/apng,image/svg+xml,image/*,*/*;q=0.8"}

# Channel dump untuk pre-upload file agar progress upload bisa ditampilkan.
# Pesan inline tidak bisa upload file dengan progress, jadi file diupload dulu ke
# channel ini (send_* mendukung progress nyata) untuk memperoleh file_id, lalu pesan
# inline di-edit memakai file_id (instan, tanpa re-upload).
UPLOAD_DUMP_CHAT = LOG_BACKUP


def _extract_media_file_id(msg):
    """Ambil file_id dari pesan hasil pre-upload.

    Telegram kadang mengklasifikasikan mp4 yang tidak faststart / codec tak dikenal
    sebagai `document` (bukan `video`), atau gif sebagai `animation`. Bila hanya
    mengecek `msg.video`, file_id jadi None padahal upload sukses -> pengiriman ke
    pesan inline gagal. Jadi cek beberapa atribut media secara berurutan.
    """
    if msg is None:
        return None
    for attr in ("video", "document", "animation", "audio", "photo", "voice"):
        media = getattr(msg, attr, None)
        file_id = getattr(media, "file_id", None)
        if file_id:
            return file_id
    return None


async def _preupload_media(client, kind, media, progress_callback, *, thumb=None, duration=0, width=0, height=0, title=None):
    """Upload media ke channel dump memakai send_* (mendukung progress upload nyata).

    Mengembalikan (file_id, dump_message). Bila gagal (mis. bot tak punya akses),
    kembalikan (None, None) supaya pemanggil fallback ke upload langsung.
    """
    for stream in (media, thumb):
        if hasattr(stream, "seek"):
            try:
                stream.seek(0)
            except Exception:
                pass
    try:
        if kind == "video":
            msg = await client.send_video(
                UPLOAD_DUMP_CHAT,
                media,
                thumb=thumb,
                duration=duration,
                width=width,
                height=height,
                supports_streaming=True,
                disable_notification=True,
                progress=progress_callback,
            )
            file_id = _extract_media_file_id(msg)
        elif kind == "audio":
            msg = await client.send_audio(
                UPLOAD_DUMP_CHAT,
                media,
                thumb=thumb,
                duration=duration,
                title=title,
                disable_notification=True,
                progress=progress_callback,
            )
            file_id = _extract_media_file_id(msg)
        elif kind == "photo":
            msg = await client.send_photo(
                UPLOAD_DUMP_CHAT,
                media,
                disable_notification=True,
                progress=progress_callback,
            )
            file_id = _extract_media_file_id(msg)
        else:
            return None, None

        if file_id:
            return file_id, msg
        if msg is not None:
            try:
                await msg.delete()
            except Exception:
                pass
    except Exception:
        logger.warning("Pre-upload ke channel dump gagal; fallback upload langsung", exc_info=True)
    return None, None


async def deliver_media(
    client,
    target,
    progress_bar,
    langs,
    kind,
    media,
    *,
    caption,
    reply_markup=None,
    thumb=None,
    duration=0,
    width=0,
    height=0,
    title=None,
):
    """Kirim media hasil download ke pesan inline sambil menampilkan progress upload nyata.

    Alur: reset progress bar ke fase "uploading" -> upload ke channel dump dengan
    progress -> dapat file_id -> edit pesan memakai file_id. Fallback ke upload
    langsung (tanpa progress) bila pre-upload gagal.
    """
    edit_func = getattr(target, "edit_message_media", None) or getattr(target, "edit_media", None)

    file_id, dump_msg = None, None
    if progress_bar is not None:
        progress_bar.reset(langs("progress_uploading"))
        file_id, dump_msg = await _preupload_media(
            client,
            kind,
            media,
            progress_bar.update,
            thumb=thumb,
            duration=duration,
            width=width,
            height=height,
            title=title,
        )

    source = file_id or media
    use_thumb = None if file_id else thumb
    if not file_id:
        # Fallback upload langsung dari BytesIO: pastikan pointer di awal
        for stream in (source, use_thumb):
            if hasattr(stream, "seek"):
                try:
                    stream.seek(0)
                except Exception:
                    pass
    if kind == "video":
        input_media = InputMediaVideo(
            media=source,
            thumb=use_thumb,
            caption=caption,
            duration=duration,
            width=width,
            height=height,
            supports_streaming=True,
        )
    elif kind == "audio":
        input_media = InputMediaAudio(
            media=source,
            thumb=use_thumb,
            caption=caption,
            duration=duration,
            title=title,
        )
    else:
        input_media = InputMediaPhoto(media=source, caption=caption)

    try:
        try:
            return await edit_func(input_media, reply_markup=reply_markup)
        except Exception:
            # Bila file_id ternyata tersimpan Telegram sebagai document (mp4 tidak
            # faststart / codec tak dikenal), edit sebagai InputMediaVideo bisa
            # ditolak. Kirim ulang sebagai document supaya file tetap terkirim.
            if kind == "video" and file_id:
                logger.warning("Edit inline sebagai video gagal; fallback ke document", exc_info=True)
                return await edit_func(
                    InputMediaDocument(media=source, caption=caption),
                    reply_markup=reply_markup,
                )
            raise
    finally:
        if dump_msg is not None:
            try:
                await dump_msg.delete()
            except Exception:
                pass


async def stream_download_to_bytesio(url, progress_callback=None, *, filename="file", headers=None):
    """Unduh URL ke BytesIO secara streaming sambil melaporkan progress nyata.

    Memakai Tools.fetch (httpx) agar header/konfigurasi yang sudah bekerja tetap dipakai.
    Mengembalikan (BytesIO, total_bytes).
    """
    buffer = io.BytesIO()
    downloaded = 0
    total = 0
    async with Tools.fetch.stream("GET", url, headers=headers) as response:
        if response.status_code != 200:
            raise ValueError(f"HTTP {response.status_code}")
        total = int(response.headers.get("content-length") or 0)
        async for chunk in response.aiter_bytes(65536):
            buffer.write(chunk)
            downloaded += len(chunk)
            if progress_callback:
                await progress_callback(downloaded, total)
    if progress_callback and total == 0 and downloaded:
        # content-length tak diketahui: paksa render 100% di akhir
        await progress_callback(downloaded, downloaded)
    buffer.seek(0)
    buffer.name = filename
    return buffer, downloaded


# Batas & ekstensi untuk download anime via Google Drive.
# Telegram membatasi upload bot ~2GB, jadi file lebih besar (mis. arsip batch) ditolak.
GDRIVE_VIDEO_EXTS = (".mp4", ".mkv", ".webm", ".avi", ".ts", ".m4v", ".mov", ".flv")
MAX_ANIME_DL_BYTES = 2000 * 1024 * 1024
GDRIVE_UA = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/120.0 Safari/537.36"


class AnimeDownloadRejected(Exception):
    """Ditolak karena bukan video / terlalu besar / tidak bisa di-resolve (bukan error tak terduga)."""

    def __init__(self, reason: str):
        self.reason = reason
        super().__init__(reason)


def extract_gdrive_id(url: str):
    for pattern in (r"/file/d/([A-Za-z0-9_-]+)", r"[?&]id=([A-Za-z0-9_-]+)", r"/d/([A-Za-z0-9_-]+)"):
        match = re.search(pattern, str(url or ""))
        if match:
            return match.group(1)
    return None


async def gdrive_download_to_temp(url, progress_callback=None):
    """Resolve link Google Drive (metode confirm-token untuk file besar) lalu unduh ke file temp.

    Guard: hanya file video dan ukuran <= MAX_ANIME_DL_BYTES. Arsip (.rar/.zip) atau file
    terlalu besar akan menimbulkan AnimeDownloadRejected supaya pemanggil bisa menampilkan
    tombol link biasa (bukan tombol zonk).

    Mengembalikan (temp_path, filename).
    """
    file_id = extract_gdrive_id(url)
    if not file_id:
        raise AnimeDownloadRejected("invalid")

    timeout = httpx.Timeout(120.0, connect=30.0)
    async with httpx.AsyncClient(follow_redirects=True, timeout=timeout, verify=False, headers={"User-Agent": GDRIVE_UA}) as client:
        first_url = f"https://drive.google.com/uc?export=download&id={file_id}"
        # File besar -> Google menampilkan halaman konfirmasi HTML (kecil).
        # File kecil -> langsung mengembalikan file (aman untuk di-GET).
        try:
            first_resp = await client.get(first_url)
            first_resp.raise_for_status()
        except httpx.HTTPError:
            # File dihapus / tak bisa diakses (mis. 404) -> tolak rapi, bukan error mentah
            raise AnimeDownloadRejected("dead")
        content_type = (first_resp.headers.get("content-type") or "").lower()
        if "text/html" in content_type:
            text = first_resp.text
            # Format modern: <form id="download-form" action="..."> berisi input hidden
            # (id, export, confirm, uuid). Kumpulkan semua input lalu bentuk query.
            form_action = re.search(
                r'<form[^>]*id="download-form"[^>]*action="([^"]+)"', text
            ) or re.search(r'action="(https://drive\.usercontent\.google\.com/download[^"]*)"', text)
            inputs = {}
            for tag in re.findall(r"<input\b[^>]*>", text):
                name_m = re.search(r'name="([^"]+)"', tag)
                value_m = re.search(r'value="([^"]*)"', tag)
                if name_m:
                    inputs[name_m.group(1)] = unescape(value_m.group(1)) if value_m else ""

            if form_action and "confirm" in inputs:
                inputs.setdefault("id", file_id)
                inputs.setdefault("export", "download")
                direct_url = unescape(form_action.group(1)) + "?" + urlencode(inputs)
            else:
                # Fallback format lama (URL mengandung confirm=...)
                confirm = re.search(r"confirm=([0-9A-Za-z_-]+)", text)
                if not confirm:
                    raise AnimeDownloadRejected("no_confirm")
                direct_url = f"https://drive.usercontent.google.com/download?id={file_id}&export=download&confirm={confirm.group(1)}"
                uuid_match = re.search(r'name="uuid"\s+value="([^"]+)"', text)
                if uuid_match:
                    direct_url += f"&uuid={uuid_match.group(1)}"
        else:
            direct_url = str(first_resp.url)

        async with client.stream("GET", direct_url) as resp:
            try:
                resp.raise_for_status()
            except httpx.HTTPError:
                raise AnimeDownloadRejected("dead")
            resp_ct = (resp.headers.get("content-type") or "").lower()
            if "text/html" in resp_ct:
                raise AnimeDownloadRejected("blocked")

            disposition = resp.headers.get("content-disposition") or ""
            fn_match = re.search(r'filename\*?=(?:UTF-8\'\')?"?([^"\r\n;]+)', disposition)
            filename = unquote(fn_match.group(1)).strip() if fn_match else f"{file_id}.mp4"
            ext = os.path.splitext(filename)[1].lower()
            total = int(resp.headers.get("content-length") or 0)

            # Tolak non-video (arsip batch .rar/.zip dll)
            if ext and ext not in GDRIVE_VIDEO_EXTS and not resp_ct.startswith("video/"):
                raise AnimeDownloadRejected("not_video")
            if total and total > MAX_ANIME_DL_BYTES:
                raise AnimeDownloadRejected("too_large")

            suffix = ext if ext in GDRIVE_VIDEO_EXTS else ".mp4"
            fd, temp_path = tempfile.mkstemp(suffix=suffix)
            os.close(fd)
            downloaded = 0
            try:
                with open(temp_path, "wb") as fp:
                    async for chunk in resp.aiter_bytes(262144):
                        fp.write(chunk)
                        downloaded += len(chunk)
                        if downloaded > MAX_ANIME_DL_BYTES:
                            raise AnimeDownloadRejected("too_large")
                        if progress_callback:
                            await progress_callback(downloaded, total or downloaded)
            except BaseException:
                if os.path.exists(temp_path):
                    try:
                        os.remove(temp_path)
                    except Exception:
                        pass
                raise
            if progress_callback and not total and downloaded:
                await progress_callback(downloaded, downloaded)
            return temp_path, filename


async def stream_download_to_file(url, progress_callback=None, *, headers=None, suffix=".mp4", max_bytes=MAX_ANIME_DL_BYTES):
    """Unduh URL (mis. mp4 langsung) ke file temp secara streaming + progress nyata.

    Guard ukuran <= max_bytes (limit upload Telegram). Mengembalikan path file temp.
    """
    timeout = httpx.Timeout(120.0, connect=30.0)
    fd, temp_path = tempfile.mkstemp(suffix=suffix)
    os.close(fd)
    downloaded = 0
    total = 0
    try:
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=timeout,
            verify=False,
            headers=headers or {"User-Agent": GDRIVE_UA},
        ) as client:
            async with client.stream("GET", url) as resp:
                resp.raise_for_status()
                ctype = (resp.headers.get("content-type") or "").lower()
                # Tolak halaman embed/HTML supaya tidak mengunduh file rusak
                if "text/html" in ctype:
                    raise AnimeDownloadRejected("not_video")
                total = int(resp.headers.get("content-length") or 0)
                if total and total > max_bytes:
                    raise AnimeDownloadRejected("too_large")
                with open(temp_path, "wb") as fp:
                    async for chunk in resp.aiter_bytes(262144):
                        fp.write(chunk)
                        downloaded += len(chunk)
                        if downloaded > max_bytes:
                            raise AnimeDownloadRejected("too_large")
                        if progress_callback:
                            await progress_callback(downloaded, total or downloaded)
        if progress_callback and not total and downloaded:
            await progress_callback(downloaded, downloaded)
        return temp_path
    except BaseException:
        if os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass
        raise


def make_progress_bar(client, target, langs):
    """Bikin TelegramProgressBar dengan label bahasa yang konsisten."""
    return TelegramProgressBar(
        client,
        target,
        langs("preparing"),
        labels={
            "running": langs("progress_running"),
            "processed": langs("progress_processed"),
            "speed": langs("progress_speed"),
            "of": langs("progress_of"),
            "eta": langs("progress_eta"),
        },
    )


async def thumbnail_input_media(thumbnail: str, caption: str, fetch_remote: bool = False):
    thumbnail_url = str(thumbnail or "").strip()
    if not thumbnail_url:
        return None

    if not fetch_remote:
        return InputMediaPhoto(thumbnail_url, caption=caption)

    try:
        response = await Tools.fetch.get(thumbnail_url, headers=FILM_THUMBNAIL_HEADERS, follow_redirects=True)
        content_type = str(response.headers.get("content-type") or "").lower()
        if response.status_code == 200 and content_type.startswith("image/"):
            photo = io.BytesIO(response.content)
            extension = content_type.split("/", 1)[1].split(";", 1)[0] or "jpg"
            if extension == "jpeg":
                extension = "jpg"
            photo.name = f"thumbnail.{extension}"
            return InputMediaPhoto(photo, caption=caption)
    except Exception:
        logger.error(traceback.format_exc())

    return None


async def preupload_thumbnail_file_id(client, thumbnail_url):
    """Unduh poster lalu pre-upload ke channel dump untuk memperoleh photo file_id.

    Pesan inline tidak bisa mengunggah media baru, dan Telegram sering gagal
    mengambil URL poster (error WEBPAGE_MEDIA_EMPTY). Jadi kita unduh sendiri
    memakai header browser, upload ke channel dump untuk dapat file_id, lalu
    file_id itulah yang dipakai untuk edit pesan inline. Mengembalikan file_id
    atau None bila gagal.
    """
    url = str(thumbnail_url or "").strip()
    if not url or not url.startswith("http") or client is None:
        return None

    try:
        response = await Tools.fetch.get(
            url,
            headers={"User-Agent": GDRIVE_UA, **FILM_THUMBNAIL_HEADERS},
            follow_redirects=True,
        )
        content_type = str(response.headers.get("content-type") or "").lower()
        if response.status_code != 200 or not content_type.startswith("image/"):
            return None
        photo = io.BytesIO(response.content)
        extension = content_type.split("/", 1)[1].split(";", 1)[0] or "jpg"
        photo.name = f"thumbnail.{'jpg' if extension == 'jpeg' else extension}"
    except Exception:
        logger.error(traceback.format_exc())
        return None

    file_id, dump_msg = await _preupload_media(client, "photo", photo, None)
    if dump_msg is not None:
        try:
            await dump_msg.delete()
        except Exception:
            pass
    return file_id


async def valid_user(client, iq, langs):
    users = ctx.session.get_list()
    if iq.from_user.id not in users:
        buttons_owner = ikb(
            [[(langs("btn_order_bot"), f"https://t.me/{client.me.username}?start", "url", ButtonStyle.SUCCESS)]]
        )
        await client.answer_inline_query(
            iq.id,
            cache_time=0,
            results=[
                InlineQueryResultArticle(
                    title=langs("cb_only_member"),
                    input_message_content=InputTextMessageContent(langs("cb_order_bot")),
                    thumb_url=URL_LOGO,
                    reply_markup=buttons_owner,
                )
            ],
        )
        return False
    return True


keywords_list = [
    "help",
    "calc",
    "google",
    "anime",
    "anichin",
    "donghua",
    "drakor",
    "dracin",
    "dramabox",
    "lk21",
    "youtube",
    "pinterest",
    "spotify",
    "tiktok",
]


def inline_no_result(langs, section: str, query: str, reply_markup=None):
    lang = langs(section)
    return InlineQueryResultArticle(
        title=lang["no_result_title"],
        description=lang["no_result_desc"],
        input_message_content=InputTextMessageContent(lang["no_result_msg"].format(query)),
        thumb_url=URL_LOGO,
        reply_markup=reply_markup,
    )


def inline_search_again_button(langs, query: str):
    return [(langs("btn_search_inline"), query, "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]


def episode_nav_rows(langs, back_callback: str, prev_callback: str | None = None, next_callback: str | None = None):
    back_button = (langs("btn_episode_back"), back_callback, ButtonStyle.DANGER)

    if prev_callback and next_callback:
        return [[
            (langs("btn_episode_prev"), prev_callback, ButtonStyle.SUCCESS),
            back_button,
            (langs("btn_episode_next"), next_callback, ButtonStyle.SUCCESS),
        ]]

    rows = []
    if next_callback:
        rows.append([(langs("btn_episode_next"), next_callback, ButtonStyle.SUCCESS)])
    if prev_callback:
        rows.append([(langs("btn_episode_prev"), prev_callback, ButtonStyle.SUCCESS)])
    rows.append([back_button])
    return rows


def html_to_visible_text(text: str) -> str:
    text = re.sub(r"<emoji id=\d+>(.*?)</emoji>", r"\1", str(text or ""))
    text = re.sub(r"<[^>]+>", "", text)
    return unescape(text)


def limit_media_caption(caption: str, limit: int = TELEGRAM_MEDIA_CAPTION_LIMIT) -> str:
    visible_text = html_to_visible_text(caption).strip()
    if len(visible_text) <= limit:
        return caption

    suffix = "..."
    shortened_text = visible_text[: limit - len(suffix)].rstrip() + suffix
    return f"<blockquote expandable>{escape(shortened_text)}</blockquote>"


def message_has_media(message) -> bool:
    return bool(
        message
        and (
            getattr(message, "photo", None)
            or getattr(message, "video", None)
            or getattr(message, "audio", None)
            or getattr(message, "document", None)
            or getattr(message, "animation", None)
        )
    )


class CallbackEditTarget:
    def __init__(self, callback):
        self.callback = callback

    async def edit_text(self, text, **kwargs):
        return await self.callback.edit_message_text(text, **kwargs)

    async def edit_media(self, media, **kwargs):
        return await self.callback.edit_message_media(media, **kwargs)

    async def edit_message_text(self, text, **kwargs):
        return await self.edit_text(text, **kwargs)

    async def edit_message_media(self, media, **kwargs):
        return await self.edit_media(media, **kwargs)


def callback_edit_target(callback, edit_result=None):
    if edit_result and (
        hasattr(edit_result, "edit_text")
        or hasattr(edit_result, "edit_message_text")
    ):
        return edit_result
    return CallbackEditTarget(callback)


async def replace_callback_message_text(client, callback, text, **kwargs):
    message = getattr(callback, "message", None)
    if not message_has_media(message):
        edit_result = await callback.edit_message_text(text, **kwargs)
        return callback_edit_target(callback, edit_result)

    chat = getattr(message, "chat", None)
    chat_id = getattr(chat, "id", None)
    if chat_id:
        try:
            await message.delete()
            return await client.send_message(chat_id, text, **kwargs)
        except Exception:
            logger.warning("Failed to replace media callback message with text", exc_info=True)

    edit_result = await callback.edit_message_text(text, **kwargs)
    return callback_edit_target(callback, edit_result)


@mycmd(inline_chose="^(yt|youtube|spotify|spot|tiktok|tt|pint|pinterest|google|anime|anichin|donghua|drakor|dracin|dramabox|lk21|sc|soundcloud)", scope="bot")
async def _(client, chosen_result, langs):
    if chosen_result.query.startswith("yt ") or chosen_result.query.startswith("youtube "):
        return await youtube_chosen_callback(client, chosen_result, langs)
    elif chosen_result.query.startswith("tt ") or chosen_result.query.startswith("tiktok "):
        return await handle_tiktok_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("pint ") or chosen_result.query.startswith("pinterest "):
        return await handle_pinterest_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("spot ") or chosen_result.query.startswith("spotify "):
        return await spotify_chosen_callback(client, chosen_result, langs)
    elif chosen_result.query.startswith("google "):
        return await handle_google_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("anime "):
        return await handle_anime_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("anichin "):
        return await handle_anichin_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("donghua "):
        return await handle_donghua_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("drakor "):
        return await handle_drakor_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("dracin "):
        return await handle_dracin_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("dramabox "):
        return await handle_dramabox_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("lk21 "):
        return await handle_lk21_result(client, chosen_result, langs)
    elif chosen_result.query.startswith("sc ") or chosen_result.query.startswith("soundcloud "):
        return await soundcloud_chosen_callback(client, chosen_result, langs)


@mycmd(inline=r"^$", scope="bot")
async def inline_help_func(_, inline_query, langs):
    answerss = []

    def chunks(lst, n):
        for i in range(0, len(lst), n):
            yield lst[i : i + n]

    button_list = [(i, i, "switch_inline_query_current_chat") for i in keywords_list]
    keyboard = list(chunks(button_list, 4))

    buttons = ikb(keyboard)
    buttons_owner = ikb([[(langs("my_owner"), str(OWNER_ID), "user_id", ButtonStyle.SUCCESS)]])

    answerss.extend(
        [
            InlineQueryResultArticle(
                id=str(uuid4()),
                title=langs("inline_help_func")["title"],
                description=langs("inline_help_func")["desc"],
                input_message_content=InputTextMessageContent(langs("inline_help_func")["input_msg"]),
                thumb_url=URL_LOGO,
                reply_markup=buttons,
            ),
            InlineQueryResultArticle(
                id=str(uuid4()),
                title=langs("inline_help_func")["source_code"],
                description=langs("inline_help_func")["buy_source_code"],
                input_message_content=InputTextMessageContent(langs("inline_help_func")["here_my_owner"]),
                thumb_url=URL_LOGO,
                reply_markup=buttons_owner,
            ),
        ]
    )

    return await inline_query.answer(answerss, cache_time=0, is_personal=True)


@mycmd(inline="^cat_", scope="bot")
async def inline_cat(client, inline_query, langs):
    parts = inline_query.query.split()
    uniq = str(parts[1]) if len(parts) > 1 else str(uuid4())[:8]
    buttons = ikb(
        [
            [(langs("btn_refresh"), f"refresh_cat_{uniq}", ButtonStyle.SUCCESS)],
        ]
    )
    r = await Tools.fetch.get("https://api.thecatapi.com/v1/images/search")
    if r.status_code == 200:
        data = r.json()
        cat_url = data[0]["url"]
        if cat_url.endswith(".gif"):
            results = InlineQueryResultAnimation(
                animation_url=cat_url,
                title=langs("inline_cat")["title"],
                reply_markup=buttons,
                caption=langs("inline_cat")["caption"],
            )
        else:
            results = InlineQueryResultPhoto(
                photo_url=cat_url,
                title=langs("inline_cat")["title"],
                reply_markup=buttons,
                caption=langs("inline_cat")["caption"],
            )
    else:
        results = InlineQueryResultArticle(
            title=langs("inline_cat")["error_title"],
            input_message_content=InputTextMessageContent(langs("inline_cat")["fetch_failed"]),
        )

    return await inline_query.answer([results], cache_time=0, is_personal=True)


@mycmd(callback="^refresh_cat", scope="bot")
async def refresh_cat(client, callback_query, langs):
    if not callback_query.from_user:
        return await callback_query.answer()
    if callback_query.from_user.id not in ctx.session.get_list():
        return await callback_query.answer(langs("dont_click_not_member").format(ctx.bot.me.username), True)
    uniq = str(callback_query.data.split("_")[2])
    await callback_query.answer(langs("cbproses_alert"), True)
    buttons = ikb(
        [
            [(langs("btn_refresh"), f"refresh_cat_{uniq}", ButtonStyle.SUCCESS)],
        ]
    )
    r = await Tools.fetch.get("https://api.thecatapi.com/v1/images/search")
    if r.status_code == 200:
        data = r.json()
        cat_url = data[0]["url"]
        if cat_url.endswith(".gif"):
            await callback_query.edit_message_animation(
                cat_url,
                caption=langs("inline_cat")["caption"],
                reply_markup=buttons,
            )
        else:
            await callback_query.edit_message_media(
                InputMediaPhoto(media=cat_url, caption=langs("inline_cat")["caption"]),
                reply_markup=buttons,
            )
    else:
        await callback_query.edit_message_text(langs("cberror").format(client.gagal, r.status_code))


@mycmd(inline="^google", scope="bot")
async def google_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return
    text = inline_query.query.split(maxsplit=1)[1]
    encoded_text = HTML.clean_text(text)

    try:
        response = await Tools.fetch.get(
            "https://api.neoxr.eu/api/google",
            params={"q": encoded_text, "apikey": API_NEOXR},
        )
        data_result = response.json()
        if not data_result.get("status"):
            search_results = []
        else:
            search_results = data_result.get("data", [])[:20]
    except Exception:
        logger.error(traceback.format_exc())
        search_results = []

    if not search_results:
        results = inline_no_result(langs, "inline_google_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)

    results = []
    text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))

    for i, result in enumerate(search_results[:15]):
        link = str(result.get("url") or "").strip()
        title = str(result.get("title") or langs("inline_google_search")["default_title"]).strip()
        snippet = str(result.get("description") or "").strip()

        if not link:
            continue

        if not link.startswith("http"):
            valid_link = f"https:{link}"
        else:
            valid_link = link

        search_id = str(uuid4())[:8]

        search_data = {
            "link": valid_link,
            "title": title,
            "snippet": snippet,
            "query": text,
            "index": i + 1,
        }
        ctx.state.set(search_id, search_data)

        title_display = title[:60] + "..." if len(title) > 60 else title
        snippet_display = snippet[:80] + "..." if len(snippet) > 80 else snippet
        results.append(
            InlineQueryResultArticle(
                id=search_id,
                title=f"🔍 {title_display}",
                description=snippet_display,
                input_message_content=InputTextMessageContent(
                    langs("inline_google_search")["loading"],
                    parse_mode=ParseMode.HTML,
                ),
                url=valid_link,
                thumb_url="https://te.legra.ph/file/ed8ea62ae636793000bb4.jpg",
                reply_markup=ikb([[(text_btn, "noop", ButtonStyle.DANGER)]]),
            )
        )

    if not results:
        results = [inline_no_result(langs, "inline_google_search", text)]

    return await inline_query.answer(results, cache_time=0, is_personal=True)


# Sumber anime: keyrafara otakudesu -> metadata lengkap (info) + daftar episode.
# Link download berupa redirector link.desustream.com; Pixeldrain (PDrain) bisa
# diresolusi jadi direct download.
OTAKUDESU_ENDPOINT = "https://www.keyrafara.com/streaming/otakudesu"


def parse_otakudesu_inline_query(query: str):
    text = query.split(maxsplit=1)[1]
    match = re.search(r"\b(?:episode|eps|ep)\s*(\d+)\b$", text, re.IGNORECASE)
    if match:
        title = text[: match.start()].strip()
        return title or text, int(match.group(1))

    parts = text.rsplit(maxsplit=1)
    if len(parts) == 2 and parts[1].isdigit():
        return parts[0].strip() or text, int(parts[1])

    return text, None


def _pixeldrain_direct_url(url):
    match = re.search(r"pixeldrain\.com/(?:u|api/file)/([A-Za-z0-9]+)", str(url or ""))
    return f"https://pixeldrain.com/api/file/{match.group(1)}" if match else None


def select_otakudesu_download_url(item):
    """Pilih link download otakudesu, prioritas Pixeldrain kualitas tertinggi.

    Semua link download otakudesu berupa redirector `link.desustream.com` yang perlu
    diresolusi saat unduh. Pixeldrain (host "PDrain") paling andal karena bisa
    dijadikan direct download; host lain hanya jadi kandidat tombol link.
    """
    downloads = (item.get("stream") or {}).get("downloads") or []
    quality_rank = {"1080p": 4, "720p": 3, "480p": 2, "360p": 1}

    def _best(hosts):
        cands = [d for d in downloads if str(d.get("host") or "").lower() in hosts and d.get("url")]
        if not cands:
            return None
        cands.sort(key=lambda d: quality_rank.get(str(d.get("quality") or "").lower(), 0), reverse=True)
        return cands[0]["url"]

    return _best({"pdrain", "pixeldrain"}) or _best({"otakufiles", "kraken", "mega", "vidhide"}) or "#"


async def resolve_otakudesu_download(url):
    """Resolusi redirector link.desustream.com -> URL host asli.

    Hanya Pixeldrain yang dikembalikan sebagai direct API URL (bisa distream ke
    Telegram). Host lain -> None supaya pemanggil menampilkan tombol link (bukan zonk).
    """
    url = str(url or "").strip()
    if not url or url == "#":
        return None

    direct = _pixeldrain_direct_url(url)
    if direct:
        return direct

    try:
        timeout = httpx.Timeout(30.0, connect=15.0)
        async with httpx.AsyncClient(
            follow_redirects=True,
            timeout=timeout,
            verify=False,
            headers={"User-Agent": GDRIVE_UA},
        ) as client:
            async with client.stream("GET", url) as resp:
                final_url = str(resp.url)
    except Exception:
        logger.warning("Gagal resolve link download otakudesu (desustream)", exc_info=True)
        return None

    return _pixeldrain_direct_url(final_url)


def sort_episodes_ascending(episodes):
    """Urutkan episode dari nomor terkecil ke terbesar (awal -> akhir).

    Sebagian API (mis. Otakudesu) mengembalikan episode terbaru lebih dulu
    (menurun), jadi daftar perlu diurutkan agar tombol tampil mulai dari
    episode 1, bukan dari episode terakhir.
    """
    def _key(item):
        index, episode = item
        raw = episode.get("episode") if isinstance(episode, dict) else episode
        match = re.search(r"\d+", str(raw or ""))
        return (int(match.group()) if match else index + 1, index)

    return [episode for _, episode in sorted(enumerate(episodes or []), key=_key)]


def normalize_otakudesu_payload(item, query, episode_number=None):
    genres = item.get("genres") or []
    episodes = sort_episodes_ascending(item.get("episodes") or [])
    current_episode = item.get("currentEpisode") or {}
    info = item.get("info") or {}
    synopsis = str(item.get("synopsis") or "-").strip() or "-"
    if len(synopsis) > 650:
        synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."

    # Otakudesu: streamUrl kosong, tonton via embed server (stream.servers / defaultEmbed).
    stream = item.get("stream") or {}
    servers = stream.get("servers") or []
    watch_url = (
        str(item.get("streamUrl") or "").strip()
        or (str(servers[0].get("url")) if servers and servers[0].get("url") else "")
        or str(stream.get("defaultEmbed") or "").strip()
        or str(item.get("embed") or item.get("player") or "#")
    )

    try:
        total_episodes = int(item.get("totalEpisodes") or len(episodes) or 0)
    except (TypeError, ValueError):
        total_episodes = len(episodes)

    return {
        "query": query,
        "episode_number": episode_number,
        # Otakudesu memakai key "thumb" (bukan "thumbnail").
        "title": str(item.get("title") or query).strip(),
        "thumbnail": str(item.get("thumb") or item.get("poster") or item.get("thumbnail") or URL_LOGO).strip() or URL_LOGO,
        "watch_url": watch_url or "#",
        "download_url": select_otakudesu_download_url(item) or "#",
        "sources": item.get("sources") or [],
        "synopsis": synopsis,
        "genres": ", ".join(str(g) for g in genres if g) or str(info.get("genre") or "N/A"),
        "status": str(info.get("status") or item.get("status") or "N/A"),
        "type": str(info.get("tipe") or info.get("type") or "Anime"),
        "release": str(info.get("tanggal rilis") or item.get("release") or "N/A"),
        "studio": str(info.get("studio") or "N/A"),
        "duration": str(info.get("durasi") or "N/A"),
        "score": str(info.get("skor") or item.get("score") or "N/A"),
        "producer": str(info.get("produser") or "N/A"),
        "total_episodes": total_episodes,
        "episodes": episodes,
        "current_episode": current_episode,
        "episode_title": str(current_episode.get("title") or "").strip(),
    }


@mycmd(inline="^anime", scope="bot")
async def anime_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text, episode_number = parse_otakudesu_inline_query(inline_query.query)
    try:
        params = {"query": text}
        if episode_number:
            params["episode"] = episode_number
        response = await Tools.fetch.get(OTAKUDESU_ENDPOINT, params=params)
        data_result = response.json()
        item = data_result.get("result") or {}
        if not data_result.get("status") or not item:
            results = inline_no_result(langs, "inline_anime_search", text)
            return await inline_query.answer([results], cache_time=0, is_personal=True)

        data = normalize_otakudesu_payload(item, text, episode_number)
        anime_id = str(uuid4())[:8]
        ctx.state.set(anime_id, data)

        title_display = data["title"][:60] + "..." if len(data["title"]) > 60 else data["title"]
        description = langs("inline_anime_search")["desc"].format(
            data.get("type") or "Anime", data.get("score") or "N/A"
        )
        text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))
        result = InlineQueryResultArticle(
            id=anime_id,
            title=f"🎬 {title_display}",
            description=description,
            input_message_content=InputTextMessageContent(
                langs("inline_anime_search")["loading"],
                parse_mode=ParseMode.HTML,
            ),
            thumb_url=data["thumbnail"],
            reply_markup=ikb([[(text_btn, "noop", ButtonStyle.PRIMARY)]]),
        )
        return await inline_query.answer([result], cache_time=0, is_personal=True)
    except Exception:
        logger.error(traceback.format_exc())
        results = inline_no_result(langs, "inline_anime_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)



def parse_anichin_inline_query(query: str):
    text = query.split(maxsplit=1)[1]
    match = re.search(r"\b(?:episode|eps|ep)\s*(\d+)\b$", text, re.IGNORECASE)
    if match:
        title = text[: match.start()].strip()
        return title or text, int(match.group(1))

    parts = text.rsplit(maxsplit=1)
    if len(parts) == 2 and parts[1].isdigit():
        return parts[0].strip() or text, int(parts[1])

    return text, None


def anichin_episode_sort_number(episode, fallback_index: int):
    raw_episode = episode.get("episode") if isinstance(episode, dict) else episode
    match = re.search(r"\d+", str(raw_episode or ""))
    if match:
        return int(match.group())
    return fallback_index + 1


def sort_anichin_episodes(episodes):
    return [
        episode
        for _, episode in sorted(
            enumerate(episodes or []),
            key=lambda item: (anichin_episode_sort_number(item[1], item[0]), item[0]),
        )
    ]


def normalize_anichin_payload(item, query, episode_number=None):
    info = item.get("info") or {}
    stream = item.get("stream") or {}
    episodes = sort_anichin_episodes(item.get("episodes") or [])
    genres = item.get("genres") or []
    current_episode = item.get("currentEpisode") or {}
    downloads = stream.get("downloads") or []
    servers = stream.get("servers") or []

    title = str(item.get("title") or current_episode.get("title") or query).strip()
    synopsis = str(item.get("synopsis") or "-").strip()
    if len(synopsis) > 650:
        synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."

    return {
        "query": query,
        "episode_number": episode_number,
        "title": title,
        "episode_title": str(current_episode.get("title") or title).strip(),
        "thumbnail": str(item.get("thumbnail") or item.get("poster") or URL_LOGO).strip() or URL_LOGO,
        "watch_url": str(item.get("streamUrl") or item.get("embed") or stream.get("defaultEmbed") or "#").strip() or "#",
        "synopsis": synopsis,
        "genres": ", ".join(str(genre) for genre in genres if genre) or "N/A",
        "status": str(info.get("status") or "N/A"),
        "network": str(info.get("network") or "N/A"),
        "studio": str(info.get("studio") or "N/A"),
        "released": str(info.get("released") or "N/A"),
        "duration": str(info.get("duration") or "N/A"),
        "season": str(info.get("season") or "N/A"),
        "country": str(info.get("country") or "N/A"),
        "type": str(info.get("type") or "N/A"),
        "total_episodes": item.get("totalEpisodes") or len(episodes) or info.get("episodes") or 0,
        "episodes": episodes,
        "current_episode": current_episode,
        "servers": servers,
        "downloads": downloads,
        "download_url": select_anichin_download_url(servers, downloads),
    }


def select_anichin_download_url(servers, downloads):
    server_priority = ("ok.ru", "rumble.com")
    for provider in server_priority:
        for server in servers:
            if provider in str(server.get("provider") or "").lower() and server.get("embed_url"):
                return server["embed_url"]

    host_priority = ("pixeldrain", "mediafire", "mirrored", "terabox")
    for host in host_priority:
        for download in downloads:
            for quality in download.get("qualities", []) or []:
                for link in quality.get("links", []) or []:
                    link_host = str(link.get("host") or "").lower()
                    if host in link_host and link.get("url"):
                        return link["url"]

    return "#"


def build_anichin_caption(data, langs):
    return langs("inline_anichin_search")["msg_result"].format(
        escape(data["title"]),
        escape(str(data.get("episode_title") or "N/A")),
        escape(str(data.get("status") or "N/A")),
        escape(str(data.get("type") or "N/A")),
        escape(str(data.get("network") or "N/A")),
        escape(str(data.get("studio") or "N/A")),
        escape(str(data.get("released") or "N/A")),
        escape(str(data.get("duration") or "N/A")),
        escape(str(data.get("season") or "N/A")),
        escape(str(data.get("country") or "N/A")),
        escape(str(data.get("genres") or "N/A")),
        escape(str(data.get("total_episodes") or "N/A")),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )


def build_anichin_buttons(result_id, data, langs):
    # Halaman detail: hanya daftar episode + cari lagi. Tonton/Unduh muncul
    # setelah episode dipilih. Fallback tonton/unduh hanya bila tak ada daftar episode.
    rows = []
    if data.get("episodes"):
        rows.append([(langs("inline_anichin_search")["btn_episodes"], f"anichin_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    else:
        watch_download_row = []
        if data.get("watch_url") and data["watch_url"] != "#":
            watch_download_row.append((langs("inline_anichin_search")["btn_watch"], data["watch_url"], "url", ButtonStyle.PRIMARY))
        if data.get("download_url") and data["download_url"] != "#":
            watch_download_row.append((langs("inline_anichin_search")["btn_dl"], f"dlanichin_{result_id}", ButtonStyle.PRIMARY))
        if watch_download_row:
            rows.append(watch_download_row)
    rows.append([(langs("btn_search_inline"), f"anichin {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)])
    return ikb(rows)


async def edit_anichin_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("thumbnail")
    if thumbnail:
        file_id = await preupload_thumbnail_file_id(getattr(target, "_client", None), thumbnail)
        media = (
            InputMediaPhoto(file_id, caption=caption)
            if file_id
            else InputMediaPhoto(str(thumbnail), caption=caption)
        )
        try:
            return await target.edit_message_media(media, reply_markup=buttons)
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


@mycmd(inline="^anichin", scope="bot")
async def anichin_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text, episode_number = parse_anichin_inline_query(inline_query.query)
    try:
        params = {"query": text}
        if episode_number:
            params["episode"] = episode_number
        response = await Tools.fetch.get("https://www.keyrafara.com/streaming/anichin", params=params)
        data_result = response.json()
        item = data_result.get("result") or {}
        if not data_result.get("status") or not item:
            results = inline_no_result(langs, "inline_anichin_search", text)
            return await inline_query.answer([results], cache_time=0, is_personal=True)

        data = normalize_anichin_payload(item, text, episode_number)
        anichin_id = str(uuid4())[:8]
        ctx.state.set(anichin_id, data)
        title_display = data["title"][:50] + "..." if len(data["title"]) > 50 else data["title"]
        description = langs("inline_anichin_search")["desc"].format(
            data.get("type") or "N/A",
            data.get("total_episodes") or "N/A",
            data.get("status") or "N/A",
        )
        text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))
        result = InlineQueryResultArticle(
            id=anichin_id,
            title=langs("inline_anichin_search")["title"].format(title_display),
            description=description[:120],
            input_message_content=InputTextMessageContent(
                langs("inline_anichin_search")["loading"],
                parse_mode=ParseMode.HTML,
            ),
            thumb_url=data["thumbnail"],
            reply_markup=ikb([[(text_btn, "noop", ButtonStyle.DANGER)]]),
        )
        return await inline_query.answer([result], cache_time=0, is_personal=True)
    except Exception:
        logger.error(traceback.format_exc())
        results = inline_no_result(langs, "inline_anichin_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)


@mycmd(inline="^donghua", scope="bot")
async def donghua_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text, episode_number = parse_donghua_inline_query(inline_query.query)
    try:
        params = {"query": text}
        if episode_number:
            params["episode"] = episode_number
        response = await Tools.fetch.get("https://www.keyrafara.com/streaming/donghub", params=params)
        data_result = response.json()
        item = data_result.get("result") or {}
        if not data_result.get("status") or not item:
            results = inline_no_result(langs, "inline_donghua_search", text)
            return await inline_query.answer([results], cache_time=0, is_personal=True)

        data = normalize_donghub_payload(item, text, episode_number)
        donghua_id = str(uuid4())[:8]
        ctx.state.set(donghua_id, data)
        title_display = data["title"][:50] + "..." if len(data["title"]) > 50 else data["title"]
        description = langs("inline_donghua_search")["desc"].format(
            data.get("current_episode") or "N/A",
            data.get("total_episodes") or "N/A",
            data.get("genres") or "N/A",
        )
        text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))
        result = InlineQueryResultArticle(
            id=donghua_id,
            title=langs("inline_donghua_search")["title"].format(title_display),
            description=description[:120],
            input_message_content=InputTextMessageContent(
                langs("inline_donghua_search")["loading"],
                parse_mode=ParseMode.HTML,
            ),
            thumb_url=data["thumbnail"],
            reply_markup=ikb([[(text_btn, "noop", ButtonStyle.PRIMARY)]]),
        )
        return await inline_query.answer([result], cache_time=0, is_personal=True)
    except Exception:
        logger.error(traceback.format_exc())
        results = inline_no_result(langs, "inline_donghua_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)


@mycmd(inline="^drakor", scope="bot")
async def drakor_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text = inline_query.query.split(maxsplit=1)[1]
    encoded_text = HTML.clean_text(text)

    try:
        response = await Tools.fetch.get(
            "https://api.neoxr.eu/api/drakor",
            params={"q": encoded_text, "apikey": API_NEOXR},
        )
        data_result = response.json()
        if not data_result.get("status"):
            search_results = []
        else:
            search_results = data_result.get("data", [])[:20]
    except Exception:
        logger.error(traceback.format_exc())
        search_results = []

    if not search_results:
        results = inline_no_result(langs, "inline_drakor_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)

    results = []
    text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))

    for i, result in enumerate(search_results[:15]):
        link = str(result.get("url") or "").strip()
        title = str(result.get("title") or langs("inline_drakor_search")["default_title"]).strip()
        episode = str(result.get("episode") or "N/A").strip() or "N/A"
        release = str(result.get("release") or "N/A").strip() or "N/A"
        genre = result.get("genre") or []
        genre_text = ", ".join(map(str, genre)) if isinstance(genre, list) else str(genre or "N/A")

        if not link:
            continue

        drakor_id = str(uuid4())[:8]
        ctx.state.set(
            drakor_id,
            {
                "link": link,
                "title": title,
                "episode": episode,
                "release": release,
                "genre": genre_text,
                "query": text,
                "index": i + 1,
            },
        )

        title_display = title[:60] + "..." if len(title) > 60 else title
        description = langs("inline_drakor_search")["desc"].format(episode, release, genre_text)
        results.append(
            InlineQueryResultArticle(
                id=drakor_id,
                title=f"{i + 1}. 🎭 {title_display}",
                description=description[:120],
                input_message_content=InputTextMessageContent(
                    langs("inline_drakor_search")["loading"],
                    parse_mode=ParseMode.HTML,
                ),
                thumb_url=URL_LOGO,
                reply_markup=ikb([[(text_btn, "noop", ButtonStyle.PRIMARY)]]),
            )
        )

    if not results:
        results = [inline_no_result(langs, "inline_drakor_search", text)]

    return await inline_query.answer(results, cache_time=0, is_personal=True)


DRACHIN_IMAGE_BASE = "https://android2024.my.id/stream/drachin/masterstream/upload/"


def drachin_image_url(name):
    name = str(name or "").strip()
    if not name:
        return URL_LOGO
    if name.startswith("http"):
        return name
    return DRACHIN_IMAGE_BASE + quote(name)


def parse_drachin_episode_number(title, fallback=0):
    match = re.search(r"(?:eps?|episode)\s*0*(\d+)", str(title or ""), re.IGNORECASE)
    return int(match.group(1)) if match else fallback


def clean_drachin_series_title(name):
    title = re.sub(r"\((?:ongoing|completed|complete|tamat|end)\)", "", str(name or ""), flags=re.IGNORECASE)
    title = re.sub(r"\s*-\s*mini series", "", title, flags=re.IGNORECASE)
    title = re.sub(r"\s+", " ", title).strip()
    return title or str(name or "").strip()


def parse_drachin_year(*texts):
    for text in texts:
        match = re.search(r"(?:19|20)\d{2}", str(text or ""))
        if match:
            return match.group(0)
    return "N/A"


def extract_drachin_synopsis(html_text):
    text = strip_html(html_text or "")
    matches = list(re.finditer(r"sinopsis\s*:\s*", text, flags=re.IGNORECASE))
    if matches:
        text = text[matches[-1].end():].strip()
    if len(text) > 600:
        text = text[:600].rsplit(" ", 1)[0] + "..."
    return text or "-"


@mycmd(inline="^dracin", scope="bot")
async def dracin_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text = inline_query.query.split(maxsplit=1)[1]

    try:
        data_result = await drachin.search(text, page=1, count=30)
        posts = (data_result or {}).get("posts") or []
    except Exception:
        logger.error(traceback.format_exc())
        posts = []

    if not posts:
        results = inline_no_result(langs, "inline_dracin_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)

    results = []
    text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))
    seen = set()

    for post in posts:
        cat_id = post.get("cat_id")
        if cat_id is None or cat_id in seen:
            continue
        seen.add(cat_id)

        title = clean_drachin_series_title(
            post.get("category_name") or post.get("news_title") or langs("inline_dracin_search")["default_title"]
        )
        year = parse_drachin_year(post.get("category_name"), post.get("news_title"), post.get("news_date"))
        thumbnail = drachin_image_url(post.get("news_image"))
        latest_episode = parse_drachin_episode_number(post.get("news_title"))

        dracin_id = str(uuid4())[:8]
        ctx.state.set(
            dracin_id,
            {
                "cat_id": cat_id,
                "title": title,
                "year": year,
                "thumbnail": thumbnail,
                "latest_episode": latest_episode,
                "query": text,
                "index": len(results) + 1,
            },
        )

        title_display = title[:60] + "..." if len(title) > 60 else title
        description = langs("inline_dracin_search")["desc"].format(year, latest_episode or "N/A")
        results.append(
            InlineQueryResultArticle(
                id=dracin_id,
                title=f"{len(results) + 1}. 🏮 {title_display}",
                description=description[:120],
                input_message_content=InputTextMessageContent(langs("inline_dracin_search")["loading"], parse_mode=ParseMode.HTML),
                thumb_url=thumbnail,
                reply_markup=ikb([[(text_btn, "noop", ButtonStyle.PRIMARY)]]),
            )
        )
        if len(results) >= 15:
            break

    if not results:
        results = [inline_no_result(langs, "inline_dracin_search", text)]

    return await inline_query.answer(results, cache_time=0, is_personal=True)


@mycmd(inline="^dramabox", scope="bot")
async def dramabox_search_func(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text, episode_number = parse_dramabox_inline_query(inline_query.query)
    try:
        response = await Tools.fetch.get(
            "https://www.keyrafara.com/drama/dramabox-search",
            params={"q": text, "page": 1, "lang": "in"},
            headers={"User-Agent": "Mozilla/5.0"},
        )
        data_result = response.json()
        payload = data_result.get("result") or {}
        items = payload.get("items") or []
        if not data_result.get("status") or not items:
            results = inline_no_result(langs, "inline_dramabox_search", text)
            return await inline_query.answer([results], cache_time=0, is_personal=True)

        results = []
        for item in items[:20]:
            data = normalize_dramabox_search_payload(item, text, episode_number)
            result_id = str(uuid4())[:8]
            ctx.state.set(result_id, data)
            title_display = data["title"][:50] + "..." if len(data["title"]) > 50 else data["title"]
            description = langs("inline_dramabox_search")["desc"].format(
                data.get("play_count") or "N/A",
                data.get("tags") or "N/A",
            )
            results.append(
                InlineQueryResultArticle(
                    id=result_id,
                    title=langs("inline_dramabox_search")["title"].format(title_display),
                    description=description[:120],
                    input_message_content=InputTextMessageContent(
                        langs("inline_dramabox_search")["loading"],
                        parse_mode=ParseMode.HTML,
                    ),
                    thumb_url=data["thumbnail"],
                    reply_markup=ikb([[(clean_emoji(langs("cbproses_msg").format(ctx.bot.proses)), "noop", ButtonStyle.PRIMARY)]]),
                )
            )
        return await inline_query.answer(results, cache_time=0, is_personal=True)
    except Exception:
        logger.error(traceback.format_exc())
        results = inline_no_result(langs, "inline_dramabox_search", text)
        return await inline_query.answer([results], cache_time=0, is_personal=True)


@mycmd(inline="^lk21", scope="bot")
async def lk21_search_func_v2(_, inline_query, langs):
    if len(inline_query.query.split()) < 2:
        return

    text = inline_query.query.split(maxsplit=1)[1]
    endpoints = [
        ("https://www.keyrafara.com/streaming/lk21", False),
        ("https://www.keyrafara.com/streaming/lk21-series", True),
    ]
    results = []

    for endpoint, is_series in endpoints:
        try:
            response = await Tools.fetch.get(
                endpoint,
                params={"query": text, "server": "auto"},
            )
            data_result = response.json()

            if not data_result.get("status") or not data_result.get("result"):
                continue

            item = data_result.get("result") or {}
            detail = item.get("detail") or {}
            title = str(detail.get("title") or item.get("title") or langs("inline_lk21")["default_title"]).strip()
            poster = str(item.get("poster") or URL_LOGO).strip() or URL_LOGO
            year = str(detail.get("year") or "N/A")
            rating = str(detail.get("rating") or "N/A")
            age_rating = str(detail.get("ageRating") or "N/A")
            quality = str(detail.get("quality") or "N/A")
            resolution = str(detail.get("resolution") or detail.get("duration") or "N/A")
            countries = ", ".join(str(country) for country in (detail.get("countries") or []) if country) or "N/A"
            genres = ", ".join(str(genre) for genre in (detail.get("genres") or []) if genre) or "N/A"
            synopsis = str(detail.get("synopsis") or "-").strip()
            if len(synopsis) > 650:
                synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."
            director = str(detail.get("director") or "N/A")
            cast = ", ".join(str(actor) for actor in (detail.get("cast") or []) if actor) or "N/A"
            subtitle = str(detail.get("subtitle") or "N/A")
            stream_link = str(item.get("streamUrl") or item.get("embedUrl") or "#").strip() or "#"
            dl_link = str(detail.get("downloadUrl") or "#").strip() or "#"
            item_type = langs("inline_lk21")["tv_series"] if is_series else langs("inline_lk21")["movie"]
            emoji = "📺" if is_series else "🎬"
            season = item.get("season")
            episode = item.get("episode")

            lk21_id = str(uuid4())[:8]
            ctx.state.set(
                lk21_id,
                {
                    "title": title,
                    "link": stream_link,
                    "dl_link": dl_link,
                    "year": year,
                    "rating": rating,
                    "age_rating": age_rating,
                    "quality": quality,
                    "resolution": resolution,
                    "countries": countries,
                    "genres": genres,
                    "synopsis": synopsis,
                    "director": director,
                    "cast": cast,
                    "subtitle": subtitle,
                    "poster": poster,
                    "type": item_type,
                    "is_series": is_series,
                    "query": text,
                    "index": len(results),
                    "season": season,
                    "episode": episode,
                },
            )

            title_display = title[:50] + "..." if len(title) > 50 else title
            text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))
            episode_info = f" • S{season}E{episode}" if is_series and season and episode else ""
            results.append(
                InlineQueryResultArticle(
                    id=lk21_id,
                    title=f"{emoji} {title_display}",
                    description=f"{item_type}{episode_info} • {year} • {age_rating} • {quality} • {resolution}",
                    input_message_content=InputTextMessageContent(
                        langs("inline_lk21")["loading_details"].format(emoji, item_type),
                        parse_mode=ParseMode.HTML,
                    ),
                    thumb_url=poster,
                    reply_markup=ikb([[(text_btn, "noop", ButtonStyle.DANGER)]]),
                )
            )
        except Exception:
            logger.error(traceback.format_exc())

    if not results:
        results = [inline_no_result(langs, "inline_lk21", text)]

    return await inline_query.answer(results, cache_time=0, is_personal=True)


@mycmd(inline="^(youtube|yt)", scope="bot")
async def inline_youtube_search(_, inline_query, langs):
    answers = []

    if not await valid_user(_, inline_query, langs):
        return
    if len(inline_query.query.split()) < 2:
        return
    text = inline_query.query.split(maxsplit=1)[1]

    yt_search = await ctx.downloader_manager.search_youtube(text, limit=50)

    if not yt_search:
        buttons = ikb(
            [[(langs("btn_search_inline"), f"yt {text}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]]
        )
        answers.append(
            InlineQueryResultArticle(
                title=langs("inline_yt_search")["no_result_title"],
                description=langs("inline_yt_search")["no_result_desc"],
                input_message_content=InputTextMessageContent(
                    langs("inline_yt_search")["no_result_msg"].format(text)
                ),
                thumb_url=URL_LOGO,
                reply_markup=buttons,
            )
        )
        return await inline_query.answer(answers, cache_time=0, is_personal=True)

    for i, video in enumerate(yt_search[:50]):
        # AmonMusic Style: Proteksi data dari struktur objek maupun dictionary
        media_url = (
            getattr(video, "url", None) or 
            getattr(video, "link", None) or 
            (video.get("url") if isinstance(video, dict) else None) or
            (video.get("link") if isinstance(video, dict) else None)
        )

        video_id = getattr(video, "id", None) if not isinstance(video, dict) else video.get("id")
        video_title = (
            getattr(video, "title", langs("inline_yt_search")["default_title"])
            if not isinstance(video, dict)
            else video.get("title") or langs("inline_yt_search")["default_title"]
        )
        video_channel = (
            getattr(video, "channel", None)
            if not isinstance(video, dict)
            else video.get("channel")
        ) or "YouTube"
        video_duration = (
            getattr(video, "duration", None)
            if not isinstance(video, dict)
            else video.get("duration")
        ) or 0
        video_views = getattr(video, "view_count", 0) if not isinstance(video, dict) else video.get("view_count", 0)

        normalized_url = normalize_youtube_link(media_url, video_id)
        video_data = {
            "id": video_id or str(uuid4())[:8],
            "title": video_title,
            "channel": video_channel,
            "duration": video_duration,
            "views": video_views or 0,
            "url": normalized_url,
            "query": text,
            "index": i,
        }
        video_id_str = str(uuid4())[:8]
        ctx.state.set(video_id_str, video_data)

        title = video_title[:40] + "..." if len(video_title) > 40 else video_title
        description = f"{video_channel} • {format_duration(video_duration)}"
        text_btn = langs("cbproses_msg").format(ctx.bot.proses)
        text_btn = clean_emoji(text_btn)
        answers.append(
            InlineQueryResultArticle(
                id=video_id_str,
                title=langs("inline_yt_search")["result_title"].format(title),
                description=description,
                input_message_content=InputTextMessageContent(
                    langs("inline_yt_search")["loading"].format(video_title)
                ),
                thumb_url=f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg" if video_id else URL_LOGO,
                reply_markup=ikb([[(text_btn, "noop", ButtonStyle.SUCCESS)]]),
            )
        )

    return await inline_query.answer(answers, cache_time=0, is_personal=True)


async def _answer_no_tiktok_results(inline_query, langs, query):
    tt_lang = langs("inline_tiktok_search")
    buttons = ikb(
        [[(langs("btn_search_inline"), f"tiktok {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]]
    )
    answer = InlineQueryResultArticle(
        title=tt_lang["no_result_title"],
        description=tt_lang["no_result_desc"],
        input_message_content=InputTextMessageContent(tt_lang["no_result_msg"].format(query)),
        thumb_url=URL_LOGO,
        reply_markup=buttons,
    )
    return await inline_query.answer([answer], cache_time=0, is_personal=True)


@mycmd(inline="^(tiktok|tt)", scope="bot")
async def tiktok_search_func(_, inline_query, langs):
    if not await valid_user(_, inline_query, langs):
        return
    if len(inline_query.query.split()) < 2:
        return

    query = inline_query.query.split(None, 1)[1].strip()
    if not query:
        return

    tt_lang = langs("inline_tiktok_search")

    try:
        data_result = await tiktok_api.chat(query, search_type="post", limit=50)
    except Exception:
        logger.error(traceback.format_exc())
        return await _answer_no_tiktok_results(inline_query, langs, query)

    if not data_result or data_result.get("code") != 0 or "data" not in data_result:
        return await _answer_no_tiktok_results(inline_query, langs, query)

    search_results = data_result.get("data", {}).get("videos") or []
    if not search_results:
        return await _answer_no_tiktok_results(inline_query, langs, query)

    answers = []
    for i, item in enumerate(search_results[:50]):
        title = item.get("title") or tt_lang["default_title"]
        duration = item.get("duration") or 0
        play_url = item.get("play") or item.get("wmplay") or ""
        wmplay_url = item.get("wmplay") or play_url
        cover_url = item.get("cover") or item.get("origin_cover") or item.get("ai_dynamic_cover") or URL_LOGO

        author = item.get("author", {}) or {}
        author_name = author.get("nickname") or tt_lang["unknown_author"]
        author_username = author.get("unique_id") or author.get("uniqueId") or tt_lang["unknown_username"]

        music_info = item.get("music_info", {}) or {}
        music_title = music_info.get("title") or tt_lang["original_sound"]
        music_author = music_info.get("author") or tt_lang["unknown_author"]
        music_url = item.get("music") or music_info.get("play") or ""

        tiktok_id = str(uuid4())[:8]
        tiktok_data = {
            "video_id": item.get("video_id") or item.get("id") or "N/A",
            "title": title,
            "play_url": play_url,
            "wmplay_url": wmplay_url,
            "cover_url": cover_url,
            "author_name": author_name,
            "author_username": author_username,
            "play_count": item.get("play_count") or 0,
            "digg_count": item.get("digg_count") or 0,
            "comment_count": item.get("comment_count") or 0,
            "share_count": item.get("share_count") or 0,
            "duration": duration,
            "music_title": music_title,
            "music_author": music_author,
            "music_url": music_url,
            "query": query,
            "index": i,
        }
        ctx.state.set(tiktok_id, tiktok_data)

        clean_title = title[:60] + "..." if len(title) > 60 else title
        formatted_duration = format_duration(duration)
        text_btn = clean_emoji(langs("cbproses_msg").format(ctx.bot.proses))

        answers.append(
            InlineQueryResultArticle(
                id=tiktok_id,
                title=tt_lang["result_title"].format(clean_title),
                description=tt_lang["result_desc"].format(
                    author_name, formatted_duration, format_views(tiktok_data["play_count"])
                ),
                input_message_content=InputTextMessageContent(
                    tt_lang["loading"],
                    parse_mode=ParseMode.HTML,
                ),
                thumb_url=cover_url,
                reply_markup=ikb([[(text_btn, "noop", ButtonStyle.SUCCESS)]]),
            )
        )

    return await inline_query.answer(answers, cache_time=0, is_personal=True)


@mycmd(inline="^(spot|spotify)", scope="bot")
async def spotify_search_func(_, inline_query, langs):
    if not await valid_user(_, inline_query, langs):
        return
    answers = []
    if len(inline_query.query.split()) < 2:
        return
    query = inline_query.query.split(None, 1)[1].strip()
    try:
        search_results = await ctx.spotify_manager.search(HTML.clean_text(query), limit=15)

        if not search_results:
            buttons = ikb([[(langs("btn_search_inline"), f"spotify {query}", "switch_inline_query_current_chat")]])
            answers.append(
                inline_no_result(langs, "inline_spot_search", query, buttons)
            )
            return await inline_query.answer(answers, cache_time=0, is_personal=True)

        for i, item in enumerate(search_results[:15]):
            track_url = item.get("url") or "#"
            track_id = item.get("track_id") or track_url.split("/")[-1]
            title = item.get("title", langs("inline_spot_search")["default_title"])
            duration = item.get("duration", "0:00")
            preview_url = item.get("preview_url")
            artist = item.get("artist") or langs("inline_spot_search")["unknown_artist"]
            album = langs("inline_spot_search")["unknown_album"]
            release_date = langs("inline_spot_search")["unknown_release"]
            thumbnail = item.get("thumb") or URL_LOGO

            spotify_id = str(uuid4())[:8]

            spotify_data = {
                "track_id": track_id,
                "track_url": track_url,
                "title": title,
                "artist": artist,
                "duration": duration,
                "preview_url": preview_url,
                "album": album,
                "release_date": release_date,
                "thumbnail": thumbnail,
                "source": "scraper",
                "query": query,
                "index": i,
            }
            ctx.state.set(spotify_id, spotify_data)

            clean_title = title[:60] + "..." if len(title) > 60 else title
            text_btn = langs("cbproses_msg").format(ctx.bot.proses)
            text_btn = clean_emoji(text_btn)
            answers.append(
                InlineQueryResultArticle(
                    id=spotify_id,
                    title=f"🎵 {clean_title}",
                    description=f"{artist} • {duration}",
                    input_message_content=InputTextMessageContent(
                        langs("inline_spot_search")["loading"],
                        parse_mode=ParseMode.HTML,
                    ),
                    thumb_url=thumbnail,
                    reply_markup=ikb([[(text_btn, "noop", ButtonStyle.SUCCESS)]]),
                )
            )

        return await inline_query.answer(answers, cache_time=0, is_personal=True)

    except Exception:
        raise


@mycmd(inline="^(pint|pinterest)", scope="bot")
async def pinterest_search_func(_, inline_query, langs):
    if not await valid_user(_, inline_query, langs):
        return
    if len(inline_query.query.split()) < 2:
        return
    answers = []
    query = inline_query.query.split(None, 1)[1].strip()

    try:
        encoded_query = HTML.clean_text(query)
        data_json = {"query": encoded_query, "type": ""}
        url = "https://api.siputzx.my.id/api/s/pinterest"
        response = await Tools.fetch.post(url, json=data_json)

        if response.status_code != 200:
            buttons = ikb(
                [
                    [
                        (
                            langs("btn_search_inline"),
                            f"pint {query}",
                            "switch_inline_query_current_chat",
                            ButtonStyle.SUCCESS,
                        )
                    ]
                ]
            )
            answers = inline_no_result(langs, "inline_pin_search", query, buttons)
            return await inline_query.answer([answers], cache_time=0, is_personal=True)

        data_result = response.json()
        if not data_result.get("data") or len(data_result.get("data")) == 0:
            buttons = ikb(
                [
                    [
                        (
                            langs("btn_search_inline"),
                            f"pint {query}",
                            "switch_inline_query_current_chat",
                            ButtonStyle.SUCCESS,
                        )
                    ]
                ]
            )
            answers = inline_no_result(langs, "inline_pin_search", query, buttons)
            return await inline_query.answer([answers], cache_time=0, is_personal=True)

        search_results = data_result.get("data", [])

        for i, item in enumerate(search_results[:15]):
            pin_id = item.get("id", langs("inline_pin_search")["not_available"])
            pin_url = item.get("pin", "#")
            image_url = item.get("image_url", "")
            video_url = item.get("video_url", "")
            gif_url = item.get("gif_url", "")
            content_type = item.get("type", "image")

            description = item.get("description", langs("inline_pin_search")["no_description"])
            pinner = item.get("pinner", {})
            pinner_name = pinner.get("full_name", langs("inline_pin_search")["unknown_pinner"])
            pinner_username = pinner.get("username", langs("inline_pin_search")["unknown_username"])

            board = item.get("board", {})
            board_name = board.get("name", langs("inline_pin_search")["unknown_board"])

            pin_id_str = str(uuid4())[:8]

            pin_data = {
                "pin_id": pin_id,
                "pin_url": pin_url,
                "image_url": image_url,
                "video_url": video_url,
                "gif_url": gif_url,
                "content_type": content_type,
                "description": description,
                "pinner_name": pinner_name,
                "pinner_username": pinner_username,
                "pinner_followers": pinner.get("follower_count", 0),
                "board_name": board_name,
                "board_pin_count": board.get("pin_count", 0),
                "board_url": board.get("url", ""),
                "reaction_counts": item.get("reaction_counts", {}),
                "created_at": item.get("created_at", langs("inline_pin_search")["unknown_date"]),
                "query": query,
                "index": i,
            }
            ctx.state.set(pin_id_str, pin_data)

            clean_title = description[:60] + "..." if len(description) > 60 else description
            if not clean_title.strip():
                clean_title = langs("inline_pin_search")["pin_by"].format(pinner_name)
            text_btn = langs("cbproses_msg").format(ctx.bot.proses)
            text_btn = clean_emoji(text_btn)
            answers.append(
                InlineQueryResultArticle(
                    id=pin_id_str,
                    title=f"📌 {clean_title}",
                    description=f"{pinner_name} • {content_type}",
                    input_message_content=InputTextMessageContent(
                        langs("inline_pin_search")["loading"],
                        parse_mode=ParseMode.HTML,
                    ),
                    thumb_url=image_url if image_url else "https://te.legra.ph/file/ed8ea62ae636793000bb4.jpg",
                    reply_markup=ikb([[(text_btn, "noop", ButtonStyle.SUCCESS)]]),
                )
            )

        return await inline_query.answer(answers, cache_time=0, is_personal=True)

    except Exception:
        raise


async def youtube_chosen_callback(client, chosen_result, langs):

    result_id = chosen_result.result_id

    video_data = ctx.state.get(result_id)
    if not video_data:
        return
    video_id = video_data["id"]
    title = video_data["title"]
    channel = video_data["channel"]
    duration = format_duration(video_data["duration"])
    views = format_views(video_data["views"])
    url = video_data["url"]
    query = video_data["query"]
    index = video_data["index"]

    caption = langs("inline_yt_search")["add_result"].format(
        title, channel, duration, views, url, index + 1
    )

    buttons = ikb(
        [
            [(langs("inline_yt_search")["btn_watch"], url, "url", ButtonStyle.PRIMARY)],
            [
                (langs("inline_yt_search")["btn_dl_vid"], f"dlyt_video_{result_id}", ButtonStyle.PRIMARY),
                (langs("inline_yt_search")["btn_dl_aud"], f"dlyt_audio_{result_id}", ButtonStyle.PRIMARY),
            ],
            [(langs("btn_search_inline"), f"yt {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
        ]
    )

    try:
        await chosen_result.edit_message_media(
            InputMediaPhoto(f"https://i.ytimg.com/vi/{video_id}/maxresdefault.jpg", caption=caption),
            reply_markup=buttons,
        )
    except Exception:
        await chosen_result.edit_message_media(
            InputMediaPhoto(f"https://i.ytimg.com/vi/{video_id}/hqdefault.jpg", caption=caption), reply_markup=buttons
        )


async def handle_google_result(client, chosen_result, langs):
    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return

    message_text = f"<a href='{data['link']}'>{escape(data['title'])}</a>\n"
    message_text += (
        langs("inline_google_search")["msg"].format(
            escape(data["query"]),
            data["index"],
            escape(data["snippet"]),
            escape(data["link"]),
            ctx.bot.me.username,
        )
    )

    buttons = ikb(
        [
            [(langs("inline_google_search")["btn_url"], data["link"], "url", ButtonStyle.PRIMARY)],
            [
                (
                    langs("btn_search_inline"),
                    f"google {data['query']}",
                    "switch_inline_query_current_chat",
                    ButtonStyle.SUCCESS,
                )
            ],
        ]
    )

    await chosen_result.edit_message_text(message_text, parse_mode=ParseMode.HTML, reply_markup=buttons)


def build_anime_detail_caption(data, langs):
    current_episode = data.get("current_episode") or {}
    latest_episode = current_episode.get("episode") or data.get("episode_number") or "-"
    return langs("inline_anime_search")["msg_result"].format(
        escape(str(data.get("title") or langs("inline_anime_search")["default_title"])),
        escape(str(data.get("status") or "N/A")),
        escape(str(data.get("type") or "Anime")),
        escape(str(data.get("release") or "N/A")),
        escape(str(data.get("studio") or "N/A")),
        escape(str(data.get("duration") or "N/A")),
        escape(str(data.get("genres") or "N/A")),
        escape(str(data.get("score") or "N/A")),
        escape(str(data.get("producer") or "N/A")),
        escape(str(data.get("total_episodes") or "N/A")),
        escape(str(latest_episode)),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )


def build_anime_detail_buttons(result_id, data, langs):
    # Halaman detail: hanya daftar episode + cari lagi. Tonton/Unduh muncul
    # setelah episode dipilih. Fallback hanya bila tak ada daftar episode.
    rows = []
    if data.get("episodes"):
        rows.append([(langs("inline_anime_search")["btn_episodes"], f"anime_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    else:
        action_row = []
        if data.get("watch_url") and data["watch_url"] != "#":
            action_row.append((langs("inline_anime_search")["btn_watch"], data["watch_url"], "url", ButtonStyle.PRIMARY))
        if data.get("download_url") and data["download_url"] != "#":
            action_row.append(("📥 Unduh", f"dlanime_{result_id}", ButtonStyle.SUCCESS))
        if action_row:
            rows.append(action_row)
    rows.append(
        [
            (
                langs("btn_search_inline"),
                f"anime {data['query']}",
                "switch_inline_query_current_chat",
                ButtonStyle.SUCCESS,
            )
        ]
    )
    return ikb(rows)


async def edit_anime_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("thumbnail")
    if thumbnail:
        # Pesan inline tidak bisa upload media baru & Telegram sering gagal fetch URL
        # poster anime (WEBPAGE_MEDIA_EMPTY). Unduh poster lalu pre-upload ke
        # channel dump untuk dapat file_id, baru dipakai untuk edit pesan inline.
        file_id = await preupload_thumbnail_file_id(getattr(target, "_client", None), thumbnail)
        media = (
            InputMediaPhoto(file_id, caption=caption)
            if file_id
            else InputMediaPhoto(str(thumbnail), caption=caption)
        )
        try:
            return await target.edit_message_media(media, reply_markup=buttons)
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


async def fetch_otakudesu_episode(data, episode_number):
    response = await Tools.fetch.get(OTAKUDESU_ENDPOINT, params={"query": data["query"], "episode": episode_number})
    data_result = response.json()
    item = data_result.get("result") or {}
    if not data_result.get("status") or not item:
        return None
    return normalize_otakudesu_payload(item, data["query"], episode_number)


async def handle_anime_result(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return

    return await edit_anime_message(
        chosen_result,
        data,
        build_anime_detail_caption(data, langs),
        build_anime_detail_buttons(result_id, data, langs),
    )


@mycmd(callback="^anime_eps_", scope="bot")
async def anime_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes", []) or []
    if not episodes:
        return await callback_query.answer(langs("inline_anime_search")["no_episode"], True)

    per_page = 8
    total_pages = max(1, (len(episodes) + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    page_episodes = episodes[start : start + per_page]

    caption = langs("inline_anime_search")["episode_page"].format(
        escape(str(data.get("title"))),
        page + 1,
        total_pages,
        len(episodes),
    )

    rows = []
    for offset, episode in enumerate(page_episodes):
        episode_index = start + offset
        episode_number = episode.get("episode") or episode_index + 1
        title = str(episode.get("title") or f"Episode {episode_number}")
        label = f"{episode_number}. {title[:34]}{'...' if len(title) > 34 else ''}"
        rows.append([(label, f"anime_ep_{result_id}_{episode_index}_{page}", ButtonStyle.PRIMARY)])

    nav = episode_nav_rows(
        langs,
        f"anime_detail_{result_id}",
        f"anime_eps_{result_id}_{page - 1}" if page > 0 else None,
        f"anime_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
    )
    rows.extend(nav)

    return await edit_anime_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^anime_ep_", scope="bot")
async def anime_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_index = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes", []) or []
    if episode_index >= len(episodes):
        return await callback_query.answer(langs("inline_anime_search")["no_episode"], True)

    episode = episodes[episode_index]
    episode_number = episode.get("episode") or episode_index + 1
    await callback_query.answer(langs("cbproses_alert"), True)

    episode_data = await fetch_otakudesu_episode(data, episode_number)
    if not episode_data:
        return await callback_query.answer(langs("inline_anime_search")["get_failed"].format(data["title"]), True)
    episode_data["episodes"] = episodes
    ctx.state.set(result_id, episode_data)

    caption = langs("inline_anime_search")["episode_detail"].format(
        escape(str(episode_data["title"])),
        episode_number,
        len(episodes),
        escape(str(episode.get("title") or f"Episode {episode_number}")),
    )

    rows = []
    action_row = []
    if episode_data.get("watch_url") and episode_data["watch_url"] != "#":
        action_row.append((langs("inline_anime_search")["btn_watch"], episode_data["watch_url"], "url", ButtonStyle.PRIMARY))
    if episode_data.get("download_url") and episode_data["download_url"] != "#":
        action_row.append(("📥 Unduh", f"dlanime_{result_id}", ButtonStyle.SUCCESS))
    if action_row:
        rows.append(action_row)
    rows.extend(
        episode_nav_rows(
            langs,
            f"anime_eps_{result_id}_{page}",
            f"anime_ep_{result_id}_{episode_index - 1}_{page}" if episode_index > 0 else None,
            f"anime_ep_{result_id}_{episode_index + 1}_{page}" if episode_index < len(episodes) - 1 else None,
        )
    )

    return await edit_anime_message(callback_query, episode_data, caption, ikb(rows))


@mycmd(callback="^dlanime_", scope="bot")
async def anime_download_to_telegram(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    download_url = data.get("download_url")
    if not download_url or download_url == "#":
        return await callback_query.answer(langs("anime_dl_unavailable"), True)

    query = data.get("query", "")
    anime_title = str(data.get("title") or langs("inline_anime_search")["default_title"])
    current_episode = data.get("current_episode") or {}
    episode_label = str(
        data.get("episode_title")
        or current_episode.get("title")
        or (f"Episode {data.get('episode_number')}" if data.get("episode_number") else "N/A")
    )

    search_again = ikb([[(langs("btn_search_inline"), f"anime {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]])
    watch_fallback = ikb(
        [
            [(langs("inline_anime_search")["btn_watch"], data.get("watch_url") or download_url, "url", ButtonStyle.PRIMARY)],
            [(langs("btn_search_inline"), f"anime {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
        ]
    )

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    try:
        # Link download otakudesu berupa redirector; resolusi dulu ke direct URL
        # (pixeldrain). Bila host tidak bisa diunduh langsung -> tawarkan tombol link.
        direct_url = await resolve_otakudesu_download(download_url)
        if not direct_url:
            raise AnimeDownloadRejected("not_video")
        file_path = await stream_download_to_file(
            direct_url,
            progress_bar.update,
            headers={"User-Agent": GDRIVE_UA},
            suffix=".mp4",
        )
        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        width, height = await probe_video_dimensions(file_path)
        caption = langs("download_file_info_episode").format(
            langs("anime_media_type"),
            escape(anime_title),
            escape(episode_label),
            "N/A",
            client.me.mention,
        )
        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=search_again,
            width=width,
            height=height,
        )
    except AnimeDownloadRejected:
        # Terlalu besar / tidak bisa diunduh -> tawarkan tombol tonton, bukan zonk
        return await progress_target.edit_text(langs("anime_dl_reject"), reply_markup=watch_fallback)
    except Exception as exc:
        logger.error(traceback.format_exc())
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        if file_path and os.path.exists(file_path):
            try:
                os.remove(file_path)
            except Exception:
                pass


@mycmd(callback="^anime_detail_", scope="bot")
async def anime_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    caption = build_anime_detail_caption(data, langs)
    buttons = build_anime_detail_buttons(result_id, data, langs)
    return await edit_anime_message(callback_query, data, caption, buttons)



def parse_donghua_inline_query(query: str):
    text = query.split(maxsplit=1)[1]
    match = re.search(r"\b(?:episode|eps|ep)\s*(\d+)\b$", text, re.IGNORECASE)
    if match:
        title = text[: match.start()].strip()
        return title or text, int(match.group(1))

    parts = text.rsplit(maxsplit=1)
    if len(parts) == 2 and parts[1].isdigit():
        return parts[0].strip() or text, int(parts[1])

    return text, None


def normalize_donghub_payload(item, query, episode_number=None):
    stream = item.get("stream") or {}
    embeds = stream.get("embeds") or []
    genres = item.get("genres") or []
    current_episode = item.get("currentEpisode") or {}
    total_episodes = int(item.get("totalEpisodes") or 0)
    current_episode_number = current_episode.get("episode") or episode_number or 1

    title = re.sub(r"\s+", " ", str(item.get("title") or query)).strip()
    synopsis = str(item.get("synopsis") or "-").strip()
    if len(synopsis) > 650:
        synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."

    return {
        "query": query,
        "episode_number": episode_number,
        "title": title,
        "episode_title": str(current_episode.get("episode") or current_episode_number).strip(),
        "thumbnail": str(item.get("thumbnail") or item.get("poster") or URL_LOGO).strip() or URL_LOGO,
        "watch_url": str(item.get("streamUrl") or item.get("embed") or select_donghub_embed_url(embeds, watch=True) or "#").strip() or "#",
        "synopsis": synopsis,
        "genres": ", ".join(str(genre) for genre in genres if genre) or "N/A",
        "total_episodes": total_episodes,
        "current_episode": str(current_episode.get("episode") or current_episode_number),
        "episode_url": str(current_episode.get("url") or "#"),
        "embeds": embeds,
        "nav": item.get("nav") or {},
        "download_url": select_donghub_embed_url(embeds),
    }


def select_donghub_embed_url(embeds, watch=False):
    priority = ("dailymotion", "okru", "ok.ru") if watch else ("okru", "ok.ru", "dailymotion")
    for provider in priority:
        for embed in embeds:
            server = str(embed.get("server") or "").lower()
            url = embed.get("url")
            if provider in server and url:
                return url
    for embed in embeds:
        if embed.get("url"):
            return embed["url"]
    return "#"


def parse_dramabox_inline_query(query: str):
    text = query.split(maxsplit=1)[1]
    match = re.search(r"\b(?:episode|eps|ep)\s*(\d+)\b$", text, re.IGNORECASE)
    if match:
        title = text[: match.start()].strip()
        return title or text, int(match.group(1))

    parts = text.rsplit(maxsplit=1)
    if len(parts) == 2 and parts[1].isdigit():
        return parts[0].strip() or text, int(parts[1])

    return text, 1


def normalize_dramabox_search_payload(item, query, episode_number=1):
    tags = item.get("tags") or []
    synopsis = str(item.get("intro") or "-").strip()
    if len(synopsis) > 650:
        synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."

    return {
        "query": query,
        "book_id": str(item.get("bookId") or "").strip(),
        "episode_number": int(episode_number or 1),
        "title": str(item.get("title") or query).strip(),
        "thumbnail": str(item.get("cover") or URL_LOGO).strip() or URL_LOGO,
        "synopsis": synopsis,
        "tags": ", ".join(str(tag) for tag in tags if tag) or "N/A",
        "play_count": str(item.get("playCount") or "N/A"),
        "total_episodes": int(item.get("chapterCount") or 0),
        "watch_url": "#",
        "download_url": "#",
        "qualities": [],
        "episodes": [],
        "locked": False,
        "episode_title": "",
    }


def normalize_dramabox_stream_payload(item, base_data):
    data = dict(base_data)
    sources = item.get("sources") or []
    downloads = item.get("downloads") or []
    episodes = item.get("episodesWindow") or []
    total_episodes = int(item.get("totalEpisodes") or data.get("total_episodes") or len(episodes) or 0)
    episode_number = int(item.get("episode") or data.get("episode_number") or 1)
    title = str(item.get("title") or data.get("title") or "").strip()

    data.update(
        {
            "episode_number": episode_number,
            "episode_title": title,
            "thumbnail": str(item.get("poster") or data.get("thumbnail") or URL_LOGO).strip() or URL_LOGO,
            "total_episodes": total_episodes,
            "watch_url": str(item.get("play") or item.get("streamUrl") or "#").strip() or "#",
            "download_url": select_dramabox_download_url(item, sources, downloads),
            "qualities": [str(quality) for quality in item.get("qualities") or []] or [
                str(source.get("label") or source.get("quality")) for source in sources if source.get("url")
            ],
            "episodes": episodes,
            "locked": bool(item.get("locked")),
        }
    )
    return data


def select_dramabox_download_url(item, sources, downloads):
    best = item.get("best") or {}
    if best.get("url"):
        return best["url"]

    for download in downloads:
        if download.get("url"):
            return download["url"]

    for source in sources:
        if source.get("url"):
            return source["url"]

    return str(item.get("play") or item.get("streamUrl") or "#")


async def fetch_dramabox_episode(data, episode_number):
    response = await Tools.fetch.get(
        "https://www.keyrafara.com/streaming/dramabox",
        params={"bookId": data["book_id"], "episode": episode_number, "lang": "in"},
        headers={"User-Agent": "Mozilla/5.0"},
    )
    data_result = response.json()
    if not data_result.get("status") or not data_result.get("result"):
        return None
    return normalize_dramabox_stream_payload(data_result.get("result") or {}, data)


def get_download_episode_text(data):
    episode = data.get("episode_number") or data.get("current_episode")
    if isinstance(episode, dict):
        episode = episode.get("episode") or episode.get("number") or episode.get("title")
    if not episode:
        episode = data.get("episode_title")
    return escape(str(episode or "N/A"))


def build_dramabox_caption(data, langs):
    return langs("inline_dramabox_search")["msg_result"].format(
        escape(data["title"]),
        escape(str(data.get("episode_number") or "N/A")),
        escape(str(data.get("total_episodes") or "N/A")),
        escape(str(data.get("play_count") or "N/A")),
        escape(str(data.get("tags") or "N/A")),
        escape(", ".join(data.get("qualities") or []) or "N/A"),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )


def build_dramabox_buttons(result_id, data, langs):
    # Halaman detail: hanya daftar episode + cari lagi. Tonton/Unduh muncul
    # setelah episode dipilih. Fallback hanya bila tak ada daftar episode.
    rows = []
    if data.get("total_episodes"):
        rows.append([(langs("inline_dramabox_search")["btn_episodes"], f"dramabox_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    else:
        watch_download_row = []
        if data.get("watch_url") and data["watch_url"] != "#":
            watch_download_row.append((langs("inline_dramabox_search")["btn_watch"], data["watch_url"], "url", ButtonStyle.PRIMARY))
        if data.get("download_url") and data["download_url"] != "#":
            watch_download_row.append((langs("inline_dramabox_search")["btn_dl"], f"dldramabox_{result_id}", ButtonStyle.PRIMARY))
        if watch_download_row:
            rows.append(watch_download_row)
    rows.append([(langs("btn_search_inline"), f"dramabox {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)])
    return ikb(rows)


async def edit_dramabox_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("thumbnail")
    if thumbnail:
        try:
            return await target.edit_message_media(
                InputMediaPhoto(str(thumbnail), caption=caption),
                reply_markup=buttons,
            )
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


def build_donghua_detail_caption(data, langs):
    return langs("inline_donghua_search")["msg_result"].format(
        escape(data["title"]),
        escape(str(data.get("current_episode") or "N/A")),
        escape(str(data.get("total_episodes") or "N/A")),
        escape(str(data.get("genres") or "N/A")),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )


async def fetch_anichin_episode(data, episode_number):
    response = await Tools.fetch.get(
        "https://www.keyrafara.com/streaming/anichin",
        params={"query": data["query"], "episode": episode_number},
    )
    data_result = response.json()
    if not data_result.get("status") or not data_result.get("result"):
        return None
    return normalize_anichin_payload(data_result.get("result") or {}, data["query"], episode_number)


async def handle_anichin_result(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return

    return await edit_anichin_message(
        chosen_result,
        data,
        build_anichin_caption(data, langs),
        build_anichin_buttons(result_id, data, langs),
    )


@mycmd(callback="^anichin_detail_", scope="bot")
async def anichin_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))
    return await edit_anichin_message(callback_query, data, build_anichin_caption(data, langs), build_anichin_buttons(result_id, data, langs))


@mycmd(callback="^anichin_eps_", scope="bot")
async def anichin_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes") or []
    if not episodes:
        return await callback_query.answer(langs("inline_anichin_search")["no_episode"], True)

    per_page = 8
    total_pages = max(1, (len(episodes) + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    page_episodes = episodes[start : start + per_page]

    caption = langs("inline_anichin_search")["episode_page"].format(
        escape(data["title"]),
        page + 1,
        total_pages,
        len(episodes),
    )

    rows = []
    for offset, episode in enumerate(page_episodes):
        episode_index = start + offset
        episode_number = episode.get("episode") or episode_index + 1
        title = str(episode.get("title") or langs("inline_anichin_search")["episode_fallback"].format(episode_number))
        label = langs("inline_anichin_search")["episode_button"].format(episode_number, title[:34] + ("..." if len(title) > 34 else ""))
        rows.append([(label, f"anichin_ep_{result_id}_{episode_index}_{page}", ButtonStyle.PRIMARY)])

    rows.extend(
        episode_nav_rows(
            langs,
            f"anichin_detail_{result_id}",
            f"anichin_eps_{result_id}_{page - 1}" if page > 0 else None,
            f"anichin_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
        )
    )
    return await edit_anichin_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^anichin_ep_", scope="bot")
async def anichin_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_index = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes") or []
    if episode_index >= len(episodes):
        return await callback_query.answer(langs("inline_anichin_search")["no_episode"], True)

    episode = episodes[episode_index]
    episode_number = episode.get("episode") or episode_index + 1
    await callback_query.answer(langs("cbproses_alert"), True)
    episode_data = await fetch_anichin_episode(data, episode_number)
    if not episode_data:
        return await callback_query.answer(langs("inline_anichin_search")["get_failed"].format(data["title"]), True)

    episode_data["episodes"] = episodes
    ctx.state.set(result_id, episode_data)
    caption = langs("inline_anichin_search")["episode_detail"].format(
        escape(episode_data["title"]),
        episode_number,
        len(episodes),
        escape(str(episode_data.get("episode_title") or episode.get("title") or langs("inline_anichin_search")["episode_fallback"].format(episode_number))),
    )
    rows = []
    if episode_data.get("watch_url") and episode_data["watch_url"] != "#":
        rows.append([(langs("inline_anichin_search")["btn_watch"], episode_data["watch_url"], "url", ButtonStyle.PRIMARY)])
    if episode_data.get("download_url") and episode_data["download_url"] != "#":
        rows.append([(langs("inline_anichin_search")["btn_dl"], f"dlanichin_{result_id}", ButtonStyle.PRIMARY)])
    rows.extend(
        episode_nav_rows(
            langs,
            f"anichin_eps_{result_id}_{page}",
            f"anichin_ep_{result_id}_{episode_index - 1}_{page}" if episode_index > 0 else None,
            f"anichin_ep_{result_id}_{episode_index + 1}_{page}" if episode_index < len(episodes) - 1 else None,
        )
    )
    return await edit_anichin_message(callback_query, episode_data, caption, ikb(rows))


@mycmd(callback="^dlanichin_", scope="bot")
async def anichin_download_to_telegram(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    download_url = data.get("download_url")
    if not download_url or download_url == "#":
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    thumb_path = None
    try:
        result_data = await ctx.downloader_manager.download(download_url, progress_callback=progress_bar.update)
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)
        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        duration = int(getattr(result_data, "duration", 0) or 0)
        width = int(getattr(result_data, "width", 0) or 0)
        height = int(getattr(result_data, "height", 0) or 0)
        if not width or not height:
            width, height = await probe_video_dimensions(file_path)
        title = escape(str(data.get("episode_title") or data.get("title") or getattr(result_data, "title", None) or langs("inline_anichin_search")["default_title"]))
        episode = get_download_episode_text(data)
        caption = langs("download_file_info_episode").format(langs("inline_anichin_search")["media_type"], title, episode, format_duration(duration) if duration else "N/A", client.me.mention)
        buttons = ikb([[(langs("btn_search_inline"), f"anichin {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]])
        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=buttons,
            thumb=thumb_path,
            duration=duration,
            width=width,
            height=height,
        )
    except Exception as exc:
        logger.error(traceback.format_exc())
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        for cleanup_path in (file_path, thumb_path):
            if cleanup_path and os.path.exists(cleanup_path):
                try:
                    os.remove(cleanup_path)
                except Exception:
                    pass


def build_donghua_detail_buttons(result_id, data, langs):
    # Halaman detail: hanya daftar episode + cari lagi. Tonton/Unduh muncul
    # setelah episode dipilih. Fallback hanya bila tak ada daftar episode.
    rows = []
    if data.get("total_episodes"):
        rows.append([(langs("inline_donghua_search")["btn_episodes"], f"donghua_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    else:
        watch_download_row = []
        if data.get("watch_url") and data["watch_url"] != "#":
            watch_download_row.append((langs("inline_donghua_search")["btn_watch"], data["watch_url"], "url", ButtonStyle.PRIMARY))
        if data.get("download_url") and data["download_url"] != "#":
            watch_download_row.append((langs("inline_donghua_search")["btn_dl"], f"dldonghua_{result_id}", ButtonStyle.PRIMARY))
        if watch_download_row:
            rows.append(watch_download_row)
    rows.append([(langs("btn_search_inline"), f"donghua {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)])
    return ikb(rows)


async def edit_donghua_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("thumbnail")
    if thumbnail:
        file_id = await preupload_thumbnail_file_id(getattr(target, "_client", None), thumbnail)
        media = (
            InputMediaPhoto(file_id, caption=caption)
            if file_id
            else InputMediaPhoto(str(thumbnail), caption=caption)
        )
        try:
            return await target.edit_message_media(media, reply_markup=buttons)
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


async def fetch_donghub_episode(data, episode_number):
    response = await Tools.fetch.get(
        "https://www.keyrafara.com/streaming/donghub",
        params={"query": data["query"], "episode": episode_number},
    )
    data_result = response.json()
    if not data_result.get("status") or not data_result.get("result"):
        return None
    return normalize_donghub_payload(data_result.get("result") or {}, data["query"], episode_number)


async def handle_donghua_result(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return

    return await edit_donghua_message(
        chosen_result,
        data,
        build_donghua_detail_caption(data, langs),
        build_donghua_detail_buttons(result_id, data, langs),
    )


async def handle_dramabox_result(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return

    episode_data = await fetch_dramabox_episode(data, data.get("episode_number") or 1)
    if episode_data:
        data = episode_data
        ctx.state.set(result_id, data)

    return await edit_dramabox_message(
        chosen_result,
        data,
        build_dramabox_caption(data, langs),
        build_dramabox_buttons(result_id, data, langs),
    )


@mycmd(callback="^dramabox_detail_", scope="bot")
async def dramabox_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    return await edit_dramabox_message(callback_query, data, build_dramabox_caption(data, langs), build_dramabox_buttons(result_id, data, langs))


@mycmd(callback="^dramabox_eps_", scope="bot")
async def dramabox_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    total_episodes = int(data.get("total_episodes") or 0)
    if not total_episodes:
        return await callback_query.answer(langs("inline_dramabox_search")["no_episode"], True)

    per_page = 8
    total_pages = max(1, (total_episodes + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    page_episodes = range(start + 1, min(start + per_page, total_episodes) + 1)

    caption = langs("inline_dramabox_search")["episode_page"].format(
        escape(data["title"]),
        page + 1,
        total_pages,
        total_episodes,
    )

    rows = []
    for episode_number in page_episodes:
        label = langs("inline_dramabox_search")["episode_button"].format(episode_number)
        rows.append([(label, f"dramabox_ep_{result_id}_{episode_number}_{page}", ButtonStyle.PRIMARY)])

    rows.extend(
        episode_nav_rows(
            langs,
            f"dramabox_detail_{result_id}",
            f"dramabox_eps_{result_id}_{page - 1}" if page > 0 else None,
            f"dramabox_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
        )
    )
    return await edit_dramabox_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^dramabox_ep_", scope="bot")
async def dramabox_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_number = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 1
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    total_episodes = int(data.get("total_episodes") or 0)
    if episode_number < 1 or (total_episodes and episode_number > total_episodes):
        return await callback_query.answer(langs("inline_dramabox_search")["no_episode"], True)

    await callback_query.answer(langs("cbproses_alert"), True)
    episode_data = await fetch_dramabox_episode(data, episode_number)
    if not episode_data:
        return await callback_query.answer(langs("inline_dramabox_search")["get_failed"].format(data["title"]), True)

    ctx.state.set(result_id, episode_data)
    caption = langs("inline_dramabox_search")["episode_detail"].format(
        escape(episode_data["title"]),
        episode_number,
        total_episodes or episode_number,
        escape(str(episode_data.get("episode_title") or langs("inline_dramabox_search")["episode_fallback"].format(episode_number))),
    )
    rows = []
    if episode_data.get("watch_url") and episode_data["watch_url"] != "#":
        rows.append([(langs("inline_dramabox_search")["btn_watch"], episode_data["watch_url"], "url", ButtonStyle.PRIMARY)])
    if episode_data.get("download_url") and episode_data["download_url"] != "#":
        rows.append([(langs("inline_dramabox_search")["btn_dl"], f"dldramabox_{result_id}", ButtonStyle.PRIMARY)])
    rows.extend(
        episode_nav_rows(
            langs,
            f"dramabox_eps_{result_id}_{page}",
            f"dramabox_ep_{result_id}_{episode_number - 1}_{page}" if episode_number > 1 else None,
            f"dramabox_ep_{result_id}_{episode_number + 1}_{page}" if not total_episodes or episode_number < total_episodes else None,
        )
    )
    return await edit_dramabox_message(callback_query, episode_data, caption, ikb(rows))


@mycmd(callback="^dldramabox_", scope="bot")
async def dramabox_download_to_telegram(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    download_url = data.get("download_url")
    if not download_url or download_url == "#":
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    thumb_path = None
    try:
        result_data = await ctx.downloader_manager.download(download_url, progress_callback=progress_bar.update)
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)
        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        duration = int(getattr(result_data, "duration", 0) or 0)
        width = int(getattr(result_data, "width", 0) or 0)
        height = int(getattr(result_data, "height", 0) or 0)
        if not width or not height:
            width, height = await probe_video_dimensions(file_path)
        title = escape(str(data.get("episode_title") or data.get("title") or getattr(result_data, "title", None) or langs("inline_dramabox_search")["default_title"]))
        episode = get_download_episode_text(data)
        caption = langs("download_file_info_episode").format(langs("inline_dramabox_search")["media_type"], title, episode, format_duration(duration) if duration else "N/A", client.me.mention)
        buttons = ikb([[(langs("btn_search_inline"), f"dramabox {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]])
        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=buttons,
            thumb=thumb_path,
            duration=duration,
            width=width,
            height=height,
        )
    except Exception as exc:
        logger.error(traceback.format_exc())
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        for cleanup_path in (file_path, thumb_path):
            if cleanup_path and os.path.exists(cleanup_path):
                try:
                    os.remove(cleanup_path)
                except Exception:
                    pass


@mycmd(callback="^donghua_eps_", scope="bot")
async def donghua_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    total_episodes = int(data.get("total_episodes") or 0)
    if not total_episodes:
        return await callback_query.answer(langs("inline_donghua_search")["no_episode"], True)

    per_page = 8
    total_pages = max(1, (total_episodes + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    page_episodes = range(start + 1, min(start + per_page, total_episodes) + 1)

    caption = langs("inline_donghua_search")["episode_page"].format(
        escape(data["title"]),
        page + 1,
        total_pages,
        total_episodes,
    )

    rows = []
    for episode_number in page_episodes:
        label = langs("inline_donghua_search")["episode_button"].format(episode_number)
        rows.append([(label, f"donghua_ep_{result_id}_{episode_number}_{page}", ButtonStyle.PRIMARY)])

    rows.extend(
        episode_nav_rows(
            langs,
            f"donghua_detail_{result_id}",
            f"donghua_eps_{result_id}_{page - 1}" if page > 0 else None,
            f"donghua_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
        )
    )
    return await edit_donghua_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^donghua_ep_", scope="bot")
async def donghua_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_number = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 1
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    total_episodes = int(data.get("total_episodes") or 0)
    if episode_number < 1 or (total_episodes and episode_number > total_episodes):
        return await callback_query.answer(langs("inline_donghua_search")["no_episode"], True)

    await callback_query.answer(langs("cbproses_alert"), True)
    episode_data = await fetch_donghub_episode(data, episode_number)
    if not episode_data:
        return await callback_query.answer(langs("inline_donghua_search")["get_failed"].format(data["title"]), True)

    ctx.state.set(result_id, episode_data)
    caption = langs("inline_donghua_search")["episode_detail"].format(
        escape(episode_data["title"]),
        episode_number,
        total_episodes or episode_number,
        escape(str(episode_data.get("current_episode") or episode_number)),
    )
    rows = []
    if episode_data.get("watch_url") and episode_data["watch_url"] != "#":
        rows.append([(langs("inline_donghua_search")["btn_watch"], episode_data["watch_url"], "url", ButtonStyle.PRIMARY)])
    if episode_data.get("download_url") and episode_data["download_url"] != "#":
        rows.append([(langs("inline_donghua_search")["btn_dl"], f"dldonghua_{result_id}", ButtonStyle.PRIMARY)])
    rows.extend(
        episode_nav_rows(
            langs,
            f"donghua_eps_{result_id}_{page}",
            f"donghua_ep_{result_id}_{episode_number - 1}_{page}" if episode_number > 1 else None,
            f"donghua_ep_{result_id}_{episode_number + 1}_{page}" if not total_episodes or episode_number < total_episodes else None,
        )
    )
    return await edit_donghua_message(callback_query, episode_data, caption, ikb(rows))


@mycmd(callback="^donghua_detail_", scope="bot")
async def donghua_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    return await edit_donghua_message(callback_query, data, build_donghua_detail_caption(data, langs), build_donghua_detail_buttons(result_id, data, langs))


@mycmd(callback="^dldonghua_", scope="bot")
async def donghua_download_to_telegram(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    download_url = data.get("download_url")
    if not download_url or download_url == "#":
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    thumb_path = None
    try:
        result_data = await ctx.downloader_manager.download(download_url, progress_callback=progress_bar.update)
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)
        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        duration = int(getattr(result_data, "duration", 0) or 0)
        width = int(getattr(result_data, "width", 0) or 0)
        height = int(getattr(result_data, "height", 0) or 0)
        if not width or not height:
            width, height = await probe_video_dimensions(file_path)
        title = escape(str(data.get("title") or getattr(result_data, "title", None) or langs("inline_donghua_search")["default_title"]))
        episode = get_download_episode_text(data)
        caption = langs("download_file_info_episode").format(langs("inline_donghua_search")["media_type"], title, episode, format_duration(duration) if duration else "N/A", client.me.mention)
        buttons = ikb([[(langs("btn_search_inline"), f"donghua {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]])
        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=buttons,
            thumb=thumb_path,
            duration=duration,
            width=width,
            height=height,
        )
    except Exception as exc:
        logger.error(traceback.format_exc())
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        for cleanup_path in (file_path, thumb_path):
            if cleanup_path and os.path.exists(cleanup_path):
                try:
                    os.remove(cleanup_path)
                except Exception:
                    pass


def strip_html(value: str) -> str:
    value = re.sub(r"<br\s*/?>", "\n", value or "", flags=re.I)
    value = re.sub(r"<[^>]+>", " ", value)
    value = unescape(value)
    return re.sub(r"\s+", " ", value).strip()


def find_first(pattern: str, text: str, default: str = "") -> str:
    match = re.search(pattern, text or "", flags=re.I | re.S)
    return strip_html(match.group(1)) if match else default


def find_first_raw(pattern: str, text: str, default: str = "") -> str:
    match = re.search(pattern, text or "", flags=re.I | re.S)
    return match.group(1) if match else default


async def scrape_drakorasia_detail(url: str) -> dict:
    response = await Tools.fetch.get(url, follow_redirects=True)
    html = response.text

    title = find_first(r'<h2[^>]*class="[^"]*font-bold[^"]*"[^>]*>(.*?)</h2>', html)
    if not title:
        title = find_first(r'<meta\s+property=["\']og:title["\']\s+content=["\']([^"\']+)', html)
    title = re.sub(r"\s*[–-]\s*Drakorasia$", "", title).strip()

    thumbnail = find_first(r'<meta\s+property=["\']og:image["\']\s+content=["\']([^"\']+)', html)
    synopsis = find_first(r'<div\s+id=["\']synopsis["\'][^>]*>.*?<p[^>]*class=["\']caps["\'][^>]*>(.*?)</p>', html)

    info_line = find_first_raw(r'<p[^>]*class=["\'][^"\']*text-white[^"\']*text-opacity-75[^"\']*["\'][^>]*>(.*?)</p>', html)
    release = find_first(r'/years/[^/]+/[^>]*>(.*?)</a>', info_line) or find_first(r'/years/(\d{4})/', info_line)
    episode = find_first(r'(\d+)\s+Episodes?', info_line)

    genre_block = find_first_raw(r'<p[^>]*class=["\']gens[^"\']*["\'][^>]*>(.*?)</p>', html)
    genre = re.findall(r'<a[^>]*>(.*?)</a>', genre_block, flags=re.I | re.S)
    genre = [strip_html(item) for item in genre if strip_html(item)]

    duration = find_first(r'<div[^>]*class=["\']durs[^"\']*["\'][^>]*>.*?<span[^>]*>(.*?)</span>', html)
    channel = find_first(r'<div[^>]*class=["\']durs[^"\']*["\'][^>]*>.*?<a[^>]*>(.*?)</a>', html)

    cast_block = find_first_raw(r'<div[^>]*class=["\']casts[^"\']*["\'][^>]*>.*?<p[^>]*>(.*?)</p>', html)
    cast = re.findall(r'<a[^>]*>(.*?)</a>', cast_block, flags=re.I | re.S)
    cast = [strip_html(item) for item in cast if strip_html(item)]

    episodes = []
    for row in re.findall(r'<tr[^>]*>(.*?)</tr>', html, flags=re.I | re.S):
        cells = re.findall(r'<td[^>]*>(.*?)</td>', row, flags=re.I | re.S)
        if not cells:
            continue
        ep_title = strip_html(cells[0])
        urls = []
        for href, label in re.findall(r'<a[^>]+href=["\']([^"\']+)["\'][^>]*>(.*?)</a>', row, flags=re.I | re.S):
            href = urljoin(url, unescape(href))
            urls.append({"provider": strip_html(label) or "Link", "url": href})
        if ep_title and urls:
            episodes.append({"episode": ep_title, "urls": urls})

    return {
        "title": title,
        "thumbnail": thumbnail,
        "sinopsis": synopsis or "-",
        "genre": genre,
        "episode": episode or len(episodes) or "N/A",
        "release": release or "N/A",
        "duration": duration or "N/A",
        "channel": channel or "N/A",
        "cast": cast,
        "episodes": episodes,
    }


def build_drakor_detail_caption(data, langs):
    detail = data.get("detail", {}) or {}
    synopsis = str(detail.get("sinopsis") or "-").strip()
    if len(synopsis) > 650:
        synopsis = synopsis[:650].rsplit(" ", 1)[0] + "..."

    genre = detail.get("genre") or data.get("genre") or "N/A"
    genre_text = ", ".join(map(str, genre)) if isinstance(genre, list) else str(genre or "N/A")
    cast = detail.get("cast") or []
    cast_text = ", ".join(map(str, cast[:8])) if isinstance(cast, list) else str(cast or "N/A")
    episodes = detail.get("episodes", []) or []
    latest_episode = episodes[0].get("episode", "-") if episodes else "-"

    return langs("inline_drakor_search")["msg_result"].format(
        escape(str(detail.get("title") or data["title"])),
        escape(str(detail.get("episode") or data.get("episode") or "N/A")),
        escape(str(detail.get("release") or data.get("release") or "N/A")),
        escape(genre_text),
        escape(str(detail.get("duration") or "N/A")),
        escape(str(detail.get("channel") or "N/A")),
        escape(cast_text or "N/A"),
        len(episodes),
        escape(str(latest_episode)),
        escape(synopsis),
        ctx.bot.me.username,
    )


def build_drakor_detail_buttons(result_id, data, langs):
    # Halaman detail: hanya daftar episode + cari lagi. Tombol Tonton (per kualitas)
    # muncul setelah episode dipilih. Fallback tonton hanya bila tak ada daftar episode.
    buttons = []
    if data.get("detail", {}).get("episodes"):
        buttons.append([(langs("inline_drakor_search")["btn_episodes"], f"drakor_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    elif data.get("link"):
        buttons.append([(langs("inline_drakor_search")["btn_watch"], data["link"], "url", ButtonStyle.PRIMARY)])
    buttons.append(
        [
            (
                langs("btn_search_inline"),
                f"drakor {data['query']}",
                "switch_inline_query_current_chat",
                ButtonStyle.SUCCESS,
            )
        ]
    )
    return ikb(buttons)


async def edit_drakor_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("detail", {}).get("thumbnail")
    if thumbnail:
        file_id = await preupload_thumbnail_file_id(getattr(target, "_client", None), thumbnail)
        media = (
            InputMediaPhoto(file_id, caption=caption)
            if file_id
            else InputMediaPhoto(str(thumbnail), caption=caption)
        )
        try:
            return await target.edit_message_media(media, reply_markup=buttons)
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


def normalize_neoxr_drakor_url(url: str) -> str:
    parsed = urlparse(url)
    slug = parsed.path.strip("/")
    return f"https://drakor.neoxr.eu/{slug}/" if slug else url


async def fetch_neoxr_drakor_detail(data: dict) -> dict:
    source_urls = [data["link"]]

    try:
        search_response = await Tools.fetch.get(
            "https://api.neoxr.eu/api/drakor",
            params={"q": data.get("title") or data.get("query"), "apikey": API_NEOXR},
        )
        search_result = search_response.json()
        if search_result.get("status"):
            for item in search_result.get("data", []) or []:
                url = item.get("url")
                if url and url not in source_urls:
                    source_urls.append(url)
    except Exception:
        logger.warning("Neoxr drakor refresh search failed", exc_info=True)

    detail_urls = []
    for url in source_urls:
        neoxr_url = normalize_neoxr_drakor_url(url)
        if neoxr_url not in detail_urls:
            detail_urls.append(neoxr_url)

    for url in detail_urls:
        response = await Tools.fetch.get(
            "https://api.neoxr.eu/api/drakor-get",
            params={"url": url, "apikey": API_NEOXR},
        )
        data_result = response.json()
        if data_result.get("status"):
            return data_result.get("data", {}) or {}
        logger.warning("Neoxr drakor-get failed for %s: %s", url, data_result.get("msg"))

    return {}


async def handle_drakor_result(client, chosen_result, langs):
    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return

    try:
        data["detail"] = await fetch_neoxr_drakor_detail(data)
        if not data["detail"]:
            data["detail"] = await scrape_drakorasia_detail(data["link"])
        ctx.state.set(result_id, data)
    except Exception:
        logger.error(traceback.format_exc())
        try:
            data["detail"] = await scrape_drakorasia_detail(data["link"])
            ctx.state.set(result_id, data)
        except Exception:
            logger.error(traceback.format_exc())
            return await chosen_result.edit_message_text(langs("error").format(client.gagal, "Drakor detail fetch failed"))

    caption = build_drakor_detail_caption(data, langs)
    buttons = build_drakor_detail_buttons(result_id, data, langs)
    return await edit_drakor_message(chosen_result, data, caption, buttons)


@mycmd(callback="^drakor_eps_", scope="bot")
async def drakor_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("detail", {}).get("episodes", []) or []
    if not episodes:
        return await callback_query.answer(langs("inline_drakor_search")["no_episode"], True)

    per_page = 6
    total_pages = max(1, (len(episodes) + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    page_episodes = episodes[start : start + per_page]

    caption = langs("inline_drakor_search")["episode_page"].format(
        escape(str(data.get("detail", {}).get("title") or data["title"])),
        page + 1,
        total_pages,
        len(episodes),
    )

    rows = []
    for offset, episode in enumerate(page_episodes):
        episode_index = start + offset
        title = str(episode.get("episode") or f"Episode {episode_index + 1}")
        rows.append([(f"{episode_index + 1}. {title[:38]}{'...' if len(title) > 38 else ''}", f"drakor_ep_{result_id}_{episode_index}_{page}", ButtonStyle.PRIMARY)])

    nav = episode_nav_rows(
        langs,
        f"drakor_detail_{result_id}",
        f"drakor_eps_{result_id}_{page - 1}" if page > 0 else None,
        f"drakor_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
    )
    rows.extend(nav)

    return await edit_drakor_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^drakor_ep_", scope="bot")
async def drakor_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_index = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("detail", {}).get("episodes", []) or []
    if episode_index >= len(episodes):
        return await callback_query.answer(langs("inline_drakor_search")["no_episode"], True)

    episode = episodes[episode_index]
    caption = langs("inline_drakor_search")["episode_detail"].format(
        escape(str(data.get("detail", {}).get("title") or data["title"])),
        episode_index + 1,
        len(episodes),
        escape(str(episode.get("episode") or f"Episode {episode_index + 1}")),
    )

    rows = []
    for item in (episode.get("urls", []) or [])[:12]:
        provider = str(item.get("provider") or "Link")
        url = item.get("url")
        if url:
            rows.append([(provider, url, "url", ButtonStyle.PRIMARY)])

    rows.append(
        [
            (langs("inline_drakor_search")["btn_back"], f"drakor_eps_{result_id}_{page}", ButtonStyle.DANGER),
            (langs("inline_drakor_search")["btn_detail"], f"drakor_detail_{result_id}", ButtonStyle.PRIMARY),
        ]
    )

    return await edit_drakor_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^drakor_detail_", scope="bot")
async def drakor_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    caption = build_drakor_detail_caption(data, langs)
    buttons = build_drakor_detail_buttons(result_id, data, langs)
    return await edit_drakor_message(callback_query, data, caption, buttons)


def build_dracin_detail_caption(data, langs):
    episodes = data.get("episodes", []) or []
    total = len(episodes) or data.get("total_episodes") or "N/A"
    latest_label = str(episodes[-1].get("number") if episodes else (data.get("latest_episode") or "-"))
    return langs("inline_dracin_search")["msg_result"].format(
        escape(str(data.get("title") or langs("inline_dracin_search")["default_title"])),
        escape(str(data.get("year") or "N/A")),
        escape(str(total)),
        escape(latest_label),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )


def build_dracin_detail_buttons(result_id, data, langs):
    rows = []
    if data.get("episodes"):
        rows.append([(langs("inline_dracin_search")["btn_episodes"], f"dracin_eps_{result_id}_0", ButtonStyle.PRIMARY)])
    rows.append([(langs("btn_search_inline"), f"dracin {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)])
    return ikb(rows)


async def edit_dracin_message(target, data, caption, buttons):
    caption = limit_media_caption(caption)
    thumbnail = data.get("thumbnail")
    if thumbnail:
        file_id = await preupload_thumbnail_file_id(getattr(target, "_client", None), thumbnail)
        media = (
            InputMediaPhoto(file_id, caption=caption)
            if file_id
            else InputMediaPhoto(str(thumbnail), caption=caption)
        )
        try:
            return await target.edit_message_media(media, reply_markup=buttons)
        except Exception:
            logger.error(traceback.format_exc())

    return await target.edit_message_text(caption, parse_mode=ParseMode.HTML, reply_markup=buttons)


async def handle_dracin_result(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return
    try:
        detail = await drachin.category(data["cat_id"], page=1, count=200)
        posts = (detail or {}).get("posts") or []
    except Exception:
        logger.error(traceback.format_exc())
        return await chosen_result.edit_message_text(langs("error").format(client.gagal, "Dracin detail fetch failed"))

    if not posts:
        return await chosen_result.edit_message_text(
            langs("inline_dracin_search")["get_failed"].format(escape(str(data.get("title")))),
            parse_mode=ParseMode.HTML,
        )

    episodes = []
    for idx, post in enumerate(posts):
        video_url = str(post.get("video_url") or "").strip()
        if not video_url:
            continue
        episodes.append(
            {
                "nid": post.get("nid"),
                "number": parse_drachin_episode_number(post.get("news_title"), idx + 1),
                "title": str(post.get("news_title") or "").strip(),
                "video_url": video_url,
                "thumbnail": drachin_image_url(post.get("news_image")),
            }
        )

    episodes.sort(key=lambda ep: ep["number"])
    data["episodes"] = episodes
    data["total_episodes"] = len(episodes)
    data["synopsis"] = extract_drachin_synopsis(posts[0].get("news_description"))
    if episodes:
        data["thumbnail"] = data.get("thumbnail") or episodes[-1]["thumbnail"]
    ctx.state.set(result_id, data)

    return await edit_dracin_message(
        chosen_result,
        data,
        build_dracin_detail_caption(data, langs),
        build_dracin_detail_buttons(result_id, data, langs),
    )


@mycmd(callback="^dracin_eps_", scope="bot")
async def dracin_episode_page(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    page = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))
    episodes = data.get("episodes", []) or []
    if not episodes:
        return await callback_query.answer(langs("inline_dracin_search")["no_episode"], True)
    per_page = 8
    total_pages = max(1, (len(episodes) + per_page - 1) // per_page)
    page = max(0, min(page, total_pages - 1))
    start = page * per_page
    caption = langs("inline_dracin_search")["episode_page"].format(
        escape(str(data.get("title"))), page + 1, total_pages, len(episodes)
    )
    rows = []
    for offset, episode in enumerate(episodes[start:start + per_page]):
        episode_index = start + offset
        label = langs("inline_dracin_search")["episode_button"].format(episode.get("number") or episode_index + 1)
        rows.append([(label, f"dracin_ep_{result_id}_{episode_index}_{page}", ButtonStyle.PRIMARY)])
    rows.extend(
        episode_nav_rows(
            langs,
            f"dracin_detail_{result_id}",
            f"dracin_eps_{result_id}_{page - 1}" if page > 0 else None,
            f"dracin_eps_{result_id}_{page + 1}" if page < total_pages - 1 else None,
        )
    )
    return await edit_dracin_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^dracin_ep_", scope="bot")
async def dracin_episode_detail(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[2]
    episode_index = int(parts[3]) if len(parts) > 3 and parts[3].isdigit() else 0
    page = int(parts[4]) if len(parts) > 4 and parts[4].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes", []) or []
    if episode_index >= len(episodes):
        return await callback_query.answer(langs("inline_dracin_search")["no_episode"], True)

    episode = episodes[episode_index]
    episode_number = episode.get("number") or episode_index + 1
    caption = langs("inline_dracin_search")["episode_detail"].format(
        escape(str(data.get("title"))),
        episode_number,
        len(episodes),
        escape(str(episode.get("title") or langs("inline_dracin_search")["episode_fallback"].format(episode_number))),
    )
    rows = []
    if episode.get("video_url"):
        rows.append(
            [
                (langs("inline_dracin_search")["btn_watch"], episode["video_url"], "url", ButtonStyle.PRIMARY),
                (langs("inline_dracin_search")["btn_dl"], f"dldracin_{result_id}_{episode_index}", ButtonStyle.PRIMARY),
            ]
        )
    rows.extend(
        episode_nav_rows(
            langs,
            f"dracin_eps_{result_id}_{page}",
            f"dracin_ep_{result_id}_{episode_index - 1}_{page}" if episode_index > 0 else None,
            f"dracin_ep_{result_id}_{episode_index + 1}_{page}" if episode_index < len(episodes) - 1 else None,
        )
    )
    return await edit_dracin_message(callback_query, data, caption, ikb(rows))


@mycmd(callback="^dracin_detail_", scope="bot")
async def dracin_detail_back(client, callback_query, langs):
    result_id = callback_query.data.split("_", 2)[2]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))
    return await edit_dracin_message(callback_query, data, build_dracin_detail_caption(data, langs), build_dracin_detail_buttons(result_id, data, langs))


@mycmd(callback="^dldracin_", scope="bot")
async def dracin_download_to_telegram(client, callback_query, langs):
    parts = callback_query.data.split("_")
    result_id = parts[1]
    episode_index = int(parts[2]) if len(parts) > 2 and parts[2].isdigit() else 0

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    episodes = data.get("episodes", []) or []
    if episode_index >= len(episodes):
        return await callback_query.answer(langs("inline_dracin_search")["no_episode"], True)

    episode = episodes[episode_index]
    download_url = episode.get("video_url")
    if not download_url:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    thumb_path = None
    try:
        result_data = await ctx.downloader_manager.download(download_url, progress_callback=progress_bar.update)
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)
        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        duration = int(getattr(result_data, "duration", 0) or 0)
        width = int(getattr(result_data, "width", 0) or 0)
        height = int(getattr(result_data, "height", 0) or 0)
        if not width or not height:
            width, height = await probe_video_dimensions(file_path)
        title = escape(str(data.get("title") or langs("inline_dracin_search")["default_title"]))
        episode_number = episode.get("number") or episode_index + 1
        caption = langs("download_file_info_episode").format(
            langs("inline_dracin_search")["media_type"],
            title,
            escape(str(episode_number)),
            format_duration(duration) if duration else "N/A",
            client.me.mention,
        )
        buttons = ikb([[(langs("btn_search_inline"), f"dracin {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]])
        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=buttons,
            thumb=thumb_path,
            duration=duration,
            width=width,
            height=height,
        )
    except Exception as exc:
        logger.error(traceback.format_exc())
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        for cleanup_path in (file_path, thumb_path):
            if cleanup_path and os.path.exists(cleanup_path):
                try:
                    os.remove(cleanup_path)
                except Exception:
                    pass


async def probe_video_dimensions(file_path):
    try:
        proc = await asyncio.create_subprocess_exec(
            "ffprobe",
            "-v",
            "error",
            "-select_streams",
            "v:0",
            "-show_entries",
            "stream=width,height",
            "-of",
            "csv=s=x:p=0",
            file_path,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, _ = await asyncio.wait_for(proc.communicate(), timeout=10.0)
        output = stdout.decode("utf-8", errors="ignore").strip().splitlines()
        if not output:
            return 0, 0
        width, height = output[0].split("x", 1)
        return int(width), int(height)
    except Exception:
        logger.warning("Failed to probe LK21 video dimensions", exc_info=True)
        return 0, 0


async def probe_video_bytes_dimensions(content: bytes, suffix: str = ".mp4"):
    temp_path = None
    try:
        with tempfile.NamedTemporaryFile(delete=False, suffix=suffix) as temp_file:
            temp_file.write(content)
            temp_path = temp_file.name
        return await probe_video_dimensions(temp_path)
    finally:
        if temp_path and os.path.exists(temp_path):
            try:
                os.remove(temp_path)
            except Exception:
                pass


async def handle_lk21_result(client, chosen_result, langs):
    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return

    emoji = "📺" if data["is_series"] else "🎬"
    item_type = langs("inline_lk21")["tv_series"] if data["is_series"] else langs("inline_lk21")["movie"]

    message_text = langs("inline_lk21")["msg_result"].format(
        escape(data["title"]),
        emoji,
        item_type,
        data["year"],
        escape(str(data.get("rating") or "N/A")),
        escape(str(data.get("age_rating") or "N/A")),
        escape(str(data.get("quality") or "N/A")),
        escape(str(data.get("resolution") or "N/A")),
        escape(str(data.get("countries") or "N/A")),
        escape(str(data.get("genres") or "N/A")),
        escape(str(data.get("director") or "N/A")),
        escape(str(data.get("cast") or "N/A")),
        escape(str(data.get("subtitle") or "N/A")),
        escape(str(data.get("synopsis") or "-")),
        ctx.bot.me.username,
    )

    buttons = [
        [
            (langs("inline_lk21")["btn_view"], data["link"], "url", ButtonStyle.PRIMARY),
            (langs("inline_lk21")["btn_dl"], f"dllk21_{result_id}", ButtonStyle.PRIMARY),
        ],
        [
            (
                langs("btn_search_inline"),
                f"lk21 {data['query']}",
                "switch_inline_query_current_chat",
                ButtonStyle.SUCCESS,
            )
        ],
    ]

    poster = data.get("poster")
    if poster:
        media_caption = limit_media_caption(message_text)
        file_id = await preupload_thumbnail_file_id(client, poster)
        media = (
            InputMediaPhoto(file_id, caption=media_caption)
            if file_id
            else InputMediaPhoto(str(poster), caption=media_caption)
        )
        try:
            return await chosen_result.edit_message_media(media, reply_markup=ikb(buttons))
        except Exception:
            logger.error(traceback.format_exc())

    await chosen_result.edit_message_text(message_text, parse_mode=ParseMode.HTML, reply_markup=ikb(buttons))


@mycmd(callback="^dllk21_", scope="bot")
async def lk21_download_to_telegram(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]
    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    stream_url = data.get("link")
    if not stream_url or stream_url == "#":
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    progress_target = await replace_callback_message_text(client, callback_query, langs("download_pmbot"))
    progress_bar = make_progress_bar(client, progress_target, langs)

    file_path = None
    thumb_path = None
    try:
        result_data = await ctx.downloader_manager.download(stream_url, progress_callback=progress_bar.update)
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)

        if not file_path or not os.path.exists(file_path):
            return await progress_target.edit_text(langs("file_not_found").format(client.gagal))

        duration = int(getattr(result_data, "duration", 0) or 0)
        width = int(getattr(result_data, "width", 0) or 0)
        height = int(getattr(result_data, "height", 0) or 0)
        if not width or not height:
            width, height = await probe_video_dimensions(file_path)
        title = escape(str(data.get("title") or getattr(result_data, "title", None) or "LK21"))
        caption = langs("download_file_info").format(langs("inline_anichin_search")["media_type"], title, format_duration(duration) if duration else "N/A", client.me.mention)
        buttons = ikb(
            [
                [(langs("btn_search_inline"), f"lk21 {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
            ]
        )

        return await deliver_media(
            client,
            progress_target,
            progress_bar,
            langs,
            "video",
            file_path,
            caption=caption,
            reply_markup=buttons,
            thumb=thumb_path,
            duration=duration,
            width=width,
            height=height,
        )
    except Exception as exc:
        logger.error(traceback.format_exc())
        fallback_url = data.get("dl_link")
        if fallback_url and fallback_url != "#":
            buttons = ikb(
                [
                    [(langs("inline_lk21")["btn_dl"], fallback_url, "url", ButtonStyle.PRIMARY)],
                    [(langs("btn_search_inline"), f"lk21 {data['query']}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
                ]
            )
            return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)), reply_markup=buttons)
        return await progress_target.edit_text(langs("error").format(client.gagal, str(exc)))
    finally:
        for cleanup_path in (file_path, thumb_path):
            if cleanup_path and os.path.exists(cleanup_path):
                try:
                    os.remove(cleanup_path)
                except Exception:
                    pass


async def handle_tiktok_result(client, chosen_result, langs):
    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return

    formatted_duration = format_duration(data["duration"])

    caption = langs("inline_tiktok_search")["msg_result"].format(
        escape(data["title"]),
        escape(data["author_name"]),
        data["author_username"],
        formatted_duration,
        format_views(data["play_count"]),
        format_views(data["digg_count"]),
        format_views(data["comment_count"]),
        format_views(data["share_count"]),
        escape(data["music_title"]),
        escape(data["music_author"]),
        ctx.bot.me.username,
    )

    buttons = [
        [
            (langs("inline_tiktok_search")["btn_no_wm"], f"dltt_video_{result_id}", ButtonStyle.PRIMARY),
            (langs("inline_tiktok_search")["btn_wm"], f"dltt_wm_{result_id}", ButtonStyle.PRIMARY),
        ]
    ]

    if data.get("music_url"):
        buttons.append([(langs("inline_yt_search")["btn_dl_aud"], f"dltt_audio_{result_id}", ButtonStyle.PRIMARY)])

    buttons.append(
        [
            (
                langs("btn_search_inline"),
                f"tiktok {data['query']}",
                "switch_inline_query_current_chat",
                ButtonStyle.SUCCESS,
            )
        ]
    )
    markup = ikb(buttons)
    play_url = data.get("play_url")
    cover_url = data.get("cover_url")

    if play_url:
        try:
            media = InputMediaVideo(media=play_url, thumb=cover_url, caption=caption)
            return await chosen_result.edit_message_media(media, reply_markup=markup)
        except Exception:
            logger.warning("TikTok inline video render failed, falling back to cover", exc_info=True)

    if cover_url:
        try:
            media = InputMediaPhoto(media=cover_url, caption=caption)
            return await chosen_result.edit_message_media(media, reply_markup=markup)
        except Exception:
            logger.warning("TikTok inline cover render failed, falling back to text", exc_info=True)

    return await chosen_result.edit_message_text(caption, reply_markup=markup)


async def handle_pinterest_result(client, chosen_result, langs):
    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return
    pin_url = data["pin_url"]
    image_url = data["image_url"]
    video_url = data["video_url"]
    gif_url = data["gif_url"]
    content_type = data["content_type"]
    description = data["description"]

    pinner_name = data["pinner_name"]
    pinner_username = data["pinner_username"]
    pinner_followers = data["pinner_followers"]

    board_name = data["board_name"]
    board_pin_count = data["board_pin_count"]

    reaction_counts = data["reaction_counts"]
    total_reactions = sum(reaction_counts.values()) if reaction_counts else 0
    created_at = data["created_at"]

    clean_title = description[:100] + "..." if len(description) > 100 else description
    if not clean_title.strip():
        clean_title = langs("inline_pin_search")["pin_by"].format(pinner_name)

    caption = langs("inline_pin_search")["msg_result"].format(
        escape(clean_title),
        escape(pinner_name),
        pinner_username,
        format_views(pinner_followers),
        escape(board_name),
        format_views(board_pin_count),
        format_views(total_reactions),
        created_at,
        content_type.title(),
    )
    if description.strip() and description != " ":
        caption += langs("inline_pin_search")["desc"].format(escape(description[:200]))
        if len(description) > 200:
            caption += "..."
        caption += "\n\n"

    caption += "</blockquote>"

    buttons = [
        [
            (langs("inline_lk21")["btn_dl"], f"dlpin_{result_id}", ButtonStyle.PRIMARY),
        ],
        [
            (langs("inline_pin_search")["btn_viewpin"], pin_url, "url", ButtonStyle.PRIMARY),
            (
                langs("inline_pin_search")["btn_pinner"],
                f"https://pinterest.com/{pinner_username}",
                "url",
                ButtonStyle.PRIMARY,
            ),
        ],
    ]

    board_url = data["board_url"]
    if board_url:
        buttons.append(
            [
                (
                    langs("inline_pin_search")["btn_viewboard"],
                    f"https://pinterest.com{board_url}",
                    "url",
                    ButtonStyle.PRIMARY,
                )
            ]
        )

    buttons.append(
        [
            (
                langs("btn_search_inline"),
                f"pinterest {data['query']}",
                "switch_inline_query_current_chat",
                ButtonStyle.SUCCESS,
            )
        ]
    )

    if content_type in ["video", "gif"] or video_url or gif_url:
        url_suffix = video_url if content_type == "video" else gif_url
        media = InputMediaVideo(url_suffix, caption=caption)
        return await chosen_result.edit_message_media(media, reply_markup=ikb(buttons))
    media = InputMediaPhoto(image_url, caption=caption)
    return await chosen_result.edit_message_media(media, reply_markup=ikb(buttons))


async def spotify_chosen_callback(client, chosen_result, langs):

    result_id = chosen_result.result_id

    data = ctx.state.get(result_id)
    if not data:
        return
    track_id = data["track_id"]
    title = data["title"]
    artist = data["artist"]
    duration = data["duration"]
    preview_url = data["preview_url"]
    query = data["query"]

    clean_title = escape(title[:80] + "..." if len(title) > 80 else title)
    clean_artist = escape(artist)

    caption = langs("inline_spot_search")["msg_result2"].format(clean_title, clean_artist, duration, "100%")
    if preview_url and preview_url != "No preview available":
        caption += langs("inline_spot_search")["preview_avail"]
    else:
        caption += langs("inline_spot_search")["preview_notavail"]
    caption += "</blockquote>"
    buttons = ikb(
        [
            [
                (langs("inline_yt_search")["btn_dl_vid"], f"dlspot_video_{track_id}", ButtonStyle.PRIMARY),
                (langs("inline_yt_search")["btn_dl_aud"], f"dlspot_audio_{track_id}", ButtonStyle.PRIMARY),
            ],
            [(langs("btn_search_inline"), f"spot {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
        ]
    )
    return await chosen_result.edit_message_text(caption, reply_markup=buttons)


async def process_yt_download(client, callback, video_id, query_type, langs, spotify=False):
    buttons = []
    await callback.edit_message_text(
        langs("download_pmbot"),
    )
    progress_bar = make_progress_bar(client, callback, langs)
    try:
        audio_only = query_type == "audio"
        
        video_meta = ctx.state.get(video_id, {})
        if isinstance(video_meta, dict) and video_meta.get("url"):
            target_url = normalize_youtube_link(video_meta["url"], video_meta.get("id"))
        else:
            video_meta = {}
            target_url = normalize_youtube_link(video_id)

        title = video_meta.get("title") or "YouTube"
        dur = int(video_meta.get("duration") or 0)
        durs = timedelta(seconds=dur)
        total_seconds = int(durs.total_seconds())
        minutes = total_seconds // 60
        seconds = total_seconds % 60
        duration = f"{minutes}:{seconds:02d}"
        caption_text = langs("download_file_info").format(
            "Audio" if audio_only else "Video", title, duration, client.me.mention
        )
        search_cmd = "yt " if not spotify else "spot "
        buttons.append(
            [(langs("btn_search_inline"), search_cmd, "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]
        )
        markup = ikb(buttons)
        result_data = await ctx.downloader_manager.download(
            target_url, audio_only=audio_only, progress_callback=progress_bar.update
        )
        file_path = getattr(result_data, "downloaded_path", None)
        thumb_path = getattr(result_data, "thumbnail_path", None)

        if not file_path or not os.path.exists(file_path):
            return await replace_callback_message_text(client, callback, langs("file_not_found").format(client.gagal))

        duration_from_file = int(getattr(result_data, "duration", 0) or 0)
        media_duration = duration_from_file or dur
        try:
            if audio_only:
                await deliver_media(
                    client,
                    callback,
                    progress_bar,
                    langs,
                    "audio",
                    file_path,
                    caption=caption_text,
                    reply_markup=markup,
                    thumb=thumb_path,
                    duration=media_duration,
                    title=title,
                )
            else:
                width = int(getattr(result_data, "width", 0) or 0)
                height = int(getattr(result_data, "height", 0) or 0)
                if not width or not height:
                    width, height = await probe_video_dimensions(file_path)
                await deliver_media(
                    client,
                    callback,
                    progress_bar,
                    langs,
                    "video",
                    file_path,
                    caption=caption_text,
                    reply_markup=markup,
                    thumb=thumb_path,
                    duration=media_duration,
                    width=width,
                    height=height,
                )
        finally:
            for cleanup_path in (file_path, thumb_path):
                if cleanup_path and os.path.exists(cleanup_path):
                    try:
                        os.remove(cleanup_path)
                    except Exception:
                        pass
        return
    except Exception as e:
        logger.error(traceback.format_exc())
        return await replace_callback_message_text(client, callback, langs("error").format(client.gagal, str(e)))


@mycmd(callback="^(dlyt|dlspot)", scope="bot")
async def hyt_download(client, callback_query, langs):
    data = callback_query.data.split("_")
    command = str(data[0])
    query = str(data[1])
    spotify = False
    if command == "dlspot":
        spotify = True
        track_id = "_".join(data[2:])
        data_spot = await ctx.spotify_manager.resolve_track_to_youtube(track_id)
        if not data_spot:
            return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))
        video_id = data_spot.get("vidid") or data_spot.get("youtube_url")
        if video_id:
            ctx.state.set(
                video_id,
                {
                    "id": video_id,
                    "url": data_spot.get("youtube_url"),
                    "title": data_spot.get("track_name") or data_spot.get("title"),
                    "duration": data_spot.get("duration"),
                },
            )
    else:
        video_id = "_".join(data[2:])

    return await process_yt_download(client, callback_query, video_id, query, langs, spotify=spotify)


@mycmd(inline="^(sc|soundcloud)", scope="bot")
async def soundcloud_search_func(_, inline_query, langs):
    if not await valid_user(_, inline_query, langs):
        return

    answers = []
    if len(inline_query.query.split()) < 2:
        return

    query = inline_query.query.split(None, 1)[1].strip()

    try:
        encoded_query = HTML.clean_text(query)
        url = f"https://api.siputzx.my.id/api/s/soundcloud?query={encoded_query}"

        try:
            response = await Tools.fetch.get(url)
            if response.status_code != 200 or not response.json().get("status"):
                raise ValueError("API error")
            data_result = response.json().get("data", [])
        except Exception:
            logger.error(f"SoundCloud search error: {traceback.format_exc()}")
            answers.append(
                InlineQueryResultArticle(
                    title=langs("inline_soundcloud_search")["no_result_title"],
                    description=langs("inline_soundcloud_search")["no_result_desc"],
                    input_message_content=InputTextMessageContent(
                        langs("inline_soundcloud_search")["no_result_msg"].format(query)
                    ),
                    thumb_url=URL_LOGO,
                    reply_markup=ikb(
                        [
                            [
                                (
                                    langs("btn_search_inline"),
                                    f"sc {query}",
                                    "switch_inline_query_current_chat",
                                    ButtonStyle.SUCCESS,
                                )
                            ]
                        ]
                    ),
                )
            )
            return await inline_query.answer(answers, cache_time=0, is_personal=True)

        if not data_result:
            answers.append(
                InlineQueryResultArticle(
                    title=langs("inline_soundcloud_search")["no_result_title"],
                    description=langs("inline_soundcloud_search")["no_result_desc"],
                    input_message_content=InputTextMessageContent(
                        langs("inline_soundcloud_search")["no_result_msg"].format(query)
                    ),
                    thumb_url=URL_LOGO,
                    reply_markup=ikb(
                        [
                            [
                                (
                                    langs("btn_search_inline"),
                                    f"sc {query}",
                                    "switch_inline_query_current_chat",
                                    ButtonStyle.SUCCESS,
                                )
                            ]
                        ]
                    ),
                )
            )
            return await inline_query.answer(answers, cache_time=0, is_personal=True)

        SC_LOGO = "https://developers.soundcloud.com/assets/logo_big_white-65c2b096da68dd533db18b9f07d14054.png"

        for item in data_result[:15]:
            permalink_url = item.get("permalink_url", "")
            permalink = item.get("permalink", langs("inline_soundcloud_search")["unknown_track"])
            artwork_url = item.get("artwork_url") or SC_LOGO
            duration_ms = item.get("duration", 0)
            playback = item.get("playback_count", 0)

            total_sec = duration_ms // 1000
            duration_fmt = f"{total_sec // 60}:{total_sec % 60:02d}"

            if playback >= 1_000_000:
                plays_fmt = f"{playback / 1_000_000:.1f}M plays"
            elif playback >= 1_000:
                plays_fmt = f"{playback / 1_000:.1f}K plays"
            else:
                plays_fmt = f"{playback} plays" if playback else ""

            sc_id = str(uuid4())[:8]

            sc_data = {
                "permalink_url": permalink_url,
                "permalink": permalink,
                "artwork_url": artwork_url,
                "duration": duration_fmt,
                "playback_count": plays_fmt,
                "query": query,
            }
            ctx.state.set(sc_id, sc_data)

            text_btn = langs("cbproses_msg").format(ctx.bot.proses)
            text_btn = clean_emoji(text_btn)
            clean_title = permalink[:60] + "..." if len(permalink) > 60 else permalink

            answers.append(
                InlineQueryResultArticle(
                    id=sc_id,
                    title=f"🎵 {clean_title}",
                    description=f"⏱ {duration_fmt} • {plays_fmt}",
                    input_message_content=InputTextMessageContent(
                        langs("inline_soundcloud_search")["loading"],
                        parse_mode=ParseMode.HTML,
                    ),
                    thumb_url=artwork_url,
                    reply_markup=ikb([[(text_btn, "noop", ButtonStyle.SUCCESS)]]),
                )
            )

        return await inline_query.answer(answers, cache_time=0, is_personal=True)

    except Exception:
        raise


async def soundcloud_chosen_callback(client, chosen_result, langs):
    result_id = chosen_result.result_id
    data = ctx.state.get(result_id)
    if not data:
        return

    permalink_url = data["permalink_url"]
    permalink = data["permalink"]
    artwork_url = data["artwork_url"]
    duration = data["duration"]
    playback_count = data["playback_count"]
    query = data["query"]

    clean_title = escape(permalink[:80] + "..." if len(permalink) > 80 else permalink)

    caption = (
        f"<blockquote>"
        f"<emoji id=5316680869723778547>🎵</emoji> <b>{clean_title}</b>\n"
        f"<emoji id=5316703005985223490>⏱️</emoji> {duration} • {playback_count}\n"
        + langs("inline_soundcloud_search")["open_link"].format(permalink_url)
        + "</blockquote>"
    )

    dl_id = str(uuid4())[:8]
    ctx.state.set(
        f"scdl_{dl_id}",
        {
            "url": permalink_url,
            "title": permalink,
            "artwork_url": artwork_url,
        },
    )

    buttons = ikb(
        [
            [
                (langs("inline_soundcloud_search")["btn_download_audio"], f"dlsc_{dl_id}", ButtonStyle.PRIMARY),
            ],
            [(langs("btn_search_inline"), f"sc {query}", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)],
        ]
    )

    return await chosen_result.edit_message_media(
        InputMediaPhoto(media=artwork_url, caption=caption), reply_markup=buttons
    )


@mycmd(callback="^dlsc", scope="bot")
async def sc_download(client, callback_query, langs):
    dl_id = callback_query.data.split("_", 1)[1]
    dl_data = ctx.state.get(f"scdl_{dl_id}")
    if not dl_data:
        return await callback_query.edit_message_text(langs("error").format(client.gagal, langs("inline_soundcloud_search")["session_expired"]))

    permalink_url = dl_data["url"]
    await callback_query.edit_message_text(langs("download_pmbot"))

    try:
        dl_url = f"https://api.siputzx.my.id/api/d/soundcloud?url={permalink_url}"
        response = await Tools.fetch.get(dl_url)

        if response.status_code != 200 or not response.json().get("status"):
            return await callback_query.edit_message_text(langs("error").format(client.gagal, langs("inline_soundcloud_search")["download_failed"]))

        dl_data_resp = response.json().get("data", {})
        audio_url = dl_data_resp.get("url")
        title = dl_data_resp.get("title") or dl_data.get("title", langs("inline_soundcloud_search")["default_audio_title"])
        thumb = dl_data_resp.get("thumbnail")

        if not audio_url:
            return await callback_query.edit_message_text(langs("error").format(client.gagal, langs("inline_soundcloud_search")["no_download_url"]))

        audio_resp = await Tools.fetch.get(audio_url)
        if audio_resp.status_code != 200:
            return await callback_query.edit_message_text(
                langs("error").format(client.gagal, langs("inline_soundcloud_search")["audio_download_failed"])
            )

        safe_title = "".join(c for c in title if c.isalnum() or c in " -_").strip()
        audio_io = io.BytesIO(audio_resp.content)
        audio_io.name = f"{safe_title}.mp3"

        thumb_io = None
        if thumb:
            thumb_resp = await Tools.fetch.get(thumb)
            if thumb_resp.status_code == 200:
                thumb_io = io.BytesIO(thumb_resp.content)
                thumb_io.name = "thumb.jpg"

        return await callback_query.edit_message_media(
            InputMediaAudio(
                media=audio_io,
                title=title,
                thumb=thumb_io,
                caption=langs("inline_soundcloud_search")["audio_caption"].format(escape(title), client.me.username),
            ),
            reply_markup=ikb([[(langs("inline_soundcloud_search")["btn_search_again"], "sc ", "switch_inline_query_current_chat", ButtonStyle.SUCCESS)]]),
        )

    except Exception as e:
        logger.error(traceback.format_exc())
        return await callback_query.edit_message_text(langs("error").format(client.gagal, str(e)))



@mycmd(callback="^dltt", scope="bot")
async def tiktok_download(client, callback_query, langs):
    parts = callback_query.data.split("_")
    dl_type = str(parts[1])
    result_id = "_".join(parts[2:])

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    tt_lang = langs("inline_tiktok_search")
    await callback_query.edit_message_text(langs("download_pmbot"))

    search_again = ikb(
        [
            [
                (
                    langs("btn_search_inline"),
                    f"tiktok {data['query']}",
                    "switch_inline_query_current_chat",
                    ButtonStyle.SUCCESS,
                )
            ]
        ]
    )

    try:
        title = data.get("title") or tt_lang["default_title"]
        caption = tt_lang["msg_result"].format(
            escape(data["title"]),
            escape(data["author_name"]),
            data["author_username"],
            format_duration(data["duration"]),
            format_views(data["play_count"]),
            format_views(data["digg_count"]),
            format_views(data["comment_count"]),
            format_views(data["share_count"]),
            escape(data["music_title"]),
            escape(data["music_author"]),
            ctx.bot.me.username,
        )

        thumb_io = None
        cover_url = data.get("cover_url")
        if cover_url:
            thumb_resp = await Tools.fetch.get(cover_url)
            if thumb_resp.status_code == 200:
                thumb_io = io.BytesIO(thumb_resp.content)
                thumb_io.name = "thumb.jpg"

        if dl_type == "audio":
            media_url = data.get("music_url")
        elif dl_type == "wm":
            media_url = data.get("wmplay_url") or data.get("play_url")
        else:
            media_url = data.get("play_url") or data.get("wmplay_url")

        if not media_url:
            return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

        safe_title = "".join(c for c in title if c.isalnum() or c in " -_").strip() or "tiktok"
        filename = f"{safe_title}.mp3" if dl_type == "audio" else f"{safe_title}.mp4"

        progress_bar = make_progress_bar(client, callback_query, langs)
        try:
            file_io, _ = await stream_download_to_bytesio(media_url, progress_bar.update, filename=filename)
        except Exception:
            logger.error(traceback.format_exc())
            return await callback_query.edit_message_text(
                langs("error").format(client.gagal, tt_lang["default_title"])
            )

        if dl_type == "audio":
            return await deliver_media(
                client,
                callback_query,
                progress_bar,
                langs,
                "audio",
                file_io,
                caption=caption,
                reply_markup=search_again,
                thumb=thumb_io,
                title=title,
            )

        media_bytes = file_io.getvalue()
        width, height = await probe_video_bytes_dimensions(media_bytes)
        file_io.seek(0)
        return await deliver_media(
            client,
            callback_query,
            progress_bar,
            langs,
            "video",
            file_io,
            caption=caption,
            reply_markup=search_again,
            thumb=thumb_io,
            width=width,
            height=height,
        )

    except Exception as e:
        logger.error(traceback.format_exc())
        return await callback_query.edit_message_text(langs("error").format(client.gagal, str(e)))


@mycmd(callback="^dlpin", scope="bot")
async def pinterest_download(client, callback_query, langs):
    result_id = callback_query.data.split("_", 1)[1]

    data = ctx.state.get(result_id)
    if not data:
        return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

    pin_lang = langs("inline_pin_search")
    await callback_query.edit_message_text(langs("download_pmbot"))

    search_again = ikb(
        [
            [
                (
                    langs("btn_search_inline"),
                    f"pinterest {data['query']}",
                    "switch_inline_query_current_chat",
                    ButtonStyle.SUCCESS,
                )
            ]
        ]
    )

    try:
        content_type = data.get("content_type", "image")
        video_url = data.get("video_url")
        gif_url = data.get("gif_url")
        image_url = data.get("image_url")

        if content_type == "video" and video_url:
            media_url, is_video = video_url, True
        elif content_type == "gif" and gif_url:
            media_url, is_video = gif_url, True
        elif video_url or gif_url:
            media_url, is_video = (video_url or gif_url), True
        else:
            media_url, is_video = image_url, False

        if not media_url:
            return await replace_callback_message_text(client, callback_query, langs("file_not_found").format(client.gagal))

        description = data.get("description", "") or ""
        clean_title = description[:100] + "..." if len(description) > 100 else description
        if not clean_title.strip():
            clean_title = pin_lang["pin_by"].format(data["pinner_name"])

        reaction_counts = data.get("reaction_counts", {}) or {}
        total_reactions = sum(reaction_counts.values()) if reaction_counts else 0

        caption = (
            pin_lang["msg_result"].format(
                escape(clean_title),
                escape(data["pinner_name"]),
                data["pinner_username"],
                format_views(data["pinner_followers"]),
                escape(data["board_name"]),
                format_views(data["board_pin_count"]),
                format_views(total_reactions),
                data["created_at"],
                content_type.title(),
            )
            + "</blockquote>"
        )

        progress_bar = make_progress_bar(client, callback_query, langs)
        filename = "pinterest.mp4" if is_video else "pinterest.jpg"
        try:
            file_io, _ = await stream_download_to_bytesio(media_url, progress_bar.update, filename=filename)
        except Exception:
            logger.error(traceback.format_exc())
            return await callback_query.edit_message_text(
                langs("error").format(client.gagal, pin_lang["unknown_pinner"])
            )

        if is_video:
            media_bytes = file_io.getvalue()
            width, height = await probe_video_bytes_dimensions(media_bytes)
            file_io.seek(0)
            return await deliver_media(
                client,
                callback_query,
                progress_bar,
                langs,
                "video",
                file_io,
                caption=caption,
                reply_markup=search_again,
                width=width,
                height=height,
            )

        return await deliver_media(
            client,
            callback_query,
            progress_bar,
            langs,
            "photo",
            file_io,
            caption=caption,
            reply_markup=search_again,
        )

    except Exception as e:
        logger.error(traceback.format_exc())
        return await callback_query.edit_message_text(langs("error").format(client.gagal, str(e)))
