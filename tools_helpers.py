import asyncio
import base64
import io
import json
import math
import mimetypes
import os
import random
import re
import shlex
import struct
import subprocess
import time
import traceback
import urllib.parse
from datetime import datetime
from html import escape
from re import compile as compilere
from re import sub
from typing import List
from uuid import uuid4

import aiofiles
import aiohttp
import requests
from httpx import AsyncClient, Timeout
from PIL import Image
from pyrogram import emoji, enums
from pyrogram.errors import (
    ChatForwardsRestricted,
    FloodPremiumWait,
    FloodWait,
    MessageNotModified,
)
from pyrogram.types import ChatPrivileges

from src.config import BOT_ID, BOT_NAME, URL_LOGO, WaktuJakarta, ctx
from src.logs import logger


class HTML:
    @staticmethod
    def html_link(url: str, text: str) -> str:
        return f"<a href='{url}'>{text}</a>"

    @staticmethod
    def cleanhtml(raw_html: str) -> str:
        """Clean html data."""
        cleanr = compilere("<.*?>")
        return sub(cleanr, "", raw_html)

    @staticmethod
    def escape_markdown(text: str) -> str:
        """Escape markdown data."""
        escape_chars = r"\*_`\["
        return sub(r"([%s])" % escape_chars, r"\\\1", text)

    @staticmethod
    def mention_html(name: str, user_id: int) -> str:
        """Mention user in html format."""
        name = escape(name)
        return f'<a href="tg://user?id={user_id}">{name}</a>'

    @staticmethod
    def mention_markdown(name: str, user_id: int) -> str:
        """Mention user in markdown format."""
        return f"[{(HTML.escape_markdown(name))}](tg://user?id={user_id})"

    @staticmethod
    def clean_text(text: str) -> str:
        return urllib.parse.quote(text.strip())


class ApiImage:
    async def wall(client):
        anime_channel = random.choice(["@animehikarixa", "@Anime_WallpapersHD"])
        animenya = [anime async for anime in client.search_messages(anime_channel, filter=enums.MessagesFilter.PHOTO)]
        return random.choice(animenya)

    def waifu():
        params = {
            "isNsfw": "true",
            "orderBy": "Random",
            "page": "1",
            "pageSize": "10",
        }
        response = requests.get("https://api.waifu.im/images", params=params)
        data = response.json()
        files = [item["url"] for item in data.get("items", [])]
        return random.choice(files)


class Tools:
    interact_with_to_delete = []
    supported_types = ["jpeg", "png", "webp"]

    fetch = AsyncClient(
        verify=False,
        headers={
            "Accept-Language": "en-US,en;q=0.9,id-ID;q=0.8,id;q=0.7",
            "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/107.0.0.0 Safari/537.36 Edge/107.0.1418.42",
        },
        timeout=Timeout(20),
    )

    @classmethod
    async def close_fetch(cls):
        await cls.fetch.aclose()

    BASE = "https://batbin.me/"

    def gettime(seconds):
        result = []
        time_units = [(60, "s"), (60, "m"), (24, "h"), (7, "d"), (4.34812, "w")]

        for unit_seconds, suffix in time_units:
            seconds, value = divmod(seconds, unit_seconds)
            if value > 0:
                result.append(f"{int(value)}{suffix}")

        return ":".join(result[::-1]) if result else "0s"

    formats = [
        "webm",
        "mkv",
        "flv",
        "vob",
        "ogv",
        "ogg",
        "rrc",
        "gifv",
        "mng",
        "mov",
        "avi",
        "qt",
        "wmv",
        "yuv",
        "rm",
        "asf",
        "amv",
        "mp4",
        "m4p",
        "m4v",
        "mpg",
        "mp2",
        "mpeg",
        "mpe",
        "mpv",
        "m4v",
        "svi",
        "3gp",
        "3g2",
        "mxf",
        "roq",
        "nsv",
        "flv",
        "f4v",
        "f4p",
        "f4a",
        "f4b",
    ]
    parse_words = [
        "first",
        "last",
        "fullname",
        "id",
        "mention",
        "username",
        "chatname",
        "day",
        "date",
        "month",
        "year",
        "hour",
        "minutes",
    ]
    kode_bahasa = {
        "Afrikaans": "af",
        "Arabic": "ar",
        "Chinese": "zh-cn",
        "Czech": "cs",
        "German": "de",
        "Greek": "el",
        "English": "en",
        "Spanish": "es",
        "French": "fr",
        "Hindi": "hi",
        "Indonesian": "id",
        "Icelandic": "is",
        "Italian": "it",
        "Japanese": "ja",
        "Javanese": "jw",
        "Korean": "ko",
        "Latin": "la",
        "Myanmar": "my",
        "Nepali": "ne",
        "Dutch": "nl",
        "Portuguese": "pt",
        "Russian": "ru",
        "Sundanese": "su",
        "Swedish": "sv",
        "Thailand": "th",
        "Filipino": "tl",
        "Turkish": "tr",
        "Vietnamese": "vi",
        "Catalan": "ca",
        "Danish": "da",
        "Finnish": "fi",
        "Hungarian": "hu",
        "Polish": "pl",
        "Ukrainian": "uk",
        "Taiwan": "zh-tw",
    }

    @staticmethod
    def check_duration(file_path):
        command = [
            "ffprobe",
            "-loglevel",
            "quiet",
            "-print_format",
            "json",
            "-show_format",
            "-show_streams",
            file_path,
        ]

        pipe = subprocess.Popen(command, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
        out, err = pipe.communicate()
        _json = json.loads(out)

        if "format" in _json:
            if "duration" in _json["format"]:
                return float(_json["format"]["duration"])

        if "streams" in _json:
            for s in _json["streams"]:
                if "duration" in s:
                    return float(s["duration"])

        return "Unknown"

    @staticmethod
    def parse_text(reply):
        msg = reply.text.split()
        return msg[0], msg[1]

    @staticmethod
    async def dl_pic(client, download):
        path = await client.download_media(download)
        with open(path, "rb") as f:
            content = f.read()
        os.remove(path)
        get_photo = io.BytesIO(content)
        return get_photo

    @staticmethod
    def gen_views():
        views = random.randint(1000000, 10000000)
        formatted_views = views
        return formatted_views

    @staticmethod
    async def get_logo():
        photo = "src/downloads/LOGO_ctx.bot.jpg"
        if not os.path.exists(photo):
            await Tools.shell(f"wget {URL_LOGO} -O {photo}")
            return photo
        return photo

    @staticmethod
    async def create_logs(client):
        privileges = ChatPrivileges(
            can_manage_chat=True,
            can_delete_messages=True,
            can_manage_video_chats=True,
            can_restrict_members=True,
            can_promote_members=True,
            can_change_info=True,
            can_post_messages=True,
            can_edit_messages=True,
            can_manage_topics=True,
            can_post_stories=True,
            can_edit_stories=True,
            can_delete_stories=True,
            can_invite_users=True,
            can_pin_messages=True,
            is_anonymous=False,
        )
        try:
            chat_id = None
            nama = f"{BOT_NAME} Logs"
            async for dialog in client.get_dialogs():
                if dialog.chat.type == enums.ChatType.SUPERGROUP:
                    if dialog.chat.title == nama:
                        chat_id = dialog.chat.id
            if chat_id:
                logger.info(f"{nama} {chat_id}")
                await ctx.db.set_var(client.me.id, "GRUPLOG", chat_id)
                try:
                    await client.add_chat_members(chat_id, ctx.bot.me.username)

                    await client.promote_chat_member(
                        chat_id=chat_id,
                        user_id=BOT_ID,
                        privileges=privileges,
                    )
                except Exception:
                    logger.error(f"error: {traceback.format_exc()}")
                link = await client.export_chat_invite_link(chat_id)
                if chat_id not in await ctx.db.get_list_from_var(client.me.id, "BLACKLIST_GCAST"):
                    await ctx.db.add_to_var(client.me.id, "BLACKLIST_GCAST", chat_id)
                return link
            else:
                des = "Jangan Keluar Dari Grup Log Ini\n\nPowered by: CODEXA PROJECT"
                gc = await client.create_supergroup(nama, des)
                photo = await Tools.get_logo()
                gmbr = {"video": photo} if photo.endswith(".mp4") else {"photo": photo}
                await client.set_chat_photo(gc.id, **gmbr)
                await ctx.db.set_var(client.me.id, "GRUPLOG", gc.id)
                if os.path.exists(photo):
                    os.remove(photo)
                link = await client.export_chat_invite_link(gc.id)
                await client.add_chat_members(gc.id, ctx.bot.me.username)
                await client.promote_chat_member(
                    chat_id=gc.id,
                    user_id=BOT_ID,
                    privileges=privileges,
                )

                if gc.id not in await ctx.db.get_list_from_var(client.me.id, "BLACKLIST_GCAST"):
                    await ctx.db.add_to_var(client.me.id, "BLACKLIST_GCAST", gc.id)
                return link
        except Exception as er:
            logger.error(traceback.format_exc())
            return f"<b>ERROR:</b> {str(er)}"

    @staticmethod
    async def escape_one(text: str, valids: List[str]) -> str:
        if not text:
            return ""
        new_text = ""
        idx = 0
        while idx < len(text):
            if text[idx] == "{":
                is_valid = False
                for v in valids:
                    if text[idx:].startswith("{" + v + "}"):
                        is_valid = True
                        break

                if is_valid:
                    new_text += "{" + v + "}"
                    idx += len(v) + 2
                else:
                    new_text += "{{"
                    idx += 1
            elif text[idx] == "}":
                new_text += "}}"
                idx += 1
            else:
                new_text += text[idx]
                idx += 1
        return new_text

    @staticmethod
    def get_file_id(message):
        media_types = {
            "photo": "photo",
            "animation": "animation",
            "audio": "audio",
            "document": "document",
            "video": "video",
            "video_note": "video_note",
            "voice": "voice",
            "sticker": "sticker",
        }

        if message.media:
            for media_type in media_types:
                media_obj = getattr(message, media_type, None)
                if media_obj is not None:
                    if media_type == "photo":
                        media_obj = message.photo

                    return {
                        "file_id": media_obj.file_id,
                        "file_unique_id": media_obj.file_unique_id,
                        "message_type": media_type,
                        "file_name": getattr(media_obj, "file_name", None),
                        "mime_type": getattr(media_obj, "mime_type", None),
                        "file_size": getattr(media_obj, "file_size", None),
                        "width": getattr(media_obj, "width", None),
                        "height": getattr(media_obj, "height", None),
                        "duration": getattr(media_obj, "duration", None),
                    }
        return False

    @staticmethod
    def qr_gen(content):
        return {
            "data": content,
            "config": {
                "body": "circle-zebra",
                "eye": "frame13",
                "eyeBall": "ball14",
                "erf1": [],
                "erf2": [],
                "erf3": [],
                "brf1": [],
                "brf2": [],
                "brf3": [],
                "bodyColor": "#000000",
                "bgColor": "#FFFFFF",
                "eye1Color": "#000000",
                "eye2Color": "#000000",
                "eye3Color": "#000000",
                "eyeBall1Color": "#000000",
                "eyeBall2Color": "#000000",
                "eyeBall3Color": "#000000",
                "gradientColor1": "",
                "gradientColor2": "",
                "gradientType": "linear",
                "gradientOnEyes": "true",
                "logo": "",
                "logoMode": "default",
            },
            "size": 1000,
            "download": "imageUrl",
            "file": "png",
        }

    @staticmethod
    async def upload_pone(file_data, filename):
        headers = {
            "user-agent": (
                "Mozilla/5.0 (Linux; Android 10; K) AppleWebKit/537.36 "
                "(KHTML, like Gecko) Chrome/147.0.0.0 Mobile Safari/537.36"
            ),
            "accept": "*/*",
            "origin": "https://pone.rs",
            "referer": "https://pone.rs/",
        }

        mime_type = mimetypes.guess_type(filename)[0] or "application/octet-stream"

        form_data = aiohttp.FormData()
        form_data.add_field(
            "files[]",
            file_data,
            filename=filename,
            content_type=mime_type,
        )

        async with aiohttp.ClientSession() as session:
            async with session.post(
                "https://pone.rs/upload.php",
                data=form_data,
                headers=headers,
            ) as response:
                text = await response.text()

                if response.status != 200:
                    raise Exception(f"Pone upload failed: {response.status} - {text}")

                try:
                    result = await response.json(content_type=None)
                except Exception:
                    raise Exception(f"Response bukan JSON valid: {text}")

                files_list = result.get("files") or []
                url = None
                if isinstance(files_list, list) and files_list:
                    url = files_list[0].get("url")
                    if url:
                        url = url.replace("\\/", "/")

                if not (result.get("success") and url):
                    raise Exception(f"Upload gagal: {result}")

                return url

    @staticmethod
    async def upload_media(message, path: bool = False):
        media = message if path else await message.reply_to_message.download()

        try:
            async with aiofiles.open(media, mode="rb") as file:
                file_data = await file.read()

            filename = os.path.basename(media)
            return await Tools.upload_pone(file_data, filename)

        finally:
            if media and os.path.exists(media):
                os.remove(media)

    @staticmethod
    async def upload_catbox(media):
        base_url = "https://catbox.moe/user/api.php"
        async with aiohttp.ClientSession() as session:
            form_data = aiohttp.FormData()
            form_data.add_field("reqtype", "fileupload")

            async with aiofiles.open(media, mode="rb") as file:
                file_data = await file.read()
                form_data.add_field(
                    "fileToUpload",
                    file_data,
                    filename=media,
                    content_type="application/octet-stream",
                )

            async with session.post(base_url, data=form_data) as response:
                response.raise_for_status()
                return (await response.text()).strip()

    @staticmethod
    async def interact_with(message):
        await asyncio.sleep(1)
        response = [msg async for msg in message._client.get_chat_history(message.chat.id, limit=1)]
        seconds_waiting = 0

        while response[0].from_user.is_self:
            seconds_waiting += 1
            if seconds_waiting >= 5:
                raise RuntimeError("bot didn't answer in 5 seconds")

            await asyncio.sleep(1)
            response = [msg async for msg in message._client.get_chat_history(message.chat.id, limit=1)]

        Tools.interact_with_to_delete.append(message.id)
        Tools.interact_with_to_delete.append(response[0].id)

        return response[0]

    @staticmethod
    async def get_media_type(url: str) -> str:
        async with aiohttp.ClientSession() as session:
            async with session.head(url) as resp:
                content_type = resp.headers.get("Content-Type", "")
                if "image" in content_type:
                    return "photo"
                elif "video" in content_type:
                    return "video"
                else:
                    return "photo" if mimetypes.guess_type(url)[0].startswith("image") else "video"

    @staticmethod
    async def upload_to_pixhost(media_path: str) -> str:
        content_type, _ = mimetypes.guess_type(media_path)
        if not content_type:
            content_type = "image/jpeg"

        ext = os.path.splitext(media_path)[1].lstrip(".") or "jpg"

        async with aiofiles.open(media_path, "rb") as f:
            file_data = await f.read()

        async with aiohttp.ClientSession() as session:
            form = aiohttp.FormData()
            form.add_field(
                "img",
                file_data,
                filename=f"image.{ext}",
                content_type=content_type,
            )
            form.add_field("content_type", "0")
            form.add_field("max_th_size", "420")

            async with session.post(
                "https://api.pixhost.to/images",
                data=form,
                headers={"Accept": "application/json"},
            ) as resp:
                resp.raise_for_status()
                data = await resp.json(content_type=None)
                show_url = data["show_url"]

            async with session.get(
                show_url,
                headers={
                    "User-Agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36",
                },
            ) as resp:
                html = await resp.text()

        match = re.search(r'id="image"[^>]*class="image-img"[^>]*src="([^"]*)"', html)
        if not match:
            raise ValueError("Gagal mengambil direct URL dari pixhost.")

        return match.group(1)

    @staticmethod
    async def paste(content: str):
        payload = {
            "content": content,
            "extension": "txt",
        }
        resp = await Tools.fetch.post("https://spaceb.in/api/", json=payload)
        if resp.status_code != 200:
            return None
        id = resp.json()["payload"]["id"]
        return f"https://spaceb.in/{id}"

    @staticmethod
    def extract_ids_from_link(link):
        type = "t.me/c/" in link
        chat_id = int("-100" + str(link.split("/")[-2])) if type else str(link.split("/")[-2])
        msg_id = int(link.split("/")[-1])
        return chat_id, msg_id

    @staticmethod
    def get_link(link):
        chatid, msgid = None, None
        if "https://t.me/" not in link:
            return None, None
        try:
            if link.endswith("?single"):
                links = link.replace("?single", "")
                logger.info(f"Link Single: {links}")
                parts = links.split("/")
                if len(parts) == 7:
                    chatid = f"-100{parts[4]}"
                    msgid = int(parts[6])
                else:
                    chatid = parts[3]
                    msgid = int(parts[4])
            if "?single" in link:
                link = link.replace("?single", "")
            if "t.me/c/" in link:
                parts = link.split("/")
                if len(parts) == 7:
                    chatid = f"-100{parts[4]}"
                    msgid = int(parts[6])
                else:
                    chatid = f"-100{parts[4]}"
                    msgid = int(parts[5])
            else:
                parts = link.split("/")
                if len(parts) == 6:
                    chatid = parts[3]
                    msgid = int(parts[5])
                else:
                    chatid = parts[3]
                    msgid = int(parts[4])
        except (ValueError, IndexError):
            return None, None
        return chatid, msgid

    @staticmethod
    def extract_story_link(link):
        type = "t.me/c/" in link
        chat_id = int("-100" + str(link.split("/")[-2])) if type else str(link.split("/")[-3])
        msg_id = int(link.split("/")[-1])
        return chat_id, msg_id

    @staticmethod
    def humanbytes(size):
        if not size:
            return ""
        power = 2**10
        raised_to_pow = 0
        dict_power_n = {0: "", 1: "Ki", 2: "Mi", 3: "Gi", 4: "Ti"}
        while size > power:
            size /= power
            raised_to_pow += 1
        return str(round(size, 2)) + " " + dict_power_n[raised_to_pow] + "B"

    @staticmethod
    def time_formatter(milliseconds: int) -> str:
        seconds, milliseconds = divmod(int(milliseconds), 1000)
        minutes, seconds = divmod(seconds, 60)
        hours, minutes = divmod(minutes, 60)
        days, hours = divmod(hours, 24)
        tmp = (
            ((str(days) + " day(s), ") if days else "")
            + ((str(hours) + " hour(s), ") if hours else "")
            + ((str(minutes) + " minute(s), ") if minutes else "")
            + ((str(seconds) + " second(s), ") if seconds else "")
            + ((str(milliseconds) + " millisecond(s), ") if milliseconds else "")
        )
        return tmp[:-2]

    @staticmethod
    async def progress(current, total, message, start, type_of_ps, file_name=None):
        now = time.time()
        diff = now - start
        if round(diff % 10.00) == 0 or current == total:
            percentage = current * 100 / total
            speed = current / diff
            elapsed_time = round(diff) * 1000
            if elapsed_time == 0:
                return
            time_to_completion = round((total - current) / speed) * 1000
            estimated_total_time = elapsed_time + time_to_completion
            progress_str = "{0}{1} {2}%\n".format(
                "".join(["●" for i in range(math.floor(percentage / 10))]),
                "".join(["○" for i in range(10 - math.floor(percentage / 10))]),
                round(percentage, 2),
            )
            tmp = progress_str + "{0} of {1}\nETA: {2}".format(
                Tools.humanbytes(current),
                Tools.humanbytes(total),
                Tools.time_formatter(estimated_total_time),
            )
            if file_name:
                try:
                    await message.edit("{}\n**File Name:** `{}`\n{}".format(type_of_ps, file_name, tmp))
                except (FloodWait, FloodPremiumWait) as e:
                    await asyncio.sleep(e.x)
                except MessageNotModified:
                    pass
            else:
                try:
                    await message.edit("{}\n{}".format(type_of_ps, tmp))
                except (FloodWait, FloodPremiumWait) as e:
                    await asyncio.sleep(e.x)
                except MessageNotModified:
                    pass

    @staticmethod
    async def download_media(media_msg, client, proses, message, story: bool = False, is_reply: bool = False):
        msg = message.reply_to_message or message
        text = media_msg.caption or ""
        try:
            return await Tools._handle_media(media_msg, client, proses, message, msg, text, story, is_reply)
        except (FloodWait, FloodPremiumWait) as e:
            await asyncio.sleep(e.value)
            return await Tools._handle_media(media_msg, client, proses, message, msg, text, story, is_reply)

    @staticmethod
    async def _handle_media(media_msg, client, proses, message, msg, text, story, is_reply):
        message_thread_id = message.message_thread_id
        media = thumbnail = None

        def safe_rm(path):
            if path and os.path.exists(path):
                try:
                    os.remove(path)
                except Exception:
                    pass

        if story:
            if media_msg.photo:
                media = await client.download_media(media_msg.photo.file_id)
                await client.send_photo(
                    message.chat.id,
                    media,
                    caption=text,
                    reply_to_message_id=msg.id,
                    message_thread_id=message_thread_id,
                )

            elif media_msg.video:
                media = await client.download_media(
                    media_msg.video.file_id,
                    progress=Tools.progress,
                    progress_args=(
                        proses,
                        time.time(),
                        "Download Video",
                        media_msg.video.file_id,
                    ),
                )
                if media_msg.video.thumbs:
                    thumbnail = await client.download_media(media_msg.video.thumbs[-1].file_id)
                await client.send_video(
                    message.chat.id,
                    video=media,
                    duration=media_msg.video.duration,
                    caption=text,
                    thumb=thumbnail,
                    reply_to_message_id=msg.id,
                    message_thread_id=message_thread_id,
                )
        else:
            if is_reply:
                log = await ctx.db.get_var(client.me.id, "GRUPLOG")
                chat_id = int(log) if log else "me"
                reply_to_message_id = None
            else:
                chat_id = message.chat.id
                reply_to_message_id = msg.id
            media_type = None
            if media_msg.photo:
                media_type = "Photo"
            elif media_msg.animation:
                media_type = "Animation"
            elif media_msg.voice:
                media_type = "Voice"
            elif media_msg.audio:
                media_type = "Audio"
            elif media_msg.document:
                media_type = "Document"
            elif media_msg.video:
                media_type = "Video"

            if media_type:
                file_id = getattr(media_msg, media_type.lower()).file_id
                media = await client.download_media(
                    media_msg,
                    progress=Tools.progress,
                    progress_args=(
                        proses,
                        time.time(),
                        f"Download {media_type}",
                        file_id,
                    ),
                )

                if media_type == "Photo":
                    try:
                        await client.send_photo(
                            chat_id,
                            media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_photo(
                            chat_id,
                            media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                elif media_type == "Animation":
                    try:
                        await client.send_animation(
                            chat_id,
                            animation=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_animation(
                            chat_id,
                            animation=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                elif media_type == "Voice":
                    try:
                        await client.send_voice(
                            chat_id,
                            voice=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_voice(
                            chat_id,
                            voice=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                elif media_type == "Audio":
                    if media_msg.audio.thumbs:
                        thumbnail = await client.download_media(media_msg.audio.thumbs[-1])
                    try:
                        await client.send_audio(
                            chat_id,
                            audio=media,
                            duration=media_msg.audio.duration,
                            caption=text,
                            thumb=thumbnail,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_audio(
                            chat_id,
                            audio=media,
                            duration=media_msg.audio.duration,
                            caption=text,
                            thumb=thumbnail,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                elif media_type == "Document":
                    try:
                        await client.send_document(
                            chat_id,
                            document=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_document(
                            chat_id,
                            document=media,
                            caption=text,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                elif media_type == "Video":
                    if media_msg.video.thumbs:
                        thumbnail = await client.download_media(media_msg.video.thumbs[-1])
                    try:
                        await client.send_video(
                            chat_id,
                            video=media,
                            duration=media_msg.video.duration,
                            caption=text,
                            thumb=thumbnail,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )
                    except (FloodWait, FloodPremiumWait) as e:
                        await asyncio.sleep(e.value)
                        await client.send_video(
                            chat_id,
                            video=media,
                            duration=media_msg.video.duration,
                            caption=text,
                            thumb=thumbnail,
                            reply_to_message_id=reply_to_message_id,
                            message_thread_id=message_thread_id,
                        )

        await proses.delete()
        safe_rm(media)
        safe_rm(thumbnail)

    @staticmethod
    async def copy_or_download(client, message):
        media = thumbnail = None
        reply = message.reply_to_message
        try:
            copy = await reply.copy(ctx.bot.me.username)
            return copy
        except (FloodWait, FloodPremiumWait) as e:
            await asyncio.sleep(e.value)
            copy = await reply.copy(ctx.bot.me.username)
            return copy
        except ChatForwardsRestricted:

            def safe_rm(path):
                if path and os.path.exists(path):
                    try:
                        os.remove(path)
                    except Exception:
                        pass

            media_msg = await client.get_messages(message.chat.id, reply.id)
            media_type = None
            if media_msg.photo:
                media_type = "Photo"
            elif media_msg.animation:
                media_type = "Animation"
            elif media_msg.voice:
                media_type = "Voice"
            elif media_msg.audio:
                media_type = "Audio"
            elif media_msg.document:
                media_type = "Document"
            elif media_msg.video:
                media_type = "Video"

            if media_type:
                getattr(media_msg, media_type.lower()).file_id
                media = await client.download_media(media_msg)
                if media_type == "Photo":
                    copy = await client.send_photo(
                        ctx.bot.me.username,
                        media,
                    )
                elif media_type == "Animation":
                    copy = await client.send_animation(
                        ctx.bot.me.username,
                        animation=media,
                    )
                elif media_type == "Voice":
                    copy = await client.send_voice(
                        ctx.bot.me.username,
                        voice=media,
                    )
                elif media_type == "Audio":
                    if media_msg.audio.thumbs:
                        thumbnail = await client.download_media(media_msg.audio.thumbs[-1])
                    copy = await client.send_audio(
                        ctx.bot.me.username,
                        audio=media,
                        duration=media_msg.audio.duration,
                        thumb=thumbnail,
                    )
                elif media_type == "Document":
                    copy = await client.send_document(
                        ctx.bot.me.username,
                        document=media,
                    )
                elif media_type == "Video":
                    if media_msg.video.thumbs:
                        thumbnail = await client.download_media(media_msg.video.thumbs[-1])
                    copy = await client.send_video(
                        ctx.bot.me.username,
                        video=media,
                        duration=media_msg.video.duration,
                        thumb=thumbnail,
                    )

            safe_rm(media)
            safe_rm(thumbnail)
            return copy

    async def shell(cmd: str) -> str:
        proc = await asyncio.create_subprocess_shell(
            cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
        )
        try:
            stdout, stderr = await proc.communicate()
            return (stdout + stderr).decode()
        finally:
            try:
                if proc.returncode is None:
                    proc.terminate()
                    await proc.wait()
            except ProcessLookupError:
                pass

    @staticmethod
    async def get_media_data(url, format, quran: bool = False, name=None):
        if quran:
            name = name
        else:
            name = str(uuid4())
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(url) as response:
                    if response.status == 200:
                        media_data = await response.read()
                        media = io.BytesIO(media_data)
                        media.name = f"{name}.{format}"
                        return media
                    else:
                        return None
        except aiohttp.client_exceptions.InvalidURL as e:
            print(f"Invalid URL: {url} - {str(e)}")
            return None

    @staticmethod
    def get_msg_entities(message) -> List[dict]:
        entities = []

        if message.entities:
            entities.extend(
                {
                    "type": entity.type.name.lower(),
                    "offset": entity.offset,
                    "length": entity.length,
                }
                for entity in message.entities
            )
        elif message.caption_entities:
            entities.extend(
                {
                    "type": entity.type.name.lower(),
                    "offset": entity.offset,
                    "length": entity.length,
                }
                for entity in message.caption_entities
            )
        return entities

    @staticmethod
    def jakartaTime(data):
        utc_time = datetime.fromisoformat(data.replace("Z", "+00:00"))
        jakarta_time = utc_time.astimezone(WaktuJakarta)
        date = jakarta_time.strftime("%Y-%m-%d %H:%M:%S")
        return date

    @staticmethod
    def get_full_name(m):
        if m.from_user:
            if m.from_user.last_name:
                return " ".join([escape(m.from_user.first_name), escape(m.from_user.last_name)])
            else:
                return escape(m.from_user.first_name)
        elif m.sender_chat:
            return escape(m.sender_chat.title)
        elif m.chat:
            return escape(m.chat.title)
        else:
            return "User"

    @staticmethod
    def get_first_name(m):
        if m.from_user:
            return escape(m.from_user.first_name)
        elif m.sender_chat:
            return escape(m.sender_chat.title)
        elif m.chat:
            return escape(m.chat.title)
        else:
            return "User"

    @staticmethod
    def get_last_name(m):
        if m.from_user and m.from_user.last_name:
            return escape(m.from_user.last_name)
        else:
            return ""

    @staticmethod
    def get_username(m):
        if m.from_user and m.from_user.username:
            return "@" + (HTML.escape_markdown(escape(m.from_user.username)))
        elif m.from_user:
            return m.from_user.mention if hasattr(m.from_user, "mention") else Tools.get_first_name(m)
        elif m.sender_chat:
            return escape(m.sender_chat.title)
        elif m.chat:
            return escape(m.chat.title)
        else:
            return "User"

    @staticmethod
    def get_mention(m):
        if m.from_user and hasattr(m.from_user, "mention"):
            return m.from_user.mention
        elif m.from_user:
            return Tools.get_first_name(m)
        elif m.sender_chat:
            return escape(m.sender_chat.title)
        elif m.chat:
            return escape(m.chat.title)
        else:
            return "User"

    @staticmethod
    @staticmethod
    async def escape_filter(
        m,
        text: str,
        parse_words: list,
        target_chat_id=None,
    ) -> str:
        if not text:
            return ""

        user = m.from_user if hasattr(m, "from_user") else None

        if target_chat_id:
            cached_title = ctx.state.legacy_get(target_chat_id, "chat_title")
            chat_name = escape(cached_title) if cached_title else "Group"
        else:
            if hasattr(m, "chat") and m.chat and m.chat.title:
                chat_name = escape(m.chat.title)
            else:
                chat_name = escape(user.first_name) if user else "Chat"

        now = datetime.now(WaktuJakarta)
        days_mapping = {
            "Monday": "Senin",
            "Tuesday": "Selasa",
            "Wednesday": "Rabu",
            "Thursday": "Kamis",
            "Friday": "Jumat",
            "Saturday": "Sabtu",
            "Sunday": "Minggu",
        }
        months_mapping = {
            "January": "Januari",
            "February": "Februari",
            "March": "Maret",
            "April": "April",
            "May": "Mei",
            "June": "Juni",
            "July": "Juli",
            "August": "Agustus",
            "September": "September",
            "October": "Oktober",
            "November": "November",
            "December": "Desember",
        }

        current_time = {
            "day": days_mapping.get(now.strftime("%A"), now.strftime("%A")),
            "date": now.strftime("%d"),
            "month": months_mapping.get(now.strftime("%B"), now.strftime("%B")),
            "year": now.strftime("%Y"),
            "hour": now.strftime("%H"),
            "minutes": now.strftime("%M"),
        }

        teks = await Tools.escape_one(text, parse_words)

        if user:
            f_name = escape(user.first_name or "")
            l_name = escape(user.last_name or "")
            full_name = escape(f"{user.first_name} {user.last_name or ''}".strip())

            mention_user = user.mention
            username_user = f"@{user.username}" if user.username else mention_user

            try:
                teks = teks.format(
                    first=f_name,
                    last=l_name or f_name,
                    mention=mention_user,
                    username=username_user,
                    fullname=full_name,
                    chatname=chat_name,
                    id=user.id,
                    **current_time,
                )
            except Exception as e:
                logger.error(f"Format Error: {e}")

        return teks

    @staticmethod
    def extract_user(message):
        user_id = None
        user_first_name = None
        user = None

        if len(message.command) > 1:
            entities = message.entities or []
            if len(entities) > 1 and entities[1].type == enums.MessageEntityType.TEXT_MENTION:
                required_entity = message.entities[1]
                user_id = required_entity.user.id
                user_first_name = required_entity.user.first_name
                user = required_entity.user
            else:
                user_id = message.command[1]
                user_first_name = user_id
                user = True

            try:
                user_id = int(user_id)
            except ValueError:
                pass

        elif message.reply_to_message:
            user_id, user_first_name, user = Tools.is_valid(message.reply_to_message)

        elif message:
            user_id, user_first_name, user = Tools.is_valid(message)

        return (user_id, user_first_name, user)

    @staticmethod
    def is_valid(message):
        user_id = None
        user_first_name = None
        user = None

        if message.from_user:
            user = message.from_user
            user_id = user.id
            user_first_name = user.first_name

        elif message.sender_chat:
            user = message.sender_chat
            user_id = user.id
            user_first_name = user.title

        return (user_id, user_first_name, user)

    @staticmethod
    def char_code_at(string, index):
        return ord(string[index])

    @staticmethod
    def to_crc16(data):
        crc = 0xFFFF
        for char in data:
            crc ^= ord(char) << 8
            for _ in range(8):
                if crc & 0x8000:
                    crc = (crc << 1) ^ 0x1021
                else:
                    crc = crc << 1
        crc &= 0xFFFF
        hex_crc = hex(crc)[2:].upper()
        return hex_crc.zfill(4)

    @staticmethod
    def get_emoji_regex():
        e_list = [
            getattr(emoji, e).encode("unicode-escape").decode("ASCII") for e in dir(emoji) if not e.startswith("_")
        ]
        e_sort = sorted([x for x in e_list if not x.startswith("*")], reverse=True)
        pattern_ = f"({'|'.join(e_sort)})"
        return re.compile(pattern_)

    @staticmethod
    def resize_image(filename: str) -> str:
        im = Image.open(filename)
        maxsize = 512
        scale = maxsize / max(im.width, im.height)
        sizenew = (int(im.width * scale), int(im.height * scale))
        im = im.resize(sizenew, Image.NEAREST)
        downpath, f_name = os.path.split(filename)
        png_image = os.path.join(downpath, f"{f_name.split('.', 1)[0]}.png")
        im.save(png_image, "PNG")
        if png_image != filename:
            os.remove(filename)
        return png_image

    @staticmethod
    async def convert_video(filename: str) -> str:
        downpath, f_name = os.path.split(filename)
        webm_video = os.path.join(downpath, f"{f_name.split('.', 1)[0]}.webm")
        cmd = [
            "ffmpeg",
            "-loglevel",
            "quiet",
            "-i",
            filename,
            "-t",
            "00:00:03",
            "-vf",
            "fps=30",
            "-c:v",
            "vp9",
            "-b:v",
            "500k",
            "-preset",
            "ultrafast",
            "-s",
            "512x512",
            "-y",
            "-an",
            webm_video,
        ]

        subprocess.run(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE)

        if webm_video != filename:
            os.remove(filename)
        return webm_video

    async def run_cmd(cmd):
        args = shlex.split(cmd)
        try:
            process = await asyncio.create_subprocess_exec(
                *args, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE
            )
            stdout, stderr = await process.communicate()
            return (
                stdout.decode("utf-8", "replace").strip(),
                stderr.decode("utf-8", "replace").strip(),
                process.returncode,
                process.pid,
            )
        except NotImplementedError:
            process = subprocess.Popen(cmd, stdout=subprocess.PIPE, stderr=subprocess.PIPE, shell=True)
            stdout, stderr = process.communicate()
            return (
                stdout.decode("utf-8", "replace").strip(),
                stderr.decode("utf-8", "replace").strip(),
                process.returncode,
                process.pid,
            )


def unpackInlineMessage(inline_message_id: str):
    possible_formats = [
        "<iiiq",
        "<iqqq",
        "<iiqqq",
        "<iqiq",
        "<iqii",
        "<iqqi",
        "<iqqqq",
        "<qqqi",
        "<qqqq",
        "<qqii",
        "<qqiq",
        "<iiqq",
    ]

    padded = inline_message_id + "=" * (-len(inline_message_id) % 4)
    try:
        decoded = base64.urlsafe_b64decode(padded)
    except Exception:
        return None

    for fmt in possible_formats:
        expected_size = struct.calcsize(fmt)
        if len(decoded) != expected_size:
            continue

        try:
            unpacked = struct.unpack(fmt, decoded)
            dc_id, message_id, chat_id, query_id = unpacked[:4]

            if abs(chat_id) < 10_000_000 and abs(message_id) > 1_000_000_000:
                message_id, chat_id = chat_id, message_id

            if chat_id < 0:
                chat_id = int("-100" + str(chat_id).lstrip("-"))
            else:
                chat_id = int(chat_id)

            return {
                "dc_id": dc_id,
                "message_id": message_id,
                "chat_id": chat_id,
                "query_id": query_id,
                "inline_message_id": inline_message_id,
            }
        except struct.error:
            continue

    return None
