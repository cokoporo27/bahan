import asyncio
import os
import traceback
from datetime import timedelta
from uuid import uuid4

from pyrogram import enums

from src.config import DEFAULT_PREFIXES, URL_LOGO, ctx, ubot_prefixes
from src.helpers import (
    ButtonUtils,
    TelegramProgressBar,
    Tools,
    animate_proses,
    auto_delete_message,
    format_views,
    gen_qthumb,
    mycmd,
    process_queue_thumbnail,
    pytgcalls_registry,
)
from src.logs import logger

__MODULE_ID__ = "music"


IS_PRO = True


def format_duration(seconds):
    durs = timedelta(seconds=seconds)
    total_seconds = int(durs.total_seconds())
    minutes = total_seconds // 60
    seconds = total_seconds % 60
    return f"{minutes}:{seconds:02d}"


async def create_media_info(
    title, link, duration, singer, thumb, type_media, mode, user_mention, vidid=None, views="0", file_path=None
):
    uniq_id = str(uuid4()).split("-")[0]
    return {
        "song_name": title,
        "file_name": file_path if file_path else link,
        "singer": singer,
        "dur": duration,
        "url": link,
        "thumb": thumb,
        "mode": mode,
        "media_type": type_media,
        "uniq": uniq_id,
        "request_by": user_mention,
        "vidid": vidid or uniq_id,
        "views": views,
    }


async def batch_add_to_queue(client, chat_id, media_list, mode, type_media, user_mention, message, langs):
    async def process_remaining_songs():
        try:
            await asyncio.sleep(3)
            success_count = 0
            failed_count = 0

            for media in media_list:
                try:
                    search_query = media["title"]
                    yt_search = await ctx.stream_manager._track(search_query)

                    if yt_search:
                        thumb_url = f"https://i.ytimg.com/vi/{yt_search.get('vidid')}/hqdefault.jpg"
                        processed_thumb = await process_queue_thumbnail(
                            yt_search.get("vidid"),
                            yt_search.get("title"),
                            yt_search.get("duration_min"),
                            thumb_url,
                            yt_search.get("channel"),
                            yt_search.get("view_count"),
                        )

                        f_info = await create_media_info(
                            title=yt_search.get("title", "Unknown"),
                            link=yt_search.get("link"),
                            duration=yt_search.get("duration_min", 0),
                            singer=yt_search.get("channel"),
                            thumb=processed_thumb,
                            type_media=type_media,
                            mode=mode,
                            user_mention=user_mention,
                            vidid=yt_search.get("vidid"),
                            views=yt_search.get("view_count", 0),
                        )

                        ctx.state.legacy_set(
                            f_info["uniq"],
                            f_info["uniq"],
                            {
                                "title": f_info["song_name"],
                                "chat_id": chat_id,
                                "msg": message,
                                "clientid": client.me.id,
                                "vidid": f_info["vidid"],
                                "request_by": user_mention,
                            },
                        )

                        ctx.stream_manager.add_to_queue(chat_id, client.me.id, f_info)
                        success_count += 1
                    else:
                        failed_count += 1

                    await asyncio.sleep(0.8)

                except Exception as e:
                    logger.error(f"Error processing batch item: {e}")
                    failed_count += 1

            report_msg = langs("cq_add_len_queue").format(client.sukses, success_count)
            if failed_count > 0:
                report_msg += langs("error").format(client.gagal, failed_count)
            await message.reply(report_msg)

        except Exception as e:
            logger.error(f"Error in batch processor: {e}")

    await ctx.task_manager.create_task(process_remaining_songs(), name=f"batch_playlist_{client.me.id}")


async def skip_songs(client, message, chat_id, langs):
    proses = await message.edit_or_reply(langs("proses_msg").format(client.proses))
    try:
        group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
        queue = ctx.stream_manager.get_queue(chat_id, client.me.id)

        if not group_calls:
            return await proses.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))

        if not queue or len(queue) <= 1:
            return await proses.edit_or_reply(langs("no_track_calls").format(client.gagal))

        next_song = ctx.stream_manager.skip(chat_id, client.me.id)
        if not next_song:
            return await proses.edit("Queue ended.")

        file_path = next_song["file_name"]
        media_type = next_song["media_type"]

        try:
            streaming = await ctx.stream_manager.run_stream(file_path, media_type)
            await client.group_call.play(chat_id, streaming)
        except Exception as e:
            logger.error(traceback.format_exc())
            return await proses.edit(langs("error").format(client.gagal, str(e)))

        duration_str = format_duration(next_song["dur"])
        title_link = f'<a href="{next_song["url"]}">{next_song["song_name"]}</a>'
        status_emoji = "5258077307985207053" if media_type == "Video" else "5258020476977946656"
        try:
            await ButtonUtils.send_inline_bot_result(
                message, message.chat.id, ctx.bot.me.username, f"streaming_ {next_song['uniq']}"
            )
            key_user = f"{client.me.id}{chat_id}"
            data_fdelete = ctx.state.legacy_get(key_user, "streaming_inline_delete")
            logger.info(data_fdelete)
            if data_fdelete:
                chatids = int(data_fdelete["chat_id"])
                msgid = int(data_fdelete["message_id"])
                await ctx.task_manager.create_task(
                    auto_delete_message(client, chatids, msgid, delay=next_song["dur"]), name=f"deletedd_{msgid}"
                )
            await proses.delete()
        except Exception:
            logger.error(traceback.format_exc())
            await proses.edit(
                ctx.stream_manager.play_text.format(
                    next_song["mode"], media_type, status_emoji, title_link, duration_str, next_song["request_by"]
                ),
                disable_web_page_preview=True,
            )

        if os.path.exists(next_song["thumb"]):
            await ctx.task_manager.create_task(
                ctx.stream_manager._clean_local_file(next_song["thumb"]), name=f"cleanup_{next_song['thumb']}"
            )
        return

    except Exception as e:
        logger.error(traceback.format_exc())
        return await proses.edit_or_reply(langs("error").format(client.gagal, str(e)))


async def group_call_ends(call_py, update):
    try:
        client = call_py.mtproto_client
        data = client._client_langs.get(client.me.id)

        def langs(key):
            return client.get_strings(key, data)

        chat_id = update.chat_id
        try:
            group_calls_data = ctx.stream_manager.get_active_call(chat_id, client.me.id)
        except Exception:
            logger.error(traceback.format_exc())
            group_calls_data = None

        if not group_calls_data:
            ctx.stream_manager.clear_queue(chat_id, client.me.id)
            ctx.stream_manager.remove_active_call(chat_id, client.me.id)
            return await call_py.leave_call(chat_id)

        try:
            c, m = group_calls_data
            play_list = ctx.stream_manager.get_queue(chat_id, c.me.id)
        except Exception:
            logger.error(traceback.format_exc())
            ctx.stream_manager.clear_queue(chat_id, client.me.id)
            ctx.stream_manager.remove_active_call(chat_id, client.me.id)
            return await call_py.leave_call(chat_id)

        if not play_list or len(play_list) <= 1:
            ctx.stream_manager.clear_queue(chat_id, c.me.id)
            ctx.stream_manager.remove_active_call(chat_id, c.me.id)
            return await call_py.leave_call(chat_id)
        try:
            return await skip_songs(c, m, chat_id, langs)
        except Exception:
            logger.error(traceback.format_exc())
            ctx.stream_manager.clear_queue(chat_id, c.me.id)
            ctx.stream_manager.remove_active_call(chat_id, c.me.id)
            return await call_py.leave_call(chat_id)
    except Exception:
        logger.error(traceback.format_exc())


pytgcalls_registry.add_stream_handler(group_call_ends)


@mycmd(["play", "vplay", "cplay", "cvplay"], scope="codexa", is_calls=True)
async def play_cmd(client, message, langs):
    pref = ubot_prefixes.get(client.me.id, DEFAULT_PREFIXES)
    rep = message.reply_to_message

    if len(message.command) < 2 and not rep:
        return await message.edit_or_reply(langs("play_valid_prompt").format(client.gagal))

    pros = await animate_proses(message, client.proses, langs)
    user_mention = message.sender_chat.title if message.sender_chat else message.from_user.mention

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c") or cmd.startswith("cv")
    as_video = cmd.startswith("v") or cmd.startswith("cv")
    type_media = "Video" if as_video else "Audio"

    chat_id = message.chat.id
    if is_channel_mode:
        chat_id = await ctx.db.get_var(client.me.id, "CHANNEL")
        if not chat_id:
            return await pros.edit(langs("cplay_need_chat").format(client.gagal, message.chat.title, pref[0]))

    mode = langs("channel") if is_channel_mode or message.sender_chat else langs("group")

    media_info = None
    if rep and (rep.audio or rep.voice or rep.video or rep.document):
        progress_bar = TelegramProgressBar(client, pros, langs("download_msg").format(client.proses, type_media))
        size_limit = 2147483648

        target_file = rep.audio or rep.voice or rep.video or rep.document

        if rep.document:
            ext = target_file.file_name.split(".")[-1]
            if ext.lower() not in Tools.formats:
                return await pros.edit(langs("unsupported_type").format(client.gagal))

        if target_file.file_size > size_limit:
            return await pros.edit(langs("limit_video" if as_video else "limit_audio").format(client.gagal, "2GB"))

        file_path = await client.download_media(target_file, progress=progress_bar.update)

        title = getattr(target_file, "file_name", langs("file"))
        duration = getattr(target_file, "duration", 0)

        thumb_file = "src/assets/LOGO_BOT.jpg"
        if (rep.audio and rep.audio.thumbs) or (rep.video and rep.video.thumbs):
            thumb_obj = rep.audio.thumbs[-1] if rep.audio else rep.video.thumbs[-1]
            thumb_file = await client.download_media(thumb_obj.file_id)

        thumb_url = await Tools.upload_to_pixhost(thumb_file)

        media_info = await create_media_info(
            title=title,
            link=rep.link,
            duration=duration,
            singer=langs("video_telegram" if as_video else "audio_telegram"),
            thumb=thumb_url,
            type_media="Video" if rep.video or rep.document else "Audio",
            mode=mode,
            user_mention=user_mention,
            file_path=file_path,
            vidid=uuid4().hex[:8],
        )
    else:
        query = client.get_text(message)

        if query in ["playlist", "playlist audio", "playlist video"]:
            return await myplaylist(client, message, pros, user_mention, langs)

        if await ctx.spotify_manager.valid(query):
            result = await handle_stream_spotify(
                client, message, pros, query, mode, type_media, user_mention, langs, chat_id
            )
            if not result:
                return
            if isinstance(result, bool):
                return
            media_info = result

        else:
            uniq_id = str(uuid4()).split("-")[0]

            try:
                data_player = {
                    "title": query,
                    "chat_id": chat_id,
                    "msg": message,
                    "clientid": client.me.id,
                    "request_by": user_mention,
                }
                ctx.state.legacy_set(uniq_id, uniq_id, data_player)
                inline = await ButtonUtils.send_inline_bot_result(
                    message,
                    message.chat.id,
                    ctx.bot.me.username,
                    f"player_ {uniq_id}",
                )
                if inline:
                    return await pros.delete()

            except Exception as e:
                logger.debug(f"Inline player failed/skipped: {e}")

            try:
                results = await ctx.downloader_manager.search_youtube(query, limit=2)
                if not results:
                    return await pros.edit(langs("error_status").format(client.gagal, "No results"))

                yt = results[1]
                thumb_url = f"https://i.ytimg.com/vi/{yt.id}/hqdefault.jpg"

                ctx.state.legacy_set(
                    client.me.id,
                    "GEN_THUMB",
                    {
                        "title": yt.title,
                        "duration": yt.duration,
                        "thumbnail": thumb_url,
                        "views": format_views(yt.view_count),
                        "channel": yt.channel,
                    },
                )

                processed_thumb = await gen_qthumb(client, yt.id)

                media_info = await create_media_info(
                    title=yt.title,
                    link=yt.url,
                    duration=yt.duration,
                    singer=yt.channel,
                    thumb=processed_thumb,
                    type_media=type_media,
                    mode=mode,
                    user_mention=user_mention,
                    vidid=yt.id,
                    views=format_views(yt.view_count),
                )

            except Exception as e:
                logger.error(f"Search Error: {e}")
                return await pros.edit(langs("error").format(client.gagal, str(e)))

    if media_info:
        return await process_play_request(client, message, pros, chat_id, media_info, langs)


@mycmd(["resume", "cresume"], scope="codexa", is_calls=True)
async def resume_cmd(client, message, langs):

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))
    queue = ctx.stream_manager.get_queue(chat_id, client.me.id)
    if not queue:
        return await message.edit_or_reply(langs("no_track_calls").format(client.gagal))
    current_media = queue[0]
    current_song_name = current_media["song_name"]
    current_singer = current_media["singer"]
    current_dur = current_media["dur"]
    durs = timedelta(seconds=current_dur)
    total_seconds = int(durs.total_seconds())
    minutes = total_seconds // 60
    seconds = total_seconds % 60
    duration = f"{minutes}:{seconds:02d}"
    resumed = langs("calls_resuming").format(current_song_name, current_singer, duration)

    try:
        await client.group_call.resume(chat_id)
        return await message.edit_or_reply(f"{resumed}")
    except Exception as e:
        return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))


@mycmd(["end", "cend"], scope="codexa", is_calls=True)
async def end_cmd(client, message, langs):
    from pytgcalls.exceptions import NotInCallError

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))
    try:
        await client.group_call.leave_call(chat_id)
        ctx.stream_manager.clear_queue(chat_id, client.me.id)
        ctx.stream_manager.remove_active_call(chat_id, client.me.id)
        return await message.edit_or_reply(langs("calls_stoped").format(client.sukses))
    except NotInCallError:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))
    except Exception as e:
        return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))


@mycmd(["pause", "cpause"], scope="codexa", is_calls=True)
async def pause_cmd(client, message, langs):

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))
    queue = ctx.stream_manager.get_queue(chat_id, client.me.id)
    if not queue:
        return await message.edit_or_reply(langs("no_track_calls").format(client.gagal))
    current_media = queue[0]
    current_song_name = current_media["song_name"]
    current_singer = current_media["singer"]
    current_dur = current_media["dur"]
    durs = timedelta(seconds=current_dur)
    total_seconds = int(durs.total_seconds())
    minutes = total_seconds // 60
    seconds = total_seconds % 60
    duration = f"{minutes}:{seconds:02d}"
    paused = langs("calls_paused").format(current_song_name, current_singer, duration)
    try:
        await client.group_call.pause(chat_id)
        return await message.edit_or_reply(paused)
    except Exception as e:
        return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))


@mycmd(["skip", "cskip"], scope="codexa", is_calls=True)
async def skip_cmd(client, message, langs):

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    queue = ctx.stream_manager.get_queue(chat_id, client.me.id)

    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))

    if not queue or len(queue) <= 1:
        return await message.edit_or_reply(langs("no_track_calls").format(client.gagal))
    return await skip_songs(client, message, chat_id, langs)


@mycmd(["playlist", "cplaylist"], scope="codexa", is_calls=True)
async def playlist_cmd(client, message, langs):

    await Tools.get_logo()
    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))

    pros = await message.edit_or_reply(langs("proses_msg").format(client.proses))

    current_media, next_media_list = ctx.stream_manager.get_current_and_next_media(chat_id, client.me.id)
    if not current_media:
        return await pros.edit(langs("calls_no_queue").format(client.gagal))

    current_song_name = current_media["song_name"]
    current_singer = current_media["singer"]
    current_dur = current_media["dur"]
    durs = timedelta(seconds=current_dur)
    total_seconds = int(durs.total_seconds())
    minutes = total_seconds // 60
    seconds = total_seconds % 60
    duration = f"{minutes}:{seconds:02d}"

    playlist = langs("calls_playlist").format(
        current_song_name=current_song_name, current_singer=current_singer, duration=duration
    )

    if next_media_list:
        playlist += langs("calls_playlist_next")
        for count, track in enumerate(next_media_list, start=1):
            lagu = track["song_name"]
            playlist += f"**{count}.** <code>{lagu}</code>\n"
    return await pros.edit(playlist)


@mycmd(["volume", "cvolume"], scope="codexa", is_calls=True)
async def volume_cmd(client, message, langs):

    cmd = message.command[0].lower()
    is_channel_mode = cmd.startswith("c")
    chat_id = await ctx.db.get_var(client.me.id, "CHANNEL") if is_channel_mode else message.chat.id
    nilai = client.get_text(message)
    if not nilai:
        return await message.edit_or_reply(langs("calls_volume_number").format(client.gagal))
    group_calls = ctx.stream_manager.get_active_call(chat_id, client.me.id)
    if not group_calls:
        return await message.edit_or_reply(langs("no_ac_group_calls").format(client.gagal))
    try:
        await client.group_call.change_volume_call(chat_id, int(nilai))
        return await message.edit_or_reply(langs("calls_volume_changed").format(client.sukses, nilai))
    except Exception as e:
        if "USER_VOLUME_INVALID" in str(e):
            return await message.edit_or_reply(langs("calls_volume_number").format(client.gagal))
        return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))


@mycmd("channelplay", scope="codexa", is_calls=True)
async def channelplay_cmd(client, message, langs):

    pref = ubot_prefixes.get(client.me.id, DEFAULT_PREFIXES)
    if len(message.command) not in [2, 3]:
        return await message.edit_or_reply(langs("cplay_need_chat").format(client.gagal, message.chat.title, pref[0]))
    query = message.text.split(None, 2)[1].lower().strip()
    if str(query) == "disable":
        await ctx.db.remove_var(client.me.id, "CHANNEL")
        return await message.edit_or_reply(langs("cplay_seto").format(client.gagal, query))

    elif str(query) == "linked":
        try:
            chat = await client.get_chat(message.chat.id)
        except Exception as e:
            return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))

        if chat and chat.linked_chat:
            channel_id = chat.linked_chat.id
            try:
                members = await client.get_chat_member(channel_id, client.me.id)
                if not members.privileges.can_manage_video_chats:
                    return await message.edit_or_reply(langs("cplay_needadmin").format(client.gagal))
                await ctx.db.set_var(client.me.id, "CHANNEL", channel_id)

                return await message.edit_or_reply(langs("cplay_seto").format(client.sukses, chat.linked_chat.title))
            except Exception as e:
                return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))
        else:
            if len(message.comand) < 3:
                return await message.edit_or_reply(
                    langs("cplay_seto_valid").format(client.gagal, message.text.split()[0])
                )
            chat_id = message.text.split()[3]
            try:
                if "/+" in str(chat_id):
                    gid = await client.get_chat(str(chat_id))
                    chat_id = int(gid.id)
                elif "t.me/" in str(chat_id) or "@" in str(chat_id):
                    chat_id = chat_id.replace("https://t.me/", "")
                    gid = await client.get_chat(str(chat_id))
                    chat_id = int(gid.id)
                else:
                    chat_id = int(chat_id)
                await ctx.db.set_var(client.me.id, "CHANNEL", chat_id)
                return await message.edit_or_reply(langs("cplay_seto").format(client.sukses, chat_id))
            except Exception as err:
                return await message.edit_or_reply(langs("error").format(str(err)))

    elif str(query) == "status":
        mode = await ctx.db.get_var(client.me.id, "CHANNEL")
        if not mode:
            return await message.edit_or_reply(langs("cplay_none").formt(client.gagal))
        try:
            chat = await client.get_chat(int(mode))
            return await message.edit_or_reply(
                langs("cplay_linked").format(client.sukses, message.chat.title, chat.title),
            )
        except Exception as e:
            return await message.edit_or_reply(langs("error").format(client.gagal, str(e)))

    else:
        return await message.edit_or_reply(langs("cplay_need_chat").format(client.gagal, message.chat.title, pref[0]))


async def handle_stream_spotify(client, message, pros, url, mode, type_media, user_mention, langs, chat_id):
    if not ctx.spotify_manager.spotify:
        await pros.edit(langs("need_spotify_api").format(client.gagal))
        return None

    if "track" in url:
        data = await ctx.spotify_manager.track(url)
        if not data:
            await pros.edit(langs("error").format(client.gagal, "Track not found"))
            return None

        return await create_media_info(
            title=data.get("title", "Unknown"),
            link=url,
            duration=data.get("duration", 0),
            singer=", ".join(data.get("uploader", [])) or "Unknown",
            thumb=data.get("thumbs", URL_LOGO),
            type_media=type_media,
            mode=mode,
            user_mention=user_mention,
            vidid=data.get("vidid"),
            file_path=data.get("file_path"),
        )

    items = []
    if "playlist" in url:
        items = await ctx.spotify_manager.playlist(url)
    elif "album" in url:
        items = await ctx.spotify_manager.album(url)
    elif "artist" in url:
        items = await ctx.spotify_manager.artist(url)

    if not items:
        await pros.edit(langs("error").format(client.gagal, "No tracks found"))
        return None

    first_item = items[0]
    await pros.edit(langs("play_addlen_queue").format(client.proses, len(items)))

    yt_search = await ctx.stream_manager._track(first_item["title"])
    if not yt_search:
        await pros.edit(langs("error").format(client.gagal, f"First track not found: {first_item['title']}"))
        return None

    media_info = await create_media_info(
        title=yt_search.get("title"),
        link=yt_search.get("link"),
        duration=yt_search.get("duration_min"),
        singer=yt_search.get("channel"),
        thumb=f"https://i.ytimg.com/vi/{yt_search.get('vidid')}/hqdefault.jpg",
        type_media=type_media,
        mode=mode,
        user_mention=user_mention,
        vidid=yt_search.get("vidid"),
        views=yt_search.get("view_count", 0),
    )

    await process_play_request(client, message, pros, chat_id, media_info, langs)

    remaining_items = [{"title": item["title"]} for item in items[1:]]
    if remaining_items:
        await batch_add_to_queue(client, chat_id, remaining_items, mode, type_media, user_mention, message, langs)

    return True


async def myplaylist(client, message, proses, user_mention, langs):
    user_var = await ctx.db.get_var(client.me.id, "my_playlist")
    data_player = {
        "chat_id": message.chat.id,
        "msg": message,
        "clientid": client.me.id,
        "request_by": user_mention,
    }
    if not user_var:
        return await message.reply(langs("user_playlist_none").format(client.gagal))
    if len(message.command) == 3:
        command = message.command[2]
        type_media = command.capitalize()
        song_list = await ctx.db.get_var(client.me.id, "my_playlist")
        yt_search = await ctx.stream_manager._track(song_list[0])
        chat_id = message.chat.id
        await proses.edit(langs("proses_msg").format(client.proses))
        request_by = user_mention
        _type = message.chat.type
        mode = langs("group") if _type in [enums.ChatType.GROUP, enums.ChatType.SUPERGROUP] else langs("channel")

        audio_original = yt_search["link"]
        media_title = yt_search["title"]
        uploade_r = yt_search["channel"]
        dur = yt_search["duration_min"]
        durs = timedelta(seconds=dur)
        total_seconds = int(durs.total_seconds())
        minutes = total_seconds // 60
        seconds = total_seconds % 60
        duration = f"{minutes}:{seconds:02d}"
        thumbs = yt_search["thumb"]
        views = yt_search["view_count"]
        vidid = yt_search["vidid"]
        data_player["vidid"] = vidid
        ctx.state.legacy_set("playlist", "playlist", data_player)
        data = {
            "title": media_title,
            "duration": dur,
            "thumbnail": thumbs,
            "views": views,
            "channel": uploade_r,
        }
        ctx.state.legacy_set(client.me.id, "GEN_THUMB", data)
        thumb_media = await gen_qthumb(client, vidid)

        title = f"<a href='{audio_original}'>{media_title}</a>"
        is_thumb = os.path.exists(thumb_media)
        f_info = {
            "song_name": media_title,
            "file_name": audio_original,
            "singer": uploade_r,
            "dur": dur,
            "url": audio_original,
            "thumb": thumb_media,
            "mode": mode,
            "media_type": type_media,
            "uniq": "playlist",
            "request_by": request_by,
        }
        streaming = await ctx.stream_manager.run_stream(audio_original, type_media)
        await client.group_call.play(chat_id, streaming)
        ctx.stream_manager.add_active_call(chat_id, client.me.id, client, message)
        ctx.stream_manager.add_to_queue(chat_id, client.me.id, f_info)
        if is_thumb:
            await ctx.task_manager.create_task(
                ctx.stream_manager._clean_local_file(thumb_media), name=f"cleanup_{thumb_media}"
            )
        status = "5258077307985207053" if type_media == "Video" else "5258020476977946656"
        formated_text = ctx.stream_manager.play_text.format(mode, type_media, status, title, duration, request_by)
        await proses.edit(formated_text, disable_web_page_preview=True)

        async def process_remaining_songs():
            try:
                await asyncio.sleep(3)
                success_count = 0
                failed_count = 0

                for i, media in enumerate(song_list[1:], 1):
                    try:
                        logger.info(f"Searching track {i}: {media}")

                        yt_search = await ctx.stream_manager._track(media)
                        if yt_search:
                            track_title = yt_search["title"]
                            track_duration = yt_search["duration_min"]
                            track_channel = yt_search["channel"]
                            track_views = yt_search["view_count"]
                            track_vidid = yt_search["vidid"]
                            logger.info(f"Found: {track_title}")
                            thumb_url = yt_search["thumb"]
                            processed_thumb = await process_queue_thumbnail(
                                track_vidid,
                                track_title,
                                track_duration,
                                thumb_url,
                                track_channel,
                                track_views,
                            )

                            audio_original = yt_search["link"]
                            logger.info(f"Url playlist {i} song: {audio_original}")

                            f_info = {
                                "song_name": track_title,
                                "file_name": audio_original,
                                "singer": track_channel,
                                "dur": track_duration,
                                "url": audio_original,
                                "thumb": processed_thumb,
                                "mode": mode,
                                "media_type": type_media,
                                "uniq": "playlist",
                                "request_by": request_by,
                            }
                            ctx.stream_manager.add_to_queue(chat_id, client.me.id, f_info)
                            success_count += 1
                        else:
                            logger.warning(f"Track not found: {media}")
                            failed_count += 1

                        await asyncio.sleep(0.8)

                    except Exception as e:
                        logger.error(f"Error processing song {media}: {str(e)}")
                        failed_count += 1
                        continue

                report_msg = langs("cq_add_len_queue").format(client.sukses, success_count)
                if failed_count > 0:
                    report_msg += langs("error").format(client.gagal, failed_count)
                await message.reply(report_msg)

            except Exception as e:
                logger.error(f"Error processing playlist: {str(e)}")
                await message.reply(langs("error").format(client.gagal, str(e)))

        await ctx.task_manager.create_task(process_remaining_songs(), name=f"addsongs_{client.me.id}")
    else:
        data_player = {
            "chat_id": message.chat.id,
            "msg": message,
            "clientid": client.me.id,
            "request_by": user_mention,
        }
        try:
            ctx.state.legacy_set(f"playlist_{client.me.id}", f"playlist_{client.me.id}", data_player)
            inline = await ButtonUtils.send_inline_bot_result(
                message,
                message.chat.id,
                ctx.bot.me.username,
                f"player_ playlist_{client.me.id}",
            )
            if inline:
                return await proses.delete()
        except Exception:
            return await proses.edit(langs("play_playlist_cmd").format(client.gagal, message.text.split()[0]))


async def process_play_request(client, message, pros, chat_id, media_info, langs):

    is_active = ctx.stream_manager.is_active_call(chat_id, client.me.id)

    duration_str = format_duration(media_info["dur"])
    title_link = f"<a href='{media_info['url']}'>{media_info['song_name']}</a>"

    if not is_active:
        try:
            source = media_info["file_name"]

            stream = await ctx.stream_manager.run_stream(source, media_info["media_type"])
            await client.group_call.play(chat_id, stream)

            ctx.stream_manager.add_active_call(chat_id, client.me.id, client, message)
            ctx.stream_manager.add_to_queue(chat_id, client.me.id, media_info)

            if os.path.exists(media_info["thumb"]):
                await ctx.task_manager.create_task(
                    ctx.stream_manager._clean_local_file(media_info["thumb"]), name=f"clean_{media_info['thumb']}"
                )

            status_emoji = "5258077307985207053" if media_info["media_type"] == "Video" else "5258020476977946656"

            try:
                ctx.state.legacy_set(
                    media_info["uniq"],
                    media_info["uniq"],
                    {
                        "title": media_info["song_name"],
                        "chat_id": chat_id,
                        "msg": message,
                        "clientid": client.me.id,
                        "vidid": media_info["vidid"],
                        "request_by": media_info["request_by"],
                    },
                )

                sent = await ButtonUtils.send_inline_bot_result(
                    message, message.chat.id, ctx.bot.me.username, f"streaming_ {media_info['uniq']}"
                )
                if sent:
                    await pros.delete()
                else:
                    raise Exception("Inline failed")

            except Exception:
                logger.error(traceback.format_exc())
                await pros.edit(
                    ctx.stream_manager.play_text.format(
                        media_info["mode"],
                        media_info["media_type"],
                        status_emoji,
                        title_link,
                        duration_str,
                        media_info["request_by"],
                    ),
                    disable_web_page_preview=True,
                )

        except Exception as e:
            logger.error(traceback.format_exc())
            return await pros.edit(langs("error").format(client.gagal, str(e)))

    else:
        ctx.stream_manager.add_to_queue(chat_id, client.me.id, media_info)
        queue_len = len(ctx.stream_manager.get_queue(chat_id, client.me.id))

        return await pros.edit(
            langs("cq_add_queue").format(client.sukses, queue_len, title_link, media_info["media_type"]),
            disable_web_page_preview=True,
        )
