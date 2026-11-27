import asyncio
from datetime import datetime, timezone
import re
from typing import Any, Dict, List
import zoneinfo
from telethon import TelegramClient
from telethon.tl.types import (
    MessageEntityTextUrl,
    MessageEntityUrl,
    Message
)

from llm_summarizer import create_tg_post_title
from utils import drop_unwanted_symbols, setup_logging, strip_markdown

URL_REGEX = re.compile(r'https?://[^\s<>"]+|www\.[^\s<>"]+')
logger = setup_logging(log_file_path="logs/tg_handler.log", level="INFO")


def extract_links(message: Message) -> List[str]:
    """
    Извлекает все типы ссылок: открытые URL и зашитые в текст гиперссылки.

    Args:
        message: объект типа `Message` от библиотеки telethon

    Returns:
        list(str): список строковых представлений найденных URLs
    """
    links = set()
    text = message.text or ""

    # Извлечение из разметки Telegram (entities)
    if message.entities:
        for entity in message.entities:
            if isinstance(entity, MessageEntityTextUrl):
                # Ссылка вида [текст](https://...)
                links.add(entity.url)
            elif isinstance(entity, MessageEntityUrl):
                # Обычная ссылка в тексте
                offset = entity.offset
                length = entity.length
                url = text[offset : offset + length]
                if not url.startswith(("http://", "https://")):
                    url = "https://" + url
                links.add(url)

    # Резервный поиск через regex
    for match in URL_REGEX.findall(text):
        url = match if match.startswith(("http://", "https://")) else "https://" + match
        links.add(url)

    return list(links)


async def get_channel_posts_by_dates(
    client: TelegramClient,
    channel: str,
    start_date: datetime,
    end_date: datetime,
    deepseek_settings: dict
) -> List[Dict[str, Any]]:
    """
    Возвращает список постов канала с полным текстом, параметрами
    и отдельным списком извлеченных ссылок.
    """
    if start_date.tzinfo is None:
        start_date = start_date.astimezone(zoneinfo.ZoneInfo("Europe/Moscow"))
    if end_date.tzinfo is None:
        end_date = end_date.astimezone(zoneinfo.ZoneInfo("Europe/Moscow"))

    posts = []

    async for message in client.iter_messages(channel, offset_date=end_date):
        if not message or message.action:
            continue

        if message.date > end_date:
            continue

        if message.date < start_date:
            break

        post_data = {
            "id": message.id,
            "link": f"https://t.me/{channel}/{message.id}", 
            "date": message.date,
            "text": message.text or "",  # Полный текст сообщения
            "views": message.views,
            "forwards": message.forwards,
            "replies": message.replies.replies if message.replies else 0,
            "has_media": bool(message.media),
            "media_type": type(message.media).__name__ if message.media else None,
            "attached_links": extract_links(message),  # Вложенный список ссылок
        }
        posts.append(format_tg_post(post_data, deepseek_settings))

    posts.reverse()
    return posts


def remove_markdown_links(text: str) -> str:
    # Шаблон находит [анкор](url)
    # \[([^\]]+)\] захватывает текст внутри скобок
    # \([^\)]+\) сопоставляется со ссылкой внутри круглых скобок
    pattern = r'\[([^\]]+)\]\([^\)]+\)'
    
    # Заменяем всю конструкцию на содержимое первой группы (\1)
    return re.sub(pattern, r'\1', text)


def format_tg_post(post: dict, deepseek_settings: dict) -> dict:
    """
    Форматирует объект поста в нужный вид.

    Args:
        post: пост из telegram в оригинальном виде
        deepseek_settings: словарь с настройками генерации deepseek

    Returns:
        словарь с нужными ключами
            - id (str)
            - title (str)
            - desc (str)
            - pub_date (str)
            - type (str)
    """
    
    text = post['text']
    formatted_text = strip_markdown(remove_markdown_links(drop_unwanted_symbols(text)))
    formatted_date = post["date"].replace(tzinfo=None)

    formatted_post = {"id": post["link"],
            "title": "",
            "desc": formatted_text,
            "pub_date": formatted_date,
            "type": "news"}
    
    title = create_tg_post_title(formatted_post, deepseek_settings)
    if not title:
        if "\n" in text:
            title = text.split("\n")[0]
        elif re.search(". [А-Я]", text):
            title = re.split(". [А-Я]")[0]
        
    formatted_post["title"] = title

    return formatted_post


def get_latest_tg_posts(start_date: datetime, 
                        end_date: datetime, 
                        tgc_username: str, 
                        api_id: str, 
                        api_hash: str,
                        deepseek_settings: dict) -> list[dict]:
    """
    Загрузка последних постов из канала, начиная со {start_date}

    Args:
        start_date: дата, начиная с которой нужно получить данные
        end_date: дата, после которой данные уже не нужны
        TGC_USERNAME: имя канала (не группы!), из которого нужно загрузить посты
        API_ID: ID приложения Telegram
        API_HASH: хэш приложения Telegram

    Returns:
        posts: посты в виде списка словарей
    """
    try:
        # Инициализируем клиент
        client = TelegramClient("session_name", api_id, api_hash)
        client.start()
        # Запускаем корутину внутри loop клиента

    except Exception as e:
        logger.error(f"Ошибка обращения к Telegram: {e}")
        return []

    else:
        posts = client.loop.run_until_complete(
        get_channel_posts_by_dates(client, tgc_username, start_date, end_date, deepseek_settings)
        )
        logger.debug(f"Получено постов: {len(posts)} из канала {tgc_username}")

        return posts

    finally:
        # Обязательно корректно закрываем сессию
        client.disconnect()