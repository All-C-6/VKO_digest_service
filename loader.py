"""
Модуль нужен для загрузки всех данных разом с учетом загруженных ранее данных
"""

import json
from datetime import datetime, timedelta
from logging import getLogger
import os
from pathlib import Path
from datetime import datetime
import requests
from pathlib import Path

from formatter import create_digest_document
from kremlin_handler import get_latest_kremlin_docs, get_webpage_as_xml_tree
from cbr_handler import get_cbr_draft_docs, get_cbr_draft_docs, get_latest_cbr_docs, get_latest_cbr_news
from llm_summarizer import extract_links_from_md, filter_valid_news_and_docs, get_list_summary, summarize_single_item
from pdf_handler import get_pdf_summary
from roskazna_handler import get_latest_roskazna_news
from ach_handler import get_latest_ach_docs
from tg_handler import get_channel_posts_by_dates, get_latest_tg_posts
from utils import generate_and_bind_qr_files, get_elements_from_yaml, save_valid_sert, setup_logging, load_settings, convert_data_to_yaml, wait_for_port

logger = setup_logging(log_file_path="logs/loader.log", level="INFO")
with open("settings.json", "r") as f:
    settings = json.load(f)
input_dir = settings["paths"]["input_dir"]
output_dir = settings["paths"]["output_dir"]


def get_news_and_docs_by_timerange(start_date = datetime.today() - timedelta(days=14), end_date = datetime.today()) -> list[dict]:
    """
    Получение всех последних данных из разных источников
    """

    tg_api_id = settings["telegram"]["api_id"]
    tg_api_hash = settings["telegram"]["api_hash"]
    cb_username = settings["telegram"]["cb_username"]
    ach_username = settings["telegram"]["ach_username"]
    cert_path = settings["paths"]["ca_bundle_path"]
    # проверка доступности сайтов
    try:
        get_latest_roskazna_news(datetime.today() - timedelta(days=1), cert_path)
    except requests.exceptions.SSLError as ssl_error:
        logger.warning(f"Не совпал SSL сертификат для roskazna.gov.ru: {ssl_error}")
        save_valid_sert(cert_path)

    # все функции возвращают данные в едином виде
    all_news_and_docs = []

    # только документы БР плохо обработаны
    cbr_docs = get_latest_cbr_docs(start_date)



    all_news_and_docs.extend(cbr_docs)
    all_news_and_docs.extend(get_latest_kremlin_docs(start_date, end_date))
    all_news_and_docs.extend(get_latest_cbr_news(start_date))
    all_news_and_docs.extend(get_cbr_draft_docs(start_date))
    all_news_and_docs.extend(get_latest_tg_posts(start_date, end_date, cb_username, tg_api_id, tg_api_hash, settings["deepseek"]))
    all_news_and_docs.extend(get_latest_tg_posts(start_date, end_date, ach_username, tg_api_id, tg_api_hash, settings["deepseek"]))
    all_news_and_docs.extend(get_latest_roskazna_news(start_date, cert_path))
    all_news_and_docs.extend(get_latest_ach_docs(start_date))
    all_news_and_docs.sort(key=lambda x: x["pub_date"])

    return all_news_and_docs


if __name__ == "__main__":
    
    # параметры для загрузки и поиска
    if not os.path.exists(output_dir):
        os.makedirs(output_dir)
    qr_code_path = f"{output_dir}/qrs"
    deepseek_settings = settings["deepseek"]
    start = datetime.today() - timedelta(days=14)
    end = datetime.today()

    # загрузка данных
    logger.info(f"Идет загрузка новостей за период {start.strftime("%d.%m.%Y")} - {end.strftime("%d.%m.%Y")}")
    all_items = get_news_and_docs_by_timerange(start, end)
    logger.info(f"Загрузка завершена. Загружено {len(all_items)} новостей и документов.")

    for item in all_items:
        item["pub_date"] = item["pub_date"].strftime("%Y-%m-%d")
    
    # конвертация данных в JSON
    with open(f"{output_dir}/all_items.json", 'w') as f:
        json.dump(all_items, f, ensure_ascii=False, indent=4)

    all_items_json_string = json.dumps(all_items, ensure_ascii=False)
    # получение сводного описания
    logger.info("Идет получение сводного описания...")
    summary_result = get_list_summary(
        all_items_json_string,
        deepseek_settings
    )
    logger.info("Получение сводного описания завершено.")
    
    with open(f"{output_dir}/list_summary.md", 'w') as list_summary_file:
        list_summary_file.write(summary_result)

    id_set = extract_links_from_md(summary_result)
    
    logger.debug(f"Идентификаторы интересующих новостей: {id_set}")

    filtered_items = filter_valid_news_and_docs(all_items, id_set)
    for item in filtered_items:
        item["summary"] = summarize_single_item(item, deepseek_settings)
    
    # создание папки для сохранения QR-кодов
    logger.info("Создание папки для сохранения QR-кодов...")
    if not os.path.exists(qr_code_path):
        os.makedirs(qr_code_path)

    qr_code_path = Path(qr_code_path)
    logger.info("Папка для QR-кодов создана.")
    
    # удаление старых QR-кодов
    logger.info("Удаление старых QR-кодов...")
    for file in qr_code_path.iterdir():
        if file.is_file():
            file.unlink()

    logger.info("Удаление старых QR-кодов завершено.")

    # создание новых QR-кодов
    logger.info("Создание новых QR-кодов...")
    generate_and_bind_qr_files(filtered_items, f"{qr_code_path}/{datetime.today().strftime("%Y-%m-%d")}.png")
    logger.info(f"Создано {len(filtered_items)} QR-кодов.")

    create_digest_document(filtered_items, f"{output_dir}/дайджест_новостей_ВКО_{datetime.today().strftime('%Y-%m-%d')}.docx")

