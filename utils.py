import io
import logging
from pathlib import Path
import inspect
import re
import socket
import ssl
import pandas as pd
import logging
import requests
import pdfplumber
from io import BytesIO
import segno
import yaml
from PIL import Image
import socket
import time
import emoji


def setup_logging(log_file_path: str = None, level="INFO", logger_name: str = None, log_to: list = ["file"]):
    """
    Установка логгирования для конкретного модуля
    Создает отдельный логгер с собственным файлом, не влияя на другие модули

    Args:
        log_file_path: Путь к файлу логов.

                      None - логи только в консоль, файл не создается

                      "default" - автоматический путь logs/{logger_name}.log

                      str - явный путь к файлу логов
        level: Уровень логирования
        logger_name: Имя логгера (по умолчанию - имя вызывающего модуля)
    """
    # Определение имени логгера (по имени модуля вызывающего файла)
    if logger_name is None:
        caller_name = inspect.stack()[1].filename
        logger_name = Path(caller_name).stem

    if level not in ["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"]:
        level = "DEBUG"

    # Получаем или создаем логгер для конкретного модуля
    logger = logging.getLogger(logger_name)
    logger.setLevel(getattr(logging, level))

    # Очищаем существующие обработчики (чтобы избежать дублирования)
    logger.handlers.clear()

    # Создаем форматтер
    formatter = logging.Formatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )

    # Если log_file_path не None, создаем обработчик для файла
    if log_file_path is not None and "file" in log_to:
        # Определение пути к файлу логов
        if log_file_path == "default":
            log_file_path = f'logs/{logger_name}.log'

        script_dir = Path(__file__).parent.absolute()
        full_log_file_path = Path(f"{script_dir}/{log_file_path}")
        full_log_file_path.parent.mkdir(parents=True, exist_ok=True)

        # Создаем обработчик для файла
        file_handler = logging.FileHandler(
            full_log_file_path, 
            mode='a', 
            encoding='utf-8'
        )
        file_handler.setLevel(getattr(logging, level))
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)

    # Если задан вывод в консоль, добавляем обработчик для консоли
    if "console" in log_to:
        console_handler = logging.StreamHandler()
        console_handler.setLevel(getattr(logging, level))
        console_handler.setFormatter(formatter)
        logger.addHandler(console_handler)

    # Отключаем распространение логов к корневому логгеру
    logger.propagate = False

    return logger


logger = logging.getLogger(__name__)
setup_logging("logs/utils.log", level="INFO")


def load_settings(settings_file_path: str = "settings.yaml") -> dict:
    """
    Загружает конфигурацию из YAML-файла.

    Args:
        settings_file_path: Путь к файлу настроек.

    Returns:
        Словарь с настройками
    """
    yaml_file_path = Path(settings_file_path)

    if not yaml_file_path.exists():
        logger.error(f"Файл настроек не найден: {yaml_file_path.resolve()}")
        raise FileNotFoundError(f"Файл настроек не найден: {yaml_file_path.resolve()}")

    with yaml_file_path.open(encoding="utf-8") as yaml_file:
        all_settings = yaml.safe_load(yaml_file)

    return all_settings


def drop_unwanted_symbols(text: str) -> str:
    """Удаляет нежелательные символы и все эмодзи из текста."""
    text = text.replace('\xa0', ' ')   # неразрывный пробел
    text = text.replace('\u200b', '')  # zero-width space
    text = text.replace('\u00ad', '')  # мягкий перенос
    text = text.replace('\r\n', '\n')
    text = text.replace('\r', '\n')

    # Удаляем все эмодзи (включая составные и модификаторы)
    text = emoji.replace_emoji(text, replace='')

    # Убираем escape-последовательности и множественные пробелы (после удаления эмодзи их могло стать больше)
    text = re.sub(r'\\U[A-Z0-9]+', ' ', text)
    text = re.sub(r' {2,}', ' ', text)
    
    return text.strip()


def strip_markdown(text: str) -> str:
    """Удаляет синтаксис Markdown из переданной строки, оставляя чистый текст.

    Функция последовательно очищает текст от блоков кода, строчного кода,
    изображений, ссылок, заголовков, цитат, списков, горизонтальных линий
    и форматирования текста (жирный, курсив, зачеркнутый).

    Args:
        text (str): Исходная строка, содержащая разметку Markdown.

    Returns:
        str: Очищенная строка без тегов и символов форматирования Markdown.

    """
    if not text:
        return ""

    # Удаляем многострочные блоки кода (```code```), оставляя содержимое
    text = re.sub(r"```[\s\S]*?```", lambda m: m.group(0).strip("`").strip(), text)

    # Удаляем строчный код (`code`), оставляя содержимое
    text = re.sub(r"`([^`]+)`", r"\1", text)

    # Удаляем изображения (![alt](url)), оставляя alt-текст
    text = re.sub(r"!\[([^\]]*)\]\([^)]+\)", r"\1", text)

    # Удаляем ссылки ([text](url)), оставляя только текст ссылки
    text = re.sub(r"\[([^\]]+)\]\([^)]+\)", r"\1", text)

    # Удаляем заголовки (# Header)
    text = re.sub(r"^#{1,6}\s+", "", text, flags=re.MULTILINE)

    # Удаляем цитаты (> quote)
    text = re.sub(r"^>\s?", "", text, flags=re.MULTILINE)

    # Удаляем горизонтальные разделители (---, ***, ___)
    text = re.sub(r"^[-*_]{3,}\s*$", "", text, flags=re.MULTILINE)

    # Удаляем маркеры маркированных и нумерованных списков
    text = re.sub(r"^\s*[-*+]\s+", "", text, flags=re.MULTILINE)
    text = re.sub(r"^\s*\d+\.\s+", "", text, flags=re.MULTILINE)

    # Удаляем жирный шрифт и курсив (***text***, **text**, *text*, ___text___, __text__, _text_)
    text = re.sub(r"(\*{1,3}|_{1,3})(.*?)\1", r"\2", text)

    # Удаляем зачеркнутый текст (~~text~~)
    text = re.sub(r"~~(.*?)~~", r"\1", text)

    # Убираем лишние пустые строки, оставшиеся после удаления разделителей
    text = re.sub(r"\n{3,}", "\n\n", text)

    return text.strip()


def extract_pdf_full_text_advanced(pdf_url: str) -> str:
    """
    Извлекает весь текст из PDF файла по указанной ссылке с использованием pdfplumber.

    Args:
        pdf_url (str): URL ссылка на PDF файл

    Returns:
        Optional[str]: Извлеченный текст из PDF или None в случае ошибки
    """
    try:
        # Скачиваем PDF файл
        headers = {
            'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/91.0.4472.124 Safari/537.36'
        }

        response = requests.get(pdf_url, headers=headers, timeout=30)
        response.raise_for_status()

        # Создаем объект BytesIO из загруженного содержимого
        pdf_bytes_io = BytesIO(response.content)

        extracted_complete_text = ""

        # Используем pdfplumber для более качественного извлечения текста
        with pdfplumber.open(pdf_bytes_io) as pdf_document:
            for page_index, current_page in enumerate(pdf_document.pages):
                page_text_content = current_page.extract_text()
                if page_text_content:
                    extracted_complete_text += page_text_content + "\n"

        return extracted_complete_text.strip()

    except requests.exceptions.RequestException as request_error:
        logger.error(f"Ошибка при загрузке PDF файла: {request_error}")
        return ""

    except Exception as general_exception:
        logger.error(f"Ошибка при обработке PDF {pdf_url}: {general_exception}")
        return ""


def convert_data_to_md(data_list: list, filename: str = None) -> str:
    """
    Конвертирует список словарей в markdown-таблицу без выравнивания пробелами.

    Args:
        data_list: список словарей с одинаковыми ключами
        filename:  имя файла для сохранения (опционально, с расширением .md или без)

    Returns:
        строка с markdown-таблицей
    """
    if not data_list:
        raise ValueError("data_list не может быть пустым")

    if not all(isinstance(item, dict) for item in data_list):
        raise TypeError("Все элементы data_list должны быть словарями")

    column_names = list(data_list[0].keys())

    header_row    = "| " + " | ".join(str(column_name) for column_name in column_names) + " |"
    separator_row = "| " + " | ".join("---" for _ in column_names) + " |"

    data_rows = []
    for item in data_list:
        row_values   = (str(item.get(column_name, "")) for column_name in column_names)
        data_row     = "| " + " | ".join(row_values) + " |"
        data_rows.append(data_row)

    markdown_table = "\n".join([header_row, separator_row] + data_rows)

    if filename is not None:
        output_path = Path(filename)
        if output_path.suffix.lower() != ".md":
            output_path = output_path.with_suffix(".md")

        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(markdown_table, encoding="utf-8")
        logger.info(f"Markdown-таблица сохранена в файл: {output_path.resolve()}")

    return markdown_table


def save_yaml(filename: str, yaml_string_data: str):
    """
    Сохранение YAML данных в файл

    Args:
        filename: путь до файла (с расширением либо без)
        yaml_string_data: данные, что нужно записать
    """
    output_path = Path(filename)
    if output_path.suffix.lower() not in (".yaml", ".yml"):
        output_path = output_path.with_suffix(".yaml")

    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(yaml_string_data, encoding="utf-8")
    logger.info(f"YAML сохранён в файл: {output_path.resolve()}")


def convert_data_to_yaml(data_list: list, filename: str = None) -> str:
    """
    Конвертирует список словарей в YAML-строку.

    Args:
        data_list: список словарей с одинаковыми ключами
        filename:  имя файла для сохранения (опционально, с расширением .yaml или без)

    Returns:
        строка в формате YAML
    """
    if not data_list:
        raise ValueError("data_list не может быть пустым")

    if not all(isinstance(item, dict) for item in data_list):
        raise TypeError("Все элементы data_list должны быть словарями")

    yaml_string = yaml.dump(
        data_list,
        allow_unicode=True,       # корректный вывод кириллицы без экранирования
        default_flow_style=False, # развёрнутый многострочный формат
        sort_keys=False,          # сохранить порядок ключей как в исходнике
        indent=2,                 # стандартный отступ
    )

    if filename is not None:
        save_yaml(filename, yaml_string)

    return yaml_string


def get_elements_from_yaml(attr_name: str, yaml_file_path: str) -> dict:
    """
    Находит все значения по имени атрибута в YAML файле.

    Args:
        attr_name: имя атрибута для поиска
        yaml_file_path: путь до YAML файла с данными

    Returns:
        Словарь с ключами вида "attr_name_1", "attr_name_2" и их значениями
    """

    def collect_values_recursively(node, collected_values: list) -> None:
        """Рекурсивно обходит YAML-структуру и собирает значения по имени атрибута."""
        if isinstance(node, dict):
            for key, value in node.items():
                if key == attr_name:
                    collected_values.append(value)
                else:
                    collect_values_recursively(value, collected_values)
        elif isinstance(node, list):
            for item in node:
                collect_values_recursively(item, collected_values)

    with open(yaml_file_path, "r", encoding="utf-8") as yaml_file:
        yaml_content = yaml.safe_load(yaml_file)

    collected_values = []
    collect_values_recursively(yaml_content, collected_values)

    result_dict = {
        f"{attr_name}_{index}": value
        for index, value in enumerate(collected_values, start=1)
    }

    return result_dict


def generate_and_bind_qr_files(items: list[dict], output_dir: str = "output/qrs") -> None:
    qr_dir = Path(output_dir)
    qr_dir.mkdir(parents=True, exist_ok=True)

    for item in items:
        item_id = str(item.get("id"))
        
        if not item_id or not item_id:
            continue

        if item_id.startswith("http://") or item_id.startswith("https://"):
            item_id = item_id[item_id.find("://") + 3:]  # Убираем протокол из ID, если он есть
        file_path = qr_dir / f"{item_id.replace(" ", "_").replace("/", "_").replace("\\", "_")}.png"
        
        # Генерируем напрямую в файл (segno умеет писать сразу в путь)
        qr = segno.make(item_id, error="H")
        qr.save(
            str(file_path),
            scale=10,
            dark="#0A5B5F",
            light="#FFFFFF"
        )
        
        # Привязываем точный путь обратно к словарю
        item["qr_path"] = str(file_path)


def generate_qr_buffer(
    content: str,
    scale: int = 10,
    dark_color: str = "#0A5B5F",
    light_color: str = "#FFFFFF",
) -> io.BytesIO:
    """
    Генерирует QR-код и возвращает BytesIO буфер с PNG-данными.
    """
    qr_code = segno.make(content, error="H")
    png_buffer = io.BytesIO()
    qr_code.save(
        png_buffer,
        kind="png",
        scale=scale,
        dark=dark_color,
        light=light_color,
    )
    png_buffer.seek(0)
    return png_buffer


def save_valid_sert(bundle_filename: str, host="roskazna.gov.ru"):
    """
    Загружает валидный сертификат для указанного сайта
    
    Args:
       host (str): доменное имя хоста, с которого нужно получить SSL сертификат
    
    Returns: 
        cert (str): имя сертификата
    """

    port = 443

    # Отключаем валидацию только ради того, чтобы скачать сами сертификаты
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE

    logger.info(f"Подключение к {host}...")
    with socket.create_connection((host, port)) as sock:
        with context.wrap_socket(sock, server_hostname=host) as ssock:
            try:
                # Получаем цепочку объектов _ssl.Certificate (Python 3.13+)
                ssl_certs = ssock._sslobj.get_unverified_chain()
            except AttributeError:
                logger.warning(f"Fallbak на старую версию получения")
                # Резервный вариант для более старых версий Python (< 3.13)
                ssl_certs = [ssock.getpeercert(binary_form=True)]

    
    with open(bundle_filename, "w", encoding="utf-8") as f:
        for cert in ssl_certs:
            # Случай 1: Python 3.13 (объекты нового класса _ssl.Certificate)
            if hasattr(cert, 'public_bytes'):
                res = cert.public_bytes()
                # Если public_bytes() вернул строку, пишем как есть. Если байты — декодируем.
                pem_text = res if isinstance(res, str) else res.decode('utf-8')
                
            # Случай 2: Старые версии Python (возвращают чистые байты в формате DER)
            else:
                pem_text = ssl.DER_cert_to_PEM_cert(cert)
                
            # Записываем в итоговый бандл
            f.write(pem_text)
            if not pem_text.endswith('\n'):
                f.write('\n')

    logger.info(f"Успешно! Файл '{bundle_filename}' создан.")


def wait_for_port(port: int, host: str = "127.0.0.1", timeout: float = 30.0) -> None:
    """Ожидает, пока сервер начнет принимать подключения на указанном порту."""
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
            if sock.connect_ex((host, port)) == 0:
                return
        time.sleep(0.5)
    raise TimeoutError(f"Сервер не запустился на порту {port} за {timeout} сек.")
