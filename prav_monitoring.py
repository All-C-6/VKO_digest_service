from datetime import datetime
import re
from bs4 import BeautifulSoup


def format_and_filter_prav_mon_items(items: list[dict], start_date: datetime) -> list[dict]:
    """
    Форматирует и фильтрует элементы из правового мониторинга.

    Args:
        items: список словарей с элементами

    Returns:
        отфильтрованный и форматированный список словарей
    """
    filtered_items = []
    for item in items:
        # Пропускаем элементы без даты публикации
        if not item["pub_date"]:
            continue

        # Преобразуем дату в объект datetime
        try:
            pub_date_obj = datetime.strptime(item["pub_date"], "%d.%m.%Y").date()
        except ValueError:
            continue

        # Фильтруем по дате (например, последние 14 дней)
        if pub_date_obj < start_date.replace(tzinfo=None).date():
            continue
        item["pub_date"] = pub_date_obj.strftime("%Y-%m-%d")
        # Добавляем элемент в отфильтрованный список
        filtered_items.append(item)

    return filtered_items


def _clean_text(text: str) -> str:
    # Нормализуем неразрывные пробелы и лишние пустые строки
    text = text.replace("\xa0", " ")
    text = re.sub(r"\n{3,}", "\n\n", text)
    return text.strip()


def _detect_type(title: str, intro_text: str) -> str:
    title_low = title.lower().strip()
    intro_low = intro_text.lower()

    if title_low.startswith("проект "):
        return "document_draft"

    if "(пресс-релиз)" in intro_low:
        return "news"

    doc_prefixes = (
        "федеральный закон",
        "постановление ",
        "распоряжение ",
        "указание ",
        "приказ ",
        "положение ",
        "закон ",
        "решение ",
        "письмо ",
        "информационное письмо",
    )
    if any(title_low.startswith(prefix) for prefix in doc_prefixes):
        return "document"

    return "news"


def _extract_pub_date(desc: str) -> str:
    match = re.search(
        r"официально\s+опубликован[оа]?\s+(\d{2}\.\d{2}\.\d{4})",
        desc,
        flags=re.IGNORECASE,
    )
    return match.group(1) if match else ""


def parse_monitoring_html(html: str) -> list[dict[str, str]]:
    soup = BeautifulSoup(html, "html.parser")
    results: list[dict[str, str]] = []

    for article_box in soup.select("div.mediaArticleLists"):
        # 1. Заголовок (строка с bold или первый непустой блок)
        title = ""
        for block in article_box.select('div[data-block="true"]'):
            bold_span = block.find(
                "span", style=lambda s: s and "font-weight: bold" in s.lower()
            )
            if bold_span and bold_span.get_text(strip=True):
                # Берем весь текст блока, чтобы не потерять хвост вроде "(ID проекта ...)"
                title = _clean_text(block.get_text(" ", strip=True))
                break

        if not title:
            continue

        # 2. Внешняя ссылка -> id
        link_tag = article_box.find("a", href=True)
        item_id = link_tag["href"].strip() if link_tag else ""

        intro_text = _clean_text(article_box.get_text("\n", strip=True))

        # 3. Соседний блок с аккордеоном "Подробнее" -> desc
        desc = ""
        accordion_box = article_box.find_next_sibling("div")
        if accordion_box:
            p_tag = accordion_box.find("p")
            if p_tag:
                desc = _clean_text(p_tag.get_text("\n", strip=True))

        # 4. Дата опубликования и тип
        pub_date = _extract_pub_date(desc)
        item_type = _detect_type(title, intro_text)

        results.append(
            {
                "id": item_id,
                "title": title,
                "desc": desc,
                "pub_date": pub_date,
                "type": item_type,
            }
        )

    return results
