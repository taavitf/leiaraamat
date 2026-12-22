import asyncio
import os
import json
import re
import time
from typing import Any, Awaitable, Callable, Dict, List, Optional, Tuple
from urllib.parse import quote, urljoin

from bs4 import BeautifulSoup
from fastapi import FastAPI, Query, Response
from fastapi.staticfiles import StaticFiles
import httpx

SEARCH_CACHE_TTL_SECONDS = 900  # 15 minutit
SEARCH_CACHE_MAX_ENTRIES = 256
STORE_TASK_TIMEOUT_SECONDS = float(os.getenv("STORE_TASK_TIMEOUT_SECONDS", "50.0"))
SEARCH_TIMEOUT_SECONDS = float(os.getenv("SEARCH_TIMEOUT_SECONDS", "55.0"))
MULTI_STORE_CONCURRENCY = int(os.getenv("MULTI_STORE_CONCURRENCY", "4"))
VANARAAMAT_PROXY_URL = os.getenv("VANARAAMAT_PROXY_URL", "").strip() or None
VANARAAMAT_RELAY_URL = os.getenv("VANARAAMAT_RELAY_URL", "https://vr-relay.a-t-maa.ee/a-t-maa").rstrip("/")
VANARAAMAT_RELAY_TOKEN = os.getenv("VANARAAMAT_RELAY_TOKEN", "ui3wyp9rtn7r89wvnji9en8tp4erü03jve80itp4ri4h8ntye489or,p59iy895ur8ut59pyim94uir38j9tu589yu5j87q8094u59p3byecqusotjwaiour98nf").strip()
VANARAAMAT_RELAY_TIMEOUT = float(os.getenv("VANARAAMAT_RELAY_TIMEOUT", "25.0"))

HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
        "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
    ),
    "Accept-Language": "et-EE,et;q=0.9,en;q=0.8",
}

ESTONIAN_ALPHABET = "0123456789abcdefghijklmnopqrsšzžtuvwõäöüxy"
CHAR_ORDER = {ch: idx for idx, ch in enumerate(ESTONIAN_ALPHABET)}

ROMAN_MAP = {
    "i": "1",
    "ii": "2",
    "iii": "3",
    "iv": "4",
    "v": "5",
    "vi": "6",
    "vii": "7",
    "viii": "8",
    "ix": "9",
    "x": "10",
}

app = FastAPI()
api = app  # Tagab, et nii 'main:app' kui ka 'main:api' töötavad

_search_cache: Dict[Tuple[str, str], Tuple[float, Any]] = {}
_search_cache_lock = asyncio.Lock()


def _normalize_cache_key(query: str, stores: Optional[str] = None) -> Tuple[str, str]:
    q_norm = " ".join((query or "").strip().lower().split())
    s_norm = ",".join(
        sorted(s.strip().lower() for s in (stores or "").split(",") if s.strip())
    )
    return (q_norm, s_norm)


async def _cache_get(key: Tuple[str, str]) -> Optional[Any]:
    now = time.monotonic()
    async with _search_cache_lock:
        entry = _search_cache.get(key)
        if not entry:
            return None
        expires_at, payload = entry
        if expires_at <= now:
            _search_cache.pop(key, None)
            return None
        return payload


async def _cache_set(
    key: Tuple[str, str],
    payload: Any,
    ttl: int = SEARCH_CACHE_TTL_SECONDS,
) -> None:
    now = time.monotonic()
    async with _search_cache_lock:
        expired_keys = [k for k, (exp, _) in _search_cache.items() if exp <= now]
        for k in expired_keys:
            _search_cache.pop(k, None)

        while len(_search_cache) >= SEARCH_CACHE_MAX_ENTRIES:
            oldest_key = next(iter(_search_cache))
            _search_cache.pop(oldest_key, None)

        _search_cache[key] = (now + ttl, payload)


async def _run_store_tasks(
    store_tasks: List[Tuple[str, Callable[[], Awaitable[List[dict]]]]],
    per_store_timeout: float = STORE_TASK_TIMEOUT_SECONDS,
) -> Tuple[List[dict], List[str]]:
    """Käivitab poepäringud eraldi ajapiiranguga; tagastab (tulemused, veateated)."""
    concurrency = MULTI_STORE_CONCURRENCY if len(store_tasks) > 1 else len(store_tasks)
    sem = asyncio.Semaphore(max(1, concurrency))

    async def _guarded(
        store_name: str,
        coro_factory: Callable[[], Awaitable[List[dict]]],
    ) -> Tuple[str, List[dict], Optional[str]]:
        async with sem:
            try:
                items = await asyncio.wait_for(coro_factory(), timeout=per_store_timeout)
                return store_name, items or [], None
            except asyncio.TimeoutError:
                return store_name, [], f"{store_name}: ajapiirang ({per_store_timeout}s)"
            except Exception as exc:
                return store_name, [], f"{store_name}: {type(exc).__name__}: {exc}"

    gathered = await asyncio.gather(
        *[_guarded(name, fn) for name, fn in store_tasks],
        return_exceptions=False,
    )

    merged: List[dict] = []
    errors: List[str] = []
    for store_name, items, err in gathered:
        if err:
            errors.append(err)
            print(f"HOIATUS [/api/search]: {err}")
        merged.extend(items)

    return merged, errors


def estonian_sort_key(text: str) -> tuple:
    """Teisendab teksti järjendiks, et sorteerimine järgiks eesti tähestikku."""
    cleaned = re.sub(r"[^\w\s]", "", text.lower()).strip()
    return tuple(CHAR_ORDER.get(ch, 100 + ord(ch)) for ch in cleaned)


def parse_price(price_str: str) -> Optional[float]:
    """Teisendab hinna tekstist arvuks. Tagastab None, kui hind puudub või on 0."""
    if not price_str:
        return None
    normalized = price_str.replace("\xa0", "").replace(" ", "").replace(",", ".")
    match = re.search(r"(\d+\.?\d*)", normalized)
    if match:
        try:
            val = float(match.group(1))
            return val if val > 0 else None
        except ValueError:
            return None
    return None


def extract_all_prices(text: str) -> List[float]:
    """Leiab tekstist kõik positiivsed eurohinnad (nt '3.90 € – 4.90 €' -> [3.9, 4.9])."""
    if not text:
        return []
    cleaned = text.replace("\xa0", " ")
    matches = re.findall(r"(\d+(?:[.,]\d{1,2})?)\s*€", cleaned)
    prices: List[float] = []
    for raw in matches:
        val = parse_price(raw)
        if val is not None and val > 0:
            prices.append(val)
    return prices


def extract_year(text: str) -> Optional[int]:
    """Eraldab tekstist neljakohalise ilmumisaasta täisarvuna (1500-2099)."""
    if not text:
        return None
    match = re.search(r"\b(1[5-9]\d{2}|20\d{2})\b", str(text))
    return int(match.group(1)) if match else None


def _parse_vanaraamat_price(text: str, allow_bare_number: bool = False) -> Optional[float]:
    if not text:
        return None
    cleaned = text.replace("\xa0", " ").strip()
    m = re.search(r"(\d+(?:[.,]\d{1,2})?)\s*(?:EUR|€|eurot)", cleaned, flags=re.I)
    if not m:
        m = re.search(r"hind\s*:?\s*(\d+(?:[.,]\d{1,2})?)", cleaned, flags=re.I)
    if not m and allow_bare_number:
        m = re.search(r"\b(\d+(?:[.,]\d{1,2})?)\b", cleaned)
    if not m:
        return None
    try:
        val = float(m.group(1).replace(",", "."))
        return val if val > 0 else None
    except ValueError:
        return None


def _clean_vanaraamat_author(raw_author: str) -> str:
    """Puhastab autori välja nii, et alles jääb ainult autor või autorid."""
    val = re.sub(r"\s+", " ", (raw_author or "")).strip()
    val = re.split(
        r"\s*(?:[;|/]|(?:\b(?:Kujundaja|Kujundus|Tõlkija|Tõlkinud|Illustraator|Illustreerinud|Koostaja|Koostanud|Toimetaja|Toimetanud|Kirjastus|Linn|Aasta|Originaalkeel|Lehekülgi|Sari|Seisukord|Mõõdud|Suurus|Sisu|Märksõnad|Hind)\s*:))",
        val,
        maxsplit=1,
        flags=re.I,
    )[0]
    val = re.sub(r"\s*\((?:toim|koost|tõlk|ill|kuj)[^)]*\)", "", val, flags=re.I)
    return val.strip(" ,;.-")


def _extract_vanaraamat_cover(soup: BeautifulSoup, page_url: str) -> str:
    skip_tokens = (
        "d1/graaf/",
        "/s2/s/",
        "/js/mk_logod/",
        "banner",
        "kokkuostu",
        "dpd",
        "vinyl",
        "tasuta",
        "nahkkoites",
        "info.gif",
    )
    for img in soup.select("img"):
        src = (img.get("src") or img.get("data-src") or "").strip()
        if not src:
            continue
        full_url = urljoin(page_url, src)
        low = full_url.lower()
        if any(tok in low for tok in skip_tokens):
            continue
        if "/data/" in low:
            return full_url
    return ""


def _html_segment_to_text(html_segment: str) -> str:
    """Teisendab HTML-lõigu puhtaks üherealiseks tekstiks."""
    if not html_segment:
        return ""
    txt = BeautifulSoup(html_segment, "html.parser").get_text(" ", strip=True)
    return re.sub(r"\s+", " ", txt).strip()


def _extract_vanaraamat_year_from_html(block_html: str) -> Optional[int]:
    """Võtab ilmumisaasta 'Aasta:' järelt. Kui 'Aasta:' on tühi, tagastab None."""
    m = re.search(
        r"(?:^|>|\s|&nbsp;|<br\s*/?>)\s*Aasta\s*:\s*([^<\r\n]*?)(?:<br\s*/?>|</?(?:div|td|p|span|li)\b|[\r\n]|$)",
        block_html,
        flags=re.I | re.S,
    )
    if not m:
        return None
    seg_text = re.sub(r"&nbsp;|\s+", " ", m.group(1)).strip()
    if not seg_text:
        return None
    return extract_year(seg_text)


def _extract_vanaraamat_condition_from_html(block_html: str) -> Optional[str]:
    """
    Võtab seisukorra <br><br>Seisukord: (või <br>Seisukord:) ja järgneva <br><br> (või <br>) vahelt.
    """
    patterns = [
        r"(?:<br\s*/?>\s*){1,2}Seisukord\s*:\s*(.*?)(?:<br\s*/?>\s*<br\s*/?>)",
        r"(?:<br\s*/?>\s*){1,2}Seisukord\s*:\s*(.*?)(?:<br\s*/?>)",
        r"\bSeisukord\s*:\s*(.*?)(?:<br\s*/?>\s*<br\s*/?>)",
        r"\bSeisukord\s*:\s*(.*?)(?:<br\s*/?>)",
    ]
    for pat in patterns:
        m = re.search(pat, block_html, flags=re.I | re.S)
        if m:
            raw_inner = m.group(1)
            # Kui vahele jäi järgmine <br>, võtame ainult esimese osa enne seda
            first_part = re.split(r"<br\s*/?>", raw_inner, maxsplit=1, flags=re.I)[0]
            cond_text = _html_segment_to_text(first_part).strip(" ,;")
            if cond_text:
                return cond_text
    return None


def _extract_vanaraamat_availability_from_html(block_html: str) -> Optional[str]:
    """
    Võtab saadavuse <br><br>Sisu:<br> (või <br>Sisu:<br>) ja järgneva <br><br> (või <br>) vahelt.
    Eemaldab vajadusel alguses oleva #KOOD# tähise ja tagastab saadavuse alati, kui see on olemas.
    """
    patterns = [
        r"(?:<br\s*/?>\s*){1,2}Sisu\s*:\s*<br\s*/?>\s*(.*?)(?:<br\s*/?>\s*<br\s*/?>)",
        r"(?:<br\s*/?>\s*){1,2}Sisu\s*:\s*<br\s*/?>\s*(.*?)(?:<br\s*/?>)",
    ]
    for pat in patterns:
        m = re.search(pat, block_html, flags=re.I | re.S)
        if not m:
            continue

        first_part = re.split(r"<br\s*/?>", m.group(1), maxsplit=1, flags=re.I)[0]
        raw_seg = _html_segment_to_text(first_part)
        if not raw_seg:
            continue

        cleaned = re.sub(r"^#[A-Za-z0-9_-]+#\s*", "", raw_seg).strip(" ,;")
        if cleaned:
            return cleaned

    return None


def _extract_vanaraamat_exact_fields(
    block_html: str,
) -> tuple[Optional[str], Optional[int], Optional[str], Optional[str], Optional[float]]:
    """
    Eraldab HTML-plokist täpsete eraldajate järgi:
    - autor: 'Autor(id):' ... '<br>'
    - aasta: '<br>Aasta:' ... '<br>'
    - seisukord: '<br><br>Seisukord:' ... '<br><br>' (või '<br>')
    - saadavus: '<br><br>Sisu:<br>' ... '<br><br>' (või '<br>')
    - hind: 'Hind:' ... '</b><div class=lisankorvi>' (või '</b>')
    """
    author_val: Optional[str] = None
    year_val: Optional[int] = _extract_vanaraamat_year_from_html(block_html)
    condition_val: Optional[str] = _extract_vanaraamat_condition_from_html(block_html)
    availability_val: Optional[str] = _extract_vanaraamat_availability_from_html(block_html)
    price_val: Optional[float] = None

    # 1. Autor: 'Autor(id):' kuni '<br>'
    m_auth = re.search(
        r"Autor(?:\(id\))?\s*:\s*(.*?)(?:<br\s*/?>)",
        block_html,
        flags=re.I | re.S,
    )
    if m_auth:
        raw_auth_txt = _html_segment_to_text(m_auth.group(1))
        cleaned_auth = _clean_vanaraamat_author(raw_auth_txt)
        if cleaned_auth:
            author_val = cleaned_auth

    # 2. Hind: 'Hind:' kuni '</b><div class=lisankorvi>' (või varuna '</b>')
    m_price = re.search(
        r"Hind\s*:\s*(.*?)(?:</b\s*>\s*<div[^>]*class=['\"]?lisankorvi['\"]?|</b\s*>)",
        block_html,
        flags=re.I | re.S,
    )
    if m_price:
        raw_price_txt = _html_segment_to_text(m_price.group(1))
        price_val = _parse_vanaraamat_price(raw_price_txt, allow_bare_number=True)

    return author_val, year_val, condition_val, availability_val, price_val


def _parse_vanaraamat_fields_from_html(html: str, page_url: str) -> dict:
    """Parsib tooteinfo plokist väljad (Pealkiri, Autor(id), Kirjastus, Aasta, Seisukord, Sisu, saadavus, Hind)."""
    soup = BeautifulSoup(html, "html.parser")

    data = {
        "in_stock": True,
        "title": None,
        "author": None,
        "year": None,
        "publisher": None,
        "price": None,
        "condition": None,
        "availability": None,
        "image_url": _extract_vanaraamat_cover(soup, page_url),
        "description": "",
    }

    body_start = html.lower().find("</style>")
    search_html = html[body_start + 8 :] if body_start != -1 else html

    start_idx = search_html.find("kataloog_book_img")
    if start_idx == -1:
        start_idx = search_html.find("kataloog_book")
    if start_idx == -1:
        start_idx = search_html.find("Pealkiri:")
    block_html = search_html[start_idx:] if start_idx != -1 else search_html

    next_book_match = re.search(
        r"<div[^>]*class=['\"]?kataloog_book['\"]?|Otsing\s+autori\s+(?:j&auml;rgi|järgi)\s*:",
        block_html[1:],
        flags=re.I,
    )
    if next_book_match:
        block_html = block_html[: 1 + next_book_match.start()]

    is_out_of_stock = bool(
        re.search(
            r"id=['\"]?hetkel_otsas['\"]?|hetkel\s+on\s+otsas|läbi\s+müüdud|pole\s+saadaval",
            block_html,
            flags=re.I,
        )
    )

    parts = re.split(r"<br\s*/?>", block_html, flags=re.I)
    kv_lines: List[str] = []
    for part in parts:
        clean = _html_segment_to_text(part)
        if clean:
            kv_lines.append(clean)

    meta_parts: List[str] = []
    sisu_parts: List[str] = []
    in_sisu = False

    known_labels = (
        "pealkiri:",
        "autor(id):",
        "autor:",
        "kirjastus:",
        "aasta:",
        "seisukord:",
        "hind:",
        "isbn:",
        "lehekülgi:",
        "sari:",
        "linn:",
        "tõlkija:",
        "kujundaja:",
        "märksõnad",
        "sisu:",
    )

    for idx, ln in enumerate(kv_lines):
        low = ln.lower()

        if low.startswith("pealkiri:"):
            in_sisu = False
            val = re.sub(r"^pealkiri\s*:\s*", "", ln, flags=re.I).strip()
            val = re.split(
                r"\s+(?:Autor(?:\(id\))?|Kirjastus|Aasta|Seisukord|Hind|Sisu)\s*:",
                val,
                maxsplit=1,
            )[0].strip()
            if val:
                data["title"] = val

        elif low.startswith(("autor(id):", "autor:")):
            in_sisu = False
            val = re.sub(r"^autor(?:\(id\))?\s*:\s*", "", ln, flags=re.I).strip()
            cleaned_auth = _clean_vanaraamat_author(val)
            if cleaned_auth:
                data["author"] = cleaned_auth

        elif low.startswith("kirjastus:"):
            in_sisu = False
            val = re.sub(r"^kirjastus\s*:\s*", "", ln, flags=re.I).strip()
            val = re.split(
                r"\s+(?:Aasta|Seisukord|Hind|Sisu|ISBN|Lehekülgi|Sari)\s*:",
                val,
                maxsplit=1,
            )[0].strip()
            if val:
                data["publisher"] = val
                meta_parts.append(f"Kirjastus: {val}")

        elif low.startswith("seisukord:"):
            in_sisu = False
            val = re.sub(r"^seisukord\s*:\s*", "", ln, flags=re.I).strip(" ,;")
            if val and data["condition"] is None:
                data["condition"] = val

        elif low.startswith("hind:"):
            in_sisu = False
            p = _parse_vanaraamat_price(ln, allow_bare_number=True)
            if p is None and idx + 1 < len(kv_lines):
                nxt = kv_lines[idx + 1]
                p = _parse_vanaraamat_price(nxt, allow_bare_number=True)
            if p is not None and data["price"] is None:
                data["price"] = p

        elif low.startswith(
            ("isbn:", "lehekülgi:", "sari:", "linn:", "tõlkija:", "kujundaja:")
        ):
            in_sisu = False
            meta_parts.append(ln)

        elif low.startswith("märksõnad"):
            in_sisu = False

        elif low.startswith("sisu:"):
            in_sisu = True
            after_sisu = re.sub(r"^sisu\s*:\s*", "", ln, flags=re.I).strip()
            if after_sisu:
                sisu_parts.append(after_sisu)

        else:
            if in_sisu:
                if any(
                    stop in low
                    for stop in (
                        "märksõnad",
                        "sarnased raamatud",
                        "teised samasugused",
                        "ostukorv",
                        "kataloogiteemad",
                    )
                ):
                    in_sisu = False
                elif not low.startswith(known_labels):
                    sisu_parts.append(ln)

    exact_author, exact_year, exact_condition, exact_availability, exact_price = (
        _extract_vanaraamat_exact_fields(block_html)
    )
    if exact_author:
        data["author"] = exact_author
    data["year"] = exact_year
    if exact_year is not None:
        meta_parts.append(f"Aasta: {exact_year}")
    if exact_condition:
        data["condition"] = exact_condition
    if exact_availability:
        data["availability"] = exact_availability
    if exact_price is not None:
        data["price"] = exact_price

    if data["price"] is None:
        m_block_price = re.search(
            r"(?:^|[\s:>])Hind\s*:?\s*(?:<[^>]+>\s*)*(\d+(?:[,.]\d{1,2})?)\s*(?:EUR|€|eurot)?\b",
            block_html,
            flags=re.I,
        )
        if m_block_price:
            data["price"] = _parse_vanaraamat_price(
                m_block_price.group(1), allow_bare_number=True
            )

    av_low = (data["availability"] or "").lower()
    if (
        is_out_of_stock
        or "läbi müüdud" in av_low
        or "pole saadaval" in av_low
        or "hetkel on otsas" in av_low
    ):
        data["in_stock"] = False
        data["price"] = None
    else:
        data["in_stock"] = True
        if isinstance(data["price"], (int, float)) and data["price"] > 0:
            data["availability"] = "Laos"

    desc_chunks: List[str] = []
    if sisu_parts:
        desc_chunks.append(" ".join(sisu_parts))
    elif meta_parts:
        desc_chunks.append(" | ".join(meta_parts))
    data["description"] = " — ".join(desc_chunks)[:4000]

    return data


def _vanaraamat_relay_headers() -> Dict[str, str]:
    headers = {"Accept": "application/json"}
    if VANARAAMAT_RELAY_TOKEN:
        headers["X-Relay-Token"] = VANARAAMAT_RELAY_TOKEN
    return headers


def _extract_vanaraamat_detail_path(url: str) -> Optional[str]:
    m = re.match(r"^https?://(?:www\.)?vanaraamat\.ee/(.+?\.htm)(?:[?#].*)?$", url, flags=re.I)
    if not m:
        return None
    rel_path = m.group(1).lstrip("/")
    if ".." in rel_path or not re.fullmatch(r"[A-Za-z0-9._/-]+\.htm", rel_path):
        return None
    return rel_path


async def _fetch_vanaraamat_details(
    client: httpx.AsyncClient,
    url: str,
    semaphore: asyncio.Semaphore,
    relay_client: Optional[httpx.AsyncClient] = None,
) -> dict:
    fallback = {
        "in_stock": True,
        "title": None,
        "author": None,
        "year": None,
        "publisher": None,
        "price": None,
        "condition": None,
        "availability": None,
        "image_url": "",
        "description": "",
    }
    async with semaphore:
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                if attempt > 1:
                    await asyncio.sleep(0.25 * attempt)
                else:
                    await asyncio.sleep(0.08)

                if VANARAAMAT_RELAY_URL:
                    rel_path = _extract_vanaraamat_detail_path(url)
                    if not rel_path:
                        return fallback
                    r_client = relay_client or client
                    r_resp = await r_client.get(
                        f"{VANARAAMAT_RELAY_URL}/vanaraamat/detail",
                        params={"path": rel_path},
                        headers=_vanaraamat_relay_headers(),
                        timeout=20.0,
                    )
                    if r_resp.status_code == 202:
                        return fallback
                    if r_resp.status_code != 200:
                        return fallback
                    data = r_resp.json()
                    html = data.get("html") or ""
                    final_url = data.get("url") or url
                    return _parse_vanaraamat_fields_from_html(html, final_url)

                resp = await client.get(
                    url,
                    headers={
                        **HEADERS,
                        "Connection": "close",
                        "Referer": "https://www.vanaraamat.ee/?otsi",
                    },
                    timeout=15.0,
                )
                if resp.status_code != 200:
                    return fallback
                return _parse_vanaraamat_fields_from_html(resp.text, str(resp.url))

            except httpx.RemoteProtocolError as e:
                if attempt == max_attempts:
                    print(f"Viga Vanaraamat.ee tootelehe parsimisel ({url}): {repr(e)}")
                    return fallback
            except Exception as e:
                print(f"Viga Vanaraamat.ee tootelehe parsimisel ({url}): {repr(e)}")
                return fallback

    return fallback


async def scrape_vanaraamat(
    client: httpx.AsyncClient,
    query: str,
    include_content_search: bool = False,
    limit: int = 30,
) -> List[dict]:
    """Otsib raamatuid lehelt vanaraamat.ee (otse, proxy kaudu või relay kaudu) ja rikastab tootelehe andmetega."""
    q = (query or "").strip()
    if not q:
        return []

    own_client: Optional[httpx.AsyncClient] = None
    vanaraamat_client = client
    if not VANARAAMAT_RELAY_URL and VANARAAMAT_PROXY_URL:
        own_client = httpx.AsyncClient(
            follow_redirects=True, timeout=12.0, proxy=VANARAAMAT_PROXY_URL
        )
        vanaraamat_client = own_client

    results: List[dict] = []
    seen_links = set()
    candidates: List[dict] = []

    try:
        if VANARAAMAT_RELAY_URL:
            relay_resp = await vanaraamat_client.post(
                f"{VANARAAMAT_RELAY_URL}/vanaraamat/search",
                json={"q": q, "include_content_search": include_content_search},
                headers=_vanaraamat_relay_headers(),
                timeout=25.0,
            )
            if relay_resp.status_code == 202:
                print(f"[VANARAAMAT RELAY] Turvakontroll (HTTP 202) q={q!r}")
                return results
            if relay_resp.status_code != 200:
                raise RuntimeError(f"Relay HTTP {relay_resp.status_code}")
            relay_data = relay_resp.json()
            resp_text = relay_data.get("html") or ""
            resp_url = "https://www.vanaraamat.ee/?otsi"
        else:
            await vanaraamat_client.get(
                "https://www.vanaraamat.ee/", headers=HEADERS, timeout=12.0
            )
            payload = {"otsi": q, "submit": "Otsi"}
            if include_content_search:
                payload["sisust"] = "jah"

            post_headers = {
                **HEADERS,
                "Content-Type": "application/x-www-form-urlencoded",
                "Referer": "https://www.vanaraamat.ee/",
            }
            resp = await vanaraamat_client.post(
                "https://www.vanaraamat.ee/?otsi",
                data=payload,
                headers=post_headers,
                timeout=15.0,
            )
            if resp.status_code == 202 and "Turvakontroll" in resp.text:
                print(f"[VANARAAMAT] Turvakontroll (HTTP 202) q={q!r}")
                return results
            if resp.status_code != 200:
                raise RuntimeError(f"HTTP {resp.status_code} ({resp.url})")
            resp_text = resp.text
            resp_url = str(resp.url)

        soup = BeautifulSoup(resp_text, "html.parser")

        for a in soup.select("a[href]"):
            href = (a.get("href") or "").strip()
            full_url = urljoin(resp_url, href)
            title = re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()

            if not full_url.lower().endswith(".htm"):
                continue
            if not title or title.lower() in {"loe lähemalt ...", "loe lähemalt"}:
                continue
            if full_url in seen_links:
                continue

            seen_links.add(full_url)

            book_div = a.find_parent("div", class_=re.compile(r"\bkataloog_book\b", re.I))
            if book_div:
                raw_block_html = str(book_div)
                block_text = re.sub(r"\s+", " ", book_div.get_text(" ", strip=True)).strip()
            else:
                container = a.find_parent(["div", "tr", "td", "p", "li"])
                raw_block_html = str(container) if container else ""
                block_text = (
                    re.sub(r"\s+", " ", container.get_text(" ", strip=True)).strip()
                    if container
                    else ""
                )

            if re.search(
                r"hetkel\s+on\s+otsas|hetkel_otsas",
                f"{block_text} {raw_block_html}",
                flags=re.I,
            ):
                continue

            exact_auth, exact_year, exact_cond, exact_avail, exact_price = (
                _extract_vanaraamat_exact_fields(raw_block_html)
            )
            author = exact_auth or ""
            av_val = exact_avail or ("Laos" if exact_price is not None else None)

            candidates.append(
                {
                    "store": "Vanaraamat.ee",
                    "title": title,
                    "author": author,
                    "year": exact_year,
                    "link": full_url,
                    "price": exact_price,
                    "condition": exact_cond,
                    "availability": av_val,
                    "image_url": "",
                    "description": av_val or "",
                }
            )
            if len(candidates) >= max(limit * 2, 60):
                break

        if candidates:
            sem = asyncio.Semaphore(4)
            fetched = await asyncio.gather(
                *[
                    _fetch_vanaraamat_details(
                        vanaraamat_client,
                        c["link"],
                        sem,
                        relay_client=vanaraamat_client if VANARAAMAT_RELAY_URL else None,
                    )
                    for c in candidates
                ]
            )
            for item, det in zip(candidates, fetched):
                if not det.get("in_stock", True):
                    continue

                updated = {**item}
                if det.get("title"):
                    updated["title"] = det["title"]
                if det.get("author"):
                    updated["author"] = det["author"]
                if det.get("year") is not None:
                    updated["year"] = det["year"]
                if det.get("price") is not None:
                    updated["price"] = det["price"]
                updated["condition"] = det.get("condition") or updated.get("condition") or "Kasutatud (vt poest)"
                if det.get("availability"):
                    updated["availability"] = det["availability"]
                elif updated.get("price") is not None:
                    updated["availability"] = "Laos"
                if isinstance(updated.get("price"), (int, float)) and updated["price"] > 0:
                    updated["availability"] = "Laos"
                if det.get("image_url"):
                    updated["image_url"] = det["image_url"]
                if det.get("description"):
                    updated["description"] = det["description"]

                results.append(updated)
                if len(results) >= limit:
                    break

    except Exception as e:
        print(f"Viga Vanaraamat.ee otsingul: {repr(e)}")
    finally:
        if own_client is not None:
            await own_client.aclose()

    return results


async def _fetch_antikvariaat_product_details(
    client: httpx.AsyncClient, url: str
) -> dict:
    """
    Pärib Antikvariaat.eu tootelehelt ilmumisaasta (koma järel kas samal real
    või eelneva rea lõpus oleva koma järel), seisukorra ning kirjelduse.
    """
    details: dict = {"year": None, "condition": None, "description": ""}
    try:
        resp = await client.get(
            url,
            headers={**HEADERS, "Referer": "https://www.antikvariaat.eu/"},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return details

        soup = BeautifulSoup(resp.text, "html.parser")
        for tag in soup(["script", "style", "nav", "header", "footer"]):
            tag.decompose()

        scope = soup.select_one("main, .content, .product-view, #content") or soup
        text = scope.get_text("\n", strip=True)
        lines = [
            re.sub(r"\s+", " ", ln).strip()
            for ln in text.split("\n")
            if ln.strip()
        ]

        details["description"] = re.sub(r"\s+", " ", " ".join(lines)).strip()[:3000]

        for idx, line in enumerate(lines):
            prev_line = lines[idx - 1] if idx > 0 else ""
            low = line.lower()

            if details["year"] is None and prev_line.endswith(","):
                m_next = re.fullmatch(r"(1[5-9]\d{2}|20\d{2})\.?", line)
                if m_next:
                    details["year"] = int(m_next.group(1))

            if details["year"] is None:
                m_inline = re.search(r",\s*\b(1[5-9]\d{2}|20\d{2})\b", line)
                if m_inline:
                    details["year"] = int(m_inline.group(1))

            if details["condition"] is None and any(
                k in low for k in ["köites", "korras", "seisukord"]
            ):
                if len(line) < 120:
                    details["condition"] = line

    except Exception as e:
        print(f"Viga Antikvariaat.eu tootelehe parsimisel ({url}): {repr(e)}")

    return details


async def _fetch_single_antikvariaat_page(
    client: httpx.AsyncClient, url: str
) -> tuple[List[dict], List[str]]:
    """Parsib ühe Antikvariaat.eu otsingulehe ja tagastab (leitud_tooted, leitud_lehtede_lingid)."""
    found: List[dict] = []
    next_page_urls: List[str] = []
    base_url = "https://www.antikvariaat.eu/"
    try:
        resp = await client.get(
            url,
            headers={**HEADERS, "Referer": "https://www.antikvariaat.eu/tr%C3%BCkised"},
            timeout=12.0,
        )
        if resp.status_code != 200:
            return [], []

        soup = BeautifulSoup(resp.text, "html.parser")
        items = soup.select("div.single-product-container")

        for item in items:
            title_elem = item.select_one(".product-heading a")
            if not title_elem:
                continue

            title = title_elem.get_text(strip=True)
            href = title_elem.get("href", "")
            link = urljoin(base_url, href)

            price_elem = item.select_one(".price [itemprop='price'], .price")
            price_val = parse_price(
                price_elem.get_text(strip=True) if price_elem else ""
            )
            if price_val is None:
                continue

            author_elem = item.select_one("span.author, .author")
            author = (
                author_elem.get_text(strip=True)
                if author_elem and author_elem.get_text(strip=True)
                else "Teadmata autor"
            )

            price_container = item.select_one(".price-container")
            can_buy = (
                price_container is not None
                and "can-add-to-basket" in price_container.get("class", [])
            )
            if not can_buy:
                continue

            availability_title = (
                price_container.get("title", "").strip() if price_container else ""
            )
            availability = (
                availability_title.split(".")[0] if availability_title else "Laos"
            )

            img_url = ""
            img_div = item.select_one(".img-container .img")
            if img_div and img_div.get("style"):
                bg_match = re.search(
                    r"url\(['\"]?([^'\")]+)['\"]?\)", img_div["style"]
                )
                if bg_match:
                    img_url = urljoin(base_url, bg_match.group(1))

            card_text = re.sub(r"\s+", " ", item.get_text(" ", strip=True)).strip()

            found.append(
                {
                    "store": "Antikvariaat.eu",
                    "author": author,
                    "title": title,
                    "year": None,
                    "price": price_val,
                    "condition": "Kasutatud (vt poest)",
                    "availability": availability,
                    "link": link,
                    "image_url": img_url,
                    "description": card_text,
                }
            )

        seen_page_urls = set()
        for a in soup.select("a[href]"):
            p_href = (a.get("href") or "").strip()
            if "/leht=" in p_href or "leht=" in p_href:
                full_p_url = urljoin(str(resp.url), p_href)
                if full_p_url != str(resp.url) and full_p_url not in seen_page_urls:
                    seen_page_urls.add(full_p_url)
                    next_page_urls.append(full_p_url)

    except Exception as e:
        print(f"Viga Antikvariaat.eu lehe parsimisel ({url}): {repr(e)}")
    return found, next_page_urls


async def _fetch_antikvariaat_endpoint(
    client: httpx.AsyncClient, base_search_url: str
) -> List[dict]:
    """Küsib ühe otsingusuuna (autor / pealkiri / märksõna) esimese ja järgnevad lehed."""
    all_found: List[dict] = []
    visited = set()
    queue = [base_search_url]
    max_pages = 3

    while queue and len(visited) < max_pages:
        current_url = queue.pop(0)
        if current_url in visited:
            continue
        visited.add(current_url)

        page_items, discovered_pages = await _fetch_single_antikvariaat_page(
            client, current_url
        )
        all_found.extend(page_items)

        for p_url in discovered_pages:
            if p_url not in visited and p_url not in queue:
                queue.append(p_url)

    return all_found


async def scrape_antikvariaat(client: httpx.AsyncClient, query: str) -> List[dict]:
    """Küsib paralleelselt Antikvariaat.eu autori, pealkirja ja märksõna tulemused (sh lehed)."""
    encoded_q = quote(query.strip())
    urls = [
        f"https://www.antikvariaat.eu/tr%C3%BCkised/autor={encoded_q}",
        f"https://www.antikvariaat.eu/tr%C3%BCkised/pealkiri={encoded_q}",
        f"https://www.antikvariaat.eu/tr%C3%BCkised/m2rks6na={encoded_q}",
    ]

    batches = await asyncio.gather(
        *[_fetch_antikvariaat_endpoint(client, u) for u in urls]
    )

    unique_by_link: Dict[str, dict] = {}
    for batch in batches:
        for book in batch:
            if book["link"] not in unique_by_link:
                unique_by_link[book["link"]] = book

    books = list(unique_by_link.values())
    detail_targets = [b for b in books if b.get("link")]
    if detail_targets:
        fetched = await asyncio.gather(
            *[
                _fetch_antikvariaat_product_details(client, b["link"])
                for b in detail_targets
            ]
        )
        for book, det in zip(detail_targets, fetched):
            if book.get("year") is None and det.get("year") is not None:
                book["year"] = det["year"]
            if det.get("condition"):
                book["condition"] = det["condition"]
            parts = [
                p for p in (book.get("description") or "", det.get("description") or "") if p
            ]
            book["description"] = " ".join(parts)

    return books


def _split_vaimuvara_heading(raw_heading: str) -> tuple[str, str, Optional[int]]:
    """
    Eraldab pealkirjast ('Shakespeare – Aleksandr Anikst, 1972')
    võimalikult puhtalt pealkirja, autori ja ilmumisaasta.
    """
    cleaned = re.sub(r"\s+", " ", raw_heading).strip()
    year = extract_year(cleaned)

    without_year = re.sub(
        r"(?:,\s*|\s*\()\b(?:1[5-9]\d{2}|20\d{2})\b\)?\s*$", "", cleaned
    ).strip()

    for sep in [" – ", " — ", " - "]:
        if sep in without_year:
            left, right = without_year.split(sep, 1)
            if left.strip() and right.strip():
                return left.strip(), right.strip(), year

    return without_year or cleaned, "Teadmata autor", year


async def _fetch_vaimuvara_details(
    client: httpx.AsyncClient,
    url: str,
    semaphore: Optional[asyncio.Semaphore] = None,
) -> dict:
    details: dict = {
        "price": None,
        "year": None,
        "author": None,
        "condition": None,
        "description": "",
    }
    sem = semaphore or asyncio.Semaphore(4)
    async with sem:
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                if attempt > 1:
                    await asyncio.sleep(0.25 * attempt)
                resp = await client.get(
                    url,
                    headers={**HEADERS, "Connection": "close"},
                    timeout=10.0,
                )
                if resp.status_code != 200:
                    return details

                soup = BeautifulSoup(resp.text, "html.parser")

                for unrelated in soup.select(
                    "section.related, section.upsells, .cross-sells, .ct-related-posts, "
                    "footer, .site-footer"
                ):
                    unrelated.decompose()

                scope = (
                    soup.select_one("main, .site-main, #main, .entry-summary, div.summary")
                    or soup
                )

                # 0. Autor või autorid <li>Autor: ...</li> / <li>Autorid: ...</li> elemendist
                for li_el in scope.select("li"):
                    li_txt = re.sub(r"\s+", " ", li_el.get_text(" ", strip=True)).strip()
                    m_auth_li = re.match(r"^autor(?:id)?\s*:\s*(.+)$", li_txt, flags=re.I)
                    if m_auth_li:
                        auth_val = re.sub(r"\s+", " ", m_auth_li.group(1)).strip(" ;|")
                        if auth_val and len(auth_val) < 250:
                            details["author"] = auth_val
                            break

                # 1. Variatsioonide ripploend (#variatsioonid / select[name='attribute_variatsioonid'])
                var_conditions: List[str] = []
                seen_vars = set()
                for opt in scope.select(
                    "select#variatsioonid option, select[name='attribute_variatsioonid'] option"
                ):
                    opt_val = re.sub(r"\s+", " ", (opt.get("value") or "")).strip()
                    opt_txt = re.sub(r"\s+", " ", opt.get_text(" ", strip=True)).strip()
                    chosen = opt_txt or opt_val
                    if not chosen or not opt_val or chosen.lower() in {"vali", "vali valik"}:
                        continue
                    key = chosen.lower()
                    if key not in seen_vars:
                        seen_vars.add(key)
                        var_conditions.append(chosen)

                if var_conditions:
                    details["condition"] = ", ".join(var_conditions)

                # 2. Ühe raamatu seisukord <li>Seisukord: ...</li>
                if details["condition"] is None:
                    for li_el in scope.select("li"):
                        li_txt = re.sub(r"\s+", " ", li_el.get_text(" ", strip=True)).strip()
                        m_cond = re.match(r"^seisukord\s*:\s*(.+)$", li_txt, flags=re.I)
                        if m_cond:
                            c_val = m_cond.group(1).strip()
                            if c_val:
                                details["condition"] = c_val
                                break

                desc_parts: List[str] = []
                for desc_sel in [
                    ".woocommerce-product-details__short-description",
                    ".woocommerce-Tabs-panel--description",
                    "#tab-description",
                    ".entry-content",
                ]:
                    for desc_el in scope.select(desc_sel):
                        txt = re.sub(r"\s+", " ", desc_el.get_text(" ", strip=True)).strip()
                        if txt and txt not in desc_parts:
                            desc_parts.append(txt)

                sale_prices: List[float] = []
                for el in scope.select(".price ins .woocommerce-Price-amount, .price ins"):
                    sale_prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
                if sale_prices:
                    details["price"] = min(sale_prices)
                else:
                    found_prices: List[float] = []
                    for el in scope.select(".price .woocommerce-Price-amount, .price"):
                        found_prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
                    if not found_prices:
                        found_prices.extend(extract_all_prices(scope.get_text(" ", strip=True)))
                    if found_prices:
                        details["price"] = min(found_prices)

                raw_text = re.sub(r"\s+", " ", scope.get_text(" ", strip=True)).strip()
                lines = [
                    re.sub(r"\s+", " ", ln).strip()
                    for ln in scope.get_text("\n", strip=True).split("\n")
                    if ln.strip()
                ]

                for idx, line in enumerate(lines):
                    if "sulle võib meeldida ka" in line.lower() or "vaimuvara oü" in line.lower():
                        break

                    low = line.lower()
                    clean_key = low.rstrip(":").strip()

                    if details["condition"] is None and low.startswith("seisukord:"):
                        c_val = line.split(":", 1)[1].strip()
                        if not c_val and idx + 1 < len(lines):
                            c_val = lines[idx + 1]
                        if c_val:
                            details["condition"] = c_val

                    if details["year"] is None and (
                        "väljaandmisaasta" in low or "ilmumisaasta" in low
                    ):
                        yr = extract_year(line)
                        if yr is None and idx + 1 < len(lines):
                            yr = extract_year(lines[idx + 1])
                        if yr is not None:
                            details["year"] = yr

                    if details["author"] is None and clean_key in ("autor", "autorid"):
                        val = line.split(":", 1)[1].strip() if ":" in line else ""
                        if not val and idx + 1 < len(lines):
                            val = lines[idx + 1]
                        if val and len(val) < 180:
                            details["author"] = val

                # 3. Lisakontroll: kui seisukorda pole senini leitud, võta <li>...</li> sisu,
                # kus esinevad järjest sõnad "korras raamat" või "uueväärne raamat".
                if details["condition"] is None:
                    for li_el in scope.select("li"):
                        li_txt = re.sub(r"\s+", " ", li_el.get_text(" ", strip=True)).strip()
                        if li_txt and re.search(
                            r"\b(?:korras\s+raamat|uueväärne\s+raamat)\b",
                            li_txt,
                            flags=re.I,
                        ):
                            details["condition"] = li_txt
                            break

                if details["author"] is None:
                    m_auth = re.search(
                        r"\bautor(?:id)?\s*:\s*(.+?)(?=\s+(?:linn|väljaandmisaasta|ilmumisaasta|lehekülgede arv|lehtede arv|tõlkinud|inglise keelest tõlkinud|illustraator|kirjastus|isbn|sulle võib meeldida ka)\s*:|\s+Sulle võib meeldida ka|$)",
                        raw_text,
                        flags=re.IGNORECASE,
                    )
                    if m_auth:
                        auth_val = re.sub(r"\s+", " ", m_auth.group(1)).strip(" ;|")
                        if auth_val and len(auth_val) < 180:
                            details["author"] = auth_val

                if details["year"] is None:
                    m_yr = re.search(
                        r"\b(?:väljaandmisaasta|ilmumisaasta|aasta)\b\s*:?\s*\b(1[5-9]\d{2}|20\d{2})\b",
                        raw_text,
                        flags=re.IGNORECASE,
                    )
                    if m_yr:
                        details["year"] = int(m_yr.group(1))

                if details["year"] is None:
                    m_slug = re.search(r"_(1[5-9]\d{2}|20\d{2})/?$", url)
                    if m_slug:
                        details["year"] = int(m_slug.group(1))

                if desc_parts:
                    details["description"] = " ".join(desc_parts)[:3000]
                else:
                    details["description"] = raw_text[:3000]

                return details

            except (httpx.RemoteProtocolError, httpx.ReadError, httpx.ConnectError) as e:
                if attempt == max_attempts:
                    print(f"Viga Vaimuvara.ee detailide parsimisel ({url}): {repr(e)}")
                    return details

            except Exception as e:
                print(f"Viga Vaimuvara.ee detailide parsimisel ({url}): {repr(e)}")
                return details

    return details


async def scrape_vaimuvara(client: httpx.AsyncClient, query: str) -> List[dict]:
    """Parsib Vaimuvara.ee WooCommerce otsingu tulemused (sh lehed) ja täiendab andmeid tootelehtedelt."""

    results = []
    base_url = "https://vaimuvara.ee/"
    q_clean = query.strip()
    if not q_clean:
        return []

    try:
        candidates = []
        seen_links = set()
        visited_pages = set()
        page_queue = [None]
        max_pages = 3

        while page_queue and len(visited_pages) < max_pages:
            page_url = page_queue.pop(0)
            key = page_url or "__first__"
            if key in visited_pages:
                continue
            visited_pages.add(key)

            if page_url is None:
                resp = await client.get(
                    base_url,
                    params={"s": q_clean, "post_type": "product"},
                    headers=HEADERS,
                    timeout=12.0,
                )
            else:
                resp = await client.get(
                    page_url,
                    headers=HEADERS,
                    timeout=12.0,
                )

            if resp.status_code != 200:
                continue

            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select("article.entry-card.product, article.product")

            for card in cards:
                link_elem = card.select_one(
                    "h2.entry-title a, .woocommerce-loop-product__title"
                )
                if not link_elem:
                    continue

                raw_heading = link_elem.get_text(strip=True)
                href = link_elem.get("href", "")
                link = urljoin(base_url, href)
                if not link or link in seen_links:
                    continue
                seen_links.add(link)

                title, author, year = _split_vaimuvara_heading(raw_heading)

                card_classes = card.get("class", [])
                availability = (
                    "Laos" if "instock" in card_classes else "Saadavus täpsustamisel"
                )

                img_elem = card.select_one("img.wp-post-image, img")
                img_src = ""
                if img_elem:
                    img_src = (
                        img_elem.get("data-src") or img_elem.get("src") or ""
                    ).strip()
                img_url = urljoin(base_url, img_src) if img_src else ""

                card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True)).strip()

                candidates.append(
                    {
                        "store": "Vaimuvara.ee",
                        "author": author,
                        "title": title,
                        "year": year,
                        "condition": "Kasutatud (vt poest)",
                        "availability": availability,
                        "link": link,
                        "image_url": img_url,
                        "description": card_text,
                    }
                )

            for a in soup.select("a[href]"):
                p_href = (a.get("href") or "").strip()
                if "/page/" in p_href or "paged=" in p_href:
                    full_p_url = urljoin(str(resp.url), p_href)
                    if full_p_url != str(resp.url) and full_p_url not in visited_pages and full_p_url not in page_queue:
                        page_queue.append(full_p_url)

        if not candidates:
            return []

        sem = asyncio.Semaphore(4)
        fetched_details = await asyncio.gather(
            *[_fetch_vaimuvara_details(client, c["link"], sem) for c in candidates]
        )

        for item, det in zip(candidates, fetched_details):
            price_val = det.get("price")
            if price_val is not None and price_val > 0:
                updated_item = {**item, "price": price_val}
                if det.get("year") is not None:
                    updated_item["year"] = det["year"]
                if det.get("author"):
                    updated_item["author"] = det["author"]
                if det.get("condition"):
                    updated_item["condition"] = det["condition"]
                extra_desc = (det.get("description") or "").strip()
                if extra_desc:
                    base_desc = (item.get("description") or "").strip()
                    updated_item["description"] = (
                        f"{base_desc} {extra_desc}".strip() if base_desc else extra_desc
                    )
                results.append(updated_item)

    except Exception as e:
        print(f"Viga Vaimuvara.ee päringul: {repr(e)}")
    return results


def _extract_dot_year(text: str) -> Optional[int]:
    """Leiab tekstist mustri '[aasta].a' või '[aasta]. a' ja tagastab täisarvu."""
    if not text:
        return None
    match = re.search(r"\b(1[5-9]\d{2}|20\d{2})\s*\.\s*a\b", text.lower())
    return int(match.group(1)) if match else None


def _all_words_capitalized(segment: str) -> bool:
    """Kontrollib, kas kõik segmendis olevad tähega algavad sõnad algavad suurtähega."""
    tokens = [t for t in re.split(r"\s+", (segment or "").strip()) if t]
    word_starts = []
    for tok in tokens:
        m = re.search(r"[A-Za-zÀ-ÖØ-öø-ÿĀ-ž]", tok)
        if m:
            word_starts.append(m.group(0))
    if not word_starts:
        return False
    return all(ch.isupper() for ch in word_starts)


def _extract_after_dot_years(after_dot: str) -> tuple[Optional[int], str]:
    """Kontrollib viimase punkti järel olevat teksti."""
    s = re.sub(r"\s+", " ", (after_dot or "")).strip()
    if not s:
        return None, ""

    m_first = re.match(r"^(1[5-9]\d{2}|20\d{2})(?:\s*a)?\b(.*)$", s, flags=re.IGNORECASE)
    if not m_first:
        return None, ""

    first_year = int(m_first.group(1))
    rest = (m_first.group(2) or "").strip()

    tail_window = rest[:10]
    extra_years = re.findall(r",\s*(1[5-9]\d{2}|20\d{2})\b", tail_window)

    years_str = str(first_year)
    if extra_years:
        years_str = f"{first_year}, {', '.join(extra_years)}"

    return first_year, years_str


def _parse_raamaturinglus_header(raw_text: str) -> tuple[str, str, Optional[int], str]:
    """Parsib Raamaturinglus.ee pealkirja-autori-aasta stringi."""
    cleaned = re.sub(r"\s+", " ", (raw_text or "")).strip()
    if not cleaned:
        return "Teadmata raamat", "Teadmata autor", None, ""

    dot_year = _extract_dot_year(cleaned)

    if "." not in cleaned:
        yr = dot_year or extract_year(cleaned)
        return cleaned, "Teadmata autor", yr, str(yr) if yr else ""

    parts = [p.strip() for p in cleaned.split(".")]
    dot_count = len(parts) - 1

    after_last_dot = parts[-1]
    year, years_text = _extract_after_dot_years(after_last_dot)
    if year is None and dot_year is not None:
        year = dot_year
        years_text = str(dot_year)

    if dot_count in (1, 2):
        title = parts[0] or cleaned
        author = parts[1] if parts[1] else "Teadmata autor"
        return title, author, year, years_text

    middle_segments = parts[1:-1]
    author_segments: List[str] = []
    title_extra_segments: List[str] = []

    collecting_author = True
    for seg in reversed(middle_segments):
        if collecting_author and _all_words_capitalized(seg):
            author_segments.append(seg)
        else:
            collecting_author = False
            title_extra_segments.append(seg)

    author_segments.reverse()
    title_extra_segments.reverse()

    title_parts = [parts[0]] + [s for s in title_extra_segments if s]
    title = ". ".join(title_parts).strip() or cleaned
    author = ". ".join([s for s in author_segments if s]).strip() or "Teadmata autor"

    return title, author, year, years_text


async def _fetch_raamaturinglus_details(
    client: httpx.AsyncClient, url: str
) -> dict:
    """Pärib pood.raamaturinglus.ee tootelehelt saadavuse, hinna, aasta, autori, seisukorra ja kirjelduse."""
    details: dict = {
        "in_stock": True,
        "availability": None,
        "price": None,
        "year": None,
        "years_text": "",
        "author": None,
        "condition": None,
        "description": "",
    }
    try:
        resp = await client.get(
            url,
            headers={**HEADERS, "Referer": "https://pood.raamaturinglus.ee/"},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return details

        soup = BeautifulSoup(resp.text, "html.parser")

        tw_desc = soup.select_one('meta[name="twitter:description"]')
        if tw_desc:
            tw_val = re.sub(r"\s+", " ", (tw_desc.get("content") or "")).strip()
            if tw_val:
                details["condition"] = tw_val

        for idx in range(1, 6):
            lbl = soup.select_one(f'meta[name="twitter:label{idx}"]')
            if lbl and (lbl.get("content") or "").strip().lower() == "availability":
                val_el = soup.select_one(f'meta[name="twitter:data{idx}"]')
                avail_val = (val_el.get("content") or "").strip() if val_el else ""
                if avail_val:
                    details["availability"] = avail_val
                    low_avail = avail_val.lower()
                    if "otsas" in low_avail or "out of stock" in low_avail or "puudub" in low_avail:
                        details["in_stock"] = False
                break

        if not details["in_stock"]:
            return details

        for unrelated in soup.select(
            "section.related, section.upsells, .cross-sells, .ct-related-posts, "
            "footer, .site-footer, nav"
        ):
            unrelated.decompose()

        scope = (
            soup.select_one(
                ".product, .entry-summary, div.summary, main, .site-main, #main"
            )
            or soup
        )

        sale_prices: List[float] = []
        for el in scope.select(".price ins .woocommerce-Price-amount, .price ins"):
            sale_prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
        if sale_prices:
            details["price"] = min(sale_prices)
        else:
            prices: List[float] = []
            for el in scope.select(
                ".price .woocommerce-Price-amount, .price"
            ):
                prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
            if prices:
                details["price"] = min(prices)

        desc_parts: List[str] = []
        for sel in [
            ".woocommerce-product-details__short-description",
            ".woocommerce-Tabs-panel--description",
            "#tab-description",
            ".entry-content",
        ]:
            for el in scope.select(sel):
                txt = re.sub(r"\s+", " ", el.get_text(" ", strip=True)).strip()
                if txt and txt not in desc_parts:
                    desc_parts.append(txt)

        raw_text = re.sub(r"\s+", " ", scope.get_text(" ", strip=True)).strip()
        lines = [
            re.sub(r"\s+", " ", ln).strip()
            for ln in scope.get_text("\n", strip=True).split("\n")
            if ln.strip()
        ]

        dot_yr = _extract_dot_year(raw_text)
        if dot_yr is not None:
            details["year"] = dot_yr

        for idx, line in enumerate(lines):
            low = line.lower()
            if details["year"] is None and (
                "aasta" in low or "ilmumisaasta" in low or "väljaandmisaasta" in low
            ):
                yr = _extract_dot_year(line) or extract_year(line)
                if yr is None and idx + 1 < len(lines):
                    yr = _extract_dot_year(lines[idx + 1]) or extract_year(lines[idx + 1])
                if yr is not None:
                    details["year"] = yr

            if details["author"] is None and low.rstrip(":").strip() in ("autor", "autorid"):
                val = line.split(":", 1)[1].strip() if ":" in line else ""
                if not val and idx + 1 < len(lines):
                    val = lines[idx + 1]
                if val and len(val) < 180:
                    details["author"] = val

        details["description"] = (
            " ".join(desc_parts)[:3000] if desc_parts else raw_text[:3000]
        )

    except Exception as e:
        print(f"Viga Raamaturinglus.ee tootelehe parsimisel ({url}): {repr(e)}")

    return details


async def scrape_raamaturinglus(client: httpx.AsyncClient, query: str) -> List[dict]:
    """Parsib pood.raamaturinglus.ee otsingu tulemused ja täiendab andmeid tootelehtedelt."""
    results: List[dict] = []
    q_clean = (query or "").strip()
    if not q_clean:
        return []

    base_url = "https://pood.raamaturinglus.ee/"
    candidates: List[dict] = []
    seen_links = set()
    visited_pages = set()
    page_queue = [None]
    max_pages = 5

    try:
        while page_queue and len(visited_pages) < max_pages:
            page_url = page_queue.pop(0)
            key = page_url or "__first__"
            if key in visited_pages:
                continue
            visited_pages.add(key)

            if page_url is None:
                resp = await client.get(
                    base_url,
                    params={"s": q_clean},
                    headers={**HEADERS, "Referer": base_url},
                    timeout=12.0,
                )
            else:
                resp = await client.get(
                    page_url,
                    headers={**HEADERS, "Referer": base_url},
                    timeout=12.0,
                )

            if resp.status_code != 200:
                continue

            soup = BeautifulSoup(resp.text, "html.parser")
            cards = soup.select(
                "ul.products li.product, article.product, .products .product"
            )

            for card in cards:
                card_classes = card.get("class", [])
                if "outofstock" in card_classes:
                    continue

                link_elem = card.select_one(
                    "a.woocommerce-LoopProduct-link, h2.woocommerce-loop-product__title a, "
                    "h2.entry-title a, a[href*='/toode/']"
                )
                if not link_elem:
                    continue

                href = (link_elem.get("href") or "").strip()
                link = urljoin(base_url, href)
                if not link or "/toode/" not in link or link in seen_links:
                    continue
                seen_links.add(link)

                title_el = card.select_one(
                    ".woocommerce-loop-product__title, h2.entry-title, h2, h3"
                )
                raw_heading = (
                    title_el.get_text(" ", strip=True)
                    if title_el
                    else link_elem.get_text(" ", strip=True)
                )
                raw_heading = re.sub(r"\s+", " ", raw_heading).strip()
                if not raw_heading:
                    continue

                title, author, year, years_text = _parse_raamaturinglus_header(raw_heading)

                card_prices: List[float] = []
                for p_el in card.select(".price .woocommerce-Price-amount, .price"):
                    card_prices.extend(extract_all_prices(p_el.get_text(" ", strip=True)))
                card_price = min(card_prices) if card_prices else None

                img_elem = card.select_one("img")
                img_src = ""
                if img_elem:
                    img_src = (
                        img_elem.get("data-src") or img_elem.get("src") or ""
                    ).strip()
                img_url = urljoin(base_url, img_src) if img_src else ""

                availability = (
                    "Laos" if "instock" in card_classes else "Saadavus täpsustamisel"
                )
                card_text = re.sub(r"\s+", " ", card.get_text(" ", strip=True)).strip()

                candidates.append(
                    {
                        "store": "Raamaturinglus.ee",
                        "author": author,
                        "title": title,
                        "year": year,
                        "years_text": years_text,
                        "price": card_price,
                        "condition": "Kasutatud (vt poest)",
                        "availability": availability,
                        "link": link,
                        "image_url": img_url,
                        "description": card_text,
                    }
                )

            for a in soup.select("a[href]"):
                p_href = (a.get("href") or "").strip()
                if ("/page/" in p_href or "paged=" in p_href) and "s=" in p_href:
                    full_p_url = urljoin(str(resp.url), p_href)
                    if (
                        full_p_url != str(resp.url)
                        and full_p_url not in visited_pages
                        and full_p_url not in page_queue
                    ):
                        page_queue.append(full_p_url)

        if candidates:
            fetched_details = await asyncio.gather(
                *[_fetch_raamaturinglus_details(client, c["link"]) for c in candidates]
            )
            for item, det in zip(candidates, fetched_details):
                if not det.get("in_stock", True):
                    continue

                price_val = (
                    det.get("price")
                    if det.get("price") is not None
                    else item.get("price")
                )
                if price_val is None or price_val <= 0:
                    continue

                updated = {**item, "price": price_val}
                if det.get("availability"):
                    updated["availability"] = det["availability"]
                if det.get("year") is not None:
                    updated["year"] = det["year"]
                if item.get("author") == "Teadmata autor" and det.get("author"):
                    updated["author"] = det["author"]
                if det.get("condition"):
                    updated["condition"] = det["condition"]

                extra_desc = (det.get("description") or "").strip()
                base_desc = (item.get("description") or "").strip()
                combined_desc = (
                    f"{base_desc} {extra_desc}".strip()
                    if (base_desc and extra_desc)
                    else (extra_desc or base_desc)
                )
                if item.get("years_text"):
                    combined_desc = f"{combined_desc} ({item['years_text']})".strip()
                updated["description"] = combined_desc

                results.append(updated)

    except Exception as e:
        print(f"Viga Raamaturinglus.ee päringul: {repr(e)}")

    return results


async def _fetch_kasutatudraamat_details(
    client: httpx.AsyncClient, url: str
) -> dict:
    """Pärib KasutatudRaamat.ee tootelehelt hinna, aasta, autori, seisukorra, saadavuse ja kirjelduse."""
    details: dict = {
        "in_stock": True,
        "price": None,
        "year": None,
        "author": None,
        "title": None,
        "condition": None,
        "availability": "Laos",
        "description": "",
    }
    try:
        resp = await client.get(
            url,
            headers={**HEADERS, "Referer": "https://kasutatudraamat.ee/"},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return details

        soup = BeautifulSoup(resp.text, "html.parser")

        meta_descriptions: List[str] = []
        for meta_el in soup.select(
            'meta[name="description"], meta[property="og:description"], meta[name="twitter:description"]'
        ):
            content = re.sub(r"\s+", " ", (meta_el.get("content") or "")).strip()
            if content and content not in meta_descriptions:
                meta_descriptions.append(content)

        for m_txt in meta_descriptions:
            m_pub_yr = re.search(
                r"\b[A-ZÕÄÖÜŠŽ][A-Za-zÕÄÖÜŠŽõäöüšž\s&.-]{1,40}\s+(1[5-9]\d{2}|20\d{2})\b",
                m_txt,
            )
            if m_pub_yr:
                details["year"] = int(m_pub_yr.group(1))
                break
            yr_meta = extract_year(m_txt)
            if yr_meta is not None:
                details["year"] = yr_meta
                break

        h1_el = soup.select_one("h1.product_title, h1.entry-title, h1")
        if h1_el:
            h1_txt = re.sub(r"\s+", " ", h1_el.get_text(" ", strip=True)).strip()
            if h1_txt:
                details["title"] = h1_txt

        for unrelated in soup.select(
            "section.related, section.upsells, .cross-sells, "
            "footer, .site-footer, header, .site-header, nav, .sidebar, aside"
        ):
            unrelated.decompose()

        scope = (
            soup.select_one(
                ".product, .entry-summary, div.summary, main, .site-main, #main, article"
            )
            or soup
        )

        for head_el in scope.select(".elementor-heading-title"):
            h_txt = re.sub(r"\s+", " ", head_el.get_text(" ", strip=True)).strip()
            if not h_txt:
                continue
            low_h = h_txt.lower()
            if any(
                skip_kw in low_h
                for skip_kw in (
                    "seotud tooted",
                    "sulle võib meeldida",
                    "ostukorv",
                    "tootekategooria",
                    "kategooriad",
                    "kirjeldus",
                    "lisainfo",
                    "arvustused",
                )
            ):
                continue
            if re.search(r"\b\d+[,.]\d+\s*€", h_txt):
                continue
            if re.search(r"\b(seisus|korras|kasutatud|uueväärne)\b", low_h) and len(h_txt) < 180:
                details["condition"] = h_txt
            elif head_el.name == "h2" and details["author"] is None and len(h_txt) < 140:
                details["author"] = h_txt

        stock_el = scope.select_one(".stock, .availability")
        if stock_el:
            st_txt = re.sub(r"\s+", " ", stock_el.get_text(" ", strip=True)).strip()
            if st_txt:
                low_st = st_txt.lower()
                if (
                    "laost otsas" in low_st
                    or "out of stock" in low_st
                    or "läbi müüdud" in low_st
                ):
                    details["in_stock"] = False
                    return details
                details["availability"] = st_txt

        sale_prices: List[float] = []
        for el in scope.select(
            ".price ins .woocommerce-Price-amount, .price ins"
        ):
            sale_prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
        if sale_prices:
            details["price"] = min(sale_prices)
        else:
            prices: List[float] = []
            for el in scope.select(
                ".price .woocommerce-Price-amount, .price"
            ):
                prices.extend(extract_all_prices(el.get_text(" ", strip=True)))
            if prices:
                details["price"] = min(prices)

        raw_text = re.sub(r"\s+", " ", scope.get_text(" ", strip=True)).strip()
        lines = [
            re.sub(r"\s+", " ", ln).strip()
            for ln in scope.get_text("\n", strip=True).split("\n")
            if ln.strip()
        ]

        if details["author"] is None:
            for idx, line in enumerate(lines):
                low = line.lower()
                if low.rstrip(":").strip() in ("autor", "autorid"):
                    val = line.split(":", 1)[1].strip() if ":" in line else ""
                    if not val and idx + 1 < len(lines):
                        val = lines[idx + 1]
                    if val and len(val) < 180:
                        details["author"] = val
                        break

        if details["year"] is None:
            for idx, line in enumerate(lines):
                low = line.lower()
                if "aasta" in low or "ilmumisaasta" in low or "väljaandmisaasta" in low:
                    yr = extract_year(line)
                    if yr is None and idx + 1 < len(lines):
                        yr = extract_year(lines[idx + 1])
                    if yr is not None:
                        details["year"] = yr
                        break

        if details["year"] is None:
            details["year"] = extract_year(raw_text)

        desc_parts = meta_descriptions + ([raw_text] if raw_text else [])
        details["description"] = " ".join(desc_parts)[:4000]

    except Exception as e:
        print(f"Viga KasutatudRaamat.ee tootelehe parsimisel ({url}): {repr(e)}")

    return details


async def scrape_kasutatudraamat(
    client: httpx.AsyncClient, query: str
) -> List[dict]:
    """Parsib KasutatudRaamat.ee otsingu tulemused (sh lehed) ja täiendab tootelehtedelt."""
    results: List[dict] = []
    q_clean = (query or "").strip()
    if not q_clean:
        return []

    base_url = "https://kasutatudraamat.ee/"
    candidates: List[dict] = []
    seen_links = set()
    visited_pages = set()
    page_queue = [None]
    max_pages = 5

    try:
        while page_queue and len(visited_pages) < max_pages:
            page_url = page_queue.pop(0)
            key = page_url or "__first__"
            if key in visited_pages:
                continue
            visited_pages.add(key)

            if page_url is None:
                resp = await client.get(
                    base_url,
                    params={"s": q_clean},
                    headers={**HEADERS, "Referer": base_url},
                    timeout=12.0,
                )
            else:
                resp = await client.get(
                    page_url,
                    headers={**HEADERS, "Referer": base_url},
                    timeout=12.0,
                )

            if resp.status_code != 200:
                continue

            soup = BeautifulSoup(resp.text, "html.parser")

            for a in soup.select("a[href*='/raamat/']"):
                href = (a.get("href") or "").strip()
                link = urljoin(base_url, href)
                if not link or "/raamat/" not in link or link in seen_links:
                    continue

                card = a.find_parent(
                    ["article", "li", "div"],
                    class_=re.compile(r"(product|post|entry|result|item)", re.I),
                )
                if card and "outofstock" in card.get("class", []):
                    continue

                raw_title = re.sub(
                    r"\s+", " ", a.get_text(" ", strip=True)
                ).strip()
                raw_title = re.sub(
                    r"\s*(?:Read More|Loe edasi)\s*»?\s*$",
                    "",
                    raw_title,
                    flags=re.I,
                ).strip()

                if not raw_title and card:
                    heading = card.select_one("h1, h2, h3, h4, .entry-title")
                    if heading:
                        raw_title = re.sub(
                            r"\s+", " ", heading.get_text(" ", strip=True)
                        ).strip()

                if not raw_title:
                    slug = link.rstrip("/").split("/")[-1]
                    raw_title = slug.replace("-", " ").strip().capitalize()

                seen_links.add(link)

                year = extract_year(raw_title)
                author = "Teadmata autor"
                title = raw_title

                if "." in raw_title:
                    parts = [p.strip() for p in raw_title.split(".") if p.strip()]
                    if len(parts) >= 2:
                        title = parts[0]
                        cand_author = parts[1]
                        if (
                            cand_author
                            and len(cand_author) < 100
                            and not re.search(
                                r"\b(kirjastus|romaaniklassika|sari|väljaanne)\b",
                                cand_author,
                                flags=re.I,
                            )
                        ):
                            author = cand_author

                card_price = None
                img_url = ""
                card_text = raw_title
                if card:
                    card_prices: List[float] = []
                    for p_el in card.select(
                        ".price .woocommerce-Price-amount, .price"
                    ):
                        card_prices.extend(
                            extract_all_prices(p_el.get_text(" ", strip=True))
                        )
                    if card_prices:
                        card_price = min(card_prices)

                    img_elem = card.select_one("img")
                    if img_elem:
                        img_src = (
                            img_elem.get("data-src") or img_elem.get("src") or ""
                        ).strip()
                        if img_src:
                            img_url = urljoin(base_url, img_src)

                    card_text = re.sub(
                        r"\s+", " ", card.get_text(" ", strip=True)
                    ).strip()

                candidates.append(
                    {
                        "store": "KasutatudRaamat.ee",
                        "author": author,
                        "title": title,
                        "year": year,
                        "price": card_price,
                        "condition": "Kasutatud (vt poest)",
                        "availability": "Laos",
                        "link": link,
                        "image_url": img_url,
                        "description": card_text,
                    }
                )

            for a in soup.select("a[href]"):
                p_href = (a.get("href") or "").strip()
                if ("/page/" in p_href or "paged=" in p_href) and "s=" in p_href:
                    full_p_url = urljoin(str(resp.url), p_href)
                    if (
                        full_p_url != str(resp.url)
                        and full_p_url not in visited_pages
                        and full_p_url not in page_queue
                    ):
                        page_queue.append(full_p_url)

        if candidates:
            fetched_details = await asyncio.gather(
                *[
                    _fetch_kasutatudraamat_details(client, c["link"])
                    for c in candidates
                ]
            )
            for item, det in zip(candidates, fetched_details):
                if not det.get("in_stock", True):
                    continue

                price_val = (
                    det.get("price")
                    if det.get("price") is not None
                    else item.get("price")
                )
                if price_val is None or price_val <= 0:
                    continue

                updated = {**item, "price": price_val}
                if det.get("title") and (
                    not item.get("title")
                    or item["title"]
                    == item["link"].rstrip("/").split("/")[-1].replace("-", " ").capitalize()
                ):
                    updated["title"] = det["title"]
                if det.get("availability"):
                    updated["availability"] = det["availability"]
                if det.get("condition"):
                    updated["condition"] = det["condition"]
                if det.get("year") is not None:
                    updated["year"] = det["year"]
                elif item.get("year") is None:
                    updated["year"] = None
                if det.get("author"):
                    updated["author"] = det["author"]

                extra_desc = (det.get("description") or "").strip()
                base_desc = (item.get("description") or "").strip()
                updated["description"] = (
                    f"{base_desc} {extra_desc}".strip()
                    if (base_desc and extra_desc)
                    else (extra_desc or base_desc)
                )
                results.append(updated)

    except Exception as e:
        print(f"Viga KasutatudRaamat.ee päringul: {repr(e)}")

    return results


def _truncate_after_similar_products(soup: BeautifulSoup) -> None:
    """Eemaldab DOM-ist 'Sarnased tooted' pealkirja ja sealt edasi jäävad järgnevad elemendid."""
    for heading in soup.find_all(["h1", "h2", "h3", "h4", "h5", "div", "section"]):
        txt = re.sub(r"\s+", " ", heading.get_text(" ", strip=True)).strip().lower()
        if txt in ("sarnased tooted", "seotud tooted"):
            for sib in list(heading.find_next_siblings()):
                sib.decompose()
            heading.decompose()
            break


async def _fetch_raamaturead_details(
    client: httpx.AsyncClient, url: str
) -> dict:
    """Pärib Raamaturead.ee tootelehelt täpse pealkirja, autori, ilmumisaasta, seisukorra, hinna, laoseisu ja kirjelduse."""
    details: dict = {
        "in_stock": True,
        "title": None,
        "author": None,
        "year": None,
        "condition": None,
        "price": None,
        "availability": "Laos",
        "description": "",
    }
    try:
        resp = await client.get(
            url,
            headers={**HEADERS, "Referer": "https://www.raamaturead.ee/"},
            timeout=10.0,
        )
        if resp.status_code != 200:
            return details

        soup = BeautifulSoup(resp.text, "html.parser")
        _truncate_after_similar_products(soup)

        title_el = soup.select_one("h2.productView-title, .productView-title")
        if title_el:
            t_txt = re.sub(r"\s+", " ", title_el.get_text(" ", strip=True)).strip()
            if t_txt:
                details["title"] = t_txt

        for attr_td in soup.select("td[data-attribute-code]"):
            code = (attr_td.get("data-attribute-code") or "").strip().lower()
            val_td = attr_td.find_next_sibling("td")
            if not val_td:
                parent_tr = attr_td.find_parent("tr")
                if parent_tr:
                    tds = parent_tr.find_all("td")
                    for i, td in enumerate(tds):
                        if td is attr_td and i + 1 < len(tds):
                            val_td = tds[i + 1]
                            break
            if not val_td:
                continue

            val_link = val_td.select_one("a")
            val_txt = re.sub(
                r"\s+",
                " ",
                (val_link.get_text(" ", strip=True) if val_link else val_td.get_text(" ", strip=True)),
            ).strip()
            if not val_txt:
                continue

            if code == "autor" and not details["author"]:
                details["author"] = val_txt
            elif code == "ilmumisaasta" and details["year"] is None:
                yr = extract_year(val_txt)
                if yr is not None:
                    details["year"] = yr
            elif code == "size" and not details["condition"]:
                details["condition"] = val_txt

        for unrelated in soup.select(
            "header, .header, nav, .navbar, .menu, footer, .footer, .sidebar, aside"
        ):
            unrelated.decompose()

        if not details["title"]:
            h1_el = soup.select_one("h1")
            if h1_el:
                h1_txt = re.sub(r"\s+", " ", h1_el.get_text(" ", strip=True)).strip()
                if h1_txt and h1_txt.lower() not in ("parameetrid", "sarnased tooted"):
                    details["title"] = h1_txt

        scope = soup.select_one("main, .content, #content, .product-page, body") or soup
        raw_text = re.sub(r"\s+", " ", scope.get_text(" ", strip=True)).strip()
        lines = [
            re.sub(r"\s+", " ", ln).strip()
            for ln in scope.get_text("\n", strip=True).split("\n")
            if ln.strip()
        ]

        for idx, line in enumerate(lines):
            low = line.lower().strip()

            if low in ("laoseis:", "laoseis"):
                nxt = lines[idx + 1] if idx + 1 < len(lines) else ""
                if nxt:
                    details["availability"] = nxt
                    low_nxt = nxt.lower()
                    if (
                        "0" == low_nxt
                        or "otsas" in low_nxt
                        or "puudub" in low_nxt
                        or "läbi müüdud" in low_nxt
                    ):
                        details["in_stock"] = False
                        return details

            if details["author"] is None and low in ("autor:", "autor"):
                for lookahead in range(idx + 1, min(idx + 4, len(lines))):
                    cand = lines[lookahead].strip()
                    if not cand or cand.lower() in (
                        "autor:",
                        "autor",
                        "laoseis:",
                        "laoseis",
                        "parameetrid",
                    ):
                        continue
                    if re.search(r"\b\d+[,.]\d+\s*€", cand):
                        continue
                    if len(cand) < 160:
                        details["author"] = cand
                        break

            if details["year"] is None and (
                "aasta" in low or "ilmumisaasta" in low or "väljaandmisaasta" in low
            ):
                yr = extract_year(line)
                if yr is None and idx + 1 < len(lines):
                    yr = extract_year(lines[idx + 1])
                if yr is not None:
                    details["year"] = yr

        price_scope_text = raw_text
        m_param = re.search(r"\bParameetrid\b", raw_text)
        if m_param:
            price_scope_text = raw_text[: m_param.start()]

        prices = extract_all_prices(price_scope_text)
        if not prices:
            prices = extract_all_prices(raw_text)
        if prices:
            details["price"] = min(prices)

        if details["year"] is None:
            details["year"] = extract_year(raw_text)

        details["description"] = raw_text[:4000]

    except Exception as e:
        print(f"Viga Raamaturead.ee tootelehe parsimisel ({url}): {repr(e)}")

    return details


async def scrape_raamaturead(
    client: httpx.AsyncClient, query: str
) -> List[dict]:
    """Parsib Raamaturead.ee otsingu tulemused (/et/search) ja täiendab tootelehtedelt."""
    results: List[dict] = []
    q_clean = (query or "").strip()
    if not q_clean:
        return []

    search_url = "https://www.raamaturead.ee/et/search"
    candidates: List[dict] = []
    seen_links = set()
    visited_pages = set()
    page_queue = [1]
    max_pages = 5

    try:
        while page_queue and len(visited_pages) < max_pages:
            page_num = page_queue.pop(0)
            if page_num in visited_pages:
                continue
            visited_pages.add(page_num)

            resp = await client.get(
                search_url,
                params={"page": str(page_num), "q": q_clean},
                headers={**HEADERS, "Referer": "https://www.raamaturead.ee/"},
                timeout=12.0,
            )
            if resp.status_code != 200:
                continue

            soup = BeautifulSoup(resp.text, "html.parser")
            _truncate_after_similar_products(soup)

            for unrelated in soup.select(
                "header, .header, nav, .navbar, .menu, footer, .footer"
            ):
                unrelated.decompose()

            for marker in soup.find_all(["h1", "h2", "h3", "h4", "div"]):
                m_txt = re.sub(r"\s+", " ", marker.get_text(" ", strip=True)).strip()
                if m_txt in ("Autobiograafiline romaan", "Vaata veel"):
                    for sib in list(marker.find_next_siblings()):
                        sib.decompose()
                    marker.decompose()
                    break

            for a in soup.select("a[href*='/et/a/']"):
                href = (a.get("href") or "").strip()
                link = urljoin(str(resp.url), href)
                if not link or "/et/a/" not in link or link in seen_links:
                    continue

                card = a.find_parent(
                    ["article", "li", "div"],
                    class_=re.compile(r"(product|book|item|card|result)", re.I),
                )

                raw_title = re.sub(
                    r"\s+", " ", a.get_text(" ", strip=True)
                ).strip().strip('"„”')
                if not raw_title and card:
                    heading = card.select_one("h1, h2, h3, h4, .title, .name")
                    if heading:
                        raw_title = re.sub(
                            r"\s+", " ", heading.get_text(" ", strip=True)
                        ).strip().strip('"„”')

                if not raw_title:
                    slug = link.rstrip("/").split("/")[-1]
                    raw_title = slug.replace("-", " ").strip().capitalize()

                seen_links.add(link)

                card_price = None
                img_url = ""
                card_text = raw_title
                if card:
                    c_prices = extract_all_prices(card.get_text(" ", strip=True))
                    if c_prices:
                        card_price = min(c_prices)

                    img_el = card.select_one("img")
                    if img_el:
                        img_src = (
                            img_el.get("data-src") or img_el.get("src") or ""
                        ).strip()
                        if img_src:
                            img_url = urljoin(str(resp.url), img_src)

                    card_text = re.sub(
                        r"\s+", " ", card.get_text(" ", strip=True)
                    ).strip()

                candidates.append(
                    {
                        "store": "Raamaturead.ee",
                        "author": "Teadmata autor",
                        "title": raw_title,
                        "year": extract_year(raw_title),
                        "price": card_price,
                        "condition": "Kasutatud (vt poest)",
                        "availability": "Laos",
                        "link": link,
                        "image_url": img_url,
                        "description": card_text,
                    }
                )

            for a in soup.select("a[href]"):
                p_href = (a.get("href") or "").strip()
                if "page=" in p_href and "q=" in p_href:
                    m_pg = re.search(r"[?&]page=(\d+)", p_href)
                    if m_pg:
                        pg_num = int(m_pg.group(1))
                        if 1 < pg_num <= max_pages and pg_num not in visited_pages and pg_num not in page_queue:
                            page_queue.append(pg_num)

        if candidates:
            fetched_details = await asyncio.gather(
                *[_fetch_raamaturead_details(client, c["link"]) for c in candidates]
            )
            for item, det in zip(candidates, fetched_details):
                if not det.get("in_stock", True):
                    continue

                price_val = (
                    det.get("price")
                    if det.get("price") is not None
                    else item.get("price")
                )
                if price_val is None or price_val <= 0:
                    continue

                updated = {**item, "price": price_val}
                if det.get("title"):
                    updated["title"] = det["title"]
                if det.get("author"):
                    updated["author"] = det["author"]
                if det.get("year") is not None:
                    updated["year"] = det["year"]
                if det.get("condition"):
                    updated["condition"] = det["condition"]
                if det.get("availability"):
                    updated["availability"] = det["availability"]

                extra_desc = (det.get("description") or "").strip()
                base_desc = (item.get("description") or "").strip()
                updated["description"] = (
                    f"{base_desc} {extra_desc}".strip()
                    if (base_desc and extra_desc)
                    else (extra_desc or base_desc)
                )
                results.append(updated)

    except Exception as e:
        print(f"Viga Raamaturead.ee päringul: {repr(e)}")

    return results


def _extract_jsonld_image_url(soup: BeautifulSoup) -> str:
    """Otsib JSON-LD skriptidest toote kaanepildi URL-i."""
    for script in soup.select('script[type="application/ld+json"]'):
        raw = (script.string or script.get_text() or "").strip()
        if not raw:
            continue
        try:
            data = json.loads(raw)
        except Exception:
            continue

        stack = data if isinstance(data, list) else [data]
        while stack:
            node = stack.pop()
            if isinstance(node, list):
                stack.extend(node)
                continue
            if not isinstance(node, dict):
                continue

            img = node.get("image")
            if isinstance(img, dict):
                img_url = str(img.get("url") or "").strip()
                if img_url:
                    return urljoin("https://raamatukoi.ee/", img_url)
            elif isinstance(img, str) and img.strip():
                return urljoin("https://raamatukoi.ee/", img.strip())
            elif isinstance(img, list):
                for sub in img:
                    if isinstance(sub, dict) and sub.get("url"):
                        return urljoin("https://raamatukoi.ee/", str(sub["url"]).strip())
                    if isinstance(sub, str) and sub.strip():
                        return urljoin("https://raamatukoi.ee/", sub.strip())

            for v in node.values():
                if isinstance(v, (dict, list)):
                    stack.append(v)

    return ""


def _split_sentences_clean(text: str) -> List[str]:
    """Jagab teksti puhastatud lauseteks/üksusteks, vältides kordusi."""
    cleaned = re.sub(r"\s+", " ", (text or "")).strip()
    if not cleaned:
        return []

    parts = re.split(r"(?<=[.!?])\s+|\s+•\s+|\s*\n+\s*", cleaned)
    out: List[str] = []
    seen = set()

    for part in parts:
        p = re.sub(r"\s+", " ", part).strip().rstrip(".")
        if not p:
            continue
        line = f"{p}."
        norm_key = re.sub(r"\s+", " ", line.lower()).strip()
        if norm_key not in seen:
            seen.add(norm_key)
            out.append(line)

    return out


def _extract_laos_saadavus_lines(text: str) -> List[str]:
    """Tagastab tekstist ainult laused, mis algavad 'Laos', 'Saadaval' või 'Raamat tellimisel'."""
    matched: List[str] = []
    seen = set()

    for line in _split_sentences_clean(text):
        core = line.rstrip(".").strip()
        if re.match(r"^(?:laos|saadaval|raamat tellimisel)\b", core, flags=re.I):
            key = re.sub(r"\s+", " ", line.lower()).strip()
            if key not in seen:
                seen.add(key)
                matched.append(line)

    return matched


def _parse_ssr_availability_info(av_text: str) -> dict:
    """Eraldab [data-ssr-availability='true'] plokist andmed."""
    cleaned = re.sub(r"\s+", " ", (av_text or "")).strip()
    info = {
        "in_stock": True,
        "price": None,
        "condition": None,
        "availability": None,
        "ssr_lines": [],
    }
    if not cleaned:
        return info

    all_lines = _split_sentences_clean(cleaned)
    for ln in all_lines:
        if re.search(r"\bläbi müüdud\b", ln, flags=re.I):
            info["in_stock"] = False

    ls_lines = _extract_laos_saadavus_lines(cleaned)
    info["ssr_lines"] = ls_lines

    price_source_lines = [
        ln for ln in ls_lines if re.match(r"^(?:laos|saadaval)\b", ln.rstrip(".").strip(), flags=re.I)
    ]
    found_prices: List[float] = []
    for ln in price_source_lines:
        for m in re.finditer(r"(\d+(?:[,.]\d+)?)\s*€", ln):
            try:
                val = float(m.group(1).replace(",", "."))
                if val > 0:
                    found_prices.append(val)
            except ValueError:
                pass

    if found_prices:
        info["price"] = min(found_prices)

    if ls_lines:
        info["availability"] = " ".join(ls_lines)
    elif not info["in_stock"]:
        info["availability"] = "Läbi müüdud"
    else:
        info["availability"] = cleaned

    m_cond = re.search(r"\(\s*seisukord\s*:\s*([^)]+)\)", cleaned, flags=re.I)
    if m_cond:
        cond_val = re.sub(r"\s+", " ", m_cond.group(1)).strip()
        if "kasutatud" in cleaned.lower():
            info["condition"] = f"Kasutatud ({cond_val})"
        else:
            info["condition"] = cond_val
    elif "kasutatud" in cleaned.lower():
        info["condition"] = "Kasutatud"
    elif "uus" in cleaned.lower():
        info["condition"] = "Uus"

    return info


async def _fetch_raamatukoi_details(
    client: httpx.AsyncClient,
    url: str,
    semaphore: asyncio.Semaphore,
) -> dict:
    """Kontrollib Raamatukoi.ee tootelehelt saadavust, seisukorda, isikuid, madalaimat hinda ja kaanepilti."""
    details: dict = {
        "in_stock": True,
        "availability": None,
        "condition": None,
        "price": None,
        "coauthors": [],
        "extra_people": [],
        "image_url": "",
        "description": "",
        "ssr_lines": [],
    }
    async with semaphore:
        try:
            resp = await client.get(
                url,
                headers={**HEADERS, "Referer": "https://raamatukoi.ee/otsing"},
                timeout=10.0,
            )
            if resp.status_code != 200:
                return details

            soup = BeautifulSoup(resp.text, "html.parser")

            coauthors: List[str] = []
            extra_people: List[str] = []
            seen_co = set()
            seen_ex = set()

            for dt in soup.select("dt"):
                role_label = re.sub(r"\s+", " ", dt.get_text(" ", strip=True)).strip().lower()
                dd = dt.find_next_sibling("dd")
                if not dd:
                    continue

                link_texts = [
                    re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                    for a in dd.select("a")
                    if re.sub(r"\s+", " ", a.get_text(" ", strip=True)).strip()
                ]
                dd_text = (
                    ", ".join(link_texts)
                    if link_texts
                    else re.sub(r"\s+", " ", dd.get_text(" ", strip=True)).strip()
                )
                if not dd_text:
                    continue

                if "kaasautor" in role_label:
                    for name in (link_texts or [dd_text]):
                        clean_name = re.sub(r"\s+", " ", name).strip(" ,;")
                        key = clean_name.lower()
                        if clean_name and key not in seen_co:
                            seen_co.add(key)
                            coauthors.append(clean_name)
                elif "tõlkija" in role_label or "koostaja" in role_label:
                    entry = f"{dt.get_text(' ', strip=True).strip()}: {dd_text}"
                    key = entry.lower()
                    if key not in seen_ex:
                        seen_ex.add(key)
                        extra_people.append(entry)

            details["coauthors"] = coauthors
            details["extra_people"] = extra_people

            avail_els = soup.select('[data-ssr-availability="true"]')
            if avail_els:
                all_ssr_prices: List[float] = []
                all_ssr_lines: List[str] = []
                seen_ls = set()
                any_sold_out = False

                for el in avail_els:
                    av_txt = re.sub(r"\s+", " ", el.get_text(" ", strip=True)).strip()
                    if not av_txt:
                        continue

                    parsed_av = _parse_ssr_availability_info(av_txt)
                    if not parsed_av["in_stock"]:
                        any_sold_out = True

                    if parsed_av["price"] is not None:
                        all_ssr_prices.append(parsed_av["price"])

                    for ln in parsed_av["ssr_lines"]:
                        key = re.sub(r"\s+", " ", ln.lower()).strip()
                        if key not in seen_ls:
                            seen_ls.add(key)
                            all_ssr_lines.append(ln)

                    if not details["condition"] and parsed_av["condition"]:
                        details["condition"] = parsed_av["condition"]

                if any_sold_out and not all_ssr_lines:
                    details["in_stock"] = False
                    return details

                if all_ssr_prices:
                    details["price"] = min(all_ssr_prices)

                details["ssr_lines"] = all_ssr_lines
                if all_ssr_lines:
                    details["availability"] = " ".join(all_ssr_lines)

            tw_img = soup.select_one('meta[name="twitter:image"]')
            if tw_img:
                img_c = (tw_img.get("content") or "").strip()
                if img_c:
                    details["image_url"] = urljoin("https://raamatukoi.ee/", img_c)

            if not details["image_url"]:
                og_img = soup.select_one('meta[property="og:image"]')
                if og_img:
                    og_c = (og_img.get("content") or "").strip()
                    if og_c:
                        details["image_url"] = urljoin("https://raamatukoi.ee/", og_c)

            if not details["image_url"]:
                details["image_url"] = _extract_jsonld_image_url(soup)

            meta_desc = soup.select_one('meta[name="description"]')
            if meta_desc:
                md_txt = re.sub(r"\s+", " ", (meta_desc.get("content") or "")).strip()
                if md_txt:
                    details["description"] = md_txt

        except Exception as e:
            print(f"Viga Raamatukoi.ee tootelehe parsimisel ({url}): {repr(e)}")

    return details


async def scrape_raamatukoi(
    client: httpx.AsyncClient, query: str
) -> List[dict]:
    """Parsib Raamatukoi.ee /api/search ja täiendab tootelehtedelt (saadavus, isikud + kaanepilt)."""
    results: List[dict] = []
    q_clean = (query or "").strip()
    if not q_clean:
        return []

    api_url = "https://raamatukoi.ee/api/search"
    limit = 30
    offset = 0
    max_pages = 2
    pages_fetched = 0
    seen_links = set()
    candidates: List[dict] = []

    api_headers = {
        **HEADERS,
        "Accept": "application/json, text/plain, */*",
        "Referer": "https://raamatukoi.ee/otsing",
    }

    try:
        while pages_fetched < max_pages:
            resp = await client.get(
                api_url,
                params={
                    "full": "true",
                    "limit": str(limit),
                    "offset": str(offset),
                    "q": q_clean,
                },
                headers=api_headers,
                timeout=12.0,
            )
            if resp.status_code != 200:
                break

            data = resp.json()
            if not isinstance(data, dict):
                break

            products = data.get("products") or []
            if not products:
                break

            pages_fetched += 1

            for prod in products:
                if not isinstance(prod, dict):
                    continue

                slug = str(prod.get("slug") or "").strip()
                kood = str(prod.get("kood") or "").strip()
                if slug:
                    link = urljoin("https://raamatukoi.ee/raamat/", slug)
                elif kood:
                    link = f"https://raamatukoi.ee/raamat/{kood}"
                else:
                    continue

                if link in seen_links:
                    continue

                raw_price = prod.get("hind")
                raw_sale = prod.get("soodushind")
                prices: List[float] = []
                for val in (raw_price, raw_sale):
                    if val is not None:
                        try:
                            f_val = float(val)
                            if f_val > 0:
                                prices.append(f_val)
                        except (ValueError, TypeError):
                            prices.extend(extract_all_prices(str(val)))

                if not prices:
                    continue
                price_val = min(prices)

                stock_val = prod.get("cached_stock")
                tellitav = str(prod.get("tellitav") or "").strip().lower()
                stock_int = None
                if stock_val is not None:
                    try:
                        stock_int = int(stock_val)
                    except (ValueError, TypeError):
                        stock_int = None

                if stock_int is not None and stock_int <= 0 and tellitav != "jah":
                    continue

                if stock_int is not None and stock_int > 0:
                    availability = f"Laos ({stock_int} tk)"
                elif tellitav == "jah":
                    availability = "Tellitav"
                else:
                    availability = "Laos (vt poest)"

                title = re.sub(
                    r"\s+", " ", str(prod.get("pealkiri") or "")
                ).strip()
                if not title:
                    continue

                author = re.sub(
                    r"\s+", " ", str(prod.get("autor") or "")
                ).strip() or "Teadmata autor"

                year = None
                raw_year = prod.get("aasta")
                if raw_year is not None:
                    try:
                        yr_int = int(raw_year)
                        if 1400 <= yr_int <= 2100:
                            year = yr_int
                    except (ValueError, TypeError):
                        year = extract_year(str(raw_year))

                raw_desc = str(prod.get("kirjeldus") or "")
                clean_desc = ""
                if raw_desc:
                    desc_soup = BeautifulSoup(raw_desc, "html.parser")
                    clean_desc = re.sub(
                        r"\s+", " ", desc_soup.get_text(" ", strip=True)
                    ).strip()

                img_raw = str(prod.get("pilditee") or "").strip()
                img_url = (
                    urljoin("https://raamatukoi.ee/", img_raw) if img_raw else ""
                )

                seen_links.add(link)
                combined_desc = " ".join(
                    part
                    for part in (
                        title,
                        author if author != "Teadmata autor" else "",
                        str(prod.get("kirjastus") or "").strip(),
                        clean_desc,
                    )
                    if part
                ).strip()

                candidates.append(
                    {
                        "store": "Raamatukoi.ee",
                        "author": author,
                        "title": title,
                        "year": year,
                        "price": price_val,
                        "condition": "Uus / antikvariaat (vt poest)",
                        "availability": availability,
                        "link": link,
                        "image_url": img_url,
                        "description": combined_desc[:4000],
                    }
                )

            total_products = data.get("totalProducts")
            if total_products is not None:
                try:
                    total_int = int(total_products)
                    if offset + len(products) >= total_int:
                        break
                except (ValueError, TypeError):
                    pass

            if len(products) < limit:
                break

            offset += limit

        if candidates:
            sem = asyncio.Semaphore(5)
            fetched_details = await asyncio.gather(
                *[
                    _fetch_raamatukoi_details(client, c["link"], sem)
                    for c in candidates
                ]
            )
            for item, det in zip(candidates, fetched_details):
                if not det.get("in_stock", True):
                    continue

                updated = {**item}

                coauthors = det.get("coauthors") or []
                if coauthors:
                    base_author = (updated.get("author") or "").strip()
                    author_parts: List[str] = []
                    seen_auth = set()
                    if base_author and base_author.lower() != "teadmata autor":
                        for p in re.split(r"\s*,\s*", base_author):
                            p_clean = p.strip()
                            if p_clean and p_clean.lower() not in seen_auth:
                                seen_auth.add(p_clean.lower())
                                author_parts.append(p_clean)
                    for co in coauthors:
                        if co.lower() not in seen_auth:
                            seen_auth.add(co.lower())
                            author_parts.append(co)
                    if author_parts:
                        updated["author"] = ", ".join(author_parts)

                if det.get("price") is not None and det["price"] > 0:
                    updated["price"] = det["price"]
                if det.get("availability"):
                    updated["availability"] = det["availability"]
                if det.get("condition"):
                    updated["condition"] = det["condition"]
                else:
                    updated["condition"] = det.get("availability") or "Saadaval (vt poest)"
                if det.get("image_url"):
                    updated["image_url"] = det["image_url"]

                ssr_lines = det.get("ssr_lines") or []
                if ssr_lines:
                    ssr_summary = f"Seisukord ja saadavus: {' '.join(ssr_lines)}"
                    updated["description"] = f"{ssr_summary} {updated['description']}".strip()[:4000]

                extra_people = det.get("extra_people") or []
                if extra_people:
                    people_summary = " | ".join(extra_people)
                    if people_summary not in updated["description"]:
                        updated["description"] = f"{updated['description']} {people_summary}".strip()[:4000]

                extra_desc = (det.get("description") or "").strip()
                if extra_desc and extra_desc not in updated["description"]:
                    updated["description"] = f"{updated['description']} {extra_desc}".strip()[:4000]

                results.append(updated)

    except Exception as e:
        print(f"Viga Raamatukoi.ee päringul: {repr(e)}")

    return results


def _slugify_rr_segment(text: str) -> str:
    s = (text or "").strip().lower()
    s = (
        s.replace("õ", "o")
        .replace("ä", "a")
        .replace("ö", "o")
        .replace("ü", "u")
        .replace("š", "s")
        .replace("ž", "z")
    )
    return re.sub(r"[^a-z0-9]+", "-", s).strip("-")


async def _fetch_rahvaraamat_condition(
    client: httpx.AsyncClient,
    url: str,
    semaphore: asyncio.Semaphore,
) -> str:
    default_condition = "Uus"
    if not url or not url.startswith("http"):
        return default_condition

    async with semaphore:
        max_attempts = 3
        for attempt in range(1, max_attempts + 1):
            try:
                if attempt > 1:
                    await asyncio.sleep(0.25 * attempt)
                resp = await client.get(
                    url,
                    headers={
                        **HEADERS,
                        "Connection": "close",
                        "Referer": "https://rahvaraamat.ee/",
                    },
                    timeout=10.0,
                )
                if resp.status_code != 200:
                    return default_condition

                soup = BeautifulSoup(resp.text, "html.parser")
                vorm_value = ""

                for li in soup.select("li"):
                    spans = li.find_all("span", recursive=False)
                    if len(spans) >= 2:
                        label_txt = re.sub(r"\s+", " ", spans[0].get_text(" ", strip=True)).strip().lower()
                        if label_txt == "vorm":
                            vorm_value = re.sub(r"\s+", " ", spans[1].get_text(" ", strip=True)).strip()
                            break

                if not vorm_value:
                    for label_span in soup.find_all("span"):
                        lbl = re.sub(r"\s+", " ", label_span.get_text(" ", strip=True)).strip().lower()
                        if lbl == "vorm" and label_span.find_next_sibling("span"):
                            vorm_value = re.sub(
                                r"\s+",
                                " ",
                                label_span.find_next_sibling("span").get_text(" ", strip=True),
                            ).strip()
                            break

                low_vorm = vorm_value.lower()
                if low_vorm == "kasutatud raamat":
                    return "Kasutatud raamat"
                if low_vorm == "e-raamat":
                    return "E-raamat"
                if low_vorm == "karp":
                    return "Uus (karp)"

                return default_condition

            except (httpx.RemoteProtocolError, httpx.ReadError, httpx.ConnectError) as e:
                if attempt == max_attempts:
                    print(f"Viga Rahva Raamatu seisukorra parsimisel ({url}): {repr(e)}")
                    return default_condition

            except Exception as e:
                print(f"Viga Rahva Raamatu seisukorra parsimisel ({url}): {repr(e)}")
                return default_condition

    return default_condition


async def scrape_rahvaraamat(client: httpx.AsyncClient, query: str) -> List[dict]:
    """Parsib Rahva Raamatu (web.rahvaraamat.ee/product/search) JSON-API tulemused."""
    results: List[dict] = []
    q_clean = query.strip()
    if not q_clean:
        return []

    try:
        resp = await client.get(
            "https://web.rahvaraamat.ee/product/search",
            params={
                "name": q_clean,
                "locale": "et",
                "per-page": 25,
            },
            headers={
                **HEADERS,
                "Accept": "application/json, text/plain, */*",
                "Accept-Language": "et",
                "Origin": "https://rahvaraamat.ee",
                "Referer": "https://rahvaraamat.ee/et/search",
            },
            timeout=12.0,
        )
        if resp.status_code != 200:
            return []

        products = resp.json()
        if not isinstance(products, list):
            return []

        seen_links = set()

        for prod in products:
            if not isinstance(prod, dict):
                continue

            avail_obj = prod.get("availabilityType") or {}
            avail_code = str(avail_obj.get("code") or "").strip().upper()
            stock_count = prod.get("stock_count")
            if avail_code == "TEMPORARILY_OUT_OF_STOCK" or (
                avail_code and avail_code != "AVAILABLE" and (not stock_count or stock_count <= 0)
            ):
                continue

            title = str(prod.get("name") or "").strip()
            if not title:
                continue

            authors_raw = prod.get("authors") or []
            author_names = [
                str(a.get("name") or "").strip()
                for a in authors_raw
                if isinstance(a, dict) and str(a.get("name") or "").strip()
            ]
            author = ", ".join(author_names) if author_names else "Teadmata autor"

            year = extract_year(str(prod.get("year") or ""))

            price_obj = prod.get("price") or {}
            raw_price = None
            if isinstance(price_obj, dict):
                raw_price = (
                    price_obj.get("price")
                    or price_obj.get("retailUserPrice")
                    or price_obj.get("originalPrice")
                )
            else:
                raw_price = price_obj

            price_val = parse_price(str(raw_price)) if raw_price is not None else None
            if price_val is None or price_val <= 0:
                continue

            slug = str(prod.get("slug") or "").strip()
            prod_id = prod.get("id")
            cat_path = str(prod.get("categoryPath") or "").strip()
            segs = [
                _slugify_rr_segment(seg)
                for seg in cat_path.split("/")
                if _slugify_rr_segment(seg)
            ]

            desc_parts = [
                str(prod.get("description") or "").strip(),
                str(prod.get("meta_description") or "").strip(),
                str(prod.get("categoryPath") or "").strip(),
            ]
            description = " ".join(p for p in desc_parts if p)

            if segs and slug and prod_id:
                link = f"https://rahvaraamat.ee/et/{'/'.join(segs)}/{slug}/{prod_id}"
            elif slug and prod_id:
                link = f"https://rahvaraamat.ee/et/raamatud/{slug}/{prod_id}"
            elif slug:
                link = f"https://rahvaraamat.ee/et/raamatud/{slug}"
            else:
                link = f"https://rahvaraamat.ee/et/search?q={q_clean}"

            if link in seen_links:
                continue
            seen_links.add(link)

            img_url = str(prod.get("thumb_file_url") or "").strip()

            delivery_obj = prod.get("deliveryTimeType") or {}
            delivery_name = str(delivery_obj.get("name") or "").strip()
            if isinstance(stock_count, (int, float)) and stock_count > 0:
                availability = f"Laos ({int(stock_count)} tk)"
            elif delivery_name:
                availability = f"Tellitav ({delivery_name})"
            else:
                availability = "Laos / tellitav"

            results.append(
                {
                    "store": "Rahvaraamat.ee",
                    "author": author,
                    "title": title,
                    "year": year,
                    "price": price_val,
                    "condition": "Uus",
                    "availability": availability,
                    "link": link,
                    "image_url": img_url,
                    "description": description,
                }
            )

            if len(results) >= 100:
                break

        if results:
            sem = asyncio.Semaphore(4)
            fetched_conditions = await asyncio.gather(
                *[_fetch_rahvaraamat_condition(client, item["link"], sem) for item in results]
            )
            for item, cond in zip(results, fetched_conditions):
                item["condition"] = cond

    except Exception as e:
        print(f"Viga Rahva Raamatu API päringul: {repr(e)}")
    return results


def extract_author_key(text: str) -> str:
    """Loob autorile ühtlustatud võtme."""
    raw = text.strip().lower()
    if not raw or raw == "teadmata autor":
        return "teadmata"

    if "," in raw:
        parts = [p.strip() for p in raw.split(",") if p.strip()]
        if len(parts) >= 2 and len(parts[0].split()) == 1:
            surname = re.sub(r"[^\w]", "", parts[0])
            first_names = parts[1].split()
            initial = re.sub(r"[^\w]", "", first_names[0])[0] if first_names else ""
            return f"{surname}_{initial}"

    tokens = [re.sub(r"[^\w]", "", t) for t in raw.split()]
    tokens = [t for t in tokens if t]

    if len(tokens) == 1:
        return tokens[0]

    surname = tokens[-1]
    initial = tokens[0][0]
    return f"{surname}_{initial}"


def normalize_title_core(text: str) -> str:
    """Puhastab pealkirja võrdlemiseks."""
    raw = text.strip().lower()

    for sep in [":", " - ", " – "]:
        if sep in raw:
            main_part = raw.split(sep, 1)[0].strip()
            if len(main_part) >= 4:
                raw = main_part
                break

    raw = re.sub(r"\([^)]*\)", " ", raw)
    cleaned = re.sub(r"[^\w\s]", " ", raw)
    words = cleaned.split()

    normalized_words = []
    skip_words = {"osa", "köide", "kd", "trükk", "raamat"}

    for w in words:
        if w in skip_words:
            continue
        if w in ROMAN_MAP:
            normalized_words.append(ROMAN_MAP[w])
        else:
            normalized_words.append(w)

    return " ".join(normalized_words)


def group_and_sort_books(raw_results: List[dict], query: str = "") -> List[dict]:
    """
    Grupeerib sama autori ja pealkirjaga raamatud suureks kaardiks ning jagab
    selle sees pakkumised ilmumisaasta järgi eraldi trükkideks (vanemad eespool).
    """
    groups: Dict[str, dict] = {}

    for item in raw_results:
        author_key = extract_author_key(item["author"])
        title_key = normalize_title_core(item["title"])
        group_key = f"{author_key}||{title_key}"

        item_year: Optional[int] = item.get("year")
        year_key = item_year if item_year is not None else 999999

        offer = {
            "store": item.get("store") or "Vanaraamat.ee",
            "year": item_year,
            "price": item["price"],
            "condition": item["condition"],
            "availability": item["availability"],
            "link": item["link"],
            "image_url": item.get("image_url") or "",
        }

        clean_author = item["author"].strip()
        clean_title = item["title"].strip()

        if group_key not in groups:
            groups[group_key] = {
                "author": clean_author,
                "title": clean_title,
                "year": item_year,
                "image_url": item.get("image_url") or "",
                "offers": [],
                "_editions_map": {},
            }
        else:
            if (
                groups[group_key]["author"].lower() == "teadmata autor"
                and clean_author.lower() != "teadmata autor"
            ) or (
                "." in groups[group_key]["author"]
                and "." not in clean_author
                and len(clean_author) > len(groups[group_key]["author"])
            ):
                groups[group_key]["author"] = clean_author

            if not groups[group_key]["image_url"] and item.get("image_url"):
                groups[group_key]["image_url"] = item["image_url"]

        existing_all_links = {o["link"] for o in groups[group_key]["offers"]}
        if offer["link"] not in existing_all_links:
            groups[group_key]["offers"].append(offer)

        ed_map: Dict[int, dict] = groups[group_key]["_editions_map"]
        if year_key not in ed_map:
            ed_map[year_key] = {
                "year": item_year,
                "image_url": item.get("image_url") or "",
                "offers": [],
            }
        elif not ed_map[year_key]["image_url"] and item.get("image_url"):
            ed_map[year_key]["image_url"] = item["image_url"]

        existing_ed_links = {o["link"] for o in ed_map[year_key]["offers"]}
        if offer["link"] not in existing_ed_links:
            ed_map[year_key]["offers"].append(offer)

    grouped_list = list(groups.values())

    for group in grouped_list:
        ed_map = group.pop("_editions_map")
        sorted_year_keys = sorted(ed_map.keys())

        group["offers"].sort(
            key=lambda x: (
                x["price"] if isinstance(x.get("price"), (int, float)) else float("inf"),
                x.get("store") or "",
            )
        )

        fallback_img = group.get("image_url") or ""
        if not fallback_img:
            for yk in sorted_year_keys:
                if ed_map[yk]["image_url"]:
                    fallback_img = ed_map[yk]["image_url"]
                    break

        editions_list = []
        for yk in sorted_year_keys:
            ed = ed_map[yk]
            ed["offers"].sort(
                key=lambda x: (
                    x["price"] if isinstance(x.get("price"), (int, float)) else float("inf"),
                    x.get("store") or "",
                )
            )
            if not ed["image_url"]:
                ed["image_url"] = fallback_img
            editions_list.append(
                {
                    "year": ed["year"],
                    "image_url": ed["image_url"],
                    "offers": ed["offers"],
                }
            )

        group["editions"] = editions_list
        if editions_list:
            first_known_year = next(
                (e["year"] for e in editions_list if e["year"] is not None), None
            )
            group["year"] = first_known_year
            group["image_url"] = editions_list[0]["image_url"] or fallback_img

    query_terms = [t for t in re.sub(r"[^\w\s]", " ", query.lower()).split() if t]

    def sort_priority(group: dict) -> tuple:
        author_lower = group["author"].lower()
        author_match = (
            0
            if query_terms and any(term in author_lower for term in query_terms)
            else 1
        )
        return (
            author_match,
            estonian_sort_key(group["author"]),
            estonian_sort_key(group["title"]),
        )

    grouped_list.sort(key=sort_priority)

    return grouped_list


def _extract_query_terms(query: str) -> List[str]:
    """Eraldab päringust unikaalsed väiketähelised otsingusõnad."""
    cleaned = re.sub(r"[^\w\s-]", " ", (query or "").lower())
    terms: List[str] = []
    for tok in re.split(r"[\s-]+", cleaned):
        t = tok.strip("_")
        if t and t not in terms:
            terms.append(t)
    return terms


def _term_matches_text(term: str, text_lower: str) -> bool:
    """Kontrollib, kas `term` esineb `text_lower` sees eraldi sõnana või mõne sõna algusosana."""
    if not term or not text_lower:
        return False
    pattern = rf"(?<![^\W_]){re.escape(term)}"
    if re.search(pattern, text_lower) is not None:
        return True
    for m in re.finditer(re.escape(term), text_lower):
        start = m.start()
        if start == 0 or not text_lower[start - 1].isalpha():
            return True
    return False


def filter_matching_results(raw_results: List[dict], query: str) -> List[dict]:
    """Jätab alles vaid kirjed, kus iga otsingusõna sisaldub vähemalt ühes tootekaardi osas."""
    terms = _extract_query_terms(query)
    if not terms:
        return raw_results

    filtered: List[dict] = []
    for item in raw_results:
        searchable_parts = [
            str(item.get("title") or ""),
            str(item.get("author") or ""),
            str(item.get("condition") or ""),
            str(item.get("availability") or ""),
            str(item.get("description") or ""),
            str(item.get("raw_text") or ""),
            str(item.get("year") or ""),
            str(item.get("link") or ""),
        ]
        combined_text = " ".join(part.lower() for part in searchable_parts if part and part.strip())
        if not combined_text:
            continue

        if all(_term_matches_text(term, combined_text) for term in terms):
            filtered.append(item)

    return filtered


async def _execute_bookstore_search(query: str, stores: Optional[str] = None) -> dict:
    requested = {
        s.strip().lower() for s in (stores or "").split(",") if s.strip()
    }

    async with httpx.AsyncClient(follow_redirects=True, timeout=12.0) as client:
        all_tasks: List[Tuple[str, Callable[[], Awaitable[List[dict]]]]] = [
            ("Vanaraamat.ee", lambda: scrape_vanaraamat(client, query)),
            ("Antikvariaat.eu", lambda: scrape_antikvariaat(client, query)),
            ("Vaimuvara.ee", lambda: scrape_vaimuvara(client, query)),
            ("Raamaturinglus.ee", lambda: scrape_raamaturinglus(client, query)),
            ("Kasutatudraamat.ee", lambda: scrape_kasutatudraamat(client, query)),
            ("Raamaturead.ee", lambda: scrape_raamaturead(client, query)),
            ("Raamatukoi.ee", lambda: scrape_raamatukoi(client, query)),
            ("Rahvaraamat.ee", lambda: scrape_rahvaraamat(client, query)),
        ]

        if requested:
            store_tasks = [
                (name, fn)
                for name, fn in all_tasks
                if name.lower() in requested or name.split(".")[0].lower() in requested
            ]
        else:
            store_tasks = all_tasks

        raw_results, errors = await _run_store_tasks(store_tasks, per_store_timeout=STORE_TASK_TIMEOUT_SECONDS)

    matched_results = filter_matching_results(raw_results, query)
    grouped_results = group_and_sort_books(matched_results, query)

    return {
        "query": query,
        "count": len(grouped_results),
        "raw_count": len(raw_results),
        "results": grouped_results,
        "partial": bool(errors),
        "errors": errors,
    }


async def _run_search_with_timeout(query: str, stores: Optional[str] = None) -> dict:
    return await asyncio.wait_for(
        _execute_bookstore_search(query=query, stores=stores),
        timeout=max(SEARCH_TIMEOUT_SECONDS, 35.0),
    )


@app.get("/health")
async def health():
    return {"status": "ok"}


@app.get("/api/search")
async def api_search(
    response: Response,
    q: str = Query(..., min_length=1),
    stores: Optional[str] = Query(default=None),
    refresh: bool = Query(default=False),
):
    cache_key = _normalize_cache_key(q, stores)

    if not refresh:
        cached = await _cache_get(cache_key)
        if cached is not None:
            response.headers["X-Cache"] = "HIT"
            return cached

    try:
        payload = await _run_search_with_timeout(q, stores)
        if not payload.get("partial"):
            await _cache_set(cache_key, payload)
        response.headers["X-Cache"] = "MISS"
        return payload
    except asyncio.TimeoutError:
        response.headers["X-Cache"] = "TIMEOUT"
        return {
            "query": q,
            "count": 0,
            "results": [],
            "partial": True,
            "error": "Otsing ületas ajapiirangu; proovi täpsemat märksõna või korda veidi hiljem.",
        }


app.mount("/", StaticFiles(directory="static", html=True), name="static")
