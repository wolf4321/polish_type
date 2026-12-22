"""Общие функции заказов: сохранение заказа и клиента, телефоны, время, тип товара, группы оплаты. Вынесено из main.py без изменений; main реэкспортирует имена."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    TZ,
    catalog,
    datetime,
    re,
    timedelta,
    timezone,
)

router = APIRouter()

async def _catalog_after_save(conn, source: str, ext_id: str):
    """Подставить названия/вес из каталога по кодам позиций. Ошибка тут не должна ломать синк."""
    try:
        await catalog.apply_catalog_to_order(conn, source, ext_id)
    except Exception as e:
        print(f"[catalog] apply failed for {source}/{ext_id}: {e}")


async def _save_delivery_eta(conn, source, ext_id, order_data):
    """Прогноз доставки (Allegro/Erli). Пишем только если площадка его отдала."""
    if "delivery_from" not in order_data and "delivery_to" not in order_data:
        return
    d_from, d_to = order_data.get("delivery_from"), order_data.get("delivery_to")
    if not d_from and not d_to:
        return
    try:
        await conn.execute(
            "UPDATE orders SET delivery_from=$1, delivery_to=$2 WHERE source=$3 AND external_id=$4",
            d_from or d_to, d_to or d_from, source, ext_id)
    except Exception as e:
        print(f"[delivery_eta] {source}:{ext_id}: {e}")


def _utc_to_warsaw(dt):
    """Время заказа храним по Варшаве (как у ручных и PrestaShop). dt без зоны считаем UTC."""
    if dt is None:
        return None
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(TZ).replace(tzinfo=None)


def _iso_to_local_date(v):
    """ISO-строка с площадки → дата по польскому времени."""
    if not v:
        return None
    try:
        dt = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(TZ)
        return dt.date()
    except Exception:
        return None


def _add_workdays(d, n):
    """+n рабочих дней (пн–пт), праздники не учитываем."""
    n = int(n or 0)
    while n > 0:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d



# ===== Телефон в одном формате =====
# Всегда с кодом страны, без пробелов: польские +48600185657, иностранные +491701234567.
# Номер из 9 цифр без кода считаем польским.
# Несколько номеров в поле — через запятую. Нераспознанное оставляем как есть.
_PH_TOKEN = re.compile(r"\+?\d[\d\s\-./]{5,}\d")


def _norm_one_phone(raw: str, plus: bool) -> list:
    d = re.sub(r"\D", "", raw)
    if d.startswith("00"):
        d, plus = d[2:], True
    if not d:
        return []
    if len(d) == 18:                      # два польских номера подряд
        return ["+48" + d[:9], "+48" + d[9:]]
    if len(d) == 22 and d.startswith("48") and d[11:13] == "48":
        return ["+" + d[:11], "+" + d[11:]]
    if len(d) == 11 and d.startswith("48"):
        return ["+" + d]
    if len(d) == 10 and d.startswith("0") and not plus:
        return ["+48" + d[1:]]
    if len(d) == 9 and not plus:
        return ["+48" + d]
    if plus or len(d) > 9:
        return ["+" + d]
    return [d]


def normalize_phone(value) -> str:
    s = str(value or "").strip()
    if not s:
        return ""
    s2 = re.sub(r"\((\+?\d{1,4})\)", r"\1", s)          # (+48) 600… / (48)600…
    out = []
    for m in _PH_TOKEN.finditer(s2):
        tok = m.group(0)
        # «600 185 657 / 515 431 421» и «600185657/515431421» — разные номера
        parts = re.split(r"\s*/\s*", tok) if re.search(r"\d{6,}\s*/\s*\+?\d{6,}", tok) else [tok]
        for part in parts:
            for n in _norm_one_phone(part, part.strip().startswith("+")):
                if n not in out:
                    out.append(n)
    if not out:
        return s[:50]
    return ", ".join(out)[:50]


async def _log_status_change(conn, source, ext_id, old, new, is_new=False):
    """История статусов: пишет строку при появлении заказа и при каждой смене статуса из магазина/маркетплейса.
    Отдельная таблица; любая ошибка тут не мешает синку."""
    try:
        if is_new or (old or "") != (new or ""):
            await conn.execute(
                "INSERT INTO order_status_history (source, external_id, old_status, new_status, via) VALUES ($1,$2,$3,$4,'sync')",
                source, str(ext_id), None if is_new else (old or ""), new or "")
    except Exception as e:
        print(f"[status-history] {source}/{ext_id}: {e}")


async def _save_order(conn, source: str, order_data: dict):
    """Сохранить/обновить заказ в unified таблице orders."""
    ext_id = str(order_data["external_id"])

    if "customer_phone" in order_data:
        order_data["customer_phone"] = normalize_phone(order_data.get("customer_phone"))
    _prev = await conn.fetchrow(
        "SELECT id, status FROM orders WHERE source=$1 AND external_id=$2",
        source, ext_id
    )
    existing = _prev["id"] if _prev else None
    await _log_status_change(conn, source, ext_id, _prev["status"] if _prev else None,
                             order_data.get("status", ""), is_new=not _prev)

    if existing:
        await conn.execute("""
            UPDATE orders SET
                status=$1, customer_name=$2, customer_email=$3, customer_phone=$4,
                customer_city=$5, customer_zip=$6, customer_address=$7,
                total=$8, currency=$9, items_count=$10, items_json=$11,
                payment_method=$12, shipping_method=$13, note=$14,
                external_created=COALESCE(external_created, $15), shipping_cost=$18,
                seller_account=$19,
                customer_comment=CASE WHEN customer_comment IS NOT NULL AND customer_comment != '' THEN customer_comment ELSE $20 END,
                invoice_nip=$21,
                product_type=$22,
                utm_source=CASE WHEN $23 != '' THEN $23 ELSE utm_source END,
                utm_medium=CASE WHEN $24 != '' THEN $24 ELSE utm_medium END,
                utm_campaign=CASE WHEN $25 != '' THEN $25 ELSE utm_campaign END,
                utm_content=CASE WHEN $26 != '' THEN $26 ELSE utm_content END,
                utm_term=CASE WHEN $27 != '' THEN $27 ELSE utm_term END,
                traffic_source_type=CASE WHEN $28 != '' THEN $28 ELSE traffic_source_type END,
                device_type=CASE WHEN $29 != '' THEN $29 ELSE device_type END,
                invoice_data=CASE WHEN $30 != '' THEN $30 ELSE invoice_data END,
                invoice_type=CASE WHEN $31 != '' THEN $31 ELSE invoice_type END,
                updated_at=NOW()
            WHERE source=$16 AND external_id=$17
        """,
            order_data.get("status", ""),
            order_data.get("customer_name", ""),
            order_data.get("customer_email", ""),
            order_data.get("customer_phone", ""),
            order_data.get("customer_city", ""),
            order_data.get("customer_zip", ""),
            order_data.get("customer_address", ""),
            float(order_data.get("total", 0)),
            order_data.get("currency", "PLN"),
            int(order_data.get("items_count", 0)),
            order_data.get("items_json", "[]"),
            order_data.get("payment_method", ""),
            order_data.get("shipping_method", ""),
            order_data.get("note", ""),
            order_data.get("external_created"),
            source, ext_id,
            float(order_data.get("shipping_cost", 0)),
            order_data.get("seller_account", ""),
            order_data.get("customer_comment", ""),
            order_data.get("invoice_nip", ""),
            order_data.get("product_type", ""),
            order_data.get("utm_source", ""),
            order_data.get("utm_medium", ""),
            order_data.get("utm_campaign", ""),
            order_data.get("utm_content", ""),
            order_data.get("utm_term", ""),
            order_data.get("traffic_source_type", ""),
            order_data.get("device_type", ""),
            order_data.get("invoice_data", ""),
            order_data.get("invoice_type", ""),
        )
        await _save_delivery_eta(conn, source, ext_id, order_data)
        await _catalog_after_save(conn, source, ext_id)
        return "updated"
    else:
        await conn.execute("""
            INSERT INTO orders (
                external_id, source, status, customer_name, customer_email,
                customer_phone, customer_city, customer_zip, customer_address,
                total, currency, items_count, items_json,
                payment_method, shipping_method, note, external_created,
                shipping_cost, seller_account, customer_comment, invoice_nip,
                product_type, utm_source, utm_medium, utm_campaign,
                utm_content, utm_term, traffic_source_type, device_type,
                invoice_data, invoice_type
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31)
        """,
            ext_id, source,
            order_data.get("status", ""),
            order_data.get("customer_name", ""),
            order_data.get("customer_email", ""),
            order_data.get("customer_phone", ""),
            order_data.get("customer_city", ""),
            order_data.get("customer_zip", ""),
            order_data.get("customer_address", ""),
            float(order_data.get("total", 0)),
            order_data.get("currency", "PLN"),
            int(order_data.get("items_count", 0)),
            order_data.get("items_json", "[]"),
            order_data.get("payment_method", ""),
            order_data.get("shipping_method", ""),
            order_data.get("note", ""),
            order_data.get("external_created"),
            float(order_data.get("shipping_cost", 0)),
            order_data.get("seller_account", ""),
            order_data.get("customer_comment", ""),
            order_data.get("invoice_nip", ""),
            order_data.get("product_type", ""),
            order_data.get("utm_source", ""),
            order_data.get("utm_medium", ""),
            order_data.get("utm_campaign", ""),
            order_data.get("utm_content", ""),
            order_data.get("utm_term", ""),
            order_data.get("traffic_source_type", ""),
            order_data.get("device_type", ""),
            order_data.get("invoice_data", ""),
            order_data.get("invoice_type", ""),
        )
        await _save_delivery_eta(conn, source, ext_id, order_data)
        await _catalog_after_save(conn, source, ext_id)
        return "new"


async def _upsert_customer(conn, source: str, name: str, email: str, phone: str, city: str,
                            total: float, order_date):
    """Обновить/создать клиента. Матчим по email (приоритет) или phone."""
    match_field = None
    match_value = None
    if email:
        match_field = "email"
        match_value = email
    elif phone:
        match_field = "phone"
        match_value = phone
    else:
        return

    existing = await conn.fetchrow(
        f"SELECT id, orders_count, total_spent FROM customers WHERE {match_field}=$1",
        match_value
    )

    if existing:
        await conn.execute("""
            UPDATE customers SET
                name = COALESCE(NULLIF($1, ''), name),
                city = COALESCE(NULLIF($2, ''), city),
                orders_count = orders_count + 1,
                total_spent = total_spent + $3,
                last_order = $4,
                updated_at = NOW()
            WHERE id = $5
        """, name, city, total, order_date, existing["id"])
    else:
        await conn.execute("""
            INSERT INTO customers (name, email, phone, city, source, orders_count, total_spent, first_order, last_order)
            VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $7)
        """, name, email, phone, city, source, total, order_date)


import re as _re_nip


def _clean_product_display(name: str) -> str:
    """Strip leading product type keywords from display name.
    E.g. 'Poliwęglan komorowy 4,5x2,1 10mm' -> 'komorowy 4,5x2,1 10mm'
         'Szklarnia z poliwęglanu Mocna 3x6' -> 'Mocna 3x6'
         'EKO Szklarnia z poliwęglanu 3x8 4mm' -> '3x8 4mm'
    """
    if not name:
        return name
    import re
    # Remove leading type phrases (case-insensitive), including multi-word combos
    # "Szklarnia z poliwęglanu", "EKO Szklarnia z poliwęglanu", "Poliwęglan komorowy", etc.
    cleaned = re.sub(
        r'^(?:eko\s+)?(?:szklarni[ae]?\s+(?:z\s+poliw[eę]glanu?\s*)?|poliw[eę]glan\s+|cieplarni[ae]?\s+|теплица\s+|поликарбонат\s+)',
        '', name, flags=re.IGNORECASE
    )
    return cleaned.strip() or name


def _is_valid_nip(val: str) -> bool:
    """Check if a value looks like a real NIP/tax ID (must contain at least 5 digits)."""
    if not val:
        return False
    v = val.strip()
    if v.lower() in ("", "0", "-", "--", ".", "n/a", "brak", "none", "null"):
        return False
    # Must contain at least 5 digit characters
    digits = _re_nip.findall(r'\d', v)
    return len(digits) >= 5


def _detect_product_type(items: list) -> str:
    """Auto-detect product type from item names/SKUs.
    Each item is classified independently:
      - If item contains szklarnia keywords -> greenhouse (even if it also mentions poliweglan)
      - If item contains poliweglan keywords but NOT szklarnia -> standalone polycarbonate
    Then combine across all items in the order.
    Returns: 'Szklarnia', 'Poliwęglan' or ''.
    Клиент: «типов товара всего три» — Szklarnia, Poliwęglan и (только для
    ручных) Reklamacja. Заказ с теплицей = Szklarnia, всё остальное
    (листы, профили, ленты) = Poliwęglan.
    """
    has_szklarnia = False
    has_standalone_poliweglan = False
    szklarnia_kw = ("szklarnia", "szklarni", "теплиц", "cieplarni", "greenhouse", "tunel")
    poliweglan_kw = ("poliwęglan", "poliwegl", "поликарбонат", "polycarbonate", "komorow", "lity")
    szklarnia_sku_kw = ("szk", "lux", "eco", "eko")
    poliweglan_sku_kw = ("pc", "poly", "poliw")

    for item in items:
        name_lower = (item.get("full_name") or item.get("name") or "").lower()
        sku_lower = (item.get("sku") or "").lower()
        combined = name_lower + " " + sku_lower

        item_is_szklarnia = (
            any(kw in combined for kw in szklarnia_kw)
            or any(kw in sku_lower for kw in szklarnia_sku_kw)
        )
        item_is_poliweglan = (
            any(kw in combined for kw in poliweglan_kw)
            or any(kw in sku_lower for kw in poliweglan_sku_kw)
        )

        if item_is_szklarnia:
            # "Szklarnia z poliwęglanu" = greenhouse, not polycarbonate
            has_szklarnia = True
        elif item_is_poliweglan:
            # Standalone polycarbonate (no szklarnia keywords in this item)
            has_standalone_poliweglan = True

    if has_szklarnia:
        return "Szklarnia"
    if has_standalone_poliweglan or items:
        return "Poliwęglan"
    return ""


PRODUCT_TYPES = ("Szklarnia", "Poliwęglan", "Reklamacja")

# Группы оплаты для фильтра «Płatność» и для уведомлений бухгалтеру.
# Порядок важен: «opłacone» сильнее «proforma», если в тексте есть оба.
PAY_BUCKET_SQL = """(CASE
    WHEN payment_method ILIKE '%%opłacon%%' OR payment_method ILIKE '%%oplacon%%' OR payment_method ILIKE '%%opalcon%%' THEN 'paid'
    WHEN payment_method ILIKE '%%proform%%' THEN 'proforma'
    WHEN payment_method ILIKE '%%payu%%' OR payment_method ILIKE '%%przelewy24%%' OR payment_method ILIKE '%%blik%%'
         OR payment_method ILIKE '%%kartą%%' OR payment_method ILIKE '%%raty%%' OR payment_method ILIKE '%%paypo%%'
         OR payment_method ILIKE '%%przelew%%' OR payment_method ILIKE '%%paypal%%' THEN 'payu'
    WHEN payment_method ILIKE '%%odbior%%' OR payment_method ILIKE '%%gotówk%%' OR payment_method ILIKE '%%gotowk%%'
         OR payment_method ILIKE '%%cash on delivery%%' OR payment_method ILIKE '%%pobran%%' THEN 'cod'
    ELSE 'other' END)""".replace("%%", "%")
PAY_BUCKETS = ("cod", "proforma", "payu", "paid", "other")


def _manual_invoice(body: dict):
    """Фактура у ручного заказа: две галочки — именная или на фирму (+NIP)."""
    t = (body.get("invoice_type") or "").strip().lower()
    if t not in ("person", "company"):
        t = ""
    nip = re.sub(r"[^0-9A-Za-z]", "", str(body.get("invoice_nip") or ""))[:20] if t == "company" else ""
    data = str(body.get("invoice_data") or "").strip()[:1000] if t else ""
    if t == "company" and nip and "NIP" not in data:
        data = (data + "\nNIP: " + nip).strip()
    return t, nip, data


def _norm_product_type(v: str) -> str:
    """Привести любое написание типа к одному из трёх."""
    t = (v or "").strip().lower()
    if not t:
        return ""
    if any(k in t for k in ("reklam", "реклам")):
        return "Reklamacja"
    if any(k in t for k in ("szkl", "теплиц", "greenhouse", "cieplar")):
        return "Szklarnia"
    if any(k in t for k in ("poliw", "polik", "polyc", "поликарб", "akcesor", "аксесс", "profil", "taśm", "tasm")):
        return "Poliwęglan"
    return (v or "").strip()
