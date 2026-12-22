"""Интеграция Erli.pl: загрузка и разбор заказов, синк по расписанию. Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    ERLI_ACCOUNTS,
    ERLI_API_URL,
    ERLI_SINCE,
    _add_workdays,
    _clean_product_display,
    _detect_product_type,
    _http_session,
    _iso_to_local_date,
    _save_order,
    _upsert_customer,
    _utc_to_warsaw,
    aiohttp,
    datetime,
    get_db_pool,
    json,
    timedelta,
    traceback,
)

router = APIRouter()

# ============================================================
# === ИНТЕГРАЦИЯ: Erli.pl (маркетплейс) ===
# ============================================================
# Документация: https://erli.pl/svc/shop-api/doc/
#
# Отличия от Allegro, важные для нас:
#   * авторизация — один статичный ключ (Authorization: Bearer),
#     он НЕ ротируется, поэтому копия не может сломать доступ проду;
#   * все деньги приходят целыми числами в ГРОШАХ — делим на 100;
#   * у заказа два статуса: status (оплата) и sellerStatus (что с ним
#     делает продавец) — сводим их в один наш;
#   * данные для фактуры (NIP, название фирмы) лежат в user.invoiceAddress
#     сразу, отдельно выковыривать ничего не нужно;
#   * e-mail покупателя — прокси-адрес вида xxx@mail.erli.pl, он
#     появляется чуть позже создания заказа, так что может быть пустым.

# status (оплата) → наш статус
ERLI_STATUS_MAP = {
    "pending":   "pending_payment",
    "purchased": "payment_accepted",
    "cancelled": "cancelled",
    "returned":  "refunded",
}

# sellerStatus (что делает продавец) → наш статус.
# Применяется поверх ERLI_STATUS_MAP, но НИКОГДА не перебивает
# отменённый/возвращённый заказ — иначе отмена потеряется.
ERLI_SELLER_STATUS_MAP = {
    "created":            "",
    "readyToProcess":     "processing",
    "inProgress":         "processing",
    "sent":               "shipped",
    "readyToPickup":      "shipped",
    "received":           "delivered",
    "returned":           "refunded",
    "returningToSender":  "return_requested",
    "canceled":           "cancelled",
    "unknown":            "",
}

# deliveryTracking.status → наш статус (самый свежий факт о посылке)
ERLI_TRACKING_MAP = {
    "preparing":            "processing",
    "readyToSend":          "processing",
    "waitingForCourier":    "processing",
    "sent":                 "shipped",
    "readyToPickup":        "shipped",
    "delivered":            "delivered",
    "returned":             "refunded",
    "canceled":             "cancelled",
    "pickupTimeExpired":    "return_requested",
    "deliveryUnsuccessful": "return_requested",
    "redirected":           "shipped",
}


def _erli_headers(account: dict) -> dict:
    return {
        "Authorization": f"Bearer {account['key']}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-ERLI-MARKET": account.get("market", "pl"),
        "User-Agent": "EkomatDashboard/1.0 (+https://ekomat.bd-subbota.info)",
    }


def _erli_money(value) -> float:
    """Erli отдаёт деньги целым числом в грошах: 137726 → 1377.26."""
    try:
        return round(int(value or 0) / 100.0, 2)
    except (TypeError, ValueError):
        try:
            return round(float(value or 0) / 100.0, 2)
        except (TypeError, ValueError):
            return 0.0


async def _erli_fetch_orders(session: aiohttp.ClientSession, account: dict,
                             after: str = None, limit: int = 200) -> list:
    """Страница заказов. Сортировка по updated ASC — так курсор всегда
    двигается вперёд и статусы изменённых заказов тоже приезжают."""
    pagination = {"sortField": "updated", "order": "ASC", "limit": limit}
    if after:
        pagination["after"] = after
    body = {"pagination": pagination}
    url = f"{ERLI_API_URL}/orders/_search"
    async with session.post(url, headers=_erli_headers(account), json=body, ssl=True) as resp:
        if resp.status == 429:
            raise Exception("Erli API rate limit (429) — слишком много запросов")
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"Erli API error {resp.status}: {text[:300]}")
        data = await resp.json()
    if isinstance(data, dict):
        data = data.get("items") or data.get("orders") or []
    return data or []


def _erli_parse_dt(value):
    if not value:
        return None
    try:
        return _utc_to_warsaw(datetime.fromisoformat(str(value).replace("Z", "+00:00")))  # по Варшаве
    except Exception:
        return None


# Сроки доставки по методам Erli: {typeId: (min, max, unit)}. Берём из
# /delivery/priceListsDetails раз в синк. В заказе готовой даты нет —
# Erli показывает «Szacowany termin doręczenia» = оплата + czas wysyłki
# товара (рабочие дни) + срок доставки метода.
ERLI_DELIVERY_TIMES = {}


async def _erli_load_delivery_times(session, account):
    try:
        url = f"{ERLI_API_URL}/delivery/priceListsDetails"
        async with session.get(url, headers=_erli_headers(account), ssl=True) as resp:
            if resp.status != 200:
                print(f"[erli] priceListsDetails {resp.status}")
                return
            data = await resp.json()
        lists = data if isinstance(data, list) else (data.get("items") or data.get("priceLists") or [])
        cnt = 0
        for pl in lists:
            for pr in pl.get("prices") or []:
                dm = pr.get("deliveryMethod") or {}
                dt = dm.get("deliveryTime") or {}
                if dm.get("id") and dt:
                    ERLI_DELIVERY_TIMES[dm["id"]] = (
                        int(dt.get("minPeriod") or 0), int(dt.get("maxPeriod") or dt.get("minPeriod") or 0),
                        dt.get("unit") or "days")
                    cnt += 1
        print(f"[erli] сроки доставки: {cnt} методов")
    except Exception as e:
        print(f"[erli] priceListsDetails не прочитал: {e}")


def _erli_delivery_eta(o: dict):
    delivery = o.get("delivery") or {}
    start = _iso_to_local_date(o.get("purchasedAt") or o.get("created"))
    if not start:
        return None, None
    disp = 0
    for li in o.get("items") or []:
        dt = li.get("dispatchTime") or {}
        per = int(dt.get("period") or 0)
        unit = dt.get("unit") or "day"
        days = per if unit == "day" else (0 if unit == "hour" else per * 21)
        disp = max(disp, days)
    mn, mx, unit = ERLI_DELIVERY_TIMES.get(delivery.get("typeId") or "", (1, 2, "days"))
    if unit == "hours":
        mn, mx = (1 if mn else 0), max(1, round(mx / 24))
    ship = _add_workdays(start, disp)
    return _add_workdays(ship, mn), _add_workdays(ship, mx)


def _parse_erli_order(o: dict, seller_name: str = "erli") -> dict:
    """Erli Order → наш единый формат заказа."""
    user = o.get("user") or {}
    ship = user.get("deliveryAddress") or {}
    inv = user.get("invoiceAddress") or {}
    delivery = o.get("delivery") or {}
    tracking = o.get("deliveryTracking") or {}

    # --- Имя покупателя: сначала данные для фактуры (тот, кто платит),
    #     потом адрес доставки.
    name = ""
    if inv.get("companyName"):
        name = inv["companyName"].strip()
    if not name and (inv.get("firstName") or inv.get("lastName")):
        name = f"{inv.get('firstName', '')} {inv.get('lastName', '')}".strip()
    if not name and ship.get("companyName"):
        name = ship["companyName"].strip()
    if not name:
        name = f"{ship.get('firstName', '')} {ship.get('lastName', '')}".strip()

    # --- Позиции
    items = []
    for li in o.get("items") or []:
        full_name = li.get("name", "") or ""
        sku = li.get("sku") or li.get("ean") or str(li.get("externalId") or li.get("id") or "")
        items.append({
            "name": _clean_product_display(full_name) if full_name else sku,
            "full_name": full_name,
            "qty": int(li.get("quantity", 1) or 1),
            "price": str(_erli_money(li.get("unitPrice"))),
            "gross": True,  # Erli отдаёт цену брутто
            "sku": sku,
        })

    # --- Статус: оплата → продавец → трекинг. Отмену не перебиваем.
    status = ERLI_STATUS_MAP.get((o.get("status") or "").strip(), (o.get("status") or "").lower())
    if status not in ("cancelled", "refunded"):
        s2 = ERLI_SELLER_STATUS_MAP.get((o.get("sellerStatus") or "").strip(), "")
        if s2:
            status = s2
        s3 = ERLI_TRACKING_MAP.get((tracking.get("status") or "").strip(), "")
        if s3 and s3 not in ("processing",):
            status = s3
    if delivery.get("cancelled") and status not in ("cancelled", "refunded"):
        status = "cancelled"

    # --- Оплата. purchased при cod=true означает «наложенный платёж»,
    #     деньги ещё не получены — не выдаём это за оплаченный заказ.
    if delivery.get("cod"):
        payment_label = "Płatność przy odbiorze"
        if status == "payment_accepted":
            status = "processing"
    elif (o.get("status") or "") == "purchased":
        payment_label = "Opłacone (PayU)"
    else:
        payment_label = "Oczekiwanie na płatność"

    # --- Доставка
    shipping_method = delivery.get("name", "") or delivery.get("typeId", "") or ""
    pickup = delivery.get("pickupPlace") or {}
    if pickup.get("name") or pickup.get("heading"):
        point = (pickup.get("name") or pickup.get("heading") or "").strip()
        addr_bits = " ".join(x for x in [pickup.get("address"), pickup.get("city")] if x)
        shipping_method = f"{shipping_method} — {point} {addr_bits}".strip()

    # --- Комментарий покупателя + NIP
    comment = (o.get("comment") or "").strip()
    invoice_nip = (inv.get("nip") or "").strip()
    customer_comment = comment
    if invoice_nip:
        nip_label = f"NIP: {invoice_nip}"
        customer_comment = f"{comment}\n{nip_label}".strip() if comment else nip_label

    # --- Данные для фактуры одним блоком (задача «именная фактура»)
    inv_parts = []
    if inv.get("companyName"):
        inv_parts.append(inv["companyName"])
    elif inv.get("firstName") or inv.get("lastName"):
        inv_parts.append(f"{inv.get('firstName', '')} {inv.get('lastName', '')}".strip())
    if inv.get("address"):
        inv_parts.append(inv["address"])
    elif inv.get("street"):
        inv_parts.append(
            " ".join(x for x in [inv.get("street"), inv.get("buildingNumber"), inv.get("flatNumber")] if x)
        )
    if inv.get("zip") or inv.get("city"):
        inv_parts.append(f"{inv.get('zip', '')} {inv.get('city', '')}".strip())
    if invoice_nip:
        inv_parts.append(f"NIP: {invoice_nip}")
    invoice_data = "\n".join(inv_parts)

    # --- Тип документа. Erli отдаёт блок invoiceAddress только тогда, когда
    #     покупатель действительно попросил фактуру. Нет блока — нужен чек.
    #     Внутри блока type = company (есть NIP) или person (именная фактура).
    inv_kind = (inv.get("type") or "").strip().lower()
    if not inv:
        invoice_type = "receipt"
    elif inv_kind == "company" or invoice_nip:
        invoice_type = "company"
    else:
        invoice_type = "person"

    # --- Адрес доставки
    ship_addr = ship.get("address") or " ".join(
        x for x in [ship.get("street"), ship.get("buildingNumber"), ship.get("flatNumber")] if x
    )

    phone = (ship.get("phone") or "").strip()
    if phone and not phone.startswith("+") and len(phone) == 9:
        phone = "+48" + phone

    return {
        "external_id": str(o.get("id", "")),
        "status": status,
        "customer_name": name,
        "customer_email": (user.get("email") or "").strip(),
        "customer_phone": phone,
        "customer_city": ship.get("city", "") or "",
        "customer_zip": ship.get("zip", "") or "",
        "customer_address": (ship_addr or "").strip(),
        "total": _erli_money(o.get("totalPrice")),
        "currency": o.get("currency", "PLN") or "PLN",
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": payment_label,
        "shipping_method": shipping_method,
        "note": comment,
        "external_created": _erli_parse_dt(o.get("created")),
        "shipping_cost": _erli_money(delivery.get("price")),
        "delivery_from": _erli_delivery_eta(o)[0],
        "delivery_to": _erli_delivery_eta(o)[1],
        "seller_account": seller_name,
        "customer_comment": customer_comment,
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "utm_source": "erli",
        "utm_medium": "marketplace",
        "utm_campaign": "",
        "utm_content": "",
        "utm_term": "",
        "traffic_source_type": "marketplace",
        "device_type": "",
        "invoice_data": invoice_data,
        "invoice_type": invoice_type,
    }


async def _sync_erli_account(account: dict, full=False):
    """Синк одного магазина Erli."""
    name = account["name"]
    source = "erli"
    pool = await get_db_pool()

    # Инкрементальный проход: берём всё, что изменилось с прошлого
    # удачного синка минус трое суток запаса. Сортировка по updated,
    # поэтому так приезжают и смены статусов у старых заказов.
    after = None
    if not full:
        async with pool.acquire() as conn:
            last_ok = await conn.fetchval(
                "SELECT MAX(finished_at) FROM sync_log WHERE source=$1 AND status='ok'",
                f"erli:{name}"
            )
        if last_ok:
            after = (last_ok - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if not after:
        print(f"[sync-erli:{name}] FULL resync — забираем все заказы с начала")

    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id",
            f"erli:{name}"
        )

    new_count = 0
    upd_count = 0
    skip_count = 0
    pages = 0

    try:
        async with _http_session() as session:
            await _erli_load_delivery_times(session, account)
            cursor = after
            while True:
                orders = await _erli_fetch_orders(session, account, after=cursor, limit=200)
                if not orders:
                    break
                pages += 1
                if pages == 1:
                    print(f"[sync-erli:{name}] страница 1: {len(orders)} заказов, after={cursor}")

                async with pool.acquire() as conn:
                    for o in orders:
                        try:
                            parsed = _parse_erli_order(o, seller_name=name)
                            if not parsed["external_id"]:
                                skip_count += 1
                                continue
                            if ERLI_SINCE and parsed.get("external_created") and \
                                    parsed["external_created"] < ERLI_SINCE:
                                skip_count += 1
                                continue
                            result = await _save_order(conn, source, parsed)
                            if result == "new":
                                new_count += 1
                                await _upsert_customer(
                                    conn, source,
                                    parsed["customer_name"], parsed["customer_email"],
                                    parsed["customer_phone"], parsed["customer_city"],
                                    parsed["total"], parsed["external_created"]
                                )
                            else:
                                upd_count += 1
                        except Exception as e_order:
                            skip_count += 1
                            print(f"[sync-erli:{name}] SKIP заказ {o.get('id', '?')}: {e_order}")

                # Курсор берём у последнего заказа страницы. Формат
                # "timestamp;id" гарантирует, что заказы с одинаковым
                # временем не потеряются.
                next_cursor = orders[-1].get("cursor")
                if not next_cursor:
                    upd = orders[-1].get("updated")
                    next_cursor = upd if upd else None
                if not next_cursor or next_cursor == cursor:
                    break
                cursor = next_cursor
                if len(orders) < 200:
                    break
                if pages >= 200:  # предохранитель от бесконечного цикла
                    print(f"[sync-erli:{name}] стоп: 200 страниц, что-то не так с курсором")
                    break

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        print(f"[sync-erli:{name}] готово: +{new_count} новых, ~{upd_count} обновлено, "
              f"пропущено={skip_count}, страниц={pages}")

    except Exception as e:
        print(f"[sync-erli:{name}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )


async def sync_erli(full=False):
    """Синк всех настроенных магазинов Erli."""
    if not ERLI_ACCOUNTS:
        return
    for account in ERLI_ACCOUNTS:
        try:
            await _sync_erli_account(account, full=full)
        except Exception as e:
            print(f"[sync-erli:{account['name']}] FATAL: {e}")
            traceback.print_exc()
