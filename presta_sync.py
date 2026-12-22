"""Интеграция PrestaShop (cieplarnia.pl; старый oteko): загрузка, разбор заказа, статусы, синк. Вынесено из main.py без изменений; main реэкспортирует имена."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    PRESTA_CIEP_KEY,
    PRESTA_CIEP_URL,
    PRESTA_OTEKO_KEY,
    PRESTA_OTEKO_URL,
    TZ,
    WOO_OTEKO_KEY,
    WOO_OTEKO_SECRET,
    _dbg,
    _detect_product_type,
    _http_session,
    _is_valid_nip,
    _save_order,
    _upsert_customer,
    aiohttp,
    datetime,
    get_db_pool,
    json,
    sync_woo_oteko,
    traceback,
)

router = APIRouter()

# ============================================================
# === ИНТЕГРАЦИИ: PrestaShop (oteko.pl + cieplarnia.pl) ===
# ============================================================

async def _presta_fetch_orders(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                page=0, limit=50, since_id=None):
    """Получить заказы из PrestaShop Webservice API."""
    url = f"{base_url}/api/orders"
    params = {
        "output_format": "JSON",
        "display": "full",
        "limit": f"{page * limit},{limit}",
        "sort": "[id_DESC]",
    }
    if since_id:
        params["filter[id]"] = f"[{since_id},999999999]"

    auth = aiohttp.BasicAuth(api_key, "")  # PrestaShop: key как логин, пустой пароль
    full_url = f"{url}?{'&'.join(f'{k}={v}' for k,v in params.items())}"
    print(f"[presta] GET {full_url} (key={api_key[:8]}...)")
    async with session.get(url, params=params, auth=auth, ssl=True) as resp:
        print(f"[presta] response status={resp.status}, url={resp.url}")
        if resp.status == 401:
            text = await resp.text()
            raise Exception(f"PrestaShop API 401 Unauthorized: {text[:300]}")
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"PrestaShop API error {resp.status}: {text[:300]}")
        data = await resp.json()
        return data.get("orders", [])


async def _presta_fetch_customer(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                  customer_id):
    """Получить данные клиента по ID."""
    if not customer_id:
        return {}
    url = f"{base_url}/api/customers/{customer_id}"
    params = {"output_format": "JSON"}
    auth = aiohttp.BasicAuth(api_key, "")
    try:
        async with session.get(url, params=params, auth=auth, ssl=True) as resp:
            if resp.status != 200:
                return {}
            data = await resp.json()
            return data.get("customer", {})
    except Exception:
        return {}


async def _presta_fetch_address(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                 address_id):
    """Получить адрес по ID."""
    if not address_id:
        return {}
    url = f"{base_url}/api/addresses/{address_id}"
    params = {"output_format": "JSON"}
    auth = aiohttp.BasicAuth(api_key, "")
    try:
        async with session.get(url, params=params, auth=auth, ssl=True) as resp:
            if resp.status != 200:
                return {}
            data = await resp.json()
            return data.get("address", {})
    except Exception:
        return {}


# Маппинг статусов PrestaShop (стандартные ID → текст)
PRESTA_STATUS_MAP = {
    "1": "awaiting_check",
    "2": "payment_accepted",
    "3": "processing",
    "4": "shipped",
    "5": "delivered",
    "6": "cancelled",
    "7": "refunded",
    "8": "payment_error",
    "9": "order_pending_paid",
    "10": "awaiting_bankwire",
    "11": "payment_received",
    "12": "order_pending_unpaid",
    "13": "awaiting_cod",
    "14": "awaiting_payment",
    "15": "partial_refund",
    "16": "partial_payment",
    "17": "authorized_transfer",
    "18": "awaiting_przelewy24",
    "19": "przelewy24_accepted",
    "20": "payu_started",
    "21": "payu_awaiting",
    "22": "payu_cancelled",
}

# ---- Все статусы на польском ----
STATUS_PL = {
    # WooCommerce / general
    "pending": "Oczekujące",
    "pending_payment": "Oczekiwanie na płatność",
    "processing": "W realizacji",
    "shipped": "Wysłane",
    "delivered": "Dostarczone",
    "completed": "Zrealizowane",
    "cancelled": "Anulowane",
    "return_requested": "Zgłoszony zwrot",
    "dispute": "Spór / reklamacja",
    "refunded": "Zwrot",
    "failed": "Nieudane",
    "on-hold": "Wstrzymane",
    "on_hold": "Wstrzymane",
    "trash": "Usunięte",
    # PrestaShop
    "payment_accepted": "Płatność zaakceptowana",
    "payment_error": "Błąd płatności",
    "payment_received": "Płatność przyjęta",
    "awaiting_bankwire": "Oczekiwanie na przelew",
    "awaiting_check": "Oczekiwanie na płatność czekiem",
    "awaiting_cod": "Oczekiwanie na płatność przy odbiorze",
    "awaiting_payment": "Oczekiwanie na płatność",
    "order_pending_paid": "Zamówienie oczekujące (opłacone)",
    "order_pending_unpaid": "Zamówienie oczekujące (nieopłacone)",
    "partial_refund": "Częściowy zwrot",
    "partial_payment": "Częściowa płatność",
    "authorized_transfer": "Autoryzacja — transfer przez sklep",
    "awaiting_przelewy24": "Oczekiwanie na Przelewy24",
    "przelewy24_accepted": "Płatność Przelewy24 przyjęta",
    "payu_started": "Płatność PayU rozpoczęta",
    "payu_awaiting": "PayU oczekuje na odbiór",
    "payu_cancelled": "PayU anulowana",
    # Allegro
    "bought": "Kupione",
    "filled_in": "Wypełnione",
    "ready_for_processing": "Gotowe do realizacji",
}

def _status_pl(status: str) -> str:
    """Zwraca polską nazwę statusu."""
    if not status:
        return "—"
    return STATUS_PL.get(status, STATUS_PL.get(status.lower(), status))


def _parse_presta_order(order: dict, customer: dict, address: dict) -> dict:
    """Маппинг PrestaShop order → наш формат."""
    import re as _re
    items = []
    order_rows = order.get("associations", {}).get("order_rows", [])
    if isinstance(order_rows, list):
        for row in order_rows:
            raw_name = row.get("product_name", "")
            # Clean PrestaShop product name: keep only Szerokość and Długość from params
            # Use rsplit to find the LAST '(' — avoids matching e.g. "(mleczny)" in product name
            clean_name = raw_name
            if ' - ' in raw_name and '(' in raw_name:
                last_paren = raw_name.rfind('(')
                if last_paren > 0 and raw_name.endswith(')'):
                    base_name = raw_name[:last_paren].strip()
                    params_str = raw_name[last_paren+1:-1]
                    kept = []
                    for param in params_str.split(' - '):
                        param = param.strip()
                        if param.lower().startswith('szeroko') or param.lower().startswith('długo'):
                            kept.append(param)
                    if kept:
                        clean_name = base_name + ' (' + ' - '.join(kept) + ')'
                    else:
                        clean_name = base_name
            items.append({
                "name": clean_name,
                "full_name": raw_name,
                "qty": int(row.get("product_quantity", 1)),
                "price": row.get("product_price", "0"),
                "sku": row.get("product_reference", ""),
            })

    ext_created = None
    if order.get("date_add"):
        try:
            ext_created = datetime.fromisoformat(order["date_add"])
        except Exception:
            ext_created = datetime.now(TZ)

    status_id = str(order.get("current_state", ""))
    status = PRESTA_STATUS_MAP.get(status_id, f"state_{status_id}")

    # Prefer delivery address name (recipient) over customer (account holder)
    cust_name = f"{address.get('firstname', '')} {address.get('lastname', '')}".strip()
    if not cust_name:
        cust_name = f"{customer.get('firstname', '')} {customer.get('lastname', '')}".strip()

    # Shipping cost
    ship_cost = 0.0
    try:
        total_shipping = float(order.get("total_shipping", 0) or 0)
        total_shipping_tax = float(order.get("total_shipping_tax_incl", 0) or 0)
        ship_cost = total_shipping_tax if total_shipping_tax > 0 else total_shipping
    except (ValueError, TypeError):
        ship_cost = 0.0

    # Customer comment / note
    customer_comment = ""
    note_text = order.get("note", "") or ""
    if note_text:
        customer_comment = note_text

    # NIP extraction from PrestaShop address/customer
    invoice_nip = ""
    # Check address fields
    for nip_field in ("vat_number", "dni", "nip", "company_nip"):
        val = address.get(nip_field)
        if _is_valid_nip(str(val or "")):
            invoice_nip = str(val).strip()
            break
    # Check customer fields
    if not invoice_nip:
        for nip_field in ("vat_number", "dni", "nip", "siret"):
            val = customer.get(nip_field)
            if _is_valid_nip(str(val or "")):
                invoice_nip = str(val).strip()
                break
    # Try company field with NIP regex
    if not invoice_nip and address.get("company") and str(address.get("company", "")).strip():
        import re as _re2
        nip_match = _re2.search(r'(?:NIP|nip)[:\s]*(\d[\d\s-]{8,}\d)', str(address.get("company", "")))
        if nip_match:
            invoice_nip = nip_match.group(1).replace(" ", "").replace("-", "")
    # Debug logging
    order_id = order.get("id", "?")
    if invoice_nip:
        _dbg(f"[presta-nip] order {order_id}: NIP={invoice_nip}")
    else:
        # Log available address/customer fields for debug
        addr_nip_fields = {k: address.get(k) for k in ("vat_number", "dni", "company", "nip") if address.get(k) and str(address.get(k)).strip() and str(address.get(k)).strip() != "0"}
        cust_nip_fields = {k: customer.get(k) for k in ("vat_number", "dni", "siret", "company") if customer.get(k) and str(customer.get(k)).strip() and str(customer.get(k)).strip() != "0"}
        if addr_nip_fields or cust_nip_fields:
            _dbg(f"[presta-nip] order {order_id}: addr={addr_nip_fields}, cust={cust_nip_fields}")

    return {
        "external_id": str(order.get("id", "")),
        "status": status,
        "customer_name": cust_name,
        "customer_email": customer.get("email", ""),
        "customer_phone": address.get("phone", "") or address.get("phone_mobile", ""),
        "customer_city": address.get("city", ""),
        "customer_zip": address.get("postcode", ""),
        "customer_address": f"{address.get('address1', '')} {address.get('address2', '')}".strip(),
        "total": float(order.get("total_paid", 0)),
        "currency": order.get("id_currency", "PLN"),
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": order.get("payment", ""),
        "shipping_method": "",
        "note": "",
        "external_created": ext_created,
        "shipping_cost": ship_cost,
        "customer_comment": customer_comment,
        "seller_account": "",
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "utm_source": "",
        "utm_medium": "",
        "utm_campaign": "",
        "utm_content": "",
        "utm_term": "",
        "traffic_source_type": "",
        "device_type": "",
    }


async def _sync_prestashop(source: str, base_url: str, api_key: str, full=False):
    """Универсальная функция синка PrestaShop магазина."""
    if not api_key:
        return

    pool = await get_db_pool()

    # Определяем с какого ID синкать (incremental), full=True — всё с начала
    since_id = None
    if not full:
        async with pool.acquire() as conn:
            last_id = await conn.fetchval(
                "SELECT MAX(CAST(external_id AS INTEGER)) FROM orders WHERE source=$1 AND external_id ~ '^[0-9]+$'", source
            )
        if last_id:
            since_id = max(1, last_id - 10)  # small overlap for safety

    log_id = None
    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id", source
        )

    new_count = 0
    upd_count = 0

    try:
        async with _http_session() as session:
            page = 0
            while True:
                orders = await _presta_fetch_orders(
                    session, base_url, api_key,
                    page=page, limit=50, since_id=since_id
                )
                if not orders:
                    break

                async with pool.acquire() as conn:
                    for ps_order in orders:
                        try:
                            # Подтягиваем клиента и адрес
                            customer = await _presta_fetch_customer(
                                session, base_url, api_key, ps_order.get("id_customer")
                            )
                            address = await _presta_fetch_address(
                                session, base_url, api_key, ps_order.get("id_address_delivery")
                            )

                            parsed = _parse_presta_order(ps_order, customer, address)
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
                            order_id = ps_order.get("id", "?")
                            print(f"[sync-{source}] SKIP order {order_id}: {e_order}")

                if len(orders) < 50:
                    break
                page += 1

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        print(f"[sync-{source}] done: +{new_count} new, ~{upd_count} updated")

    except Exception as e:
        print(f"[sync-{source}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )


async def sync_presta_oteko(full=False):
    # Имя оставлено для планировщика и /admin/sync: при ключах Woo тянем из WooCommerce
    if WOO_OTEKO_KEY and WOO_OTEKO_SECRET:
        await sync_woo_oteko(full=full)
    else:
        await _sync_prestashop("oteko", PRESTA_OTEKO_URL, PRESTA_OTEKO_KEY, full=full)

async def sync_presta_ciep(full=False):
    await _sync_prestashop("cieplarnia", PRESTA_CIEP_URL, PRESTA_CIEP_KEY, full=full)
