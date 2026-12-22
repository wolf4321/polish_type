"""Интеграция WooCommerce (dobraszklarnia.pl и oteko.pl): разбор заказа и синк. Вынесено из main.py без изменений; main реэкспортирует имена."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    TZ,
    WOO_KEY,
    WOO_OTEKO_KEY,
    WOO_OTEKO_SECRET,
    WOO_OTEKO_SINCE,
    WOO_OTEKO_URL,
    WOO_SECRET,
    WOO_URL,
    _dbg,
    _detect_product_type,
    _http_session,
    _is_valid_nip,
    _save_order,
    _upsert_customer,
    _utc_to_warsaw,
    _woo_fetch_orders,
    datetime,
    get_db_pool,
    json,
    timedelta,
    traceback,
)

router = APIRouter()

def _parse_woo_order(woo: dict, unit_price: bool = False) -> dict:
    """Маппинг WooCommerce order → наш формат."""
    billing = woo.get("billing", {})
    items = []
    for item in woo.get("line_items", []):
        product_name = item.get("name", "")
        # Атрибуты товара (Grubość, Szerokość, Długość и т.д.).
        #
        # Раньше в скобки попадали только значения — выходило
        # "Poliwęglan komorowy bezbarwny (10mm, 2.5)", и понять, где
        # толщина, где ширина, а где длина, было нельзя. Хуже того,
        # атрибут молча выбрасывался, если его значение встречалось
        # где-то в названии, поэтому короткий размер "2" терялся почти
        # всегда. Теперь пишем пару целиком: "Grubość: 10mm".
        meta_parts = []
        seen = set()
        for m in item.get("meta_data", []):
            key = str(m.get("display_key") or m.get("key") or "").strip()
            val = m.get("display_value")
            if val is None or val == "":
                val = m.get("value")
            if isinstance(val, (dict, list)):
                continue
            val = "" if val is None else str(val).strip()
            if not key or not val:
                continue
            # Служебные поля WooCommerce.
            if key.startswith("_"):
                continue
            piece = "%s: %s" % (key, val)
            low = piece.lower()
            # Пропускаем только точный повтор пары, а не совпадение числа.
            if low in seen or low in product_name.lower():
                continue
            seen.add(low)
            meta_parts.append(piece)
        if meta_parts:
            product_name = "%s (%s)" % (product_name, ", ".join(meta_parts))
        qty = item.get("quantity", 1) or 1
        price = item.get("total", "0")
        if unit_price:
            # line_items.total — сумма строки; выгрузка ждёт цену за штуку
            try:
                price = str(round((float(item.get("total") or 0) + float(item.get("total_tax") or 0)) / qty, 2))
            except (TypeError, ValueError, ZeroDivisionError):
                pass
        row = {
            "name": product_name,
            "qty": qty,
            "price": price,
            "sku": item.get("sku", ""),
        }
        if unit_price:
            row["gross"] = True  # цена уже брутто (с НДС)
        items.append(row)

    # Время по Варшаве. date_created у Woo — во времени сайта, а на сайтах стоит
    # «UTC+2» / «UTC+3» вместо Европы/Варшавы, поэтому берём date_created_gmt.
    ext_created = None
    if woo.get("date_created_gmt"):
        try:
            ext_created = _utc_to_warsaw(datetime.fromisoformat(woo["date_created_gmt"].replace("Z", "")))
        except Exception:
            ext_created = None
    if ext_created is None and woo.get("date_created"):
        try:
            ext_created = datetime.fromisoformat(woo["date_created"].replace("Z", "+00:00"))
        except Exception:
            ext_created = datetime.now(TZ).replace(tzinfo=None)

    # Shipping cost
    ship_cost = 0.0
    try:
        ship_cost = float(woo.get("shipping_total", 0) or 0)
    except (ValueError, TypeError):
        ship_cost = 0.0

    # Customer comment
    customer_comment = woo.get("customer_note", "") or ""

    # NIP extraction — from WooCommerce billing fields and meta_data
    invoice_nip = ""
    woo_id = woo.get("id", "?")
    # 1) Direct billing field
    for bkey in ("nip", "company_nip", "nip_number"):
        bval = billing.get(bkey)
        if _is_valid_nip(str(bval or "")):
            invoice_nip = str(bval).strip()
            _dbg(f"[woo-nip] order {woo_id}: found in billing.{bkey} = {invoice_nip}")
            break
    # 2) Search meta_data: specifically _billing_nip / billing_nip (the actual NIP value)
    if not invoice_nip:
        for m in woo.get("meta_data", []):
            key = (m.get("key") or "").lower().strip()
            val = str(m.get("value") or "").strip()
            if key in ("_billing_nip", "billing_nip", "_nip", "nip") and _is_valid_nip(val):
                invoice_nip = val
                _dbg(f"[woo-nip] order {woo_id}: found in meta '{key}' = {invoice_nip}")
                break
    # 3) If still nothing, try vat_number keys
    if not invoice_nip:
        for m in woo.get("meta_data", []):
            key = (m.get("key") or "").lower().strip()
            val = str(m.get("value") or "").strip()
            if key in ("_vat_number", "vat_number", "_tax_id", "tax_id") and _is_valid_nip(val):
                invoice_nip = val
                _dbg(f"[woo-nip] order {woo_id}: found in meta '{key}' = {invoice_nip}")
                break
    # UTM / order attribution — WooCommerce 8.5+ stores this in meta_data
    utm_source = ""
    utm_medium = ""
    utm_campaign = ""
    utm_content = ""
    utm_term = ""
    traffic_source_type = ""
    device_type = ""
    for m in woo.get("meta_data", []):
        key = (m.get("key") or "").lower().strip()
        val = str(m.get("value") or "").strip()
        if not val:
            continue
        if key in ("_wc_order_attribution_utm_source", "utm_source"):
            utm_source = val
        elif key in ("_wc_order_attribution_utm_medium", "utm_medium"):
            utm_medium = val
        elif key in ("_wc_order_attribution_utm_campaign", "utm_campaign"):
            utm_campaign = val
        elif key in ("_wc_order_attribution_utm_content", "utm_content"):
            utm_content = val
        elif key in ("_wc_order_attribution_utm_term", "utm_term"):
            utm_term = val
        elif key == "_wc_order_attribution_source_type":
            traffic_source_type = val
            # Fallback: if no utm_medium set, use source_type
            if not utm_medium and val in ("organic", "direct", "referral"):
                utm_medium = val
        elif key == "_wc_order_attribution_device_type":
            device_type = val
        elif key == "_wc_order_attribution_referrer" and not utm_source:
            # Extract source from referrer URL as last resort
            if "google" in val.lower():
                utm_source = "google"
            elif "facebook" in val.lower() or "fb." in val.lower():
                utm_source = "facebook"
            elif "bing" in val.lower():
                utm_source = "bing"
    # If source_type says "organic" and we have a referrer-based source but no medium
    if traffic_source_type == "organic" and utm_source and not utm_medium:
        utm_medium = "organic"
    # If source_type is "direct" and no source/medium at all
    if traffic_source_type == "direct" and not utm_source:
        utm_source = "(direct)"
        utm_medium = "(none)"

    # Prefer shipping (recipient) data over billing (payer) for name & address
    shipping = woo.get("shipping", {})
    recip_name = f"{shipping.get('first_name', '')} {shipping.get('last_name', '')}".strip()
    if not recip_name:
        recip_name = f"{billing.get('first_name', '')} {billing.get('last_name', '')}".strip()
    recip_city = shipping.get("city") or billing.get("city", "")
    recip_zip = shipping.get("postcode") or billing.get("postcode", "")
    recip_addr = f"{shipping.get('address_1', '')} {shipping.get('address_2', '')}".strip()
    if not recip_addr:
        recip_addr = f"{billing.get('address_1', '')} {billing.get('address_2', '')}".strip()
    # Phone: shipping may have it (WC 8.3+), fall back to billing
    recip_phone = shipping.get("phone") or billing.get("phone", "")

    return {
        "external_id": str(woo["id"]),
        "status": woo.get("status", "unknown"),
        "customer_name": recip_name,
        "customer_email": billing.get("email", ""),
        "customer_phone": recip_phone,
        "customer_city": recip_city,
        "customer_zip": recip_zip,
        "customer_address": recip_addr,
        "total": float(woo.get("total", 0)),
        "currency": woo.get("currency", "PLN"),
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": woo.get("payment_method_title", ""),
        "shipping_method": ", ".join(s.get("method_title", "") for s in woo.get("shipping_lines", [])),
        "note": woo.get("customer_note", ""),
        "external_created": ext_created,
        "shipping_cost": ship_cost,
        "customer_comment": customer_comment,
        "seller_account": "",
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "utm_source": utm_source,
        "utm_medium": utm_medium,
        "utm_campaign": utm_campaign,
        "utm_content": utm_content,
        "utm_term": utm_term,
        "traffic_source_type": traffic_source_type,
        "device_type": device_type,
    }


async def sync_woocommerce(full=False):
    """Фоновая задача: синк заказов из WooCommerce (dobraszklarnia.pl)."""
    await _sync_woo("dobraszklarnia", WOO_URL, WOO_KEY, WOO_SECRET, full=full)


async def sync_woo_oteko(full=False):
    """Синк заказов oteko.pl из WooCommerce (после переезда с PrestaShop)."""
    await _sync_woo("oteko", WOO_OTEKO_URL, WOO_OTEKO_KEY, WOO_OTEKO_SECRET, full=full,
                    since_floor=WOO_OTEKO_SINCE, unit_price=True)


async def _sync_woo(source, base_url, key, secret, full=False, since_floor=None, unit_price=False):
    """Универсальный синк WooCommerce-магазина."""
    if not key or not secret:
        return

    pool = await get_db_pool()

    # Определяем с какой даты синкать (последний заказ + запас)
    after = None
    if not full:
        async with pool.acquire() as conn:
            last = await conn.fetchval(
                "SELECT MAX(external_created) FROM orders WHERE source=$1", source
            )
        if last:
            after = (last - timedelta(hours=2)).isoformat()
    if since_floor and (not after or after < since_floor):
        after = since_floor

    log_id = None
    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id", source
        )

    new_count = 0
    upd_count = 0

    try:
        async with _http_session() as session:
            page = 1
            while True:
                orders = await _woo_fetch_orders(session, page=page, per_page=50, after=after,
                                                 base_url=base_url, key=key, secret=secret)
                if not orders:
                    break

                async with pool.acquire() as conn:
                    for woo_order in orders:
                        parsed = _parse_woo_order(woo_order, unit_price=unit_price)
                        result = await _save_order(conn, source, parsed)
                        if result == "new":
                            new_count += 1
                            # Upsert customer только для новых
                            await _upsert_customer(
                                conn, source,
                                parsed["customer_name"], parsed["customer_email"],
                                parsed["customer_phone"], parsed["customer_city"],
                                parsed["total"], parsed["external_created"]
                            )
                        else:
                            upd_count += 1

                if len(orders) < 50:
                    break
                page += 1

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        # Count orders with NIP in DB after sync
        async with pool.acquire() as conn:
            nip_count = await conn.fetchval(
                "SELECT COUNT(*) FROM orders WHERE source=$1 AND invoice_nip IS NOT NULL AND invoice_nip != ''",
                source
            )
        print(f"[sync-woo:{source}] done: +{new_count} new, ~{upd_count} updated, {nip_count} orders have NIP in DB")

    except Exception as e:
        print(f"[sync-woo:{source}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )
