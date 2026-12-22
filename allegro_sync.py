"""Интеграция Allegro: токены, загрузка и разбор заказов, синк по расписанию. Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    ALLEGRO_ACCOUNTS,
    ALLEGRO_API_URL,
    ALLEGRO_AUTH_URL,
    _allegro_tokens,
    INSTANCE_ID,
    IS_PROD_INSTANCE,
    TZ,
    _clean_product_display,
    _dbg,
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
    re,
    timedelta,
    traceback,
)

router = APIRouter()

# ============================================================
# === ИНТЕГРАЦИИ: Allegro (drogatrade) ===
# ============================================================

import time as _time

def _allegro_key(account_name: str) -> str:
    """Ключ токена в app_settings, привязанный к инстансу.

    Прод: allegro_refresh_token_mantrade (как было, ничего не ломается).
    Копия: v2:allegro_refresh_token_mantrade — в клоне базы такого ключа
    нет, поэтому копия не может взять боевой токен и сломать его.
    """
    base = f"allegro_refresh_token_{account_name}"
    return base if IS_PROD_INSTANCE else f"{INSTANCE_ID}:{base}"


async def _allegro_db_get_refresh_token(account_name: str):
    """Read the latest refresh token for a specific account from DB."""
    try:
        pool = await get_db_pool()
        db_key = _allegro_key(account_name)
        async with pool.acquire() as conn:
            row = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key=$1", db_key
            )
            # Старый формат ключа — только на боевом инстансе.
            if not row and IS_PROD_INSTANCE and account_name == "mantrade":
                row = await conn.fetchval(
                    "SELECT value FROM app_settings WHERE key='allegro_refresh_token'"
                )
            return row
    except Exception:
        return None


async def _allegro_db_save_refresh_token(account_name: str, token: str):
    """Save new refresh token for a specific account to DB."""
    try:
        pool = await get_db_pool()
        db_key = _allegro_key(account_name)
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO app_settings (key, value, updated_at)
                VALUES ($1, $2, NOW())
                ON CONFLICT (key) DO UPDATE SET value=$2, updated_at=NOW()
            """, db_key, token)
    except Exception as e:
        print(f"[allegro:{account_name}] WARNING: could not save refresh_token to DB: {e}")


async def _allegro_note(account_name: str, status: str, detail: str):
    """Пишет в app_settings, чем закончилось последнее обращение за токеном.

    Нужно, чтобы отвалившийся токен было видно сразу, а не через сутки
    по отсутствию заказов.
    """
    try:
        pool = await get_db_pool()
        key = f"{_allegro_key(account_name)}__last"
        value = f"{datetime.now(TZ).isoformat(timespec='seconds')}|{status}|{detail}"
        async with pool.acquire() as conn:
            await conn.execute("""
                INSERT INTO app_settings (key, value, updated_at)
                VALUES ($1, $2, NOW())
                ON CONFLICT (key) DO UPDATE SET value=$2, updated_at=NOW()
            """, key, value)
    except Exception:
        pass


def _mask_tokens(text: str) -> str:
    """Убирает JWT и длинные токены из текста ошибки (он попадает в логи и sync_log)."""
    return re.sub(r"eyJ[\w-]+\.[\w-]+(\.[\w-]*)?|[A-Za-z0-9_\-]{40,}", "***", str(text or ""))


async def _allegro_get_token(session: aiohttp.ClientSession, account: dict) -> str:
    """Get a valid Allegro access token for a specific account, refreshing if needed."""

    name = account["name"]
    now = _time.time()

    # Check cache
    cached = _allegro_tokens.get(name, {})
    if cached.get("access_token") and cached.get("expires_at", 0) > now + 60:
        return cached["access_token"]

    # Priority: memory cache → DB → env var
    current_rt = (
        cached.get("refresh_token")
        or await _allegro_db_get_refresh_token(name)
        or account.get("refresh_token", "")
    )

    if not current_rt:
        raise Exception(f"No Allegro refresh token for account '{name}' (check env var {account['prefix']}_REFRESH_TOKEN)")

    # Refresh the token
    auth = aiohttp.BasicAuth(account["client_id"], account["client_secret"])
    data = {
        "grant_type": "refresh_token",
        "refresh_token": current_rt,
    }
    async with session.post(ALLEGRO_AUTH_URL, data=data, auth=auth) as resp:
        if resp.status != 200:
            text = await resp.text()
            # Старый токен НЕ затираем: если сбой временный, следующая
            # попытка пройдёт по нему же.
            await _allegro_note(name, "error", f"{resp.status}: {_mask_tokens(text)[:200]}")
            if "invalid_grant" in text:
                print("[allegro:%s] !!! ТОКЕН ОТВЕРГНУТ (invalid_grant). "
                      "Обычно это значит, что тем же refresh_token "
                      "воспользовался другой инстанс. Нужна переавторизация: "
                      "POST /admin/allegro/set-refresh-token" % name)
            raise Exception(f"Allegro token refresh failed for '{name}' {resp.status}: {_mask_tokens(text)[:300]}")
        body = await resp.json()

    _allegro_tokens[name] = {
        "access_token": body["access_token"],
        "expires_at": now + body.get("expires_in", 3600) - 60,
    }

    # Store new refresh_token in memory + DB (Allegro rotates them on each use!)
    new_rt = body.get("refresh_token")
    if new_rt:
        _allegro_tokens[name]["refresh_token"] = new_rt
        await _allegro_db_save_refresh_token(name, new_rt)
        await _allegro_note(name, "ok", "")
        if new_rt != current_rt:
            print(f"[allegro:{name}] refresh_token rotated and saved to DB")

    return _allegro_tokens[name]["access_token"]


async def _allegro_fetch_orders(session: aiohttp.ClientSession, token: str,
                                 offset=0, limit=100, updated_after=None):
    """Fetch checkout-forms (orders) from Allegro REST API."""
    url = f"{ALLEGRO_API_URL}/order/checkout-forms"
    headers = {
        "Authorization": f"Bearer {token}",
        "Accept": "application/vnd.allegro.public.v1+json",
    }
    params = {
        "offset": offset,
        "limit": min(limit, 100),
        "sort": "-updatedAt",
    }
    if updated_after:
        # Allegro requires ISO 8601 with timezone, e.g. 2026-04-14T10:00:00.000Z
        if isinstance(updated_after, str) and "T" not in updated_after:
            updated_after = updated_after + "T00:00:00.000Z"
        elif isinstance(updated_after, str) and not updated_after.endswith("Z") and "+" not in updated_after:
            updated_after = updated_after + "Z"
        params["updatedAt.gte"] = updated_after

    async with session.get(url, headers=headers, params=params) as resp:
        if resp.status == 401:
            raise Exception("Allegro API: token expired or invalid")
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"Allegro API error {resp.status}: {text[:300]}")
        data = await resp.json()
        forms = data.get("checkoutForms", [])
        # Allegro: "count" = items on this page, "totalCount" = total matching
        total_count = data.get("totalCount") or data.get("count") or len(forms)
        print(f"[allegro-api] response keys={list(data.keys())}, count={data.get('count')}, totalCount={data.get('totalCount')}, forms={len(forms)}")
        return forms, total_count


def _parse_allegro_order(form: dict, seller_name: str = "drogatrade") -> dict:
    """Map Allegro checkout-form → our unified order format."""
    buyer = form.get("buyer") or {}
    delivery = form.get("delivery") or {}
    address = delivery.get("address") or {}
    payment = form.get("payment") or {}
    summary = form.get("summary") or {}

    # Build customer name: prefer invoice buyer (who placed the order / pays)
    # then delivery address recipient, then Allegro account buyer
    invoice = form.get("invoice") or {}
    inv_addr = invoice.get("address") or {}
    inv_company = inv_addr.get("company") or {}
    inv_person = inv_addr.get("naturalPerson") or {}

    # 1) Invoice company name (e.g. "motorex") — the actual buyer
    recipient_name = ""
    if inv_company.get("name"):
        recipient_name = inv_company["name"].strip()
    # 2) Invoice natural person
    if not recipient_name and (inv_person.get("firstName") or inv_person.get("lastName")):
        recipient_name = f"{inv_person.get('firstName', '')} {inv_person.get('lastName', '')}".strip()
    # 3) Delivery address recipient
    if not recipient_name and (address.get("firstName") or address.get("lastName")):
        recipient_name = f"{address.get('firstName', '')} {address.get('lastName', '')}".strip()
    # 4) Fallback to buyer (Allegro account holder)
    if not recipient_name:
        recipient_name = f"{buyer.get('firstName', '')} {buyer.get('lastName', '')}".strip()

    # Items — use cleaned full_name as display name, keep sygnatura as SKU
    # Also check for returns/disputes (reconciliation)
    items = []
    has_return = False
    has_dispute = False
    for li in form.get("lineItems", []):
        offer = li.get("offer") or {}
        ext = offer.get("external") or {}
        sygnatura = ext.get("id", "")
        full_name = offer.get("name", "")
        display_name = _clean_product_display(full_name) if full_name else sygnatura
        items.append({
            "name": display_name,
            "full_name": full_name,
            "qty": int(li.get("quantity", 1)),
            "price": str(li.get("price", {}).get("amount", "0")),
            "sku": sygnatura or str(offer.get("id", "")),
        })
        # Check reconciliation for returns/disputes
        recon = li.get("reconciliation") or {}
        recon_type = (recon.get("type") or "").upper()
        if recon_type == "RETURN":
            has_return = True
        elif recon_type in ("DISPUTE", "CANCELLATION"):
            has_dispute = True

    # Total
    total_amount = 0.0
    if summary.get("totalToPay"):
        total_amount = float(summary["totalToPay"].get("amount", 0))

    # Currency
    currency = "PLN"
    if summary.get("totalToPay", {}).get("currency"):
        currency = summary["totalToPay"]["currency"]

    # Created date — use createdAt (stable order creation date, not updatedAt)
    ext_created = None
    bought_at = form.get("createdAt") or form.get("updatedAt")
    if bought_at:
        try:
            dt = datetime.fromisoformat(bought_at.replace("Z", "+00:00"))
            ext_created = _utc_to_warsaw(dt)  # время по Варшаве, как у остальных
        except Exception:
            ext_created = datetime.now(TZ).replace(tzinfo=None)

    # Status mapping
    status_raw = form.get("status", "UNKNOWN")
    allegro_status_map = {
        "BOUGHT": "processing",
        "FILLED_IN": "processing",
        "READY_FOR_PROCESSING": "processing",
        "CANCELLED": "cancelled",
        "CLOSED": "cancelled",
    }
    status = allegro_status_map.get(status_raw, status_raw.lower())

    # Check fulfillment status for shipped/delivered — but NEVER override "cancelled"
    fulfillment = form.get("fulfillment") or {}
    fulfill_status = (fulfillment.get("status") or "").upper()
    if status != "cancelled":
        if fulfill_status == "SENT":
            status = "shipped"
        elif fulfill_status == "PICKED_UP":
            status = "delivered"

    # Check for return/dispute — override status if buyer filed a return
    if has_return and status != "cancelled":
        status = "return_requested"
        print(f"[allegro-return] order {form.get('id')}: buyer filed a return")
    elif has_dispute and status != "cancelled":
        status = "dispute"
        print(f"[allegro-dispute] order {form.get('id')}: dispute opened")

    # Log cancellations for debugging
    if status == "cancelled":
        print(f"[allegro-cancel] order {form.get('id')}: status_raw={status_raw}, fulfillment={fulfill_status}")

    # Payment type → Polish label
    allegro_payment_map = {
        "CASH_ON_DELIVERY": "Płatność przy odbiorze",
        "ONLINE": "Opłacone",
        "TRANSFER": "Przelew",
        "CARD": "Karta",
        "INSTALLMENTS": "Raty",
        "P24": "Przelewy24",
        "SPLIT_PAYMENT": "Podzielona płatność",
    }
    pay_type_raw = (payment.get("type") or "").upper()
    payment_label = allegro_payment_map.get(pay_type_raw, pay_type_raw)

    # Payment status can override order status
    pay_status = pay_type_raw.lower()
    paid_amount_obj = payment.get("paidAmount") or {}
    if pay_status == "paid" or pay_type_raw == "ONLINE" or paid_amount_obj.get("amount"):
        paid_amt = float(paid_amount_obj.get("amount", 0) or 0)
        if paid_amt >= total_amount and total_amount > 0:
            if status == "processing":
                status = "payment_accepted"

    # Shipping cost
    ship_cost = 0.0
    delivery_cost = delivery.get("cost") or {}
    if delivery_cost.get("amount"):
        ship_cost = float(delivery_cost["amount"])

    # Seller comment / message to seller + NIP
    msg_to_seller = form.get("messageToSeller", "") or ""
    # invoice, inv_addr, inv_company already extracted above for customer name
    invoice_nip = ""
    form_id = form.get("id", "?")
    # Try invoice.company.taxId (old format)
    if invoice.get("company") and invoice["company"].get("taxId"):
        invoice_nip = invoice["company"]["taxId"]
    # Try invoice.address.company.taxId (current Allegro API format)
    if not invoice_nip:
        if inv_company.get("taxId"):
            invoice_nip = inv_company["taxId"]
        # Also check ids array: [{"type": "PL_NIP", "value": "..."}]
        if not invoice_nip and inv_company.get("ids"):
            for id_obj in inv_company["ids"]:
                if id_obj.get("type") == "PL_NIP" and id_obj.get("value"):
                    invoice_nip = id_obj["value"]
                    break
    if invoice_nip:
        _dbg(f"[allegro-nip] order {form_id}: NIP={invoice_nip}")
    nip_label = f"NIP: {invoice_nip}" if invoice_nip else ""
    customer_comment = msg_to_seller
    if nip_label:
        customer_comment = f"{msg_to_seller}\n{nip_label}".strip() if msg_to_seller else nip_label

    # Seller account name
    seller_account = seller_name

    # Build invoice data string (Dane do faktury) from Allegro invoice section
    invoice_data_parts = []
    # Name: company or natural person
    if inv_company.get("name"):
        invoice_data_parts.append(inv_company["name"])
    elif inv_person.get("firstName") or inv_person.get("lastName"):
        invoice_data_parts.append(f"{inv_person.get('firstName', '')} {inv_person.get('lastName', '')}".strip())
    # Street
    if inv_addr.get("street"):
        invoice_data_parts.append(inv_addr["street"])
    # Zip + City
    inv_zip = inv_addr.get("zipCode") or inv_addr.get("postCode") or ""
    inv_city = inv_addr.get("city") or ""
    if inv_zip or inv_city:
        invoice_data_parts.append(f"{inv_zip} {inv_city}".strip())
    # NIP
    if invoice_nip:
        invoice_data_parts.append(f"NIP: {invoice_nip}")
    invoice_data = "\n".join(invoice_data_parts)

    # --- Тип документа. Покупатель на Allegro ставит галочку «chcę fakturę».
    #     Без галочки ему нужен обычный чек (paragon) — выписывать фактуру не надо.
    #     С галочкой и NIP — фактура на фирму, данные тянутся по NIP.
    #     С галочкой, но без NIP — именная фактура (люди берут в рассрочку,
    #     банку нужен документ на конкретного человека).
    inv_required = invoice.get("required")
    has_inv_data = bool(
        inv_company.get("name") or inv_person.get("firstName")
        or inv_person.get("lastName") or inv_addr.get("street")
    )
    if inv_required is False:
        invoice_type = "receipt"
    elif inv_required is True or has_inv_data:
        invoice_type = "company" if invoice_nip else "person"
    else:
        invoice_type = "receipt"

    # «Przewidywany czas dostawy» — Allegro считает сам и отдаёт в delivery.time
    d_time = delivery.get("time") or {}
    d_from = _iso_to_local_date(d_time.get("from"))
    d_to = _iso_to_local_date(d_time.get("to"))
    if not d_from and not d_to:
        g = d_time.get("guaranteed") or {}
        d_from, d_to = _iso_to_local_date(g.get("from")), _iso_to_local_date(g.get("to"))

    return {
        "delivery_from": d_from,
        "delivery_to": d_to,
        "external_id": str(form.get("id", "")),
        "status": status,
        "customer_name": recipient_name,
        "customer_email": buyer.get("email", ""),
        "customer_phone": address.get("phoneNumber", "") or buyer.get("phoneNumber", ""),
        "customer_city": address.get("city", ""),
        "customer_zip": address.get("zipCode", "") or address.get("postCode", ""),
        "customer_address": f"{address.get('street', '')}".strip(),
        "total": total_amount,
        "currency": currency,
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "shipping_cost": ship_cost,
        "customer_comment": customer_comment,
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "seller_account": seller_account,
        "payment_method": payment_label,
        "shipping_method": delivery.get("method", {}).get("name", ""),
        "note": form.get("messageToSeller", ""),
        "external_created": ext_created,
        "utm_source": "allegro",
        "utm_medium": "marketplace",
        "utm_campaign": "",
        "utm_content": "",
        "utm_term": "",
        "traffic_source_type": "marketplace",
        "device_type": "",
        "invoice_data": invoice_data,
        "invoice_type": invoice_type,
    }


async def _sync_allegro_account(account: dict, full=False):
    """Sync orders from a single Allegro account."""
    name = account["name"]
    source = "allegro"
    pool = await get_db_pool()

    # Find last sync date for this seller account
    updated_after = None
    if not full:
        async with pool.acquire() as conn:
            last = await conn.fetchval(
                "SELECT MAX(external_created) FROM orders WHERE source=$1 AND seller_account=$2",
                source, name
            )
            order_count = await conn.fetchval(
                "SELECT COUNT(*) FROM orders WHERE source=$1 AND seller_account=$2",
                source, name
            )
        if last and order_count and order_count > 10:
            # Use 7-day overlap to catch status changes (cancellations, etc.)
            updated_after = (last - timedelta(days=7)).strftime("%Y-%m-%dT%H:%M:%S.000Z")

    if full:
        print(f"[sync-allegro:{name}] FULL resync — fetching all orders")

    log_id = None
    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id",
            f"allegro:{name}"
        )

    new_count = 0
    upd_count = 0
    skip_count = 0

    try:
        async with _http_session() as session:
            token = await _allegro_get_token(session, account)

            if full:
                now = datetime.utcnow()
                date_ranges = []
                for m in range(4):
                    range_end = now - timedelta(days=90 * m)
                    range_start = now - timedelta(days=90 * (m + 1))
                    date_ranges.append((
                        range_start.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                        range_end.strftime("%Y-%m-%dT%H:%M:%S.000Z"),
                    ))
            else:
                date_ranges = [(updated_after, None)]

            for dr_start, dr_end in date_ranges:
                offset = 0
                while True:
                    forms, total = await _allegro_fetch_orders(
                        session, token,
                        offset=offset, limit=100, updated_after=dr_start
                    )
                    if offset == 0:
                        print(f"[sync-allegro:{name}] offset=0, total={total}, fetched={len(forms)}, range={dr_start}..{dr_end}")
                    if not forms:
                        break

                    async with pool.acquire() as conn:
                        for form in forms:
                            try:
                                parsed = _parse_allegro_order(form, seller_name=name)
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
                                order_id = form.get("id", "?")
                                print(f"[sync-allegro:{name}] SKIP order {order_id}: {e_order}")

                    offset += len(forms)
                    if offset >= total or len(forms) < 100:
                        break

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        # Count allegro orders with NIP
        async with pool.acquire() as conn:
            nip_count = await conn.fetchval(
                "SELECT COUNT(*) FROM orders WHERE source='allegro' AND invoice_nip IS NOT NULL AND invoice_nip != ''"
            )
        print(f"[sync-allegro:{name}] done: +{new_count} new, ~{upd_count} updated, skipped={skip_count}, allegro NIP in DB={nip_count}")

    except Exception as e:
        print(f"[sync-allegro:{name}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )


async def sync_allegro(full=False):
    """Sync orders from ALL configured Allegro accounts."""
    if not ALLEGRO_ACCOUNTS:
        return
    for account in ALLEGRO_ACCOUNTS:
        try:
            await _sync_allegro_account(account, full=full)
        except Exception as e:
            print(f"[sync-allegro:{account['name']}] FATAL: {e}")
            traceback.print_exc()
