"""Ручные заказы: создание, правка, удаление (/api/orders/manual). Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    JSONResponse,
    Request,
    TZ,
    _detect_product_type,
    _manual_invoice,
    _norm_product_type,
    _order_label,
    catalog,
    datetime,
    get_current_user,
    get_db_pool,
    has_perm,
    json,
    log_action,
    normalize_phone,
)

router = APIRouter()

# ============================================================
# === API: Ручное добавление заказа ===
# ============================================================

def _manual_items(body: dict):
    """Позиции ручного заказа.
    Новый формат: body["items"] = [{product_id, name, qty, price (за шт., брутто), weight (кг за шт.), code}].
    Старый формат (одна строка): product_name + price — поддерживаем для совместимости.
    Возвращает (items, сумма товаров, вес заказа или None)."""
    raw = body.get("items")
    items = []
    if isinstance(raw, list) and raw:
        for it in raw:
            if not isinstance(it, dict):
                continue
            name = " ".join(str(it.get("name") or "").split())
            if not name and not str(it.get("price") or "").strip("0. "):
                continue
            try:
                qty = float(str(it.get("qty") or 1).replace(",", "."))
            except ValueError:
                qty = 1
            if qty <= 0:
                qty = 1
            if qty == int(qty):
                qty = int(qty)
            try:
                price = float(str(it.get("price") or 0).replace(",", "."))
            except ValueError:
                price = 0.0
            w = it.get("weight")
            try:
                w = float(str(w).replace(",", ".")) if w not in (None, "") else None
                if w is not None and w <= 0:
                    w = None
            except ValueError:
                w = None
            item = {"name": name, "qty": qty, "price": str(round(price, 2)),
                    "sku": str(it.get("code") or "")}
            if it.get("product_id"):
                try:
                    item["product_id"] = int(it["product_id"])
                except (TypeError, ValueError):
                    pass
            if it.get("code"):
                item["code"] = str(it["code"])
            if w is not None:
                item["weight"] = round(w, 3)
            items.append(item)
        goods = round(sum(float(i["price"]) * float(i["qty"]) for i in items), 2)
    else:
        price = float(body.get("price", 0) or 0)
        items = [{"name": body.get("product_name", ""), "qty": 1, "price": str(price), "sku": ""}]
        goods = price
    weight, _ = catalog.order_weight(items)
    return items, goods, weight


@router.post("/api/orders/manual")
async def add_manual_order(request: Request):
    """Добавить заказ вручную. Не перезаписывается синком."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "add_orders"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"ok": False, "error": "invalid json"})

    pool = await get_db_pool()

    # Generate unique external_id for manual orders
    import uuid
    ext_id = f"manual-{uuid.uuid4().hex[:8]}"
    source = body.get("source", "manual")

    # Parse date
    ext_created = None
    if body.get("date"):
        try:
            ext_created = datetime.fromisoformat(body["date"])
        except Exception:
            ext_created = datetime.now(TZ)
    else:
        ext_created = datetime.now(TZ)
    # Колонка без часового пояса: aware-дата роняла вставку (заказ без даты)
    if ext_created is not None and ext_created.tzinfo is not None:
        ext_created = ext_created.astimezone(TZ).replace(tzinfo=None)

    items, goods, weight = _manual_items(body)
    ship = float(body.get("shipping_cost", 0) or 0)
    total = round(goods + ship, 2)

    inv_type, inv_nip, inv_data = _manual_invoice(body)
    order_data = {
        "external_id": ext_id,
        # У ручных заказов статуса нет — оплата пишется в «Płatność».
        # Старый вид ещё присылает status, его и сохраняем.
        "status": body.get("status", "") if "status" in body else "",
        "customer_name": body.get("customer_name", ""),
        "customer_email": body.get("customer_email", ""),
        "customer_phone": normalize_phone(body.get("customer_phone", "")),
        "customer_city": body.get("customer_city", ""),
        "customer_zip": "",
        "customer_address": body.get("customer_address", ""),
        "total": total,
        "currency": "PLN",
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": body.get("payment_method", ""),
        "shipping_method": "",
        "note": body.get("comment", ""),
        "external_created": ext_created,
        "shipping_cost": ship,
        "customer_comment": body.get("comment", ""),
        # «Konto» у ручного заказа — кто его завёл, а не то, что впишут руками
        "seller_account": body.get("seller_account") or user.get("name") or user.get("email", ""),
        "product_type": _norm_product_type(body.get("product_type", "")) or _detect_product_type(items),
        "configuration": body.get("configuration", ""),
    }

    async with pool.acquire() as conn:
        await conn.execute("""
            INSERT INTO orders (
                external_id, source, status, customer_name, customer_email,
                customer_phone, customer_city, customer_zip, customer_address,
                total, currency, items_count, items_json,
                payment_method, shipping_method, note, external_created,
                shipping_cost, seller_account, customer_comment,
                product_type, configuration, created_by_email, weight_kg,
                invoice_type, invoice_nip, invoice_data
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27)
        """,
            ext_id, source,
            order_data["status"], order_data["customer_name"], order_data["customer_email"],
            order_data["customer_phone"], order_data["customer_city"], order_data["customer_zip"],
            order_data["customer_address"], total, "PLN", len(items), order_data["items_json"],
            order_data["payment_method"], "", order_data["note"], ext_created,
            ship, order_data["seller_account"], order_data["customer_comment"],
            order_data["product_type"], order_data["configuration"],
            user.get("email", ""), weight, inv_type, inv_nip, inv_data,
        )

    return JSONResponse({"ok": True, "id": ext_id})


# Что сравниваем при правке ручного заказа (для журнала и уведомлений бухгалтеру)
_EDIT_TRACK = [
    ("customer_name", "Klient"), ("customer_phone", "Telefon"), ("customer_email", "E-mail"),
    ("customer_city", "Miasto"), ("customer_address", "Adres"), ("total", "Suma"),
    ("shipping_cost", "Dostawa"), ("payment_method", "Płatność"), ("customer_comment", "Komentarz"),
    ("configuration", "Konfiguracja"), ("product_type", "Typ towaru"),
    ("invoice_type", "Faktura"), ("invoice_nip", "NIP"), ("invoice_data", "Dane do faktury"),
    ("items_json", "Pozycje"),
]
_EDIT_TRACK_SQL = ", ".join(c for c, _ in _EDIT_TRACK)


def _edit_diff(before, after):
    """Короткое описание, что поменялось: «Поле: было → стало» по строке."""
    if not before or not after:
        return ""
    out = []
    for col, title in _EDIT_TRACK:
        a, b = before[col], after[col]
        if col in ("total", "shipping_cost"):
            a, b = float(a or 0), float(b or 0)
            if abs(a - b) > 0.004:
                out.append(f"{title}: {a:.2f} → {b:.2f}")
            continue
        a, b = (a or "").strip(), (b or "").strip()
        if a == b:
            continue
        if col == "items_json":
            def names(js):
                try:
                    return "; ".join(f"{(it.get('full_name') or it.get('name') or '').strip()} ×{it.get('qty') or 1}"
                                     for it in json.loads(js or "[]"))
                except Exception:
                    return ""
            a, b = names(a), names(b)
            if a == b:
                continue
        out.append(f"{title}: {a[:120] or '—'} → {b[:120] or '—'}")
    return "\n".join(out)


@router.put("/api/orders/manual/{order_id}")
async def edit_manual_order(order_id: int, request: Request):
    """Edit a manually created order. Creator or superadmin can edit."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "add_orders"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT source, external_id, created_by_email, items_json, "
                                  "weight_kg, shipping_cost, seller_account, status, "
                                  "invoice_type, invoice_nip, invoice_data "
                                  "FROM orders WHERE id=$1", order_id)
        if not row or not (row["external_id"] or "").startswith("manual"):
            return JSONResponse({"ok": False, "error": "Only manual orders can be edited"}, status_code=400)
        # Only creator or superadmin can edit
        if not has_perm(user, "manage_users"):
            if (row["created_by_email"] or "") != (user.get("email", "") or ""):
                return JSONResponse({"ok": False, "error": "Możesz edytować tylko swoje zamówienia"}, status_code=403)

        items, goods, weight = _manual_items(body)
        ship = float(body.get("shipping_cost", 0) or 0)

        # Правка из классического вида: он знает только одну позицию
        # (product_name + price). Чтобы не затереть позиции, вес и коды,
        # проставленные в новом виде, сохраняем то, что уже есть.
        if not isinstance(body.get("items"), list):
            try:
                old_items = json.loads(row["items_json"] or "[]")
            except (TypeError, ValueError):
                old_items = []
            old_items = [it for it in old_items if isinstance(it, dict)]
            if len(old_items) > 1:
                items = old_items
                goods = 0.0
                for it in items:
                    try:
                        goods += float(it.get("price") or 0) * float(it.get("qty") or 1)
                    except (TypeError, ValueError):
                        pass
                weight = float(row["weight_kg"]) if row["weight_kg"] is not None else None
            elif len(old_items) == 1 and items and (items[0].get("name") or "") in (
                    old_items[0].get("name") or "", old_items[0].get("full_name") or ""):
                # Классический вид показывает сумму строки — делим обратно на количество
                keep = dict(old_items[0])
                try:
                    qty = float(keep.get("qty") or 1) or 1
                except (TypeError, ValueError):
                    qty = 1
                keep["price"] = str(round(goods / qty, 2))
                items = [keep]
                weight = float(row["weight_kg"]) if row["weight_kg"] is not None else weight
        total = round(goods + ship, 2)

        ext_created = None
        if body.get("date"):
            try:
                ext_created = datetime.fromisoformat(body["date"])
            except Exception:
                ext_created = None

        before = await conn.fetchrow(f"SELECT {_EDIT_TRACK_SQL} FROM orders WHERE id=$1", order_id)
        await conn.execute("""
            UPDATE orders SET
                status=$1, customer_name=$2, customer_phone=$3, customer_city=$4,
                customer_address=$5, total=$6, items_json=$7, payment_method=$8,
                customer_comment=$9, shipping_cost=$10, seller_account=$11,
                product_type=$12, configuration=$13, customer_email=$14,
                external_created=COALESCE($15, external_created),
                source=$16, weight_kg=$18, items_count=$19,
                invoice_type=$20, invoice_nip=$21, invoice_data=$22, updated_at=NOW()
            WHERE id=$17
        """,
            body.get("status", "") if "status" in body else "",
            body.get("customer_name", ""),
            normalize_phone(body.get("customer_phone", "")),
            body.get("customer_city", ""),
            body.get("customer_address", ""),
            total,
            json.dumps(items, ensure_ascii=False),
            body.get("payment_method", ""),
            body.get("comment", ""),
            ship,
            body["seller_account"] if "seller_account" in body else (row["seller_account"] or ""),
            _norm_product_type(body.get("product_type", "")) or _detect_product_type(items),
            body.get("configuration", ""),
            body.get("customer_email", ""),
            ext_created,
            body.get("source", "manual"),
            order_id,
            weight,
            len(items),
            *(_manual_invoice(body) if "invoice_type" in body else
              (row["invoice_type"] or "", row["invoice_nip"] or "", row["invoice_data"] or "")),
        )
        after = await conn.fetchrow(f"SELECT {_EDIT_TRACK_SQL} FROM orders WHERE id=$1", order_id)
        diff = _edit_diff(before, after)
        if diff:
            await log_action(conn, user, "manual_edit", [order_id], old_value="",
                             new_value=diff, label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True})


@router.delete("/api/orders/manual/{order_id}")
async def delete_manual_order(order_id: int, request: Request):
    """Delete a manually created order. Only superadmin (manage_users) can delete."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Tylko superadmin może usuwać zamówienia"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT external_id FROM orders WHERE id=$1", order_id)
        if not row or not (row["external_id"] or "").startswith("manual"):
            return JSONResponse({"ok": False, "error": "Only manual orders can be deleted"}, status_code=400)
        await conn.execute("DELETE FROM orders WHERE id=$1", order_id)
    return JSONResponse({"ok": True})
