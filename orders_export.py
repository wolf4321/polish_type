"""Экспорт заказов в CSV/XLSX (/api/orders/export). Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    JSONResponse,
    PAY_BUCKETS,
    PAY_BUCKET_SQL,
    Query,
    Request,
    StreamingResponse,
    _status_pl,
    date,
    datetime,
    get_current_user,
    get_db_pool,
    has_perm,
    io,
    json,
    log_action,
)
from short_names import short_item as _short_item, order_has_greenhouse as _order_has_gh  # noqa: E402

router = APIRouter()

# ============================================================
# === API: Экспорт заказов в CSV ===
# ============================================================

EXPORT_HEADERS = [
    "Data", "Konfiguracja", "Cena brutto szt.", "Wartość brutto",
    "Dostawa", "Razem zamówienie", "Status", "Płatność",
    "Produkt (krótko)", "Telefon", "Adres", "NIP", "Dane do faktury", "Komentarz",
    "Nr zamówienia", "Źródło", "Konto", "Klient", "Waga (kg)",
    "Produkt",
]
EXPORT_WIDTHS = [18, 16, 18, 14, 12, 14, 22, 20, 55, 16, 35, 16, 30, 30, 14, 14, 14, 20, 11, 50]


def order_row_data(r):
    """Одна строка выгрузки заказа (общая для «Заказы» и «Маршруты»)."""
    items = []
    try:
        items = json.loads(r["items_json"] or "[]")
    except Exception:
        pass
    if not items:
        items = [{"name": "", "full_name": "", "qty": 1, "price": "0", "sku": ""}]

    total_val = float(r["total"] or 0)
    ship_cost = float(r["shipping_cost"] or 0) if r.get("shipping_cost") else 0.0
    src_lower = (r["source"] or "").lower()
    # Allegro, manual, and WooCommerce (dobraszklarnia) prices are already brutto
    # PrestaShop (oteko, cieplarnia) prices are netto
    is_brutto_source = src_lower in ("allegro", "erli", "manual", "dobraszklarnia") \
        or any(isinstance(it, dict) and it.get("gross") for it in items)  # oteko из WooCommerce

    # Address
    addr_parts = []
    if r["customer_city"]:
        addr_parts.append(r["customer_city"])
    if r["customer_address"]:
        addr_parts.append(r["customer_address"])
    if r["customer_zip"]:
        addr_parts.append(r["customer_zip"])
    addr_str = ", ".join(addr_parts)

    comment = r.get("customer_comment") or r.get("note") or ""
    status_pl = _status_pl(r["status"])
    order_date = r["external_created"] if r["external_created"] else r["created_at"]
    order_id = r.get("external_id") or str(r.get("id", ""))

    # Build concatenated product name and price formula
    product_parts = []
    short_parts = []   # короткие названия для склада и водителей
    price_parts = []
    brutto_sum = 0.0
    _has_gh = _order_has_gh(items)
    for it in items:
        item_name = it.get("full_name") or it.get("name") or ""
        item_qty = int(it.get("qty", 1))
        item_price_raw = float(it.get("price") or 0)

        if is_brutto_source or it.get("gross") is True:
            brutto_per_unit = item_price_raw
        else:
            brutto_per_unit = round(item_price_raw * 1.23, 2)

        brutto_total_item = round(brutto_per_unit * item_qty, 2)
        brutto_sum += brutto_total_item

        # Product: "{qty}szt {name}" — but skip qty prefix if name already starts with digits+szt
        import re as _re_qty
        if _re_qty.match(r'^\d+\s*szt\b', item_name, _re_qty.IGNORECASE):
            product_parts.append(item_name)
        else:
            product_parts.append(f"{item_qty}szt {item_name}")
        short_parts.append(_short_item(item_qty, item_name, src_lower, _has_gh))

        # Price formula: "qty*price" or just "price" if qty==1
        brutto_int = int(brutto_per_unit) if brutto_per_unit == int(brutto_per_unit) else brutto_per_unit
        if item_qty == 1:
            price_parts.append(str(brutto_int))
        else:
            price_parts.append(f"{item_qty}*{brutto_int}")

    product_str = "+".join(product_parts)
    price_formula = "+".join(price_parts)
    brutto_sum = round(brutto_sum, 2)

    # If single item with qty=1, keep price as number
    cena_val = price_formula
    if len(items) == 1 and int(items[0].get("qty", 1)) == 1:
        cena_val = brutto_sum

    row_data = [
        order_date,                                     # Data
        r.get("configuration") or "",                   # Konfiguracja
        cena_val,                                       # Cena brutto szt. (formula)
        brutto_sum,                                     # Wartość brutto (sum of all items)
        ship_cost,                                      # Dostawa
        total_val,                                      # Razem zamówienie
        status_pl,                                      # Status
        r.get("payment_method") or "",                  # Płatność
        " / ".join(short_parts),                        # Produkt (krótko)
        r["customer_phone"] or "",                      # Telefon
        addr_str,                                       # Adres
        r.get("invoice_nip") or "",                     # NIP
        r.get("invoice_data") or "",                    # Dane do faktury
        comment,                                        # Komentarz
        order_id,                                       # Nr zamówienia
        r["source"] or "",                              # Źródło
        r.get("seller_account") or "",                  # Konto
        r.get("customer_name") or "",                   # Klient
        float(r["weight_kg"]) if r.get("weight_kg") is not None else "",  # Waga (kg)
        product_str,                                    # Produkt (concatenated)
    ]
    return row_data


@router.get("/api/orders/export")
async def export_orders(
    request: Request,
    source: str = Query(None),
    seller: str = Query(None),
    status: str = Query(None),
    exported: str = Query(None),
    date_from: str = Query(None),
    date_to:   str = Query(None),
    ids: str = Query(None),
    fmt: str = Query("csv"),
    pay: str = Query(None),
):
    user = await get_current_user(request)
    if not user or not has_perm(user, "export"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    conditions = ["1=1"]
    params = []

    # Export selected IDs (checkboxes)
    if ids:
        id_list = [int(x) for x in ids.split(",") if x.strip().isdigit()]
        if id_list:
            params.append(id_list)
            conditions.append(f"id = ANY(${len(params)})")

    if source:
        params.append(source)
        conditions.append(f"source = ${len(params)}")
    if seller:
        params.append(seller)
        conditions.append(f"seller_account = ${len(params)}")
    if status:
        params.append(status)
        conditions.append(f"status = ${len(params)}")
    if exported == "yes":
        conditions.append("exported = TRUE")
    elif exported == "no":
        conditions.append("(exported IS NULL OR exported = FALSE)")
    if date_from:
        params.append(date.fromisoformat(date_from))
        conditions.append(f"COALESCE(external_created, created_at)::date >= ${len(params)}")
    if date_to:
        params.append(date.fromisoformat(date_to))
        conditions.append(f"COALESCE(external_created, created_at)::date <= ${len(params)}")

    pays = [x.strip() for x in (pay or "").split(",") if x.strip() in PAY_BUCKETS]
    if pays and len(pays) < len(PAY_BUCKETS) and not ids:
        params.append(pays)
        conditions.append(f"{PAY_BUCKET_SQL} = ANY(${len(params)})")

    where = " AND ".join(conditions)

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT * FROM orders WHERE {where} ORDER BY COALESCE(external_created, created_at) DESC",
            *params
        )
        # Auto-mark exported orders + log for undo
        if rows:
            exported_ids = [r["id"] for r in rows]
            await conn.execute(
                "UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2)",
                datetime.now(), exported_ids,
            )
            # Log this export for undo capability
            await conn.execute(
                "INSERT INTO export_log (user_email, order_ids, orders_count) VALUES ($1, $2, $3)",
                user.get("email", ""), exported_ids, len(exported_ids),
            )
            await log_action(conn, user, "export", exported_ids,
                             old_value="0", new_value="1",
                             label="%d шт." % len(exported_ids))

    # --- XLSX export (openpyxl) — one row per order, items concatenated ---
    from openpyxl import Workbook
    from openpyxl.styles import Font, PatternFill, Alignment, Border, Side

    wb = Workbook()
    ws = wb.active
    ws.title = "Zamówienia"

    # Header row — matching desired column order
    headers = [
        "Data", "Konfiguracja", "Cena brutto szt.", "Wartość brutto",
        "Dostawa", "Razem zamówienie", "Status", "Płatność",
        "Produkt (krótko)", "Telefon", "Adres", "NIP", "Dane do faktury", "Komentarz",
        "Nr zamówienia", "Źródło", "Konto", "Klient", "Waga (kg)",
        "Produkt",
    ]
    header_font = Font(name="Arial", bold=True, color="FFFFFF", size=11)
    header_fill = PatternFill("solid", fgColor="1a1a2e")
    header_align = Alignment(horizontal="center", vertical="center", wrap_text=True)
    thin_border = Border(
        left=Side(style="thin", color="E5E7EB"),
        right=Side(style="thin", color="E5E7EB"),
        bottom=Side(style="thin", color="E5E7EB"),
        top=Side(style="thin", color="E5E7EB"),
    )

    for col_idx, h in enumerate(headers, 1):
        cell = ws.cell(row=1, column=col_idx, value=h)
        cell.font = header_font
        cell.fill = header_fill
        cell.alignment = header_align
        cell.border = thin_border

    # Data rows — one row per order
    data_font = Font(name="Arial", size=10)
    date_fmt = "DD.MM.YYYY HH:MM"
    current_row = 2

    for r in rows:
        row_data = order_row_data(r)

        for col_idx, val in enumerate(row_data, 1):
            cell = ws.cell(row=current_row, column=col_idx, value=val)
            cell.font = data_font
            cell.border = thin_border

        # Format date cell
        date_cell = ws.cell(row=current_row, column=1)
        if date_cell.value and hasattr(date_cell.value, 'strftime'):
            date_cell.number_format = date_fmt

        # Format money cells (Wartość brutto=4, Dostawa=5, Razem=6)
        for money_col in [4, 5, 6]:
            c = ws.cell(row=current_row, column=money_col)
            if c.value != "" and isinstance(c.value, (int, float)):
                c.number_format = '#,##0.00'

        current_row += 1

    # Column widths
    col_widths = [18, 16, 18, 14, 12, 14, 22, 20, 55, 16, 35, 16, 30, 30, 14, 14, 14, 20, 11, 50]
    for i, w in enumerate(col_widths, 1):
        if i <= len(headers):
            ws.column_dimensions[ws.cell(row=1, column=i).column_letter].width = w

    # Freeze header
    ws.freeze_panes = "A2"

    # Auto-filter
    last_col_letter = ws.cell(row=1, column=len(headers)).column_letter
    ws.auto_filter.ref = f"A1:{last_col_letter}{current_row - 1}"

    # Save to bytes
    output = io.BytesIO()
    wb.save(output)
    output.seek(0)

    filename = f"orders_{date.today().isoformat()}.xlsx"
    return StreamingResponse(
        iter([output.getvalue()]),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename={filename}"}
    )
