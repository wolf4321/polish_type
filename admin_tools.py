"""Админ-утилиты диагностики: сырой заказ Woo, массовое исправление seller_account, статусы PrestaShop. Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    JSONResponse,
    Query,
    Request,
    SYNC_ENABLED,
    WOO_KEY,
    WOO_SECRET,
    WOO_URL,
    _http_session,
    aiohttp,
    b64encode,
    get_current_user,
    get_db_pool,
    has_perm,
    os,
)

router = APIRouter()

# ============================================================
# === Утилита: debug — raw WooCommerce order data ===
# ============================================================

@router.get("/admin/woo-debug")
async def woo_debug(request: Request, order_id: str = Query(None)):
    """Show raw WooCommerce line_items with meta_data for debugging."""
    # Был открыт всем: отдавал сырые заказы WooCommerce вместе
    # с персональными данными покупателей.
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)
    if not SYNC_ENABLED:
        return JSONResponse({"error": "Внешние API отключены (SYNC_ENABLED=false)"},
                            status_code=503)
    if not WOO_KEY or not WOO_SECRET:
        return JSONResponse({"error": "no woo keys"})
    async with _http_session() as session:
        if order_id:
            url = f"{WOO_URL}/wp-json/wc/v3/orders/{order_id}"
        else:
            url = f"{WOO_URL}/wp-json/wc/v3/orders?per_page=3&orderby=date&order=desc"
        auth = aiohttp.BasicAuth(WOO_KEY, WOO_SECRET)
        async with session.get(url, auth=auth, ssl=False) as resp:
            data = await resp.json(content_type=None)
    # Extract only line_items for clarity
    if isinstance(data, list):
        result = []
        for o in data:
            result.append({
                "id": o.get("id"),
                "line_items": [{
                    "name": li.get("name"),
                    "sku": li.get("sku"),
                    "meta_data": li.get("meta_data", []),
                    "variation_id": li.get("variation_id"),
                    "product_id": li.get("product_id"),
                } for li in o.get("line_items", [])]
            })
        return JSONResponse(result)
    else:
        return JSONResponse({
            "id": data.get("id"),
            "line_items": [{
                "name": li.get("name"),
                "sku": li.get("sku"),
                "meta_data": li.get("meta_data", []),
                "variation_id": li.get("variation_id"),
                "product_id": li.get("product_id"),
            } for li in data.get("line_items", [])]
        })


# ============================================================
# === Утилита: массовое обновление seller_account ===
# ============================================================

# GET, который меняет данные, — дыра. Cookie сессии стоит SameSite=lax,
# а это значит, что при переходе по внешней ссылке браузер всё равно
# приложит cookie. Достаточно было подсунуть залогиненному админу
# ссылку — и запрос выполнялся от его имени. POST браузер cross-site
# уже не отправит вместе с cookie.
@router.post("/admin/fix-seller-account")
async def fix_seller_account(request: Request):
    """Fix empty seller_account → 'mantrade' for existing Allegro orders."""
    # Был открыт всем: любой, кто знал URL, делал массовый UPDATE
    # по таблице заказов одним GET-запросом.
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        res = await conn.execute(
            "UPDATE orders SET seller_account='mantrade' WHERE source='allegro' AND (seller_account IS NULL OR seller_account='')"
        )
    return JSONResponse({"ok": True, "updated": str(res)})


# ============================================================
# === Утилита: вытянуть статусы PrestaShop ===
# ============================================================

@router.get("/admin/presta-states")
async def presta_states(request: Request):
    """Fetch order_states from both PrestaShop stores."""
    # Был открыт всем и обращался к API магазинов ключами
    # из окружения от имени анонимного посетителя.
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)
    if not SYNC_ENABLED:
        return JSONResponse({"error": "Внешние API отключены (SYNC_ENABLED=false)"},
                            status_code=503)
    results = {}
    stores = [
        ("oteko", "https://oteko.pl", os.getenv("PRESTA_OTEKO_KEY", "")),
        ("cieplarnia", "https://cieplarnia.pl", os.getenv("PRESTA_CIEP_KEY", "")),
    ]
    async with _http_session() as session:
        for name, base_url, key in stores:
            if not key:
                results[name] = "no key"
                continue
            try:
                auth = b64encode(f"{key}:".encode()).decode()
                url = f"{base_url}/api/order_states?output_format=JSON&display=full"
                async with session.get(url, headers={"Authorization": f"Basic {auth}"}, timeout=aiohttp.ClientTimeout(total=15)) as resp:
                    if resp.status == 200:
                        data = await resp.json(content_type=None)
                        states_raw = data.get("order_states", [])
                        mapped = {}
                        for st in states_raw:
                            sid = str(st.get("id", ""))
                            # name может быть список (мультиязычность) или строка
                            nm = st.get("name", "")
                            if isinstance(nm, list):
                                nm = nm[0].get("value", "") if nm else ""
                            elif isinstance(nm, dict):
                                nm = nm.get("value", "") or nm.get("language", "")
                            mapped[sid] = nm
                        results[name] = mapped
                    else:
                        results[name] = f"HTTP {resp.status}"
            except Exception as e:
                results[name] = str(e)
    return JSONResponse(results)
