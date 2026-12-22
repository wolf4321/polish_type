"""
Цены oteko.pl → каталог панели (для ручных заказов).

Раз в день (и по кнопке админа) читаем товары и вариации oteko.pl через
WooCommerce API и записываем цену брутто в products.price_pln. Товар каталога
ищем по коду: SKU/EAN вариации должен совпасть с кодом товара в каталоге.
Заказы не трогаем — только колонку цены в каталоге.

/admin/oteko-prices?dry=1 — только посмотреть, что совпало (ничего не пишет).
"""
import asyncio
import re
from datetime import datetime

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

from main import (  # noqa: E402 — модуль подключается в конце main.py
    WOO_OTEKO_KEY,
    WOO_OTEKO_SECRET,
    WOO_OTEKO_URL,
    _http_session,
    _woo_auth_header,
    get_current_user,
    get_db_pool,
    has_perm,
)

router = APIRouter()
_STATE = {"running": False, "last": None}

_CODE_KEYS = re.compile(r"ean|gtin|barcode|global_unique|isbn|upc", re.I)


async def _ensure_columns(conn):
    await conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS price_pln NUMERIC(10,2)")
    await conn.execute("ALTER TABLE products ADD COLUMN IF NOT EXISTS price_updated_at TIMESTAMP")


def _codes_of(item: dict) -> set:
    out = set()
    for k in ("sku", "global_unique_id"):
        v = str(item.get(k) or "").strip()
        if v:
            out.add(v)
    for m in item.get("meta_data") or []:
        if _CODE_KEYS.search(str(m.get("key") or "")):
            v = str(m.get("value") or "").strip()
            if v and len(v) <= 40:
                out.add(v)
    return out


def _internal(woo_id) -> str:
    """Внутренний код позиции oteko в каталоге панели (по id товара/вариации в WooCommerce)."""
    return f"OTK-{woo_id}"


_SKIP_IMPORT = re.compile(r"szklarn|komorow|\blit[ya]\b|p[lł]yt", re.I)
_ACCESSORY = re.compile(r"profil|ta[sś]m|podk[lł]ad|wkr[eę]t|uszczel|z[lł][aą]cz|listw|ceownik|k[aą]townik|"
                        r"zaśle|zasle|klej|silikon|uchwyt|kolan|rynn|zawias|klamk", re.I)


async def _get_all(session, url, params):
    items, page = [], 1
    while True:
        p = dict(params, page=page, per_page=100)
        async with session.get(url, headers=_woo_auth_header(WOO_OTEKO_KEY, WOO_OTEKO_SECRET),
                               params=p, ssl=True) as r:
            if r.status != 200:
                raise RuntimeError(f"{url}: HTTP {r.status} {(await r.text())[:150]}")
            batch = await r.json()
        items.extend(batch)
        if len(batch) < 100 or page >= 50:
            return items
        page += 1
        await asyncio.sleep(0.3)


async def fetch_offers():
    """Все продаваемые позиции oteko: простые товары и вариации, с кодами и ценой брутто."""
    base = f"{WOO_OTEKO_URL}/wp-json/wc/v3/products"
    offers = []
    async with _http_session() as session:
        products = await _get_all(session, base, {"status": "publish"})
        for p in products:
            if p.get("type") == "variable":
                vars_ = await _get_all(session, f"{base}/{p['id']}/variations", {})
                for v in vars_:
                    attrs = " ".join(str(a.get("option") or "") for a in v.get("attributes") or [])
                    offers.append({"id": v["id"], "name": f"{p.get('name', '')} {attrs}".strip(),
                                   "price": v.get("price"), "codes": _codes_of(v) | {_internal(v["id"])},
                                   "weight": v.get("weight") or p.get("weight")})
                await asyncio.sleep(0.2)
            else:
                offers.append({"id": p["id"], "name": p.get("name", ""),
                               "price": p.get("price"), "codes": _codes_of(p) | {_internal(p["id"])},
                               "weight": p.get("weight")})
    return offers


async def run(dry: bool = False):
    if _STATE["running"]:
        return {"ok": False, "error": "już działa"}
    _STATE["running"] = True
    try:
        offers = await fetch_offers()
        pool = await get_db_pool()
        async with pool.acquire() as conn:
            await _ensure_columns(conn)
            rows = await conn.fetch("""
                SELECT pc.code, p.id FROM product_codes pc JOIN products p ON p.id=pc.product_id
                WHERE p.active""")
            by_code = {}
            for r in rows:
                by_code.setdefault(r["code"], set()).add(r["id"])
            matched, unmatched, ambiguous = {}, [], 0
            for o in offers:
                try:
                    price = round(float(o["price"]), 2)
                except (TypeError, ValueError):
                    continue
                if price <= 0:
                    continue
                pids = set()
                for c in o["codes"]:
                    pids |= by_code.get(c, set())
                if len(pids) == 1:
                    matched[next(iter(pids))] = (price, o["name"])
                elif len(pids) > 1:
                    ambiguous += 1
                else:
                    unmatched.append(o["name"])
            if not dry:
                for pid, (price, _) in matched.items():
                    await conn.execute(
                        "UPDATE products SET price_pln=$1, price_updated_at=NOW() WHERE id=$2", price, pid)
        res = {"ok": True, "dry": dry, "offers": len(offers), "matched": len(matched),
               "ambiguous": ambiguous, "unmatched": len(unmatched),
               "unmatched_sample": unmatched[:15],
               "with_codes": sum(1 for o in offers if o["codes"]),
               "sample_codes": [sorted(o["codes"])[:3] for o in offers[:5]],
               "at": datetime.now().isoformat(timespec="seconds")}
        _STATE["last"] = res
        print(f"[oteko-prices] {'проверка' if dry else 'обновлено'}: {res['matched']} из {res['offers']} позиций")
        return res
    except Exception as e:
        print(f"[oteko-prices] ошибка: {e}")
        return {"ok": False, "error": str(e)[:300]}
    finally:
        _STATE["running"] = False


def _is_accessory(name: str) -> bool:
    """Листы и теплицы в каталоге уже есть под своими названиями — их не дублируем."""
    if _ACCESSORY.search(name or ""):
        return True
    return not _SKIP_IMPORT.search(name or "")


async def import_unmatched(dry: bool = True):
    """Аксессуары oteko, которых нет в каталоге → новые товары каталога
    с внутренним кодом OTK-<id>, кодами сайта, ценой и весом с сайта (если указан)."""
    if _STATE["running"]:
        return {"ok": False, "error": "już działa"}
    _STATE["running"] = True
    try:
        offers = await fetch_offers()
        pool = await get_db_pool()
        async with pool.acquire() as conn:
            await _ensure_columns(conn)
            have = {r["code"] for r in await conn.fetch(
                "SELECT pc.code FROM product_codes pc JOIN products p ON p.id=pc.product_id")}
            new, skipped = [], []
            for o in offers:
                try:
                    price = round(float(o["price"]), 2)
                except (TypeError, ValueError):
                    price = None
                if o["codes"] & have:
                    continue
                if not _is_accessory(o["name"]):
                    skipped.append(o["name"])
                    continue
                try:
                    w = round(float(str(o.get("weight") or "").replace(",", ".")), 3) or None
                except ValueError:
                    w = None
                new.append((o, price if price and price > 0 else None, w))
            if not dry:
                async with conn.transaction():
                    for o, price, w in new:
                        pid = await conn.fetchval(
                            "INSERT INTO products (name, category, product_type, attrs, weight_kg, active, "
                            "price_pln, price_updated_at) VALUES ($1,'oteko.pl (import)','Akcesoria','{}',$2,TRUE,$3,"
                            "CASE WHEN $3::numeric IS NULL THEN NULL ELSE NOW() END) RETURNING id",
                            o["name"][:500], w, price)
                        codes = [(_internal(o["id"]), "kod wewn.")] + \
                                [(c, "OTEKO") for c in sorted(o["codes"]) if c != _internal(o["id"])]
                        for code, label in codes:
                            await conn.execute(
                                "INSERT INTO product_codes (product_id, code, label) VALUES ($1,$2,$3) "
                                "ON CONFLICT DO NOTHING", pid, code[:64], label)
        res = {"ok": True, "dry": dry, "offers": len(offers), "new": len(new),
               "with_weight": sum(1 for _, _, w in new if w), "with_price": sum(1 for _, p, _ in new if p),
               "skipped_not_accessory": len(skipped), "skipped_sample": skipped[:10],
               "new_sample": [o["name"] for o, _, _ in new[:15]]}
        print(f"[oteko-import] {'проверка' if dry else 'добавлено'}: {len(new)} аксессуаров")
        return res
    except Exception as e:
        print(f"[oteko-import] ошибка: {e}")
        return {"ok": False, "error": str(e)[:300]}
    finally:
        _STATE["running"] = False


@router.get("/admin/oteko-import")
async def admin_oteko_import(request: Request, dry: int = 1):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if not (WOO_OTEKO_KEY and WOO_OTEKO_SECRET):
        return JSONResponse({"ok": False, "error": "brak kluczy WOO_OTEKO"})
    return JSONResponse(await import_unmatched(dry=bool(dry)))


async def scheduled():
    if WOO_OTEKO_KEY and WOO_OTEKO_SECRET:
        await run(dry=False)


@router.get("/admin/oteko-prices")
async def admin_oteko_prices(request: Request, dry: int = 1):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if not (WOO_OTEKO_KEY and WOO_OTEKO_SECRET):
        return JSONResponse({"ok": False, "error": "brak kluczy WOO_OTEKO"})
    return JSONResponse(await run(dry=bool(dry)))
