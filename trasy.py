"""
Trasy — рабочий лист логиста: заказы к доставке на карте, рейсы по весу машины,
порядок остановок, лист водителю и SMS клиентам. Заменяет Delivery Zone Manager.

Ничего в заказах не меняет: только читает их. Своё хранит в таблицах
trasy_routes (сохранённые рейсы) и geocode_cache (координаты адресов).
"""
import asyncio
import json
import re
import time
from datetime import date

import aiohttp
from fastapi import APIRouter, Request
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse
from fastapi.templating import Jinja2Templates

from main import get_current_user, get_db_pool, has_perm  # noqa: E402 — подключается в конце main.py
from order_core import PAY_BUCKET_SQL  # noqa: E402
from short_names import order_short_lines, greenhouse_length  # noqa: E402

router = APIRouter()
templates = Jinja2Templates(directory="templates")

DEPOT = {"name": "Magazyn Kępina", "address": "Kępina 5B, 05-600 Kępina",
         "lat": 51.84519, "lon": 20.87984}
CAPACITY_KG = 1500
UA = "EKOMAT-panel/1.0 (trasy; ekomat.bd-subbota.info)"

# Типы заказов на карте (цвет точки). Логист сам добавляет/меняет; «last» — только в конец рейса.
DEFAULT_TYPES = [
    {"key": "szkl", "name": "Szklarnia", "color": "#16a34a", "last": False},
    {"key": "poli", "name": "Poliwęglan / akcesoria", "color": "#2563eb", "last": False},
    {"key": "koniec", "name": "Tylko na koniec trasy", "color": "#dc2626", "last": True},
]
ROUTER = "https://routing.openstreetmap.de/routed-car"

# Сколько дней назад смотреть невыгруженные заказы
PENDING_DAYS = 45
EXCLUDE_STATUS = r"(cancel|anul|refund|zwrot|fail|payment_error)"


async def init_tables(conn):
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS geocode_cache (
            key        TEXT PRIMARY KEY,
            lat        DOUBLE PRECISION,
            lon        DOUBLE PRECISION,
            precision  VARCHAR(20) DEFAULT '',
            label      TEXT DEFAULT '',
            updated_at TIMESTAMP DEFAULT NOW()
        )""")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS trasy_routes (
            id         SERIAL PRIMARY KEY,
            day        DATE NOT NULL,
            name       VARCHAR(100) DEFAULT '',
            order_ids  INTEGER[] DEFAULT '{}',
            start_time VARCHAR(5) DEFAULT '07:00',
            created_by VARCHAR(200) DEFAULT '',
            updated_at TIMESTAMP DEFAULT NOW()
        )""")
    await conn.execute("""
        CREATE TABLE IF NOT EXISTS trasy_order_meta (
            order_id   INTEGER PRIMARY KEY,
            type_key   VARCHAR(40) DEFAULT '',
            updated_by VARCHAR(200) DEFAULT '',
            updated_at TIMESTAMP DEFAULT NOW()
        )""")
    await conn.execute("ALTER TABLE trasy_order_meta ADD COLUMN IF NOT EXISTS edits JSONB DEFAULT '{}'::jsonb")
    # stage: '' — пул (новые), 'real' — на реализации (логист взял в работу)
    await conn.execute("ALTER TABLE trasy_order_meta ADD COLUMN IF NOT EXISTS stage VARCHAR(20) DEFAULT ''")
    await conn.execute("ALTER TABLE trasy_order_meta ADD COLUMN IF NOT EXISTS real_no INTEGER")
    await conn.execute("ALTER TABLE trasy_routes ADD COLUMN IF NOT EXISTS status VARCHAR(20) DEFAULT 'open'")
    await conn.execute("ALTER TABLE trasy_routes ADD COLUMN IF NOT EXISTS done_at TIMESTAMP")
    # Право «trasy»: один раз выдаём тем, кто сейчас выгружает заказы (логист)
    done = await conn.fetchval("SELECT value FROM app_settings WHERE key='migration:trasy_perm_v1'")
    if not done:
        rows = await conn.fetch("SELECT id, permissions FROM users WHERE permissions LIKE '%export%'")
        n = 0
        for r in rows:
            perms = [p for p in (r["permissions"] or "").split(",") if p]
            if "export" in perms and "trasy" not in perms:
                perms.append("trasy")
                await conn.execute("UPDATE users SET permissions=$1 WHERE id=$2", ",".join(perms), r["id"])
                n += 1
        await conn.execute("INSERT INTO app_settings (key, value, updated_at) VALUES "
                           "('migration:trasy_perm_v1', $1, NOW()) ON CONFLICT (key) DO NOTHING", str(n))
        print(f"[startup] право trasy выдано: {n}")


def _addr_key(zip_, city, street):
    s = f"{street}|{zip_}|{city}".lower()
    return re.sub(r"\s+", " ", s).strip()


def _split_address(row):
    """Ручные заказы хранят всё в одной строке: «Cytrynowa 26B, 76-251 Słupsk»."""
    street = (row["customer_address"] or "").strip()
    zip_ = (row["customer_zip"] or "").strip()
    city = (row["customer_city"] or "").strip()
    if not zip_:
        m = re.search(r"\b(\d{2})\s*-\s*(\d{3})\b", street)
        if m:
            zip_ = f"{m.group(1)}-{m.group(2)}"
            rest = street[m.end():].strip(" ,")
            head = street[:m.start()].strip(" ,")
            if not city and rest:
                city = rest
            street = head
            if not street and city:       # «Skotnica, 46-320» — улица = деревня
                street = city
    elif re.fullmatch(r"\d{5}", zip_):
        zip_ = zip_[:2] + "-" + zip_[2:]
    return zip_, city, street


def _edits(raw):
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            raw = {}
    return raw if isinstance(raw, dict) else {}


def _addr_for(row, ed):
    """(ключ кэша, индекс, город, улица, свободный адрес). Логист мог поправить адрес в листе."""
    free = (ed.get("address") or "").strip()
    if free:
        return "ov|" + re.sub(r"\s+", " ", free.lower()), "", "", "", free
    zip_, city, street = _split_address(row)
    return _addr_key(zip_, city, street), zip_, city, street, ""


async def _number_real(conn, ids):
    """Номер на реализации: каждому взятому в работу заказу — свой постоянный номер
    (следующий после самого большого среди тех, что сейчас на реализации), по дате заказа.
    Когда на реализации пусто, счёт снова начинается с 1."""
    if not ids:
        return
    todo = await conn.fetch(
        "SELECT o.id FROM orders o LEFT JOIN trasy_order_meta m ON m.order_id=o.id "
        "WHERE o.id = ANY($1::int[]) AND (m.real_no IS NULL OR COALESCE(m.stage,'')<>'real') "
        "ORDER BY COALESCE(o.external_created, o.created_at), o.id", ids)
    if not todo:
        return
    top = await conn.fetchval("SELECT COALESCE(MAX(real_no),0) FROM trasy_order_meta WHERE stage='real' "
                              "AND NOT (order_id = ANY($1::int[]))", [r["id"] for r in todo])
    for k, r in enumerate(todo, 1):
        await conn.execute(
            "INSERT INTO trasy_order_meta (order_id, real_no) VALUES ($1,$2) "
            "ON CONFLICT (order_id) DO UPDATE SET real_no=$2", r["id"], top + k)


def _max_sheet_mm(lines):
    best = 0
    for ln in lines:
        for a, b in re.findall(r"(\d{3,4})\*(\d{3,4})\s*mm", ln):
            best = max(best, int(a), int(b))
        m = re.search(r"Profil.*?(\d+(?:,\d+)?) m\b", ln)
        if m:
            best = max(best, int(float(m.group(1).replace(",", ".")) * 1000))
    return best


@router.get("/trasy", response_class=HTMLResponse)
async def trasy_page(request: Request):
    user = await get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    if not has_perm(user, "trasy"):
        return RedirectResponse("/orders", status_code=302)
    return templates.TemplateResponse(request=request, name="trasy.html",
                                      context={"user": user, "depot": DEPOT, "capacity": CAPACITY_KG})


@router.get("/api/trasy/orders")
async def trasy_orders(request: Request, day: str = None):
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    try:
        d = date.fromisoformat(day) if day else date.today()
    except ValueError:
        d = date.today()
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        routes = await conn.fetch("SELECT id, name, order_ids, start_time, status FROM trasy_routes "
                                  "WHERE day=$1 ORDER BY id", d)
        in_routes = sorted({i for r in routes for i in (r["order_ids"] or [])})
        # заказы в незавершённых рейсах других дней — показываем их день, в пул не кладём
        other = {}
        for r in await conn.fetch("SELECT day, order_ids FROM trasy_routes WHERE day<>$1 AND COALESCE(status,'open')<>'done'", d):
            for i in (r["order_ids"] or []):
                other.setdefault(i, r["day"].isoformat())
        real_ids = [r["order_id"] for r in await conn.fetch("SELECT order_id FROM trasy_order_meta WHERE stage='real'")]
        in_routes = sorted(set(in_routes) | set(real_ids))
        rows = await conn.fetch(f"""
            SELECT id, source, seller_account, external_id, status, customer_name, customer_phone,
                   customer_zip, customer_city, customer_address, total, items_json, payment_method,
                   shipping_method, weight_kg, is_priority, exported, customer_comment, note,
                   external_created, created_at, {PAY_BUCKET_SQL} AS pay
            FROM orders
            WHERE id = ANY($1::int[])
               OR (NOT COALESCE(exported, FALSE)
                   AND COALESCE(status, '') !~* '{EXCLUDE_STATUS}'
                   AND COALESCE(external_created, created_at) > NOW() - INTERVAL '{PENDING_DAYS} days')
            ORDER BY COALESCE(external_created, created_at)""", in_routes)
        meta_rows = await conn.fetch(
            "SELECT order_id, type_key, edits, stage, real_no FROM trasy_order_meta WHERE order_id = ANY($1::int[])",
            [r["id"] for r in rows])
        meta = {m["order_id"]: m for m in meta_rows}
        keys = {}
        out = []
        for r in rows:
            m = meta.get(r["id"])
            ed = _edits(m["edits"]) if m else {}
            key, zip_, city, street, free = _addr_for(r, ed)
            keys[r["id"]] = key
            z0, c0, s0 = _split_address(r)
            try:
                items = json.loads(r["items_json"] or "[]")
            except Exception:
                items = []
            lines_orig = order_short_lines(items, r["source"])
            el = ed.get("lines")
            lines_all = [{"t": str(x.get("t") or ""), "h": bool(x.get("h"))} for x in el] \
                if isinstance(el, list) else [{"t": t, "h": False} for t in lines_orig]
            lines = [x["t"] for x in lines_all if not x["h"] and x["t"].strip()]
            no_w = sum(1 for it in items if not it.get("weight"))
            cod = r["pay"] == "cod" or "pobran" in (r["shipping_method"] or "").lower()
            out.append({
                "id": r["id"], "source": r["source"], "seller": r["seller_account"] or "",
                "ext": r["external_id"], "status": r["status"] or "",
                "name": r["customer_name"] or "", "phone": (ed.get("phone") or r["customer_phone"] or ""),
                "phone_orig": r["customer_phone"] or "",
                "zip": zip_, "city": city, "street": street, "free_addr": free,
                "addr_orig": ", ".join(x for x in [s0, f"{z0} {c0}".strip()] if x),
                "lines": lines, "lines_all": lines_all, "lines_orig": lines_orig,
                "edited": bool(ed.get("phone") or free or isinstance(el, list)), "weight": float(r["weight_kg"] or 0),
                "weight_unknown": (not r["weight_kg"]) or no_w > 0,
                "max_len_mm": _max_sheet_mm(lines),
                "greenhouse": any(greenhouse_length(it.get("full_name") or it.get("name") or "")
                                  for it in items),
                "total": float(r["total"] or 0), "cod": cod, "priority": bool(r["is_priority"]),
                "exported": bool(r["exported"]),
                "comment": (r["customer_comment"] or "")[:300], "note": (r["note"] or "")[:300],
                "created": (r["external_created"] or r["created_at"]).isoformat() if (r["external_created"] or r["created_at"]) else "",
                "geo": None,
            })
        for o in out:
            o["type"] = (meta[o["id"]]["type_key"] if o["id"] in meta else "") or ""
            o["stage"] = (meta[o["id"]]["stage"] if o["id"] in meta else "") or ""
            o["real_no"] = meta[o["id"]]["real_no"] if o["id"] in meta else None
            o["other_day"] = other.get(o["id"], "")
        types = await _get_types(conn)
        if keys:
            geo = await conn.fetch("SELECT key, lat, lon, precision FROM geocode_cache WHERE key = ANY($1)",
                                   list(set(keys.values())))
            g = {x["key"]: x for x in geo}
            for o in out:
                x = g.get(keys[o["id"]])
                if x:
                    o["geo"] = {"lat": x["lat"], "lon": x["lon"], "precision": x["precision"]} if x["lat"] else {"fail": True}
    return JSONResponse({
        "day": d.isoformat(), "depot": DEPOT, "capacity": CAPACITY_KG, "orders": out, "types": types,
        "routes": [{"id": r["id"], "name": r["name"], "order_ids": list(r["order_ids"] or []),
                    "start_time": r["start_time"] or "07:00", "status": r["status"] or "open"} for r in routes],
    })


# ── Геокодирование: Nominatim (OpenStreetMap), не чаще 1 запроса в секунду ──
_geo_lock = asyncio.Lock()
_geo_last = [0.0]


async def _nominatim(session, params):
    async with _geo_lock:
        wait = 1.1 - (time.monotonic() - _geo_last[0])
        if wait > 0:
            await asyncio.sleep(wait)
        _geo_last[0] = time.monotonic()
        p = {"format": "jsonv2", "limit": 1, "countrycodes": "pl", **params}
        async with session.get("https://nominatim.openstreetmap.org/search", params=p,
                               headers={"User-Agent": UA, "Accept-Language": "pl"},
                               timeout=aiohttp.ClientTimeout(total=15)) as resp:
            if resp.status != 200:
                return None
            data = await resp.json()
            return data[0] if data else None


async def _geocode(session, zip_, city, street, free=""):
    tries = []
    if free:
        tries.append(("street", {"q": free}))
        m = re.search(r"\b\d{2}-\d{3}\b", free)
        if m:
            tries.append(("zip", {"postalcode": m.group(0)}))
    if street:
        tries.append(("street", {"street": street, "postalcode": zip_, "city": city} if zip_ else
                      {"street": street, "city": city}))
        tries.append(("street", {"q": f"{street}, {zip_} {city}".strip(", ")}))
    if zip_:
        tries.append(("zip", {"postalcode": zip_, "city": city} if city else {"postalcode": zip_}))
    if city:
        tries.append(("city", {"city": city}))
    for prec, params in tries:
        params = {k: v for k, v in params.items() if v}
        if not params:
            continue
        try:
            hit = await _nominatim(session, params)
        except Exception as e:
            print(f"[trasy] geocode {params}: {e}")
            hit = None
        if hit:
            return float(hit["lat"]), float(hit["lon"]), prec, hit.get("display_name", "")[:300]
    return None


@router.post("/api/trasy/geocode")
async def trasy_geocode(request: Request):
    """Геокодирует до 12 заказов за вызов (страница зовёт повторно, пока есть что считать)."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    ids = [int(x) for x in (body.get("ids") or []) if str(x).isdigit()][:12]
    force = bool(body.get("force"))
    pool = await get_db_pool()
    res = {}
    async with pool.acquire() as conn:
        rows = await conn.fetch("SELECT o.id, o.customer_zip, o.customer_city, o.customer_address, m.edits "
                                "FROM orders o LEFT JOIN trasy_order_meta m ON m.order_id=o.id "
                                "WHERE o.id = ANY($1::int[])", ids)
    async with aiohttp.ClientSession() as session:
        for r in rows:
            key, zip_, city, street, free = _addr_for(r, _edits(r["edits"]))
            async with pool.acquire() as conn:
                if not force:
                    c = await conn.fetchrow("SELECT lat, lon, precision FROM geocode_cache WHERE key=$1", key)
                    if c:
                        res[r["id"]] = {"lat": c["lat"], "lon": c["lon"], "precision": c["precision"]} if c["lat"] else {"fail": True}
                        continue
            g = await _geocode(session, zip_, city, street, free)
            async with pool.acquire() as conn:
                await conn.execute(
                    "INSERT INTO geocode_cache (key, lat, lon, precision, label, updated_at) "
                    "VALUES ($1,$2,$3,$4,$5,NOW()) ON CONFLICT (key) DO UPDATE SET lat=EXCLUDED.lat, "
                    "lon=EXCLUDED.lon, precision=EXCLUDED.precision, label=EXCLUDED.label, updated_at=NOW()",
                    key, g[0] if g else None, g[1] if g else None, g[2] if g else "fail", g[3] if g else "")
            res[r["id"]] = {"lat": g[0], "lon": g[1], "precision": g[2]} if g else {"fail": True}
    return JSONResponse({"ok": True, "geo": res})


@router.post("/api/trasy/pin")
async def trasy_pin(request: Request):
    """Логист сам ставит точку на карте, если адрес не нашёлся или нашёлся не там."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    try:
        body = await request.json()
        oid, lat, lon = int(body["id"]), float(body["lat"]), float(body["lon"])
    except Exception:
        return JSONResponse({"ok": False, "error": "bad input"}, status_code=400)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        r = await conn.fetchrow("SELECT o.customer_zip, o.customer_city, o.customer_address, m.edits FROM orders o "
                                "LEFT JOIN trasy_order_meta m ON m.order_id=o.id WHERE o.id=$1", oid)
        if not r:
            return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
        key = _addr_for(r, _edits(r["edits"]))[0]
        await conn.execute(
            "INSERT INTO geocode_cache (key, lat, lon, precision, label, updated_at) VALUES ($1,$2,$3,'manual','',NOW()) "
            "ON CONFLICT (key) DO UPDATE SET lat=$2, lon=$3, precision='manual', updated_at=NOW()", key, lat, lon)
    return JSONResponse({"ok": True})


@router.post("/api/trasy/routes")
async def trasy_save(request: Request):
    """Сохраняет рейсы дня целиком (заменяет прежние на этот день)."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    try:
        d = date.fromisoformat(body.get("day"))
    except Exception:
        return JSONResponse({"ok": False, "error": "bad day"}, status_code=400)
    routes = body.get("routes") or []
    email = user.get("email", "") if isinstance(user, dict) else ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute("DELETE FROM trasy_routes WHERE day=$1", d)
            for r in routes[:20]:
                ids = [int(x) for x in (r.get("order_ids") or []) if str(x).isdigit()]
                st = r.get("start_time") or "07:00"
                if not re.fullmatch(r"\d{2}:\d{2}", st):
                    st = "07:00"
                status = "done" if r.get("status") == "done" else "open"
                await conn.execute(
                    "INSERT INTO trasy_routes (day, name, order_ids, start_time, created_by, status, done_at) "
                    "VALUES ($1,$2,$3,$4,$5,$6::varchar, CASE WHEN $6::varchar='done' THEN NOW() END)",
                    d, str(r.get("name") or "")[:100], ids, st, email, status)
                if ids:
                    if status == "open":
                        await _number_real(conn, ids)
                    # в открытом рейсе — «на реализации»; рейс завершён — заказ уходит из работы
                    await conn.execute(
                        "INSERT INTO trasy_order_meta (order_id, stage, updated_by, updated_at) "
                        "SELECT unnest($1::int[]), $2, $3, NOW() ON CONFLICT (order_id) DO UPDATE "
                        "SET stage=EXCLUDED.stage, updated_by=EXCLUDED.updated_by, updated_at=NOW()",
                        ids, "real" if status == "open" else "done", email)
    return JSONResponse({"ok": True})


async def _get_types(conn):
    raw = await conn.fetchval("SELECT value FROM app_settings WHERE key='trasy:types'")
    try:
        t = json.loads(raw) if raw else None
    except Exception:
        t = None
    return t if isinstance(t, list) and t else DEFAULT_TYPES


@router.post("/api/trasy/types")
async def trasy_types(request: Request):
    """Список типов целиком: [{key, name, color, last}]."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    out = []
    for t in (body.get("types") or [])[:20]:
        key = re.sub(r"[^a-z0-9_-]", "", str(t.get("key") or "").lower())[:40]
        name = str(t.get("name") or "").strip()[:60]
        color = str(t.get("color") or "#6b7280")
        if not re.fullmatch(r"#[0-9a-fA-F]{6}", color):
            color = "#6b7280"
        if key and name:
            out.append({"key": key, "name": name, "color": color, "last": bool(t.get("last"))})
    if not out:
        out = DEFAULT_TYPES
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute("INSERT INTO app_settings (key, value, updated_at) VALUES ('trasy:types', $1, NOW()) "
                           "ON CONFLICT (key) DO UPDATE SET value=$1, updated_at=NOW()", json.dumps(out, ensure_ascii=False))
    return JSONResponse({"ok": True, "types": out})


@router.post("/api/trasy/order-type")
async def trasy_order_type(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    try:
        body = await request.json()
        oid = int(body["id"])
    except Exception:
        return JSONResponse({"ok": False, "error": "bad input"}, status_code=400)
    key = re.sub(r"[^a-z0-9_-]", "", str(body.get("type") or "").lower())[:40]
    email = user.get("email", "") if isinstance(user, dict) else ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO trasy_order_meta (order_id, type_key, updated_by, updated_at) VALUES ($1,$2,$3,NOW()) "
            "ON CONFLICT (order_id) DO UPDATE SET type_key=$2, updated_by=$3, updated_at=NOW()", oid, key, email)
    return JSONResponse({"ok": True})


# ── Дороги: OSRM (routing.openstreetmap.de), с кэшем и не чаще 1 запроса в секунду ──
_road_cache = {}
_road_lock = asyncio.Lock()
_road_last = [0.0]


def _coords(body):
    pts = []
    for p in (body.get("coords") or [])[:80]:
        try:
            lat, lon = float(p[0]), float(p[1])
        except Exception:
            continue
        pts.append(f"{lon:.5f},{lat:.5f}")
    return pts


async def _osrm(path, params):
    key = path + "?" + "&".join(f"{k}={v}" for k, v in sorted(params.items()))
    if key in _road_cache:
        return _road_cache[key]
    async with _road_lock:
        wait = 1.05 - (time.monotonic() - _road_last[0])
        if wait > 0:
            await asyncio.sleep(wait)
        _road_last[0] = time.monotonic()
        async with aiohttp.ClientSession() as s:
            async with s.get(ROUTER + path, params=params, headers={"User-Agent": UA},
                             timeout=aiohttp.ClientTimeout(total=25)) as r:
                if r.status != 200:
                    return None
                j = await r.json()
    if j.get("code") != "Ok":
        return None
    if len(_road_cache) > 500:
        _road_cache.clear()
    _road_cache[key] = j
    return j


@router.post("/api/trasy/road")
async def trasy_road(request: Request):
    """Маршрут по дорогам через точки по порядку: линия, км, время в пути по отрезкам."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pts = _coords(await request.json())
    if len(pts) < 2:
        return JSONResponse({"ok": False})
    try:
        j = await _osrm("/route/v1/driving/" + ";".join(pts),
                        {"overview": "full", "geometries": "geojson"})
    except Exception as e:
        print(f"[trasy] road: {e}")
        j = None
    if not j:
        return JSONResponse({"ok": False})
    r = j["routes"][0]
    line = [[round(c[1], 5), round(c[0], 5)] for c in r["geometry"]["coordinates"]]
    if len(line) > 3000:
        step = len(line) // 3000 + 1
        line = line[::step] + [line[-1]]
    return JSONResponse({"ok": True, "km": round(r["distance"] / 1000, 1), "min": round(r["duration"] / 60),
                         "legs": [{"km": round(x["distance"] / 1000, 1), "min": round(x["duration"] / 60)}
                                  for x in r["legs"]], "line": line})


@router.post("/api/trasy/matrix")
async def trasy_matrix(request: Request):
    """Время в пути между всеми точками (минуты) — для расстановки порядка по дорогам."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pts = _coords(await request.json())
    if len(pts) < 2:
        return JSONResponse({"ok": False})
    try:
        j = await _osrm("/table/v1/driving/" + ";".join(pts), {"annotations": "duration"})
    except Exception as e:
        print(f"[trasy] matrix: {e}")
        j = None
    if not j:
        return JSONResponse({"ok": False})
    return JSONResponse({"ok": True, "min": [[round((x or 0) / 60, 1) for x in row] for row in j["durations"]]})


@router.post("/api/trasy/order-edit")
async def trasy_order_edit(request: Request):
    """Правки логиста для листа: телефон, адрес, строки товара (можно скрыть). Сам заказ не меняется."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    try:
        body = await request.json()
        oid = int(body["id"])
    except Exception:
        return JSONResponse({"ok": False, "error": "bad input"}, status_code=400)
    ed = {}
    if str(body.get("phone") or "").strip():
        ed["phone"] = str(body["phone"]).strip()[:60]
    if str(body.get("address") or "").strip():
        ed["address"] = str(body["address"]).strip()[:300]
    if isinstance(body.get("lines"), list):
        ed["lines"] = [{"t": str(x.get("t") or "")[:300], "h": bool(x.get("h"))}
                       for x in body["lines"][:60] if isinstance(x, dict)]
    email = user.get("email", "") if isinstance(user, dict) else ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO trasy_order_meta (order_id, edits, updated_by, updated_at) VALUES ($1,$2::jsonb,$3,NOW()) "
            "ON CONFLICT (order_id) DO UPDATE SET edits=$2::jsonb, updated_by=$3, updated_at=NOW()",
            oid, json.dumps(ed, ensure_ascii=False), email)
    return JSONResponse({"ok": True})


@router.post("/api/trasy/export")
async def trasy_export(request: Request):
    """Excel рейсов = та же выгрузка, что «Экспорт выбранных» в заказах (все колонки),
    плюс в начале Рейс, № и время. Правки логиста (телефон, адрес, товар) подставляются.
    Как и обычный экспорт, отмечает заказы выгруженными (с записью для отмены)."""
    import io
    from datetime import datetime
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from fastapi.responses import StreamingResponse
    from main import log_action
    from orders_export import EXPORT_HEADERS, EXPORT_WIDTHS, order_row_data
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    day = str(body.get("day") or "")[:10]
    routes = body.get("routes") or []
    stops = []
    for r in routes[:20]:
        etas = r.get("etas") or []
        legs = r.get("legs") or []
        for k, oid in enumerate(r.get("order_ids") or []):
            if str(oid).isdigit():
                lg = legs[k] if k < len(legs) and isinstance(legs[k], dict) else {}
                stops.append((str(r.get("name") or ""), k + 1, etas[k] if k < len(etas) else "", int(oid),
                              lg.get("km", ""), lg.get("t", "")))
    ids = [s_[3] for s_ in stops]
    pool = await get_db_pool()  # noqa
    async with pool.acquire() as conn:
        rows = {r["id"]: r for r in await conn.fetch("SELECT * FROM orders WHERE id = ANY($1::int[])", ids)}
        mrows = await conn.fetch("SELECT order_id, edits, real_no FROM trasy_order_meta WHERE order_id = ANY($1::int[])", ids)
        meta = {m["order_id"]: _edits(m["edits"]) for m in mrows}
        rno = {m["order_id"]: m["real_no"] for m in mrows}
        if ids and body.get("mark", True):
            mark = [i for i in ids if i in rows]
            await conn.execute("UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2)", datetime.now(), mark)
            await conn.execute("INSERT INTO export_log (user_email, order_ids, orders_count) VALUES ($1, $2, $3)",
                               user.get("email", ""), mark, len(mark))
            await log_action(conn, user, "export", mark, old_value="0", new_value="1",
                             label="%d шт. (trasy %s)" % (len(mark), day))

    head = ["Rejs", "#", "Nr realizacji", "Godz.", "km (odcinek)", "Czas jazdy (odcinek)"] + EXPORT_HEADERS
    P = 6
    i_short, i_phone, i_addr = (P + EXPORT_HEADERS.index(h) for h in ("Produkt (krótko)", "Telefon", "Adres"))
    wb = Workbook()
    ws = wb.active
    ws.title = ("Trasy " + day)[:31]
    thin = Border(*(Side(style="thin", color="E5E7EB"),) * 4)
    for c, h in enumerate(head, 1):
        cell = ws.cell(row=1, column=c, value=h)
        cell.font = Font(name="Arial", bold=True, color="FFFFFF", size=11)
        cell.fill = PatternFill("solid", fgColor="1a1a2e")
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = thin
    rn = 2
    for rname, num, eta, oid, lkm, lt in stops:
        r = rows.get(oid)
        if not r:
            continue
        vals = [rname, num, rno.get(oid) or "", eta, lkm, lt] + order_row_data(r)
        ed = meta.get(oid, {})
        if isinstance(ed.get("lines"), list):
            vals[i_short] = " / ".join(x.get("t", "") for x in ed["lines"] if not x.get("h") and x.get("t", "").strip())
        if ed.get("phone"):
            vals[i_phone] = ed["phone"]
        if ed.get("address"):
            vals[i_addr] = ed["address"]
        for c, v in enumerate(vals, 1):
            cell = ws.cell(row=rn, column=c, value=v)
            cell.font = Font(name="Arial", size=10)
            cell.border = thin
        dc = ws.cell(row=rn, column=P + 1)
        if dc.value and hasattr(dc.value, "strftime"):
            dc.number_format = "DD.MM.YYYY HH:MM"
        for mc in (P + 4, P + 5, P + 6):
            c_ = ws.cell(row=rn, column=mc)
            if isinstance(c_.value, (int, float)):
                c_.number_format = "#,##0.00"
        rn += 1
    for c, w in enumerate([12, 5, 10, 8, 10, 12] + EXPORT_WIDTHS, 1):
        ws.column_dimensions[ws.cell(row=1, column=c).column_letter].width = w
    ws.freeze_panes = "G2"
    ws.auto_filter.ref = f"A1:{ws.cell(row=1, column=len(head)).column_letter}{max(rn - 1, 1)}"
    buf = io.BytesIO()
    wb.save(buf)
    buf.seek(0)
    return StreamingResponse(buf, media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                             headers={"Content-Disposition": f'attachment; filename="trasy_{day}.xlsx"'})


@router.post("/api/trasy/stage")
async def trasy_stage(request: Request):
    """Пул ↔ «на реализации». Заказ в системе не меняется."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    ids = [int(x) for x in (body.get("ids") or []) if str(x).isdigit()][:500]
    stage = "real" if body.get("stage") == "real" else ""
    email = user.get("email", "") if isinstance(user, dict) else ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        async with conn.transaction():
            if stage == "real":
                await _number_real(conn, ids)
            await conn.execute(
                "INSERT INTO trasy_order_meta (order_id, stage, updated_by, updated_at) "
                "SELECT unnest($1::int[]), $2, $3, NOW() ON CONFLICT (order_id) DO UPDATE "
                "SET stage=EXCLUDED.stage, updated_by=EXCLUDED.updated_by, updated_at=NOW()", ids, stage, email)
            if stage != "real":
                await conn.execute("UPDATE trasy_order_meta SET real_no=NULL WHERE order_id = ANY($1::int[])", ids)
            nums = {r["order_id"]: r["real_no"] for r in await conn.fetch(
                "SELECT order_id, real_no FROM trasy_order_meta WHERE order_id = ANY($1::int[])", ids)}
    return JSONResponse({"ok": True, "numbers": nums})


@router.get("/api/trasy/route-list")
async def trasy_route_list(request: Request):
    """Пул рейсов: все дни с рейсами (последние 90 дней и вперёд), чтобы найти нужный."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "trasy"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT day, name, COALESCE(array_length(order_ids,1),0) AS n, COALESCE(status,'open') AS status "
            "FROM trasy_routes WHERE day > CURRENT_DATE - 90 ORDER BY day DESC, id")
    return JSONResponse({"routes": [{"day": r["day"].isoformat(), "name": r["name"], "n": r["n"],
                                     "status": r["status"]} for r in rows]})
