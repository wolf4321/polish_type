"""Источник заказа: приём трекера ot.js (/api/track/order) и дашборд «Skąd sprzedaż» (/api/dashboard/attribution). Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    JSONResponse,
    Query,
    Request,
    TZ,
    aiohttp,
    date,
    datetime,
    get_current_user,
    get_db_pool,
    has_perm,
    json,
    os,
    re,
    timedelta,
)

router = APIRouter()

# ============================================================
# === Источник заказа: трекер ot.js + дашборд «Skąd sprzedaż» ===
# ============================================================
# Пишем ТОЛЬКО в отдельную таблицу order_attribution — таблицу orders (звёзды,
# выгрузка, комментарии, Księgowość) этот блок не трогает ни при записи, ни при чтении.

from urllib.parse import urlparse as _urlparse

TRACK_SHOPS = {"oteko.pl": "oteko", "dobraszklarnia.pl": "dobraszklarnia", "cieplarnia.pl": "cieplarnia"}
SHOP_ADS_PROJECT = {"oteko": "ekomat-oteko", "dobraszklarnia": "ekomat-dobraszklarnia", "cieplarnia": "ekomat-cieplarnia"}
ADSHUB_URL = (os.getenv("ADSHUB_URL") or "https://ads.bd-subbota.info").rstrip("/")
_META_SRC = ("fb", "facebook", "instagram", "ig", "meta", "facebook.com", "m.facebook.com", "l.facebook.com",
             "lm.facebook.com", "instagram.com", "l.instagram.com")
_SEARCH_HOSTS = re.compile(r"(^|\.)(google\.[a-z.]+|bing\.com|duckduckgo\.com|yahoo\.com|ecosia\.org|yandex\.[a-z]+|"
                           r"com\.google\.android\.googlequicksearchbox)$", re.I)


def _track_shop(origin: str):
    try:
        host = (_urlparse(origin or "").hostname or "").lower()
    except Exception:
        return None
    host = host[4:] if host.startswith("www.") else host
    return TRACK_SHOPS.get(host)


def _touch_src(t: dict):
    """Касание → (source, medium). gclid = Google Ads, fbclid без utm = соцсеть (Meta ставит его и на органику)."""
    if not isinstance(t, dict):
        return "", ""
    us = str(t.get("utm_source") or "").strip().lower()[:200]
    um = str(t.get("utm_medium") or "").strip().lower()[:200]
    if t.get("gclid") or t.get("gbraid") or t.get("wbraid"):
        return (us or "google"), (um or "cpc")
    if us:
        return us, um
    if t.get("fbclid"):
        return "facebook", "social"
    if t.get("msclkid"):
        return "bing", "cpc"
    try:
        host = (_urlparse(str(t.get("referrer") or "")).hostname or "").lower()
    except Exception:
        host = ""
    host = host[4:] if host.startswith("www.") else host
    if not host:
        return "", ""
    if _SEARCH_HOSTS.search(host):
        return ("google" if "google" in host else host.split(".")[0]), "organic"
    if any(x in host for x in ("facebook.", "instagram.", "fb.")):
        return "facebook", "social"
    return host, "referral"


def _ts(v):
    try:
        return datetime.fromisoformat(str(v).replace("Z", "+00:00")).astimezone(TZ).replace(tzinfo=None)
    except Exception:
        return None


@router.post("/api/track/order")
async def track_order(request: Request):
    """Приём от ot.js со страницы «Спасибо». Магазин — по Origin (подделать чужой магазин нельзя).
    Первая запись побеждает: повтор/перезагрузка ничего не меняет."""
    origin = request.headers.get("origin") or request.headers.get("referer") or ""
    shop = _track_shop(origin)
    hdr = {"Access-Control-Allow-Origin": origin} if shop else {}
    if not shop:
        return JSONResponse({"ok": False, "error": "forbidden"}, status_code=403)
    raw = await request.body()
    if len(raw) > 20000:
        return JSONResponse({"ok": False, "error": "too_big"}, status_code=413, headers=hdr)
    try:
        d = json.loads(raw or b"{}")
    except Exception:
        return JSONResponse({"ok": False, "error": "bad_json"}, status_code=400, headers=hdr)
    oid = re.sub(r"\D", "", str(d.get("order_id") or ""))[:30]
    if not oid:
        return JSONResponse({"ok": False, "error": "no_order"}, status_code=400, headers=hdr)
    lt = d.get("lt") if isinstance(d.get("lt"), dict) else {}
    ft = d.get("ft") if isinstance(d.get("ft"), dict) else {}
    lt_src, lt_med = _touch_src(lt)
    ft_src, ft_med = _touch_src(ft)

    def g(t, k, n=500):
        return str(t.get(k) or "")[:n] or None

    pool = await get_db_pool()
    async with pool.acquire() as conn:
        res = await conn.execute("""
            INSERT INTO order_attribution (source, external_id, gclid, gbraid, wbraid, fbclid,
                lt_source, lt_medium, lt_campaign, lt_term, lt_content, lt_referrer, lt_landing, lt_ts,
                ft_source, ft_medium, ft_campaign, ft_landing, ft_ts, visits, device, raw)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22)
            ON CONFLICT (source, external_id) DO NOTHING
        """, shop, oid,
            g(lt, "gclid") or g(ft, "gclid"), g(lt, "gbraid") or g(ft, "gbraid"),
            g(lt, "wbraid") or g(ft, "wbraid"), g(lt, "fbclid") or g(ft, "fbclid"),
            lt_src or None, lt_med or None, g(lt, "utm_campaign"), g(lt, "utm_term"), g(lt, "utm_content"),
            g(lt, "referrer"), g(lt, "landing"), _ts(lt.get("ts")),
            ft_src or None, ft_med or None, g(ft, "utm_campaign"), g(ft, "landing"), _ts(ft.get("ts")),
            int(d.get("visits") or 0) if str(d.get("visits") or "0").isdigit() else 0,
            "Mobile" if d.get("mobile") else "Desktop", raw.decode("utf-8", "replace")[:8000])
    return JSONResponse({"ok": True, "new": res.endswith("1")}, headers=hdr)


@router.options("/api/track/order")
async def track_order_preflight(request: Request):
    origin = request.headers.get("origin") or ""
    if not _track_shop(origin):
        return JSONResponse({}, status_code=403)
    return JSONResponse({}, headers={"Access-Control-Allow-Origin": origin, "Access-Control-Allow-Methods": "POST, OPTIONS",
                                     "Access-Control-Allow-Headers": "Content-Type"})


# Канал продажи. Источник правды: трекер ot.js (order_attribution), потом то, что отдал сам магазин (Woo attribution).
CHANNEL_SQL = """
    CASE
      WHEN x.source = 'allegro' THEN 'allegro'
      WHEN x.source = 'erli' THEN 'erli'
      WHEN x.source = 'manual' THEN 'manual'
      WHEN x.has_click OR (x.src IN ('google','adwords','googleads','google ads') AND x.med IN ('cpc','ppc','paid','pmax','paidsearch','paid_search','shopping'))
           THEN 'google_ads'
      WHEN x.src IN ('fb','facebook','instagram','ig','meta','facebook.com','m.facebook.com','l.facebook.com','lm.facebook.com','instagram.com','l.instagram.com')
           AND x.med IN ('paid','cpc','ppc','paid_social','paidsocial','ads','cpm','paid-social')
           THEN 'meta_ads'
      WHEN x.src IN ('fb','facebook','instagram','ig','meta','facebook.com','m.facebook.com','l.facebook.com','lm.facebook.com','instagram.com','l.instagram.com')
           OR x.src LIKE '%facebook%' OR x.src LIKE '%instagram%' OR x.med = 'social'
           THEN 'social'
      WHEN x.med IN ('email','e-mail','newsletter') OR x.src LIKE '%poczta%' OR x.src LIKE 'mail.%' OR x.src LIKE '%.mail.%'
           THEN 'email'
      WHEN x.med = 'organic' OR x.tst = 'organic' THEN 'organic'
      WHEN x.med IN ('cpc','ppc','paid') THEN 'other_paid'
      WHEN x.med = 'referral' OR x.tst = 'referral' THEN 'referral'
      WHEN x.src = '(direct)' OR x.tst IN ('typein','direct') THEN 'direct'
      WHEN x.tst = 'admin' THEN 'shop_admin'
      ELSE 'unknown'
    END
"""

VALID_SQL = r"""NOT (lower(COALESCE(x.status,'')) ~ '(cancel|anul|refund|fail|zwrot|zwróc|returned|trash|payment_error|odrzuc)')"""


def _attr_base_sql(where: str) -> str:
    return f"""
        WITH x AS (
            SELECT o.id, o.source, o.status, COALESCE(o.total, 0) AS total,
                   COALESCE(o.external_created, o.created_at)::date AS day,
                   lower(COALESCE(NULLIF(a.lt_source, ''), NULLIF(o.utm_source, ''), '')) AS src,
                   lower(COALESCE(NULLIF(a.lt_medium, ''), NULLIF(o.utm_medium, ''), '')) AS med,
                   COALESCE(NULLIF(a.lt_campaign, ''), NULLIF(o.utm_campaign, ''), '') AS camp,
                   (COALESCE(a.gclid, '') <> '' OR COALESCE(a.gbraid, '') <> '' OR COALESCE(a.wbraid, '') <> '') AS has_click,
                   lower(COALESCE(o.traffic_source_type, '')) AS tst,
                   (a.external_id IS NOT NULL) AS tracked
            FROM orders o
            LEFT JOIN order_attribution a ON a.source = o.source AND a.external_id = o.external_id
            WHERE {where}
        ), y AS (
            SELECT x.*, {CHANNEL_SQL} AS channel, {VALID_SQL} AS valid FROM x
        )
    """


_spend_cache: dict = {}


def _adshub_tokens() -> dict:
    """ADSHUB_TOKENS = "ekomat-oteko:<токен>,ekomat-dobraszklarnia:<токен>,…" (токены — crm_export_token в Субботе)."""
    out = {}
    for part in (os.getenv("ADSHUB_TOKENS") or "").split(","):
        if ":" in part:
            k, v = part.split(":", 1)
            if k.strip() and v.strip():
                out[k.strip()] = v.strip()
    return out


async def _ads_spend(shop: str, d0: date, d1: date):
    """Расход рекламы магазина из Субботы: {"google": zł, "meta": zł, "by_campaign": {...}} или {"error": ...}."""
    pid = SHOP_ADS_PROJECT.get(shop)
    tok = _adshub_tokens().get(pid or "")
    if not pid or not tok:
        return {"error": "no_token"}
    key = (pid, d0, d1)
    hit = _spend_cache.get(key)
    if hit and (datetime.now() - hit[0]).total_seconds() < 900:
        return hit[1]
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=25)) as s:
            async with s.get(f"{ADSHUB_URL}/api/x/{pid}", params={"date_from": d0.isoformat(), "date_to": d1.isoformat()},
                             headers={"Authorization": f"Bearer {tok}"}) as r:
                if r.status != 200:
                    return {"error": f"adshub_{r.status}"}
                data = await r.json()
    except Exception as e:
        return {"error": f"adshub: {str(e)[:120]}"}
    res = {"google": 0.0, "meta": 0.0, "by_campaign": {}, "currency": "PLN"}
    for row in data.get("ads") or []:
        sp = float(row.get("spend") or 0)
        plat = "meta" if (row.get("platform") or "").lower() == "meta" else "google"
        res[plat] += sp
        if row.get("currency"):
            res["currency"] = row["currency"]
        c = row.get("campaign") or "?"
        res["by_campaign"][c] = res["by_campaign"].get(c, 0.0) + sp
    res["google"] = round(res["google"], 2)
    res["meta"] = round(res["meta"], 2)
    _spend_cache[key] = (datetime.now(), res)
    return res


@router.get("/api/dashboard/attribution")
async def api_dashboard_attribution(
    request: Request,
    date_from: str = Query(None),
    date_to: str = Query(None),
    source: str = Query(None),
):
    """Skąd sprzedaż: реальные заказы панели по каналам (без отменённых), покрытие трекингом,
    расход Google Ads из Субботы и настоящий ROAS = выручка заказов с Google Ads / расход."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "dashboard"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    show_prices = has_perm(user, "prices")
    d0 = date.fromisoformat(date_from) if date_from else date.today() - timedelta(days=30)
    d1 = date.fromisoformat(date_to) if date_to else date.today()
    where = "COALESCE(o.external_created, o.created_at)::date BETWEEN $1 AND $2"
    params = [d0, d1]
    if source:
        params.append(source)
        where += " AND o.source = $3"
    base = _attr_base_sql(where)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(base + """
            SELECT source, channel, COUNT(*) FILTER (WHERE valid) AS cnt,
                   COALESCE(SUM(total) FILTER (WHERE valid), 0) AS revenue,
                   COUNT(*) FILTER (WHERE NOT valid) AS cancelled
            FROM y GROUP BY source, channel ORDER BY source, cnt DESC
        """, *params)
        cov = await conn.fetch(base + """
            SELECT source, COUNT(*) AS total,
                   COUNT(*) FILTER (WHERE tracked) AS tracked,
                   COUNT(*) FILTER (WHERE channel = 'unknown') AS unknown
            FROM y WHERE source NOT IN ('allegro','erli','manual') GROUP BY source
        """, *params)
        camps = await conn.fetch(base + """
            SELECT source, regexp_replace(camp, '[{}]', '', 'g') AS campaign,
                   COUNT(*) FILTER (WHERE valid) AS cnt, COALESCE(SUM(total) FILTER (WHERE valid), 0) AS revenue
            FROM y WHERE channel IN ('google_ads','meta_ads') GROUP BY 1, 2 ORDER BY cnt DESC LIMIT 40
        """, *params)

    by_shop = {}
    for r in rows:
        s = by_shop.setdefault(r["source"], {"cnt": 0, "revenue": 0.0, "channels": {}})
        s["cnt"] += int(r["cnt"])
        s["revenue"] += float(r["revenue"])
        s["channels"][r["channel"]] = {"cnt": int(r["cnt"]), "revenue": float(r["revenue"]), "cancelled": int(r["cancelled"])}

    ads = []
    for shop in SHOP_ADS_PROJECT:
        if source and source != shop:
            continue
        sp = await _ads_spend(shop, d0, d1)
        s = by_shop.get(shop, {"cnt": 0, "revenue": 0.0, "channels": {}})
        g = s["channels"].get("google_ads", {"cnt": 0, "revenue": 0.0})
        m = s["channels"].get("meta_ads", {"cnt": 0, "revenue": 0.0})
        gs, ms = sp.get("google"), sp.get("meta")
        ads.append({
            "shop": shop, "error": sp.get("error"), "currency": sp.get("currency", "PLN"),
            "google_spend": gs, "meta_spend": ms or None,
            "google_orders": g["cnt"], "google_revenue": g["revenue"],
            "google_roas": round(g["revenue"] / gs, 2) if gs else None,
            "google_cpa": round(gs / g["cnt"], 2) if gs and g["cnt"] else None,
            "meta_orders": m["cnt"], "meta_revenue": m["revenue"],
            "shop_orders": s["cnt"], "shop_revenue": s["revenue"],
            "shop_roas": round(s["revenue"] / ((gs or 0) + (ms or 0)), 2) if (gs or ms) else None,
        })

    def hide(v):
        return v if show_prices else None

    if not show_prices:
        for a in ads:
            for k in ("google_spend", "meta_spend", "google_revenue", "google_roas", "google_cpa",
                      "meta_revenue", "shop_revenue", "shop_roas"):
                a[k] = None
    return JSONResponse({
        "date_from": d0.isoformat(), "date_to": d1.isoformat(),
        "by_shop": {k: {"cnt": v["cnt"], "revenue": hide(round(v["revenue"], 2)),
                        "channels": {c: {"cnt": x["cnt"], "revenue": hide(round(x["revenue"], 2)), "cancelled": x["cancelled"]}
                                     for c, x in v["channels"].items()}}
                    for k, v in by_shop.items()},
        "coverage": [{"source": r["source"], "total": int(r["total"]), "tracked": int(r["tracked"]),
                      "unknown": int(r["unknown"])} for r in cov],
        "ads": ads,
        "campaigns": [{"source": r["source"], "campaign": r["campaign"] or "(not set)", "cnt": int(r["cnt"]),
                       "revenue": hide(float(r["revenue"]))} for r in camps],
    })
