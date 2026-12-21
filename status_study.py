"""Исследование скорости смены статусов (только чтение, только для админа). Вынесено из main.py без изменений."""
from fastapi import APIRouter

from main import (  # noqa: E402 — модуль подключается в конце main.py
    ALLEGRO_ACCOUNTS,
    ALLEGRO_API_URL,
    JSONResponse,
    PRESTA_CIEP_KEY,
    PRESTA_CIEP_URL,
    PRESTA_OTEKO_KEY,
    PRESTA_OTEKO_URL,
    PlainTextResponse,
    Query,
    Request,
    WOO_KEY,
    WOO_OTEKO_KEY,
    WOO_OTEKO_SECRET,
    WOO_OTEKO_URL,
    WOO_SECRET,
    WOO_URL,
    _http_session,
    _woo_auth_header,
    aiohttp,
    asyncio,
    date,
    datetime,
    get_current_user,
    get_db_pool,
    has_perm,
    re,
    timedelta,
)
from allegro_sync import _allegro_get_token  # noqa: E402

router = APIRouter()

# ============================================================
# === Исследование: как и с какой скоростью меняются статусы ===
# ============================================================
# Только чтение: магазины (история статусов), Allegro (оплата, отправка, трекинг), панель (отметки, журнал).
# Ничего в orders не пишет. Результат — в памяти, отдаётся строками «|» по частям.

_STUDY = {"state": "idle", "lines": [], "log": [], "started": None, "finished": None}


def _st_line(*parts):
    _STUDY["lines"].append("|".join("" if p is None else str(p).replace("|", "/").replace("\n", " ")[:300] for p in parts))


async def _study_woo(session, source, base, key, secret, orders):
    sem = asyncio.Semaphore(4)

    async def one(ext):
        async with sem:
            try:
                async with session.get(f"{base}/wp-json/wc/v3/orders/{ext}/notes",
                                       headers=_woo_auth_header(key, secret), ssl=True) as r:
                    if r.status != 200:
                        _st_line("ERR", source, ext, r.status)
                        return
                    notes = await r.json()
                async with session.get(f"{base}/wp-json/wc/v3/orders/{ext}",
                                       headers=_woo_auth_header(key, secret), ssl=True) as r:
                    o = await r.json() if r.status == 200 else {}
            except Exception as e:
                _st_line("ERR", source, ext, str(e)[:100])
                return
            _st_line("WOO_ORDER", source, ext, o.get("date_created"), o.get("date_paid"), o.get("date_completed"),
                     o.get("status"), o.get("payment_method"))
            for n in notes or []:
                txt = re.sub(r"<[^>]+>", "", str(n.get("note") or ""))
                if re.search(r"status|zmieni|zrealiz|wysła|dostarcz|anulow", txt, re.I):
                    _st_line("WOO_NOTE", source, ext, n.get("date_created"), "cust" if n.get("customer_note") else "sys",
                             n.get("author") or "", txt[:240])

    await asyncio.gather(*(one(e) for e in orders))


async def _study_presta(session, source, base, key, orders):
    if not key or not orders:
        return
    auth = aiohttp.BasicAuth(key, "")
    ids = sorted(int(x) for x in orders if str(x).isdigit())
    if not ids:
        return
    try:
        async with session.get(f"{base}/api/order_states", params={"output_format": "JSON", "display": "[id,name]"},
                               auth=auth, ssl=True) as r:
            states = (await r.json()).get("order_states", []) if r.status == 200 else []
        for s in states:
            nm = s.get("name")
            if isinstance(nm, list):
                nm = (nm[0] or {}).get("value")
            _st_line("PS_STATE", source, s.get("id"), nm)
        async with session.get(f"{base}/api/order_histories",
                               params={"output_format": "JSON", "display": "full",
                                       "filter[id_order]": f"[{ids[0]},{ids[-1]}]", "limit": "5000"},
                               auth=auth, ssl=True) as r:
            if r.status != 200:
                _st_line("ERR", source, "order_histories", r.status, (await r.text())[:200])
                return
            hist = (await r.json()).get("order_histories", [])
        for h in hist:
            _st_line("PS_HIST", source, h.get("id_order"), h.get("date_add"), h.get("id_order_state"), h.get("id_employee"))
    except Exception as e:
        _st_line("ERR", source, "presta", str(e)[:200])


async def _study_allegro(session, rows):
    by_acc = {}
    for r in rows:
        by_acc.setdefault(r["seller_account"] or "", []).append(r["external_id"])
    for acc in ALLEGRO_ACCOUNTS:
        ids = by_acc.get(acc["name"], [])
        if not ids:
            continue
        try:
            token = await _allegro_get_token(session, acc)
        except Exception as e:
            _st_line("ERR", "allegro", acc["name"], "token", str(e)[:150])
            continue
        hdr = {"Authorization": f"Bearer {token}", "Accept": "application/vnd.allegro.public.v1+json"}
        sem = asyncio.Semaphore(4)
        waybills = []

        async def one(fid):
            async with sem:
                try:
                    async with session.get(f"{ALLEGRO_API_URL}/order/checkout-forms/{fid}", headers=hdr) as r:
                        f = await r.json() if r.status == 200 else {}
                    async with session.get(f"{ALLEGRO_API_URL}/order/checkout-forms/{fid}/shipments", headers=hdr) as r:
                        sh = (await r.json()).get("shipments", []) if r.status == 200 else []
                except Exception as e:
                    _st_line("ERR", "allegro", fid, str(e)[:100])
                    return
                pay = f.get("payment") or {}
                ful = f.get("fulfillment") or {}
                dl = (f.get("delivery") or {})
                _st_line("AL_ORDER", acc["name"], fid, f.get("status"), ful.get("status"), (f.get("lineItems") or [{}])[0].get("boughtAt"),
                         pay.get("type"), pay.get("finishedAt"), f.get("updatedAt"),
                         ((dl.get("method") or {}).get("name") or "")[:60],
                         ((dl.get("time") or {}).get("dispatch") or {}).get("to") if isinstance((dl.get("time") or {}).get("dispatch"), dict) else "")
                for s in sh:
                    _st_line("AL_SHIP", acc["name"], fid, s.get("createdAt"), s.get("carrierId"), s.get("waybill"))
                    if s.get("carrierId") and s.get("waybill"):
                        waybills.append((fid, s["carrierId"], s["waybill"]))

        await asyncio.gather(*(one(i) for i in ids))
        by_car = {}
        for fid, car, wb in waybills:
            by_car.setdefault(car, []).append((fid, wb))
        for car, lst in by_car.items():
            for i in range(0, len(lst), 20):
                chunk = lst[i:i + 20]
                params = [("waybill", wb) for _, wb in chunk]
                try:
                    async with session.get(f"{ALLEGRO_API_URL}/order/carriers/{car}/tracking", headers=hdr, params=params) as r:
                        if r.status != 200:
                            _st_line("ERR", "allegro_tracking", car, r.status)
                            continue
                        tr = await r.json()
                except Exception as e:
                    _st_line("ERR", "allegro_tracking", car, str(e)[:100])
                    continue
                wb2fid = {wb: fid for fid, wb in chunk}
                for w in tr.get("waybills") or []:
                    fid = wb2fid.get(w.get("waybill"))
                    for st in ((w.get("trackingDetails") or {}).get("statuses") or []):
                        _st_line("AL_TRACK", acc["name"], fid, car, st.get("occurredAt"), st.get("code"))


async def _study_run(since: date):
    _STUDY.update({"state": "running", "lines": [], "started": datetime.now().isoformat(), "finished": None})
    try:
        pool = await get_db_pool()
        async with pool.acquire() as conn:
            rows = await conn.fetch("""
                SELECT id, source, external_id, seller_account, status, external_created, created_at, updated_at,
                       exported, exported_at, fiscal_done, fiscal_at, comment_at, total, payment_method, shipping_method
                FROM orders WHERE COALESCE(external_created, created_at)::date >= $1 ORDER BY id""", since)
            acts = await conn.fetch("""
                SELECT a.created_at, a.action, a.old_value, a.new_value, a.user_email, oid
                FROM action_log a, unnest(a.order_ids) AS oid
                WHERE a.created_at::date >= $1 AND NOT COALESCE(a.undone, false)""", since)
        for r in rows:
            _st_line("ORDER", r["id"], r["source"], r["external_id"], r["seller_account"], r["status"], r["external_created"],
                     r["created_at"], r["updated_at"], r["exported"], r["exported_at"], r["fiscal_done"], r["fiscal_at"],
                     r["comment_at"], r["total"], (r["payment_method"] or "")[:40], (r["shipping_method"] or "")[:40])
        for a in acts:
            _st_line("ACT", a["oid"], a["created_at"], a["action"], (a["old_value"] or "")[:60], (a["new_value"] or "")[:60],
                     (a["user_email"] or "").split("@")[0])
        by_src = {}
        for r in rows:
            by_src.setdefault(r["source"], []).append(r)
        async with _http_session(timeout=aiohttp.ClientTimeout(total=60)) as session:
            if by_src.get("dobraszklarnia") and WOO_KEY:
                await _study_woo(session, "dobraszklarnia", WOO_URL, WOO_KEY, WOO_SECRET,
                                 [r["external_id"] for r in by_src["dobraszklarnia"]])
            ot = by_src.get("oteko", [])
            woo_ot = [r["external_id"] for r in ot if r["external_created"] and r["external_created"] >= datetime(2026, 11, 12)]
            ps_ot = [r["external_id"] for r in ot if r["external_id"] not in woo_ot]
            if woo_ot and WOO_OTEKO_KEY:
                await _study_woo(session, "oteko", WOO_OTEKO_URL, WOO_OTEKO_KEY, WOO_OTEKO_SECRET, woo_ot)
            if ps_ot and PRESTA_OTEKO_KEY:
                await _study_presta(session, "oteko", PRESTA_OTEKO_URL, PRESTA_OTEKO_KEY, ps_ot)
            if by_src.get("cieplarnia"):
                await _study_presta(session, "cieplarnia", PRESTA_CIEP_URL, PRESTA_CIEP_KEY,
                                    [r["external_id"] for r in by_src["cieplarnia"]])
            if by_src.get("allegro"):
                await _study_allegro(session, by_src["allegro"])
        _STUDY["state"] = "done"
    except Exception as e:
        _STUDY["state"] = f"error: {str(e)[:300]}"
    _STUDY["finished"] = datetime.now().isoformat()


@router.post("/admin/status-study")
async def admin_status_study(request: Request, since: str = Query(None)):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if _STUDY["state"] == "running":
        return JSONResponse({"state": "running", "lines": len(_STUDY["lines"])})
    d = date.fromisoformat(since) if since else date.today() - timedelta(days=61)
    asyncio.create_task(_study_run(d))
    return JSONResponse({"state": "started", "since": d.isoformat()})


@router.get("/admin/status-study")
async def admin_status_study_get(request: Request, part: int = Query(-1), size: int = Query(3000)):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if part < 0:
        kinds = {}
        for ln in _STUDY["lines"]:
            k = ln.split("|", 1)[0]
            kinds[k] = kinds.get(k, 0) + 1
        return JSONResponse({"state": _STUDY["state"], "lines": len(_STUDY["lines"]), "kinds": kinds,
                             "started": _STUDY["started"], "finished": _STUDY["finished"]})
    chunk = _STUDY["lines"][part * size:(part + 1) * size]
    return PlainTextResponse("\n".join(chunk))


@router.post("/admin/status-study/push")
async def admin_status_study_push(request: Request):
    """Положить результат исследования в приватный репозиторий бэкапов (studies/…txt.gz) — для анализа."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if _STUDY["state"] != "done":
        return JSONResponse({"error": "not done", "state": _STUDY["state"]}, status_code=400)
    import gzip as _gz
    import backup as _bk
    data = _gz.compress("\n".join(_STUDY["lines"]).encode("utf-8"))
    path = "studies/status-study-%s.txt.gz" % datetime.now().strftime("%Y%m%d-%H%M")
    async with _bk._session() as session:
        await _bk._gh_put(session, path, data, "status study")
    return JSONResponse({"ok": True, "path": path, "bytes": len(data)})
