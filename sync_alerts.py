"""
Здоровье синхронизации: какой источник не синкается дольше часа.

- /api/sync-health — для красной плашки в панели (только тем, у кого право sync/manage_users).
- Раз в 15 минут проверка; если источник сломан — сообщение в Telegram
  (TG_ALERT_BOT_TOKEN + TG_ALERT_CHAT_ID; без них — только плашка в панели).
  Повтор по тому же источнику — не чаще раза в 6 часов, и одно сообщение, когда починилось.

Только читает sync_log. В заказы ничего не пишет.
"""
import os
import time

import aiohttp
from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse

router = APIRouter()
_ctx = {}

STALE_MIN = int(os.getenv("SYNC_ALERT_MINUTES", "60") or 60)
# Источники, которые сломаны осознанно (пустой аккаунт и т.п.) — не тревожим.
IGNORE = {s.strip() for s in os.getenv("SYNC_ALERT_IGNORE", "allegro:cieplarnia_pl").split(",") if s.strip()}
REPEAT_SEC = 6 * 3600

_sent = {}  # source -> время последнего сообщения


def configure(**kw):
    _ctx.update(kw)


async def failing_sources(conn):
    """Источники, у которых был запуск за последние 2 часа, но нет успешного дольше STALE_MIN минут."""
    rows = await conn.fetch(f"""
        SELECT source,
               MAX(started_at) FILTER (WHERE status = 'ok')  AS last_ok,
               MAX(started_at)                               AS last_run,
               (ARRAY_AGG(error ORDER BY started_at DESC) FILTER (WHERE status = 'error'))[1] AS last_error
        FROM sync_log
        WHERE started_at > NOW() - INTERVAL '7 days'
        GROUP BY source
        HAVING MAX(started_at) > NOW() - INTERVAL '2 hours'
           AND (MAX(started_at) FILTER (WHERE status = 'ok') IS NULL
                OR MAX(started_at) FILTER (WHERE status = 'ok') < NOW() - INTERVAL '{STALE_MIN} minutes')
        ORDER BY source""")
    return [dict(r) for r in rows if r["source"] not in IGNORE]


def _fmt(dt):
    return dt.strftime("%d.%m %H:%M") if dt else "—"


async def _tg(text: str):
    token = os.getenv("TG_ALERT_BOT_TOKEN", "").strip()
    chat = os.getenv("TG_ALERT_CHAT_ID", "").strip()
    if not token or not chat:
        return False
    try:
        async with aiohttp.ClientSession(timeout=aiohttp.ClientTimeout(total=15)) as s:
            async with s.post(f"https://api.telegram.org/bot{token}/sendMessage",
                              json={"chat_id": chat, "text": text, "disable_web_page_preview": True}) as r:
                return r.status == 200
    except Exception as e:
        print(f"[sync-alert] Telegram не отправлен: {e}")
        return False


async def check_and_alert():
    try:
        pool = await _ctx["get_pool"]()
        async with pool.acquire() as conn:
            bad = await failing_sources(conn)
    except Exception as e:
        print(f"[sync-alert] проверка не удалась: {e}")
        return
    now = time.time()
    bad_names = {b["source"] for b in bad}
    for b in bad:
        if now - _sent.get(b["source"], 0) < REPEAT_SEC:
            continue
        err = (b.get("last_error") or "")[:200]
        msg = (f"⚠️ EKOMAT: синк «{b['source']}» не работает.\n"
               f"Последний успешный: {_fmt(b['last_ok'])} UTC.\n"
               f"Ошибка: {err or '—'}")
        print(f"[sync-alert] {b['source']}: last_ok={_fmt(b['last_ok'])}")
        await _tg(msg)
        _sent[b["source"]] = now
    for src in list(_sent):
        if src not in bad_names:
            await _tg(f"✅ EKOMAT: синк «{src}» снова работает.")
            _sent.pop(src, None)


@router.get("/api/sync-health")
async def api_sync_health(request: Request):
    user = await _ctx["get_current_user"](request)
    if not user:
        return JSONResponse({"error": "Not authenticated"}, status_code=401)
    if not (_ctx["has_perm"](user, "sync") or _ctx["has_perm"](user, "manage_users")):
        return JSONResponse({"failing": []})
    pool = await _ctx["get_pool"]()
    async with pool.acquire() as conn:
        bad = await failing_sources(conn)
    return JSONResponse({"failing": [{"source": b["source"], "last_ok": _fmt(b["last_ok"])} for b in bad],
                         "minutes": STALE_MIN})
