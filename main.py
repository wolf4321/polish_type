"""
Dashboard Boilerplate — EKOMAT Analytics Hub.
FastAPI + asyncpg + Jinja2 + WooCommerce + PrestaShop + Allegro.

Сайты:
  - dobraszklarnia.pl  (WooCommerce)  — webhook + API sync
  - oteko.pl           (WooCommerce с 12.11.2026, ранее PrestaShop) — webhook + API sync
  - cieplarnia.pl      (PrestaShop)   — API pull каждые 15 мин
  - Erli.pl            (маркетплейс)  — API pull каждые 15 мин
  - Allegro (drogatrade) — OAuth2 + API pull каждые 15 мин

Railway deploy: добавь DB_CONNECT + API-ключи в env vars.
"""

import os
import io
import csv
import json
import re
import asyncio
import hashlib
import hmac
import traceback
from contextlib import asynccontextmanager
from datetime import datetime, date, timedelta
from zoneinfo import ZoneInfo
from base64 import b64encode
from decimal import Decimal

import asyncpg
import aiohttp
from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger

from fastapi import FastAPI, Request, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse, PlainTextResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from auth import auth_router, get_current_user, require_user, has_perm, set_db_pool, init_auth_tables
from backup import (backup_router, configure_backup, scheduled_backup,
                    _enabled as backup_enabled)
from mcp_server import mcp_router, configure_mcp
import catalog
import assistant
import sync_alerts


# ============================================================
# Конфигурация
# ============================================================
TZ = ZoneInfo("Europe/Warsaw")
DEBUG_LOGS = os.getenv("DEBUG_LOGS", "").strip().lower() in ("1", "true", "yes")


def _dbg(msg: str):
    """Подробные логи (NIP по каждому заказу и т.п.) — только при DEBUG_LOGS=true."""
    if DEBUG_LOGS:
        print(msg)


DSN = lambda: os.getenv("DB_CONNECT") or os.getenv("DATABASE_URL") or os.getenv("DATABASE_PRIVATE_URL")


def _envflag(name: str, default: bool) -> bool:
    """Читает булев флаг из env: 1/true/yes/on -> True, остальное -> False."""
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


# --- Режим инстанса ------------------------------------------------
# SYNC_ENABLED=false: планировщик не стартует, ручной синк отвечает 503,
# вебхуки отклоняются. Нужно второму (v2/staging) инстансу, который живёт
# на клоне базы и НЕ ДОЛЖЕН трогать внешние API.
#
# Критично для Allegro: refresh_token ротируется при каждом обращении.
# Два инстанса с одним токеном инвалидируют токены друг друга -> прод
# теряет доступ к Allegro.
SYNC_ENABLED = _envflag("SYNC_ENABLED", True)

# Приём вебхуков. По умолчанию повторяет SYNC_ENABLED.
WEBHOOKS_ENABLED = _envflag("WEBHOOKS_ENABLED", SYNC_ENABLED)

# Подпись в интерфейсе, чтобы визуально не спутать копию с продом.
INSTANCE_NAME = os.getenv("INSTANCE_NAME", "")

# CORS: по умолчанию только свой домен. Список доменов через запятую.
CORS_ORIGINS = [o.strip() for o in os.getenv("CORS_ORIGINS", "").split(",") if o.strip()]

# Идентификатор инстанса. Им префиксуются ключи секретов в app_settings,
# поэтому копия базы физически не содержит токенов, которые копия умеет
# прочитать. Боевой инстанс работает со старыми ключами без префикса —
# на проде ничего менять не нужно.
INSTANCE_ID = (os.getenv("INSTANCE_ID") or ("prod" if SYNC_ENABLED else "v2")).strip().lower()
IS_PROD_INSTANCE = INSTANCE_ID == "prod"


# ============================================================
# Блокировка исходящих запросов на не-боевом инстансе
# ============================================================
# Самый нижний уровень защиты. Флаги SYNC_ENABLED в планировщике и
# эндпоинтах можно обойти новым кодом или недосмотром; этот барьер
# срабатывает на КАЖДОМ исходящем HTTP-запросе, до открытия сокета.
#
# Зачем: Allegro выдаёт одноразовый refresh_token и ротирует его при
# каждом обращении. Один запрос с копии — и боевой токен мёртв.

class ExternalCallBlocked(RuntimeError):
    """Исходящий запрос запрещён: инстанс работает в режиме SYNC_ENABLED=false."""


# Хосты, разрешённые даже на копии. Сюда попадает только то, что физически
# не может навредить проду: GitHub нужен для выгрузки бэкапов, токенов
# магазинов там нет и ротировать ему нечего.
ALWAYS_ALLOWED_HOSTS = {"api.github.com", "uploads.github.com",
                        # Google Диск для бэкапов (доступ только drive.file)
                        "oauth2.googleapis.com", "www.googleapis.com"}

# Erli.pl разрешён и на копии — но только на чтение. Ключ Erli не
# ротируется, так что копия не может отобрать доступ у прода. А вот
# PATCH менял бы статус реального заказа на маркетплейсе, поэтому
# всё, кроме чтения и поиска, режем.
ERLI_READONLY_HOST = "erli.pl"


async def _block_external_request(session, ctx, params):
    """on_request_start: роняет запрос, если инстанс не боевой."""
    if SYNC_ENABLED:
        return
    host = (params.url.host or "?")
    if host in ALWAYS_ALLOWED_HOSTS:
        return
    if host == ERLI_READONLY_HOST:
        path = params.url.path or ""
        method = (params.method or "").upper()
        if path.startswith("/svc/shop-api/") and (
            method == "GET" or (method == "POST" and path.endswith("/_search"))
        ):
            return
    msg = (
        "[ЗАБЛОКИРОВАНО] %s %s — SYNC_ENABLED=false. "
        "Это копия для разработки, ей запрещено обращаться к внешним API: "
        "запрос к Allegro сломал бы refresh_token боевого инстанса."
        % (params.method, host)
    )
    print(msg)
    raise ExternalCallBlocked(msg)


def _http_session(**kwargs) -> aiohttp.ClientSession:
    """Единственная точка создания HTTP-сессии в проекте.

    Не вызывай aiohttp.ClientSession напрямую: сессия без этого барьера
    может уйти в Allegro с боевым токеном.
    """
    trace = aiohttp.TraceConfig()
    trace.on_request_start.append(_block_external_request)
    traces = list(kwargs.pop("trace_configs", None) or [])
    traces.append(trace)
    return aiohttp.ClientSession(trace_configs=traces, **kwargs)

# WooCommerce — dobraszklarnia.pl
WOO_URL     = os.getenv("WOO_URL", "https://dobraszklarnia.pl")
WOO_KEY     = os.getenv("WOO_KEY", "")       # Consumer Key
WOO_SECRET  = os.getenv("WOO_SECRET", "")     # Consumer Secret
WOO_WEBHOOK_SECRET = os.getenv("WOO_WEBHOOK_SECRET", "")  # Webhook secret для верификации

# WooCommerce — oteko.pl (с 12.11.2026 сайт переехал с PrestaShop на WooCommerce)
WOO_OTEKO_URL    = os.getenv("WOO_OTEKO_URL", "https://oteko.pl")
WOO_OTEKO_KEY    = os.getenv("WOO_OTEKO_KEY", "")
WOO_OTEKO_SECRET = os.getenv("WOO_OTEKO_SECRET", "")
WOO_OTEKO_WEBHOOK_SECRET = os.getenv("WOO_OTEKO_WEBHOOK_SECRET", "")
# Заказы старше этой даты не тянем: до переезда они пришли из PrestaShop (другие номера) — иначе будут дубли
WOO_OTEKO_SINCE  = os.getenv("WOO_OTEKO_SINCE", "2026-11-12T00:00:00")

# PrestaShop — oteko.pl (старый сайт, работает только если не заданы ключи Woo выше)
PRESTA_OTEKO_URL = os.getenv("PRESTA_OTEKO_URL", "https://oteko.pl")
PRESTA_OTEKO_KEY = os.getenv("PRESTA_OTEKO_KEY", "")

# PrestaShop — cieplarnia.pl
PRESTA_CIEP_URL  = os.getenv("PRESTA_CIEP_URL", "https://cieplarnia.pl")
PRESTA_CIEP_KEY  = os.getenv("PRESTA_CIEP_KEY", "")

# Allegro — multi-account support
# Account 1: ALLEGRO_CLIENT_ID / ALLEGRO_CLIENT_SECRET / ALLEGRO_REFRESH_TOKEN / ALLEGRO_SELLER_NAME
# Account 2: ALLEGRO2_CLIENT_ID / ALLEGRO2_CLIENT_SECRET / ALLEGRO2_REFRESH_TOKEN / ALLEGRO2_SELLER_NAME
# ... up to ALLEGRO10_*
ALLEGRO_API_URL  = "https://api.allegro.pl"
ALLEGRO_AUTH_URL = "https://allegro.pl/auth/oauth/token"

def _load_allegro_accounts():
    """Load all Allegro accounts from env vars."""
    accounts = []
    # First account: ALLEGRO_* (no number)
    prefixes = [("ALLEGRO", "")] + [(f"ALLEGRO{i}", str(i)) for i in range(2, 11)]
    for prefix, suffix in prefixes:
        cid = os.getenv(f"{prefix}_CLIENT_ID", "")
        csecret = os.getenv(f"{prefix}_CLIENT_SECRET", "")
        rt = os.getenv(f"{prefix}_REFRESH_TOKEN", "")
        name = os.getenv(f"{prefix}_SELLER_NAME", f"allegro{suffix}" if suffix else "mantrade")
        if cid and csecret:
            accounts.append({
                "name": name,
                "client_id": cid,
                "client_secret": csecret,
                "refresh_token": rt,
                "prefix": prefix,
            })
    return accounts

ALLEGRO_ACCOUNTS = _load_allegro_accounts()


# ============================================================
# Erli.pl — маркетплейс, несколько магазинов
# ============================================================
# Ключ берётся в панели продавца: Metoda integracji -> Twoje klucze API.
# В отличие от Allegro ключ Erli НЕ ротируется: один и тот же ключ может
# спокойно стоять и на проде, и на копии — прод от этого не сломается.
#   Магазин 1: ERLI_KEY  / ERLI_SELLER_NAME  / ERLI_MARKET
#   Магазин 2: ERLI2_KEY / ERLI2_SELLER_NAME / ERLI2_MARKET  ... до ERLI10_*
ERLI_API_URL = "https://erli.pl/svc/shop-api"


def _load_erli_accounts():
    """Собрать магазины Erli из переменных окружения."""
    accounts = []
    prefixes = [("ERLI", "")] + [(f"ERLI{i}", str(i)) for i in range(2, 11)]
    for prefix, suffix in prefixes:
        key = os.getenv(f"{prefix}_KEY", "").strip()
        if not key:
            continue
        name = os.getenv(f"{prefix}_SELLER_NAME", "").strip() or (f"erli{suffix}" if suffix else "erli")
        accounts.append({
            "name": name,
            "key": key,
            "market": (os.getenv(f"{prefix}_MARKET", "pl") or "pl").strip().lower(),
            "prefix": prefix,
        })
    return accounts


ERLI_ACCOUNTS = _load_erli_accounts()

# До подключения Erli к панели (26.11.2026) заказы Erli вбивали вручную.
# Более старые заказы из API не берём — иначе задвоятся с ручными.
# Время в UTC, как и external_created у Erli.
def _erli_since():
    raw = (os.getenv("ERLI_SINCE") or "2026-11-25T22:30:00").strip()
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None


ERLI_SINCE = _erli_since()

# In-memory token cache per account: { "account_name": {"access_token": ..., "expires_at": ..., "refresh_token": ...} }
_allegro_tokens = {}

# Bitrix24 (фаза 3 — пока закомментировано)
# BITRIX_WEBHOOK_URL = os.getenv("BITRIX_WEBHOOK_URL")


# ============================================================
# Database connection pool
# ============================================================
_pool = None

async def get_db_pool():
    global _pool
    if _pool is None or _pool._closed:
        _pool = await asyncpg.create_pool(
            dsn=DSN(),
            min_size=2,
            max_size=10,
            command_timeout=30,
        )
    return _pool


# ============================================================
# Индексы
# ============================================================
# В v1 индексов не было вообще, кроме UNIQUE(source, external_id): любой
# запрос к /api/orders с сортировкой по дате означал полный скан таблицы.
INDEX_DEFS = [
    # Сортировка по умолчанию: is_priority DESC, COALESCE(external_created, created_at) DESC
    ("idx_orders_sort",
     "CREATE INDEX IF NOT EXISTS idx_orders_sort ON orders "
     "(is_priority DESC NULLS LAST, (COALESCE(external_created, created_at)) DESC)"),
    # Фильтры
    ("idx_orders_source",       "CREATE INDEX IF NOT EXISTS idx_orders_source ON orders (source)"),
    ("idx_orders_seller",       "CREATE INDEX IF NOT EXISTS idx_orders_seller ON orders (seller_account)"),
    ("idx_orders_status",       "CREATE INDEX IF NOT EXISTS idx_orders_status ON orders (status)"),
    ("idx_orders_product_type", "CREATE INDEX IF NOT EXISTS idx_orders_product_type ON orders (product_type)"),
    ("idx_orders_created",      "CREATE INDEX IF NOT EXISTS idx_orders_created ON orders "
                                "((COALESCE(external_created, created_at)))"),
    # Частичные: экспортированных и приоритетных всегда мало
    ("idx_orders_exported",     "CREATE INDEX IF NOT EXISTS idx_orders_exported ON orders (exported) "
                                "WHERE exported = TRUE"),
    ("idx_orders_priority",     "CREATE INDEX IF NOT EXISTS idx_orders_priority ON orders (is_priority) "
                                "WHERE is_priority = TRUE"),
    # Смежные таблицы
    ("idx_sessions_user",       "CREATE INDEX IF NOT EXISTS idx_sessions_user ON user_sessions (user_id)"),
    ("idx_sessions_expires",    "CREATE INDEX IF NOT EXISTS idx_sessions_expires ON user_sessions (expires_at)"),
    ("idx_synclog_started",     "CREATE INDEX IF NOT EXISTS idx_synclog_started ON sync_log (started_at DESC)"),
    ("idx_customers_email",     "CREATE INDEX IF NOT EXISTS idx_customers_email ON customers (email)"),
    ("idx_customers_phone",     "CREATE INDEX IF NOT EXISTS idx_customers_phone ON customers (phone)"),
    ("idx_leads_created",       "CREATE INDEX IF NOT EXISTS idx_leads_created ON leads (created_at DESC)"),
]

# Триграммные индексы под поиск ILIKE '%...%'. Обычный btree такому запросу
# не помогает вообще, нужен GIN по pg_trgm.
TRGM_INDEX_DEFS = [
    ("idx_orders_trgm_name",    "CREATE INDEX IF NOT EXISTS idx_orders_trgm_name ON orders "
                                "USING gin (customer_name gin_trgm_ops)"),
    ("idx_orders_trgm_phone",   "CREATE INDEX IF NOT EXISTS idx_orders_trgm_phone ON orders "
                                "USING gin (customer_phone gin_trgm_ops)"),
    ("idx_orders_trgm_email",   "CREATE INDEX IF NOT EXISTS idx_orders_trgm_email ON orders "
                                "USING gin (customer_email gin_trgm_ops)"),
    ("idx_orders_trgm_extid",   "CREATE INDEX IF NOT EXISTS idx_orders_trgm_extid ON orders "
                                "USING gin (external_id gin_trgm_ops)"),
    ("idx_orders_trgm_items",   "CREATE INDEX IF NOT EXISTS idx_orders_trgm_items ON orders "
                                "USING gin (items_json gin_trgm_ops)"),
    ("idx_orders_trgm_addr",    "CREATE INDEX IF NOT EXISTS idx_orders_trgm_addr ON orders "
                                "USING gin (customer_address gin_trgm_ops)"),
    ("idx_orders_trgm_comment", "CREATE INDEX IF NOT EXISTS idx_orders_trgm_comment ON orders "
                                "USING gin (customer_comment gin_trgm_ops)"),
    ("idx_orders_trgm_city",    "CREATE INDEX IF NOT EXISTS idx_orders_trgm_city ON orders "
                                "USING gin (customer_city gin_trgm_ops)"),
]

# Ставится при старте: доступно ли расширение pg_trgm.
TRGM_AVAILABLE = False


async def _drop_invalid_indexes(conn):
    """Убирает индексы, недостроенные из-за прерванного CONCURRENTLY.

    Такой индекс остаётся в каталоге как невалидный: планировщик им не
    пользуется, а IF NOT EXISTS считает его существующим. То есть он молча
    занимает место и никогда не чинится. Сносим, чтобы пересоздать.
    """
    try:
        rows = await conn.fetch("""
            SELECT c.relname
            FROM pg_index i
            JOIN pg_class c ON c.oid = i.indexrelid
            JOIN pg_namespace n ON n.oid = c.relnamespace
            WHERE NOT i.indisvalid
              AND n.nspname = current_schema()
              AND c.relname LIKE 'idx_%'
        """)
        for r in rows:
            name = r["relname"]
            await conn.execute('DROP INDEX IF EXISTS "%s"' % name)
            print("[indexes] удалён невалидный индекс %s, будет пересоздан" % name)
    except Exception as e:
        print("[indexes] проверка невалидных индексов не удалась: %s" % e)


async def _ensure_indexes(conn):
    """Создаёт индексы. Каждый отдельно: ошибка одного не рушит остальные.

    CONCURRENTLY не блокирует запись, поэтому безопасно и на живой базе
    с работающими людьми. Цена — дольше строится и нельзя внутри транзакции
    (здесь её и нет).
    """
    global TRGM_AVAILABLE

    await _drop_invalid_indexes(conn)

    def _conc(sql):
        return sql.replace("CREATE INDEX IF NOT EXISTS",
                           "CREATE INDEX CONCURRENTLY IF NOT EXISTS", 1)

    created = 0
    for name, sql in INDEX_DEFS:
        try:
            await conn.execute(_conc(sql))
            created += 1
        except Exception as e:
            print("[indexes] %s пропущен: %s" % (name, e))

    try:
        await conn.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        TRGM_AVAILABLE = True
    except Exception as e:
        print("[indexes] pg_trgm недоступен (%s) — поиск по подстроке будет "
              "медленнее на больших объёмах" % e)
        TRGM_AVAILABLE = False

    if TRGM_AVAILABLE:
        for name, sql in TRGM_INDEX_DEFS:
            try:
                await conn.execute(_conc(sql))
                created += 1
            except Exception as e:
                print("[indexes] %s пропущен: %s" % (name, e))

    print("[indexes] готово: %d индексов, pg_trgm=%s" % (created, TRGM_AVAILABLE))


# ============================================================
# Lifespan — создание таблиц + запуск планировщика
# ============================================================
scheduler = AsyncIOScheduler(timezone=TZ)

@asynccontextmanager
async def lifespan(app: FastAPI):
    # --- Startup ---
    dsn = DSN()
    print(f"[startup] DSN present: {bool(dsn)}")
    if dsn:
        # Маскируем пароль для лога
        safe = re.sub(r"//[^@/]*@", "//***@", dsn).split("?")[0]
        print(f"[startup] DSN starts with: {safe}")
    else:
        # Выводим все env vars с DB/DATABASE в имени для диагностики
        db_vars = {k: v[:20]+"..." for k, v in os.environ.items() if "DB" in k.upper() or "DATABASE" in k.upper() or "POSTGRES" in k.upper() or "PG" in k.upper()}
        print(f"[startup] WARNING: No DSN found! DB-related env vars: {db_vars}")
        print(f"[startup] All env var names: {list(os.environ.keys())}")

    pool = await get_db_pool()
    set_db_pool(pool)  # share pool with auth module
    async with pool.acquire() as conn:
        # Auth tables (users, sessions)
        await init_auth_tables(conn)

        # Таблица лидов (из форм, звонков)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS leads (
                id            SERIAL PRIMARY KEY,
                name          VARCHAR(200),
                phone         VARCHAR(50),
                email         VARCHAR(200),
                site          VARCHAR(200),
                brand_slug    VARCHAR(100) DEFAULT 'unknown',
                form_type     VARCHAR(50)  DEFAULT 'form',
                utm_source    VARCHAR(200),
                utm_medium    VARCHAR(200),
                utm_campaign  VARCHAR(500),
                utm_term      VARCHAR(500),
                gclid         VARCHAR(500),
                landing_page  TEXT,
                campaign_id   VARCHAR(100),
                ad_id         VARCHAR(100),
                status        VARCHAR(50) DEFAULT 'new',
                device        VARCHAR(50),
                created_at    TIMESTAMP DEFAULT NOW(),
                updated_at    TIMESTAMP DEFAULT NOW()
            )
        """)

        # Таблица заказов — единая для всех магазинов
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS orders (
                id              SERIAL PRIMARY KEY,
                external_id     VARCHAR(100),
                source          VARCHAR(50) NOT NULL,
                status          VARCHAR(50) DEFAULT 'new',
                customer_name   VARCHAR(300),
                customer_email  VARCHAR(200),
                customer_phone  VARCHAR(50),
                customer_city   VARCHAR(200),
                customer_zip    VARCHAR(20),
                customer_address TEXT,
                total           NUMERIC(12,2) DEFAULT 0,
                currency        VARCHAR(10) DEFAULT 'PLN',
                items_count     INTEGER DEFAULT 0,
                items_json      TEXT,
                payment_method  VARCHAR(100),
                shipping_method VARCHAR(200),
                note            TEXT,
                external_created TIMESTAMP,
                created_at      TIMESTAMP DEFAULT NOW(),
                updated_at      TIMESTAMP DEFAULT NOW(),
                UNIQUE(source, external_id)
            )
        """)

        # Таблица клиентов — уникальные по email/phone
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS customers (
                id              SERIAL PRIMARY KEY,
                name            VARCHAR(300),
                email           VARCHAR(200),
                phone           VARCHAR(50),
                city            VARCHAR(200),
                source          VARCHAR(50),
                orders_count    INTEGER DEFAULT 0,
                total_spent     NUMERIC(12,2) DEFAULT 0,
                first_order     TIMESTAMP,
                last_order      TIMESTAMP,
                created_at      TIMESTAMP DEFAULT NOW(),
                updated_at      TIMESTAMP DEFAULT NOW()
            )
        """)

        # Лог синхронизации — отслеживание процесса
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS sync_log (
                id          SERIAL PRIMARY KEY,
                source      VARCHAR(50),
                status      VARCHAR(20),
                orders_new  INTEGER DEFAULT 0,
                orders_upd  INTEGER DEFAULT 0,
                error       TEXT,
                started_at  TIMESTAMP DEFAULT NOW(),
                finished_at TIMESTAMP
            )
        """)

        # Лог экспортов — для отката
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS export_log (
                id           SERIAL PRIMARY KEY,
                user_email   VARCHAR(200),
                order_ids    INTEGER[],
                orders_count INTEGER DEFAULT 0,
                created_at   TIMESTAMP DEFAULT NOW(),
                undone       BOOLEAN DEFAULT FALSE,
                undone_at    TIMESTAMP
            )
        """)

        # Журнал действий: кто, что и когда сделал руками. Нужен, чтобы
        # видеть историю и откатывать ошибки, не лазая в базу.
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS action_log (
                id         SERIAL PRIMARY KEY,
                user_email VARCHAR(200),
                action     VARCHAR(40),
                order_ids  INTEGER[],
                old_value  TEXT,
                new_value  TEXT,
                label      TEXT,
                created_at TIMESTAMP DEFAULT NOW(),
                undone     BOOLEAN DEFAULT FALSE,
                undone_at  TIMESTAMP,
                undone_by  VARCHAR(200)
            )
        """)
        await conn.execute(
            "CREATE INDEX IF NOT EXISTS idx_action_log_created "
            "ON action_log (created_at DESC)"
        )

        # App settings — key-value store (для Allegro refresh token и др.)
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS app_settings (
                key         VARCHAR(100) PRIMARY KEY,
                value       TEXT,
                updated_at  TIMESTAMP DEFAULT NOW()
            )
        """)

        # История статусов (с 02.12.2026): когда и с какого на какой статус перешёл заказ.
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS order_status_history (
                id          BIGSERIAL PRIMARY KEY,
                source      VARCHAR(50)  NOT NULL,
                external_id VARCHAR(100) NOT NULL,
                old_status  VARCHAR(100),
                new_status  VARCHAR(100),
                via         VARCHAR(20),
                user_email  VARCHAR(200),
                changed_at  TIMESTAMP DEFAULT NOW()
            )
        """)
        await conn.execute("CREATE INDEX IF NOT EXISTS idx_osh_order ON order_status_history (source, external_id, changed_at)")

        # Источник заказа (трекер ot.js). Отдельная таблица — orders не трогаем.
        await conn.execute("""
            CREATE TABLE IF NOT EXISTS order_attribution (
                source       VARCHAR(50)  NOT NULL,
                external_id  VARCHAR(100) NOT NULL,
                gclid        TEXT, gbraid TEXT, wbraid TEXT, fbclid TEXT,
                lt_source    VARCHAR(200), lt_medium VARCHAR(200), lt_campaign VARCHAR(500),
                lt_term      VARCHAR(500), lt_content VARCHAR(500), lt_referrer TEXT, lt_landing TEXT, lt_ts TIMESTAMP,
                ft_source    VARCHAR(200), ft_medium VARCHAR(200), ft_campaign VARCHAR(500), ft_landing TEXT, ft_ts TIMESTAMP,
                visits       INTEGER DEFAULT 0,
                device       VARCHAR(20),
                raw          TEXT,
                received_at  TIMESTAMP DEFAULT NOW(),
                PRIMARY KEY (source, external_id)
            )
        """)

        # Auto-run migrations (add missing columns to existing tables)
        auto_migrations = [
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS product_type VARCHAR(100) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS configuration TEXT DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS shipping_cost NUMERIC(10,2) DEFAULT 0",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS seller_account VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS customer_comment TEXT DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS exported BOOLEAN DEFAULT FALSE",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS exported_at TIMESTAMP",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS is_priority BOOLEAN DEFAULT FALSE",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS invoice_nip VARCHAR(50) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS created_by_email VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_source VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_medium VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_campaign VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_content VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_term VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS traffic_source_type VARCHAR(50) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS device_type VARCHAR(50) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS invoice_data TEXT DEFAULT ''",
            # Тип документа для покупателя: receipt (чек) / company (фактура
            # на фирму, есть NIP) / person (именная фактура, NIP нет).
            # Пусто = источник ещё не умеет это отдавать (сайты).
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS invoice_type VARCHAR(20) DEFAULT ''",
        ]
        for m in auto_migrations:
            try:
                await conn.execute(m)
            except Exception:
                pass
        print("[startup] auto-migrations applied")

        # Разовая чистка: заказы Erli, подтянутые первой синхронизацией,
        # которые старше ERLI_SINCE. Их уже вбили вручную. Не трогаем то,
        # что успели отметить люди (звезда, выгрузка, комментарий).
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:erli_history_cleanup_v1'")
            if not done and ERLI_SINCE:
                res = await conn.execute("""
                    DELETE FROM orders
                    WHERE source='erli' AND external_created < $1
                      AND COALESCE(is_priority, FALSE) = FALSE
                      AND COALESCE(exported, FALSE) = FALSE
                      AND COALESCE(customer_comment, '') = ''
                """, ERLI_SINCE)
                await conn.execute(
                    "DELETE FROM customers WHERE source='erli' AND NOT EXISTS ("
                    "SELECT 1 FROM orders o WHERE o.source='erli' AND o.customer_phone=customers.phone)")
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:erli_history_cleanup_v1', $1, NOW()) ON CONFLICT (key) DO NOTHING", res)
                print("[startup] старые заказы Erli (до %s UTC) удалены: %s" % (ERLI_SINCE, res))
        except Exception as e:
            print(f"[startup] чистка старых заказов Erli не удалась: {e}")

        # Вторая разовая чистка: в первой уцелели заказы, где комментарий
        # подставил сам синк из записки покупателя. Теперь критерий —
        # никто из людей заказ не трогал (нет записей в action_log).
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:erli_history_cleanup_v2'")
            if not done and ERLI_SINCE:
                res = await conn.execute("""
                    DELETE FROM orders o
                    WHERE o.source='erli' AND o.external_created < $1
                      AND COALESCE(o.is_priority, FALSE) = FALSE
                      AND COALESCE(o.exported, FALSE) = FALSE
                      AND NOT EXISTS (SELECT 1 FROM action_log a WHERE o.id = ANY(a.order_ids))
                """, ERLI_SINCE)
                await conn.execute(
                    "DELETE FROM customers WHERE source='erli' AND NOT EXISTS ("
                    "SELECT 1 FROM orders o WHERE o.source='erli' AND o.customer_phone=customers.phone)")
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:erli_history_cleanup_v2', $1, NOW()) ON CONFLICT (key) DO NOTHING", res)
                print("[startup] старые заказы Erli, чистка 2: %s" % res)
        except Exception as e:
            print(f"[startup] чистка старых заказов Erli (2) не удалась: {e}")

        # Правки клиента 26.11: кто писал комментарий, отметка бухгалтерии
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS comment_by VARCHAR(200) DEFAULT ''")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS comment_at TIMESTAMP")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS fiscal_done BOOLEAN DEFAULT FALSE")
        # Szacowany czas dostawy с Allegro / Erli (диапазон дат)
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_from DATE")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS delivery_to DATE")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS fiscal_at TIMESTAMP")
        await conn.execute("ALTER TABLE orders ADD COLUMN IF NOT EXISTS fiscal_by VARCHAR(200) DEFAULT ''")

        # Разово: типы товара — только Szklarnia / Poliwęglan / Reklamacja,
        # по-польски; у ручных заказов статус переезжает в «Płatność».
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:product_types_pl_v1'")
            if not done:
                rows = await conn.fetch(
                    "SELECT DISTINCT product_type FROM orders WHERE COALESCE(product_type,'') <> ''")
                changed = 0
                for r in rows:
                    old = r["product_type"]
                    new = _norm_product_type(old)
                    if new and new != old:
                        res = await conn.execute(
                            "UPDATE orders SET product_type=$1 WHERE product_type=$2", new, old)
                        changed += int(res.split()[-1])
                await conn.execute("""
                    UPDATE orders SET payment_method = CASE
                        WHEN status='awaiting_proforma' AND COALESCE(payment_method,'') = ''
                            THEN 'Oczekujemy na opłacenie proformy'
                        WHEN status='awaiting_proforma' AND payment_method NOT ILIKE '%proform%'
                            THEN payment_method || ' · oczekujemy na opłacenie proformy'
                        WHEN status='awaiting_cod' AND COALESCE(payment_method,'') = ''
                            THEN 'Płatność przy odbiorze'
                        ELSE payment_method END,
                        status = ''
                    WHERE source='manual' AND status IN ('awaiting_cod','awaiting_proforma')
                """)
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:product_types_pl_v1', $1, NOW()) ON CONFLICT (key) DO NOTHING",
                    "orders=%d" % changed)
                print("[startup] типы товара → польские: %d заказов" % changed)
        except Exception as e:
            print(f"[startup] миграция типов товара не удалась: {e}")

        # Миграция v1 дописала « · oczekujemy na opłacenie proformy» и к уже
        # оплаченным ручным заказам («przelew, opłacone»). Хвост вводит в заблуждение — убираем.
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:pay_suffix_fix_v1'")
            if not done:
                res = await conn.execute("""
                    UPDATE orders SET payment_method =
                        replace(payment_method, ' · oczekujemy na opłacenie proformy', '')
                    WHERE source='manual'
                      AND payment_method LIKE '% · oczekujemy na opłacenie proformy'
                      AND (payment_method ILIKE '%opłacon%' OR payment_method ILIKE '%oplacon%')
                """)
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:pay_suffix_fix_v1', $1, NOW()) ON CONFLICT (key) DO NOTHING", res)
                print("[startup] хвост proforma у оплаченных ручных: " + res)
        except Exception as e:
            print(f"[startup] pay_suffix_fix не удался: {e}")

        # Телефоны в один формат с кодом страны (03.12.2026, v2). Старые значения — в phone_backup_20261203b (на случай отката).
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:phone_norm_v2'")
            if not done:
                await conn.execute("""CREATE TABLE IF NOT EXISTS phone_backup_20261203b (
                    tbl VARCHAR(20), row_id INTEGER, old_phone VARCHAR(100), PRIMARY KEY (tbl, row_id))""")
                n_o = n_c = 0
                for tbl, col in (("orders", "customer_phone"), ("customers", "phone")):
                    rows = await conn.fetch(f"SELECT id, {col} AS ph FROM {tbl} WHERE COALESCE({col}, '') <> ''")
                    # v1 уже срезал коды — нормализуем из исходного значения, если оно сохранено
                    orig = {}
                    try:
                        orig = {r["row_id"]: r["old_phone"] for r in await conn.fetch(
                            "SELECT row_id, old_phone FROM phone_backup_20261203 WHERE tbl=$1", tbl)}
                    except Exception:
                        orig = {}
                    ch = [(r["id"], r["ph"], normalize_phone(orig.get(r["id"]) or r["ph"])) for r in rows]
                    ch = [c for c in ch if c[2] != c[1]]
                    if ch:
                        await conn.executemany(
                            "INSERT INTO phone_backup_20261203b (tbl, row_id, old_phone) VALUES ($1,$2,$3) "
                            "ON CONFLICT DO NOTHING", [(tbl, c[0], c[1][:100]) for c in ch])
                        await conn.executemany(f"UPDATE {tbl} SET {col}=$2 WHERE id=$1", [(c[0], c[2]) for c in ch])
                    if tbl == "orders":
                        n_o = len(ch)
                    else:
                        n_c = len(ch)
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:phone_norm_v2', $1, NOW()) ON CONFLICT (key) DO NOTHING", f"orders={n_o} customers={n_c}")
                print(f"[startup] телефоны в один формат: orders={n_o} customers={n_c}")
        except Exception as e:
            print(f"[startup] phone_norm не удался: {e}")

        # Разовая выдача новых прав при переезде со старой версии:
        # всем, кто работает с заказами, — каталог и обучение помощника.
        # Флаг в app_settings, чтобы потом админ мог эти права снять.
        try:
            done = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key='migration:perms_catalog_kb_v1'")
            if not done:
                n = 0
                for u in await conn.fetch("SELECT id, permissions FROM users"):
                    perms = [p for p in (u["permissions"] or "").split(",") if p]
                    if "orders" not in perms:
                        continue
                    add = [p for p in ("products", "assistant_kb") if p not in perms]
                    if add:
                        await conn.execute("UPDATE users SET permissions=$1 WHERE id=$2",
                                           ",".join(perms + add), u["id"])
                        n += 1
                await conn.execute(
                    "INSERT INTO app_settings (key, value, updated_at) VALUES "
                    "('migration:perms_catalog_kb_v1', $1, NOW()) ON CONFLICT (key) DO NOTHING",
                    "users=%d" % n)
                print("[startup] права «Каталог» и «База знаний» выданы: %d польз." % n)
        except Exception as e:
            print(f"[startup] выдача новых прав не удалась: {e}")

        # Каталог товаров (products, product_codes, orders.weight_kg) + сид из data/products_seed.json
        try:
            await catalog.init_catalog_tables(conn)
        except Exception as e:
            print(f"[startup] catalog init failed: {e}")
        try:
            await assistant.init_tables(conn)
        except Exception as e:
            print(f"[startup] assistant init failed: {e}")

    # Индексы создаются вне общего блока: CONCURRENTLY нельзя в транзакции.
    async with pool.acquire() as conn:
        await _ensure_indexes(conn)

    print("[startup] DB connected, all tables ready")

    # Фоновые задачи — синк магазинов
    if SYNC_ENABLED:
        scheduler.add_job(sync_woocommerce, CronTrigger(minute="*/15"), id="sync_woo", replace_existing=True)
        scheduler.add_job(sync_presta_oteko, CronTrigger(minute="*/15"), id="sync_oteko", replace_existing=True)
        scheduler.add_job(sync_presta_ciep, CronTrigger(minute="*/15"), id="sync_ciep", replace_existing=True)
        scheduler.add_job(sync_allegro, CronTrigger(minute="*/15"), id="sync_allegro", replace_existing=True)
        if ERLI_ACCOUNTS:
            scheduler.add_job(sync_erli, CronTrigger(minute="*/15"), id="sync_erli", replace_existing=True)
        # Daily full sync at 3:00 AM to catch cancellations, status changes, etc.
        async def daily_full_sync():
            print("[daily-full-sync] Starting daily full resync of all sources...")
            await sync_woocommerce(full=True)
            await sync_presta_oteko(full=True)
            await sync_presta_ciep(full=True)
            await sync_allegro(full=True)
            if ERLI_ACCOUNTS:
                await sync_erli(full=True)
            print("[daily-full-sync] Daily full resync complete.")
        scheduler.add_job(daily_full_sync, CronTrigger(hour=3, minute=0), id="daily_full_sync", replace_existing=True)
        # Проверка здоровья синка: через 7 минут после каждого запуска синка
        scheduler.add_job(sync_alerts.check_and_alert, CronTrigger(minute="7,22,37,52"), id="sync_alert", replace_existing=True)
        scheduler.start()
        allegro_names = [a["name"] for a in ALLEGRO_ACCOUNTS]
        erli_names = [a["name"] for a in ERLI_ACCOUNTS]
        print(f"[startup] Erli: {len(ERLI_ACCOUNTS)} магазинов {erli_names}")
        print(f"[startup] scheduler started — syncing every 15 min + daily full sync at 03:00 (woo + oteko + ciep + allegro x{len(ALLEGRO_ACCOUNTS)}: {allegro_names})")
    else:
        print("[startup] " + "#" * 58)
        print("[startup] SYNC_ENABLED=false — ПЛАНИРОВЩИК НЕ ЗАПУЩЕН.")
        print("[startup] Внешние API (Allegro/WooCommerce/PrestaShop) не вызываются.")
        print("[startup] Allegro refresh_token не ротируется — прод в безопасности.")
        print(f"[startup] Исходящие HTTP-запросы заблокированы на уровне сокета.")
        print(f"[startup] INSTANCE_ID={INSTANCE_ID} — секреты читаются по своим ключам,")
        print("[startup] боевые ключи из клона базы недоступны.")
        print("[startup] Вебхуки: %s" % ("принимаются" if WEBHOOKS_ENABLED else "отклоняются (503)"))
        print("[startup] " + "#" * 58)

    # Erli разрешён и на копии. Ключ Erli не ротируется, значит копия
    # не может отобрать доступ у прода, а на уровне сокета для erli.pl
    # открыты только чтение и поиск — менять заказы на маркетплейсе нечем.
    if ERLI_ACCOUNTS and not SYNC_ENABLED:
        scheduler.add_job(sync_erli, CronTrigger(minute="*/15"), id="sync_erli", replace_existing=True)
        if not scheduler.running:
            scheduler.start()
        print("[startup] Erli РАЗРЕШЁН на копии (только чтение): %s"
              % [a["name"] for a in ERLI_ACCOUNTS])

    # Ночной бэкап базы. Работает на любом инстансе, в том числе на копии,
    # поэтому планировщик поднимаем отдельно от синхронизации магазинов.
    if backup_enabled():
        try:
            b_hour = int(os.getenv("BACKUP_HOUR", "3") or 3)
            b_min = int(os.getenv("BACKUP_MINUTE", "30") or 30)
        except ValueError:
            b_hour, b_min = 3, 30
        scheduler.add_job(scheduled_backup, CronTrigger(hour=b_hour, minute=b_min),
                          id="db_backup", replace_existing=True)
        if not scheduler.running:
            scheduler.start()
        print("[startup] бэкап базы: каждый день в %02d:%02d -> github=%s, gdrive=%s"
              % (b_hour, b_min, os.getenv("BACKUP_GITHUB_REPO") or "—",
                 "настроен" if os.getenv("GDRIVE_CLIENT_ID") else "—"))
    else:
        print("[startup] бэкап базы: выключен "
              "(нет BACKUP_GITHUB_* и GDRIVE_CLIENT_*)")

    yield

    # --- Shutdown ---
    if scheduler.running:
        scheduler.shutdown(wait=False)
    if _pool and not _pool._closed:
        await _pool.close()
    print("[shutdown] cleanup done")


# ============================================================
# FastAPI app
# ============================================================
app = FastAPI(lifespan=lifespan)

# Было allow_origins=["*"] — при cookie-авторизации это лишний риск.
# Панель и API живут на одном домене, поэтому CORS по умолчанию не нужен.
# Внешнему потребителю добавь домен в CORS_ORIGINS через запятую.
if CORS_ORIGINS:
    app.add_middleware(
        CORSMiddleware,
        allow_origins=CORS_ORIGINS,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )
    print("[startup] CORS разрешён для: %s" % CORS_ORIGINS)

def _safe_val(v):
    """Конвертирует Decimal/datetime в JSON-совместимые типы."""
    if isinstance(v, Decimal):
        return float(v)
    if isinstance(v, (datetime, date)):
        return v.isoformat()
    return v

def _safe_dict(row):
    """Конвертирует asyncpg Record в JSON-safe dict."""
    return {k: _safe_val(v) for k, v in dict(row).items()}

# static — создаём папку если нет (Railway может не включить пустую папку)
import pathlib
_static_dir = pathlib.Path("static")
_static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory="static"), name="static")

templates = Jinja2Templates(directory="templates")
app.include_router(auth_router)
catalog.configure(get_db_pool)
app.include_router(catalog.router)
app.include_router(assistant.router)


# ============================================================
# === ИНТЕГРАЦИИ: WooCommerce (dobraszklarnia.pl) ===
# ============================================================

def _woo_auth_header(key=None, secret=None):
    """Basic Auth для WooCommerce REST API."""
    creds = b64encode(f"{key or WOO_KEY}:{secret or WOO_SECRET}".encode()).decode()
    return {"Authorization": f"Basic {creds}"}


async def _woo_fetch_orders(session: aiohttp.ClientSession, page=1, per_page=50, after=None,
                            base_url=None, key=None, secret=None):
    """Получить страницу заказов из WooCommerce API."""
    params = {"page": page, "per_page": per_page, "orderby": "date", "order": "desc"}
    if after:
        params["after"] = after  # ISO 8601 формат
    url = f"{base_url or WOO_URL}/wp-json/wc/v3/orders"
    async with session.get(url, headers=_woo_auth_header(key, secret), params=params, ssl=True) as resp:
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"WooCommerce API error {resp.status}: {text[:300]}")
        return await resp.json()


async def _catalog_after_save(conn, source: str, ext_id: str):
    """Подставить названия/вес из каталога по кодам позиций. Ошибка тут не должна ломать синк."""
    try:
        await catalog.apply_catalog_to_order(conn, source, ext_id)
    except Exception as e:
        print(f"[catalog] apply failed for {source}/{ext_id}: {e}")


async def _save_delivery_eta(conn, source, ext_id, order_data):
    """Прогноз доставки (Allegro/Erli). Пишем только если площадка его отдала."""
    if "delivery_from" not in order_data and "delivery_to" not in order_data:
        return
    d_from, d_to = order_data.get("delivery_from"), order_data.get("delivery_to")
    if not d_from and not d_to:
        return
    try:
        await conn.execute(
            "UPDATE orders SET delivery_from=$1, delivery_to=$2 WHERE source=$3 AND external_id=$4",
            d_from or d_to, d_to or d_from, source, ext_id)
    except Exception as e:
        print(f"[delivery_eta] {source}:{ext_id}: {e}")


def _iso_to_local_date(v):
    """ISO-строка с площадки → дата по польскому времени."""
    if not v:
        return None
    try:
        dt = datetime.fromisoformat(str(v).replace("Z", "+00:00"))
        if dt.tzinfo is not None:
            dt = dt.astimezone(TZ)
        return dt.date()
    except Exception:
        return None


def _add_workdays(d, n):
    """+n рабочих дней (пн–пт), праздники не учитываем."""
    n = int(n or 0)
    while n > 0:
        d += timedelta(days=1)
        if d.weekday() < 5:
            n -= 1
    return d



# ===== Телефон в одном формате =====
# Всегда с кодом страны, без пробелов: польские +48600185657, иностранные +491701234567.
# Номер из 9 цифр без кода считаем польским.
# Несколько номеров в поле — через запятую. Нераспознанное оставляем как есть.
_PH_TOKEN = re.compile(r"\+?\d[\d\s\-./]{5,}\d")


def _norm_one_phone(raw: str, plus: bool) -> list:
    d = re.sub(r"\D", "", raw)
    if d.startswith("00"):
        d, plus = d[2:], True
    if not d:
        return []
    if len(d) == 18:                      # два польских номера подряд
        return ["+48" + d[:9], "+48" + d[9:]]
    if len(d) == 22 and d.startswith("48") and d[11:13] == "48":
        return ["+" + d[:11], "+" + d[11:]]
    if len(d) == 11 and d.startswith("48"):
        return ["+" + d]
    if len(d) == 10 and d.startswith("0") and not plus:
        return ["+48" + d[1:]]
    if len(d) == 9 and not plus:
        return ["+48" + d]
    if plus or len(d) > 9:
        return ["+" + d]
    return [d]


def normalize_phone(value) -> str:
    s = str(value or "").strip()
    if not s:
        return ""
    s2 = re.sub(r"\((\+?\d{1,4})\)", r"\1", s)          # (+48) 600… / (48)600…
    out = []
    for m in _PH_TOKEN.finditer(s2):
        tok = m.group(0)
        # «600 185 657 / 515 431 421» и «600185657/515431421» — разные номера
        parts = re.split(r"\s*/\s*", tok) if re.search(r"\d{6,}\s*/\s*\+?\d{6,}", tok) else [tok]
        for part in parts:
            for n in _norm_one_phone(part, part.strip().startswith("+")):
                if n not in out:
                    out.append(n)
    if not out:
        return s[:50]
    return ", ".join(out)[:50]


async def _log_status_change(conn, source, ext_id, old, new, is_new=False):
    """История статусов: пишет строку при появлении заказа и при каждой смене статуса из магазина/маркетплейса.
    Отдельная таблица; любая ошибка тут не мешает синку."""
    try:
        if is_new or (old or "") != (new or ""):
            await conn.execute(
                "INSERT INTO order_status_history (source, external_id, old_status, new_status, via) VALUES ($1,$2,$3,$4,'sync')",
                source, str(ext_id), None if is_new else (old or ""), new or "")
    except Exception as e:
        print(f"[status-history] {source}/{ext_id}: {e}")


async def _save_order(conn, source: str, order_data: dict):
    """Сохранить/обновить заказ в unified таблице orders."""
    ext_id = str(order_data["external_id"])

    if "customer_phone" in order_data:
        order_data["customer_phone"] = normalize_phone(order_data.get("customer_phone"))
    _prev = await conn.fetchrow(
        "SELECT id, status FROM orders WHERE source=$1 AND external_id=$2",
        source, ext_id
    )
    existing = _prev["id"] if _prev else None
    await _log_status_change(conn, source, ext_id, _prev["status"] if _prev else None,
                             order_data.get("status", ""), is_new=not _prev)

    if existing:
        await conn.execute("""
            UPDATE orders SET
                status=$1, customer_name=$2, customer_email=$3, customer_phone=$4,
                customer_city=$5, customer_zip=$6, customer_address=$7,
                total=$8, currency=$9, items_count=$10, items_json=$11,
                payment_method=$12, shipping_method=$13, note=$14,
                external_created=COALESCE(external_created, $15), shipping_cost=$18,
                seller_account=$19,
                customer_comment=CASE WHEN customer_comment IS NOT NULL AND customer_comment != '' THEN customer_comment ELSE $20 END,
                invoice_nip=$21,
                product_type=$22,
                utm_source=CASE WHEN $23 != '' THEN $23 ELSE utm_source END,
                utm_medium=CASE WHEN $24 != '' THEN $24 ELSE utm_medium END,
                utm_campaign=CASE WHEN $25 != '' THEN $25 ELSE utm_campaign END,
                utm_content=CASE WHEN $26 != '' THEN $26 ELSE utm_content END,
                utm_term=CASE WHEN $27 != '' THEN $27 ELSE utm_term END,
                traffic_source_type=CASE WHEN $28 != '' THEN $28 ELSE traffic_source_type END,
                device_type=CASE WHEN $29 != '' THEN $29 ELSE device_type END,
                invoice_data=CASE WHEN $30 != '' THEN $30 ELSE invoice_data END,
                invoice_type=CASE WHEN $31 != '' THEN $31 ELSE invoice_type END,
                updated_at=NOW()
            WHERE source=$16 AND external_id=$17
        """,
            order_data.get("status", ""),
            order_data.get("customer_name", ""),
            order_data.get("customer_email", ""),
            order_data.get("customer_phone", ""),
            order_data.get("customer_city", ""),
            order_data.get("customer_zip", ""),
            order_data.get("customer_address", ""),
            float(order_data.get("total", 0)),
            order_data.get("currency", "PLN"),
            int(order_data.get("items_count", 0)),
            order_data.get("items_json", "[]"),
            order_data.get("payment_method", ""),
            order_data.get("shipping_method", ""),
            order_data.get("note", ""),
            order_data.get("external_created"),
            source, ext_id,
            float(order_data.get("shipping_cost", 0)),
            order_data.get("seller_account", ""),
            order_data.get("customer_comment", ""),
            order_data.get("invoice_nip", ""),
            order_data.get("product_type", ""),
            order_data.get("utm_source", ""),
            order_data.get("utm_medium", ""),
            order_data.get("utm_campaign", ""),
            order_data.get("utm_content", ""),
            order_data.get("utm_term", ""),
            order_data.get("traffic_source_type", ""),
            order_data.get("device_type", ""),
            order_data.get("invoice_data", ""),
            order_data.get("invoice_type", ""),
        )
        await _save_delivery_eta(conn, source, ext_id, order_data)
        await _catalog_after_save(conn, source, ext_id)
        return "updated"
    else:
        await conn.execute("""
            INSERT INTO orders (
                external_id, source, status, customer_name, customer_email,
                customer_phone, customer_city, customer_zip, customer_address,
                total, currency, items_count, items_json,
                payment_method, shipping_method, note, external_created,
                shipping_cost, seller_account, customer_comment, invoice_nip,
                product_type, utm_source, utm_medium, utm_campaign,
                utm_content, utm_term, traffic_source_type, device_type,
                invoice_data, invoice_type
            ) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20,$21,$22,$23,$24,$25,$26,$27,$28,$29,$30,$31)
        """,
            ext_id, source,
            order_data.get("status", ""),
            order_data.get("customer_name", ""),
            order_data.get("customer_email", ""),
            order_data.get("customer_phone", ""),
            order_data.get("customer_city", ""),
            order_data.get("customer_zip", ""),
            order_data.get("customer_address", ""),
            float(order_data.get("total", 0)),
            order_data.get("currency", "PLN"),
            int(order_data.get("items_count", 0)),
            order_data.get("items_json", "[]"),
            order_data.get("payment_method", ""),
            order_data.get("shipping_method", ""),
            order_data.get("note", ""),
            order_data.get("external_created"),
            float(order_data.get("shipping_cost", 0)),
            order_data.get("seller_account", ""),
            order_data.get("customer_comment", ""),
            order_data.get("invoice_nip", ""),
            order_data.get("product_type", ""),
            order_data.get("utm_source", ""),
            order_data.get("utm_medium", ""),
            order_data.get("utm_campaign", ""),
            order_data.get("utm_content", ""),
            order_data.get("utm_term", ""),
            order_data.get("traffic_source_type", ""),
            order_data.get("device_type", ""),
            order_data.get("invoice_data", ""),
            order_data.get("invoice_type", ""),
        )
        await _save_delivery_eta(conn, source, ext_id, order_data)
        await _catalog_after_save(conn, source, ext_id)
        return "new"


async def _upsert_customer(conn, source: str, name: str, email: str, phone: str, city: str,
                            total: float, order_date):
    """Обновить/создать клиента. Матчим по email (приоритет) или phone."""
    match_field = None
    match_value = None
    if email:
        match_field = "email"
        match_value = email
    elif phone:
        match_field = "phone"
        match_value = phone
    else:
        return

    existing = await conn.fetchrow(
        f"SELECT id, orders_count, total_spent FROM customers WHERE {match_field}=$1",
        match_value
    )

    if existing:
        await conn.execute("""
            UPDATE customers SET
                name = COALESCE(NULLIF($1, ''), name),
                city = COALESCE(NULLIF($2, ''), city),
                orders_count = orders_count + 1,
                total_spent = total_spent + $3,
                last_order = $4,
                updated_at = NOW()
            WHERE id = $5
        """, name, city, total, order_date, existing["id"])
    else:
        await conn.execute("""
            INSERT INTO customers (name, email, phone, city, source, orders_count, total_spent, first_order, last_order)
            VALUES ($1, $2, $3, $4, $5, 1, $6, $7, $7)
        """, name, email, phone, city, source, total, order_date)


import re as _re_nip


def _clean_product_display(name: str) -> str:
    """Strip leading product type keywords from display name.
    E.g. 'Poliwęglan komorowy 4,5x2,1 10mm' -> 'komorowy 4,5x2,1 10mm'
         'Szklarnia z poliwęglanu Mocna 3x6' -> 'Mocna 3x6'
         'EKO Szklarnia z poliwęglanu 3x8 4mm' -> '3x8 4mm'
    """
    if not name:
        return name
    import re
    # Remove leading type phrases (case-insensitive), including multi-word combos
    # "Szklarnia z poliwęglanu", "EKO Szklarnia z poliwęglanu", "Poliwęglan komorowy", etc.
    cleaned = re.sub(
        r'^(?:eko\s+)?(?:szklarni[ae]?\s+(?:z\s+poliw[eę]glanu?\s*)?|poliw[eę]glan\s+|cieplarni[ae]?\s+|теплица\s+|поликарбонат\s+)',
        '', name, flags=re.IGNORECASE
    )
    return cleaned.strip() or name


def _is_valid_nip(val: str) -> bool:
    """Check if a value looks like a real NIP/tax ID (must contain at least 5 digits)."""
    if not val:
        return False
    v = val.strip()
    if v.lower() in ("", "0", "-", "--", ".", "n/a", "brak", "none", "null"):
        return False
    # Must contain at least 5 digit characters
    digits = _re_nip.findall(r'\d', v)
    return len(digits) >= 5


def _detect_product_type(items: list) -> str:
    """Auto-detect product type from item names/SKUs.
    Each item is classified independently:
      - If item contains szklarnia keywords -> greenhouse (even if it also mentions poliweglan)
      - If item contains poliweglan keywords but NOT szklarnia -> standalone polycarbonate
    Then combine across all items in the order.
    Returns: 'Szklarnia', 'Poliwęglan' or ''.
    Клиент: «типов товара всего три» — Szklarnia, Poliwęglan и (только для
    ручных) Reklamacja. Заказ с теплицей = Szklarnia, всё остальное
    (листы, профили, ленты) = Poliwęglan.
    """
    has_szklarnia = False
    has_standalone_poliweglan = False
    szklarnia_kw = ("szklarnia", "szklarni", "теплиц", "cieplarni", "greenhouse", "tunel")
    poliweglan_kw = ("poliwęglan", "poliwegl", "поликарбонат", "polycarbonate", "komorow", "lity")
    szklarnia_sku_kw = ("szk", "lux", "eco", "eko")
    poliweglan_sku_kw = ("pc", "poly", "poliw")

    for item in items:
        name_lower = (item.get("full_name") or item.get("name") or "").lower()
        sku_lower = (item.get("sku") or "").lower()
        combined = name_lower + " " + sku_lower

        item_is_szklarnia = (
            any(kw in combined for kw in szklarnia_kw)
            or any(kw in sku_lower for kw in szklarnia_sku_kw)
        )
        item_is_poliweglan = (
            any(kw in combined for kw in poliweglan_kw)
            or any(kw in sku_lower for kw in poliweglan_sku_kw)
        )

        if item_is_szklarnia:
            # "Szklarnia z poliwęglanu" = greenhouse, not polycarbonate
            has_szklarnia = True
        elif item_is_poliweglan:
            # Standalone polycarbonate (no szklarnia keywords in this item)
            has_standalone_poliweglan = True

    if has_szklarnia:
        return "Szklarnia"
    if has_standalone_poliweglan or items:
        return "Poliwęglan"
    return ""


PRODUCT_TYPES = ("Szklarnia", "Poliwęglan", "Reklamacja")

# Группы оплаты для фильтра «Płatność» и для уведомлений бухгалтеру.
# Порядок важен: «opłacone» сильнее «proforma», если в тексте есть оба.
PAY_BUCKET_SQL = """(CASE
    WHEN payment_method ILIKE '%%opłacon%%' OR payment_method ILIKE '%%oplacon%%' OR payment_method ILIKE '%%opalcon%%' THEN 'paid'
    WHEN payment_method ILIKE '%%proform%%' THEN 'proforma'
    WHEN payment_method ILIKE '%%payu%%' OR payment_method ILIKE '%%przelewy24%%' OR payment_method ILIKE '%%blik%%'
         OR payment_method ILIKE '%%kartą%%' OR payment_method ILIKE '%%raty%%' OR payment_method ILIKE '%%paypo%%'
         OR payment_method ILIKE '%%przelew%%' OR payment_method ILIKE '%%paypal%%' THEN 'payu'
    WHEN payment_method ILIKE '%%odbior%%' OR payment_method ILIKE '%%gotówk%%' OR payment_method ILIKE '%%gotowk%%'
         OR payment_method ILIKE '%%cash on delivery%%' OR payment_method ILIKE '%%pobran%%' THEN 'cod'
    ELSE 'other' END)""".replace("%%", "%")
PAY_BUCKETS = ("cod", "proforma", "payu", "paid", "other")


def _manual_invoice(body: dict):
    """Фактура у ручного заказа: две галочки — именная или на фирму (+NIP)."""
    t = (body.get("invoice_type") or "").strip().lower()
    if t not in ("person", "company"):
        t = ""
    nip = re.sub(r"[^0-9A-Za-z]", "", str(body.get("invoice_nip") or ""))[:20] if t == "company" else ""
    data = str(body.get("invoice_data") or "").strip()[:1000] if t else ""
    if t == "company" and nip and "NIP" not in data:
        data = (data + "\nNIP: " + nip).strip()
    return t, nip, data


def _norm_product_type(v: str) -> str:
    """Привести любое написание типа к одному из трёх."""
    t = (v or "").strip().lower()
    if not t:
        return ""
    if any(k in t for k in ("reklam", "реклам")):
        return "Reklamacja"
    if any(k in t for k in ("szkl", "теплиц", "greenhouse", "cieplar")):
        return "Szklarnia"
    if any(k in t for k in ("poliw", "polik", "polyc", "поликарб", "akcesor", "аксесс", "profil", "taśm", "tasm")):
        return "Poliwęglan"
    return (v or "").strip()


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

    ext_created = None
    if woo.get("date_created"):
        try:
            ext_created = datetime.fromisoformat(woo["date_created"].replace("Z", "+00:00"))
        except Exception:
            ext_created = datetime.now(TZ)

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


# ============================================================
# === ИНТЕГРАЦИИ: PrestaShop (oteko.pl + cieplarnia.pl) ===
# ============================================================

async def _presta_fetch_orders(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                page=0, limit=50, since_id=None):
    """Получить заказы из PrestaShop Webservice API."""
    url = f"{base_url}/api/orders"
    params = {
        "output_format": "JSON",
        "display": "full",
        "limit": f"{page * limit},{limit}",
        "sort": "[id_DESC]",
    }
    if since_id:
        params["filter[id]"] = f"[{since_id},999999999]"

    auth = aiohttp.BasicAuth(api_key, "")  # PrestaShop: key как логин, пустой пароль
    full_url = f"{url}?{'&'.join(f'{k}={v}' for k,v in params.items())}"
    print(f"[presta] GET {full_url} (key={api_key[:8]}...)")
    async with session.get(url, params=params, auth=auth, ssl=True) as resp:
        print(f"[presta] response status={resp.status}, url={resp.url}")
        if resp.status == 401:
            text = await resp.text()
            raise Exception(f"PrestaShop API 401 Unauthorized: {text[:300]}")
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"PrestaShop API error {resp.status}: {text[:300]}")
        data = await resp.json()
        return data.get("orders", [])


async def _presta_fetch_customer(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                  customer_id):
    """Получить данные клиента по ID."""
    if not customer_id:
        return {}
    url = f"{base_url}/api/customers/{customer_id}"
    params = {"output_format": "JSON"}
    auth = aiohttp.BasicAuth(api_key, "")
    try:
        async with session.get(url, params=params, auth=auth, ssl=True) as resp:
            if resp.status != 200:
                return {}
            data = await resp.json()
            return data.get("customer", {})
    except Exception:
        return {}


async def _presta_fetch_address(session: aiohttp.ClientSession, base_url: str, api_key: str,
                                 address_id):
    """Получить адрес по ID."""
    if not address_id:
        return {}
    url = f"{base_url}/api/addresses/{address_id}"
    params = {"output_format": "JSON"}
    auth = aiohttp.BasicAuth(api_key, "")
    try:
        async with session.get(url, params=params, auth=auth, ssl=True) as resp:
            if resp.status != 200:
                return {}
            data = await resp.json()
            return data.get("address", {})
    except Exception:
        return {}


# Маппинг статусов PrestaShop (стандартные ID → текст)
PRESTA_STATUS_MAP = {
    "1": "awaiting_check",
    "2": "payment_accepted",
    "3": "processing",
    "4": "shipped",
    "5": "delivered",
    "6": "cancelled",
    "7": "refunded",
    "8": "payment_error",
    "9": "order_pending_paid",
    "10": "awaiting_bankwire",
    "11": "payment_received",
    "12": "order_pending_unpaid",
    "13": "awaiting_cod",
    "14": "awaiting_payment",
    "15": "partial_refund",
    "16": "partial_payment",
    "17": "authorized_transfer",
    "18": "awaiting_przelewy24",
    "19": "przelewy24_accepted",
    "20": "payu_started",
    "21": "payu_awaiting",
    "22": "payu_cancelled",
}

# ---- Все статусы на польском ----
STATUS_PL = {
    # WooCommerce / general
    "pending": "Oczekujące",
    "pending_payment": "Oczekiwanie na płatność",
    "processing": "W realizacji",
    "shipped": "Wysłane",
    "delivered": "Dostarczone",
    "completed": "Zrealizowane",
    "cancelled": "Anulowane",
    "return_requested": "Zgłoszony zwrot",
    "dispute": "Spór / reklamacja",
    "refunded": "Zwrot",
    "failed": "Nieudane",
    "on-hold": "Wstrzymane",
    "on_hold": "Wstrzymane",
    "trash": "Usunięte",
    # PrestaShop
    "payment_accepted": "Płatność zaakceptowana",
    "payment_error": "Błąd płatności",
    "payment_received": "Płatność przyjęta",
    "awaiting_bankwire": "Oczekiwanie na przelew",
    "awaiting_check": "Oczekiwanie na płatność czekiem",
    "awaiting_cod": "Oczekiwanie na płatność przy odbiorze",
    "awaiting_payment": "Oczekiwanie na płatność",
    "order_pending_paid": "Zamówienie oczekujące (opłacone)",
    "order_pending_unpaid": "Zamówienie oczekujące (nieopłacone)",
    "partial_refund": "Częściowy zwrot",
    "partial_payment": "Częściowa płatność",
    "authorized_transfer": "Autoryzacja — transfer przez sklep",
    "awaiting_przelewy24": "Oczekiwanie na Przelewy24",
    "przelewy24_accepted": "Płatność Przelewy24 przyjęta",
    "payu_started": "Płatność PayU rozpoczęta",
    "payu_awaiting": "PayU oczekuje na odbiór",
    "payu_cancelled": "PayU anulowana",
    # Allegro
    "bought": "Kupione",
    "filled_in": "Wypełnione",
    "ready_for_processing": "Gotowe do realizacji",
}

def _status_pl(status: str) -> str:
    """Zwraca polską nazwę statusu."""
    if not status:
        return "—"
    return STATUS_PL.get(status, STATUS_PL.get(status.lower(), status))


def _parse_presta_order(order: dict, customer: dict, address: dict) -> dict:
    """Маппинг PrestaShop order → наш формат."""
    import re as _re
    items = []
    order_rows = order.get("associations", {}).get("order_rows", [])
    if isinstance(order_rows, list):
        for row in order_rows:
            raw_name = row.get("product_name", "")
            # Clean PrestaShop product name: keep only Szerokość and Długość from params
            # Use rsplit to find the LAST '(' — avoids matching e.g. "(mleczny)" in product name
            clean_name = raw_name
            if ' - ' in raw_name and '(' in raw_name:
                last_paren = raw_name.rfind('(')
                if last_paren > 0 and raw_name.endswith(')'):
                    base_name = raw_name[:last_paren].strip()
                    params_str = raw_name[last_paren+1:-1]
                    kept = []
                    for param in params_str.split(' - '):
                        param = param.strip()
                        if param.lower().startswith('szeroko') or param.lower().startswith('długo'):
                            kept.append(param)
                    if kept:
                        clean_name = base_name + ' (' + ' - '.join(kept) + ')'
                    else:
                        clean_name = base_name
            items.append({
                "name": clean_name,
                "full_name": raw_name,
                "qty": int(row.get("product_quantity", 1)),
                "price": row.get("product_price", "0"),
                "sku": row.get("product_reference", ""),
            })

    ext_created = None
    if order.get("date_add"):
        try:
            ext_created = datetime.fromisoformat(order["date_add"])
        except Exception:
            ext_created = datetime.now(TZ)

    status_id = str(order.get("current_state", ""))
    status = PRESTA_STATUS_MAP.get(status_id, f"state_{status_id}")

    # Prefer delivery address name (recipient) over customer (account holder)
    cust_name = f"{address.get('firstname', '')} {address.get('lastname', '')}".strip()
    if not cust_name:
        cust_name = f"{customer.get('firstname', '')} {customer.get('lastname', '')}".strip()

    # Shipping cost
    ship_cost = 0.0
    try:
        total_shipping = float(order.get("total_shipping", 0) or 0)
        total_shipping_tax = float(order.get("total_shipping_tax_incl", 0) or 0)
        ship_cost = total_shipping_tax if total_shipping_tax > 0 else total_shipping
    except (ValueError, TypeError):
        ship_cost = 0.0

    # Customer comment / note
    customer_comment = ""
    note_text = order.get("note", "") or ""
    if note_text:
        customer_comment = note_text

    # NIP extraction from PrestaShop address/customer
    invoice_nip = ""
    # Check address fields
    for nip_field in ("vat_number", "dni", "nip", "company_nip"):
        val = address.get(nip_field)
        if _is_valid_nip(str(val or "")):
            invoice_nip = str(val).strip()
            break
    # Check customer fields
    if not invoice_nip:
        for nip_field in ("vat_number", "dni", "nip", "siret"):
            val = customer.get(nip_field)
            if _is_valid_nip(str(val or "")):
                invoice_nip = str(val).strip()
                break
    # Try company field with NIP regex
    if not invoice_nip and address.get("company") and str(address.get("company", "")).strip():
        import re as _re2
        nip_match = _re2.search(r'(?:NIP|nip)[:\s]*(\d[\d\s-]{8,}\d)', str(address.get("company", "")))
        if nip_match:
            invoice_nip = nip_match.group(1).replace(" ", "").replace("-", "")
    # Debug logging
    order_id = order.get("id", "?")
    if invoice_nip:
        _dbg(f"[presta-nip] order {order_id}: NIP={invoice_nip}")
    else:
        # Log available address/customer fields for debug
        addr_nip_fields = {k: address.get(k) for k in ("vat_number", "dni", "company", "nip") if address.get(k) and str(address.get(k)).strip() and str(address.get(k)).strip() != "0"}
        cust_nip_fields = {k: customer.get(k) for k in ("vat_number", "dni", "siret", "company") if customer.get(k) and str(customer.get(k)).strip() and str(customer.get(k)).strip() != "0"}
        if addr_nip_fields or cust_nip_fields:
            _dbg(f"[presta-nip] order {order_id}: addr={addr_nip_fields}, cust={cust_nip_fields}")

    return {
        "external_id": str(order.get("id", "")),
        "status": status,
        "customer_name": cust_name,
        "customer_email": customer.get("email", ""),
        "customer_phone": address.get("phone", "") or address.get("phone_mobile", ""),
        "customer_city": address.get("city", ""),
        "customer_zip": address.get("postcode", ""),
        "customer_address": f"{address.get('address1', '')} {address.get('address2', '')}".strip(),
        "total": float(order.get("total_paid", 0)),
        "currency": order.get("id_currency", "PLN"),
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": order.get("payment", ""),
        "shipping_method": "",
        "note": "",
        "external_created": ext_created,
        "shipping_cost": ship_cost,
        "customer_comment": customer_comment,
        "seller_account": "",
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "utm_source": "",
        "utm_medium": "",
        "utm_campaign": "",
        "utm_content": "",
        "utm_term": "",
        "traffic_source_type": "",
        "device_type": "",
    }


async def _sync_prestashop(source: str, base_url: str, api_key: str, full=False):
    """Универсальная функция синка PrestaShop магазина."""
    if not api_key:
        return

    pool = await get_db_pool()

    # Определяем с какого ID синкать (incremental), full=True — всё с начала
    since_id = None
    if not full:
        async with pool.acquire() as conn:
            last_id = await conn.fetchval(
                "SELECT MAX(CAST(external_id AS INTEGER)) FROM orders WHERE source=$1 AND external_id ~ '^[0-9]+$'", source
            )
        if last_id:
            since_id = max(1, last_id - 10)  # small overlap for safety

    log_id = None
    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id", source
        )

    new_count = 0
    upd_count = 0

    try:
        async with _http_session() as session:
            page = 0
            while True:
                orders = await _presta_fetch_orders(
                    session, base_url, api_key,
                    page=page, limit=50, since_id=since_id
                )
                if not orders:
                    break

                async with pool.acquire() as conn:
                    for ps_order in orders:
                        try:
                            # Подтягиваем клиента и адрес
                            customer = await _presta_fetch_customer(
                                session, base_url, api_key, ps_order.get("id_customer")
                            )
                            address = await _presta_fetch_address(
                                session, base_url, api_key, ps_order.get("id_address_delivery")
                            )

                            parsed = _parse_presta_order(ps_order, customer, address)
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
                            order_id = ps_order.get("id", "?")
                            print(f"[sync-{source}] SKIP order {order_id}: {e_order}")

                if len(orders) < 50:
                    break
                page += 1

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        print(f"[sync-{source}] done: +{new_count} new, ~{upd_count} updated")

    except Exception as e:
        print(f"[sync-{source}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )


async def sync_presta_oteko(full=False):
    # Имя оставлено для планировщика и /admin/sync: при ключах Woo тянем из WooCommerce
    if WOO_OTEKO_KEY and WOO_OTEKO_SECRET:
        await sync_woo_oteko(full=full)
    else:
        await _sync_prestashop("oteko", PRESTA_OTEKO_URL, PRESTA_OTEKO_KEY, full=full)

async def sync_presta_ciep(full=False):
    await _sync_prestashop("cieplarnia", PRESTA_CIEP_URL, PRESTA_CIEP_KEY, full=full)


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
    global _allegro_tokens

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
            ext_created = dt.replace(tzinfo=None)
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


# ============================================================
# === ИНТЕГРАЦИЯ: Erli.pl (маркетплейс) ===
# ============================================================
# Документация: https://erli.pl/svc/shop-api/doc/
#
# Отличия от Allegro, важные для нас:
#   * авторизация — один статичный ключ (Authorization: Bearer),
#     он НЕ ротируется, поэтому копия не может сломать доступ проду;
#   * все деньги приходят целыми числами в ГРОШАХ — делим на 100;
#   * у заказа два статуса: status (оплата) и sellerStatus (что с ним
#     делает продавец) — сводим их в один наш;
#   * данные для фактуры (NIP, название фирмы) лежат в user.invoiceAddress
#     сразу, отдельно выковыривать ничего не нужно;
#   * e-mail покупателя — прокси-адрес вида xxx@mail.erli.pl, он
#     появляется чуть позже создания заказа, так что может быть пустым.

# status (оплата) → наш статус
ERLI_STATUS_MAP = {
    "pending":   "pending_payment",
    "purchased": "payment_accepted",
    "cancelled": "cancelled",
    "returned":  "refunded",
}

# sellerStatus (что делает продавец) → наш статус.
# Применяется поверх ERLI_STATUS_MAP, но НИКОГДА не перебивает
# отменённый/возвращённый заказ — иначе отмена потеряется.
ERLI_SELLER_STATUS_MAP = {
    "created":            "",
    "readyToProcess":     "processing",
    "inProgress":         "processing",
    "sent":               "shipped",
    "readyToPickup":      "shipped",
    "received":           "delivered",
    "returned":           "refunded",
    "returningToSender":  "return_requested",
    "canceled":           "cancelled",
    "unknown":            "",
}

# deliveryTracking.status → наш статус (самый свежий факт о посылке)
ERLI_TRACKING_MAP = {
    "preparing":            "processing",
    "readyToSend":          "processing",
    "waitingForCourier":    "processing",
    "sent":                 "shipped",
    "readyToPickup":        "shipped",
    "delivered":            "delivered",
    "returned":             "refunded",
    "canceled":             "cancelled",
    "pickupTimeExpired":    "return_requested",
    "deliveryUnsuccessful": "return_requested",
    "redirected":           "shipped",
}


def _erli_headers(account: dict) -> dict:
    return {
        "Authorization": f"Bearer {account['key']}",
        "Content-Type": "application/json",
        "Accept": "application/json",
        "X-ERLI-MARKET": account.get("market", "pl"),
        "User-Agent": "EkomatDashboard/1.0 (+https://ekomat.bd-subbota.info)",
    }


def _erli_money(value) -> float:
    """Erli отдаёт деньги целым числом в грошах: 137726 → 1377.26."""
    try:
        return round(int(value or 0) / 100.0, 2)
    except (TypeError, ValueError):
        try:
            return round(float(value or 0) / 100.0, 2)
        except (TypeError, ValueError):
            return 0.0


async def _erli_fetch_orders(session: aiohttp.ClientSession, account: dict,
                             after: str = None, limit: int = 200) -> list:
    """Страница заказов. Сортировка по updated ASC — так курсор всегда
    двигается вперёд и статусы изменённых заказов тоже приезжают."""
    pagination = {"sortField": "updated", "order": "ASC", "limit": limit}
    if after:
        pagination["after"] = after
    body = {"pagination": pagination}
    url = f"{ERLI_API_URL}/orders/_search"
    async with session.post(url, headers=_erli_headers(account), json=body, ssl=True) as resp:
        if resp.status == 429:
            raise Exception("Erli API rate limit (429) — слишком много запросов")
        if resp.status != 200:
            text = await resp.text()
            raise Exception(f"Erli API error {resp.status}: {text[:300]}")
        data = await resp.json()
    if isinstance(data, dict):
        data = data.get("items") or data.get("orders") or []
    return data or []


def _erli_parse_dt(value):
    if not value:
        return None
    try:
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).replace(tzinfo=None)
    except Exception:
        return None


# Сроки доставки по методам Erli: {typeId: (min, max, unit)}. Берём из
# /delivery/priceListsDetails раз в синк. В заказе готовой даты нет —
# Erli показывает «Szacowany termin doręczenia» = оплата + czas wysyłki
# товара (рабочие дни) + срок доставки метода.
ERLI_DELIVERY_TIMES = {}


async def _erli_load_delivery_times(session, account):
    try:
        url = f"{ERLI_API_URL}/delivery/priceListsDetails"
        async with session.get(url, headers=_erli_headers(account), ssl=True) as resp:
            if resp.status != 200:
                print(f"[erli] priceListsDetails {resp.status}")
                return
            data = await resp.json()
        lists = data if isinstance(data, list) else (data.get("items") or data.get("priceLists") or [])
        cnt = 0
        for pl in lists:
            for pr in pl.get("prices") or []:
                dm = pr.get("deliveryMethod") or {}
                dt = dm.get("deliveryTime") or {}
                if dm.get("id") and dt:
                    ERLI_DELIVERY_TIMES[dm["id"]] = (
                        int(dt.get("minPeriod") or 0), int(dt.get("maxPeriod") or dt.get("minPeriod") or 0),
                        dt.get("unit") or "days")
                    cnt += 1
        print(f"[erli] сроки доставки: {cnt} методов")
    except Exception as e:
        print(f"[erli] priceListsDetails не прочитал: {e}")


def _erli_delivery_eta(o: dict):
    delivery = o.get("delivery") or {}
    start = _iso_to_local_date(o.get("purchasedAt") or o.get("created"))
    if not start:
        return None, None
    disp = 0
    for li in o.get("items") or []:
        dt = li.get("dispatchTime") or {}
        per = int(dt.get("period") or 0)
        unit = dt.get("unit") or "day"
        days = per if unit == "day" else (0 if unit == "hour" else per * 21)
        disp = max(disp, days)
    mn, mx, unit = ERLI_DELIVERY_TIMES.get(delivery.get("typeId") or "", (1, 2, "days"))
    if unit == "hours":
        mn, mx = (1 if mn else 0), max(1, round(mx / 24))
    ship = _add_workdays(start, disp)
    return _add_workdays(ship, mn), _add_workdays(ship, mx)


def _parse_erli_order(o: dict, seller_name: str = "erli") -> dict:
    """Erli Order → наш единый формат заказа."""
    user = o.get("user") or {}
    ship = user.get("deliveryAddress") or {}
    inv = user.get("invoiceAddress") or {}
    delivery = o.get("delivery") or {}
    tracking = o.get("deliveryTracking") or {}

    # --- Имя покупателя: сначала данные для фактуры (тот, кто платит),
    #     потом адрес доставки.
    name = ""
    if inv.get("companyName"):
        name = inv["companyName"].strip()
    if not name and (inv.get("firstName") or inv.get("lastName")):
        name = f"{inv.get('firstName', '')} {inv.get('lastName', '')}".strip()
    if not name and ship.get("companyName"):
        name = ship["companyName"].strip()
    if not name:
        name = f"{ship.get('firstName', '')} {ship.get('lastName', '')}".strip()

    # --- Позиции
    items = []
    for li in o.get("items") or []:
        full_name = li.get("name", "") or ""
        sku = li.get("sku") or li.get("ean") or str(li.get("externalId") or li.get("id") or "")
        items.append({
            "name": _clean_product_display(full_name) if full_name else sku,
            "full_name": full_name,
            "qty": int(li.get("quantity", 1) or 1),
            "price": str(_erli_money(li.get("unitPrice"))),
            "gross": True,  # Erli отдаёт цену брутто
            "sku": sku,
        })

    # --- Статус: оплата → продавец → трекинг. Отмену не перебиваем.
    status = ERLI_STATUS_MAP.get((o.get("status") or "").strip(), (o.get("status") or "").lower())
    if status not in ("cancelled", "refunded"):
        s2 = ERLI_SELLER_STATUS_MAP.get((o.get("sellerStatus") or "").strip(), "")
        if s2:
            status = s2
        s3 = ERLI_TRACKING_MAP.get((tracking.get("status") or "").strip(), "")
        if s3 and s3 not in ("processing",):
            status = s3
    if delivery.get("cancelled") and status not in ("cancelled", "refunded"):
        status = "cancelled"

    # --- Оплата. purchased при cod=true означает «наложенный платёж»,
    #     деньги ещё не получены — не выдаём это за оплаченный заказ.
    if delivery.get("cod"):
        payment_label = "Płatność przy odbiorze"
        if status == "payment_accepted":
            status = "processing"
    elif (o.get("status") or "") == "purchased":
        payment_label = "Opłacone (PayU)"
    else:
        payment_label = "Oczekiwanie na płatność"

    # --- Доставка
    shipping_method = delivery.get("name", "") or delivery.get("typeId", "") or ""
    pickup = delivery.get("pickupPlace") or {}
    if pickup.get("name") or pickup.get("heading"):
        point = (pickup.get("name") or pickup.get("heading") or "").strip()
        addr_bits = " ".join(x for x in [pickup.get("address"), pickup.get("city")] if x)
        shipping_method = f"{shipping_method} — {point} {addr_bits}".strip()

    # --- Комментарий покупателя + NIP
    comment = (o.get("comment") or "").strip()
    invoice_nip = (inv.get("nip") or "").strip()
    customer_comment = comment
    if invoice_nip:
        nip_label = f"NIP: {invoice_nip}"
        customer_comment = f"{comment}\n{nip_label}".strip() if comment else nip_label

    # --- Данные для фактуры одним блоком (задача «именная фактура»)
    inv_parts = []
    if inv.get("companyName"):
        inv_parts.append(inv["companyName"])
    elif inv.get("firstName") or inv.get("lastName"):
        inv_parts.append(f"{inv.get('firstName', '')} {inv.get('lastName', '')}".strip())
    if inv.get("address"):
        inv_parts.append(inv["address"])
    elif inv.get("street"):
        inv_parts.append(
            " ".join(x for x in [inv.get("street"), inv.get("buildingNumber"), inv.get("flatNumber")] if x)
        )
    if inv.get("zip") or inv.get("city"):
        inv_parts.append(f"{inv.get('zip', '')} {inv.get('city', '')}".strip())
    if invoice_nip:
        inv_parts.append(f"NIP: {invoice_nip}")
    invoice_data = "\n".join(inv_parts)

    # --- Тип документа. Erli отдаёт блок invoiceAddress только тогда, когда
    #     покупатель действительно попросил фактуру. Нет блока — нужен чек.
    #     Внутри блока type = company (есть NIP) или person (именная фактура).
    inv_kind = (inv.get("type") or "").strip().lower()
    if not inv:
        invoice_type = "receipt"
    elif inv_kind == "company" or invoice_nip:
        invoice_type = "company"
    else:
        invoice_type = "person"

    # --- Адрес доставки
    ship_addr = ship.get("address") or " ".join(
        x for x in [ship.get("street"), ship.get("buildingNumber"), ship.get("flatNumber")] if x
    )

    phone = (ship.get("phone") or "").strip()
    if phone and not phone.startswith("+") and len(phone) == 9:
        phone = "+48" + phone

    return {
        "external_id": str(o.get("id", "")),
        "status": status,
        "customer_name": name,
        "customer_email": (user.get("email") or "").strip(),
        "customer_phone": phone,
        "customer_city": ship.get("city", "") or "",
        "customer_zip": ship.get("zip", "") or "",
        "customer_address": (ship_addr or "").strip(),
        "total": _erli_money(o.get("totalPrice")),
        "currency": o.get("currency", "PLN") or "PLN",
        "items_count": len(items),
        "items_json": json.dumps(items, ensure_ascii=False),
        "payment_method": payment_label,
        "shipping_method": shipping_method,
        "note": comment,
        "external_created": _erli_parse_dt(o.get("created")),
        "shipping_cost": _erli_money(delivery.get("price")),
        "delivery_from": _erli_delivery_eta(o)[0],
        "delivery_to": _erli_delivery_eta(o)[1],
        "seller_account": seller_name,
        "customer_comment": customer_comment,
        "invoice_nip": invoice_nip,
        "product_type": _detect_product_type(items),
        "utm_source": "erli",
        "utm_medium": "marketplace",
        "utm_campaign": "",
        "utm_content": "",
        "utm_term": "",
        "traffic_source_type": "marketplace",
        "device_type": "",
        "invoice_data": invoice_data,
        "invoice_type": invoice_type,
    }


async def _sync_erli_account(account: dict, full=False):
    """Синк одного магазина Erli."""
    name = account["name"]
    source = "erli"
    pool = await get_db_pool()

    # Инкрементальный проход: берём всё, что изменилось с прошлого
    # удачного синка минус трое суток запаса. Сортировка по updated,
    # поэтому так приезжают и смены статусов у старых заказов.
    after = None
    if not full:
        async with pool.acquire() as conn:
            last_ok = await conn.fetchval(
                "SELECT MAX(finished_at) FROM sync_log WHERE source=$1 AND status='ok'",
                f"erli:{name}"
            )
        if last_ok:
            after = (last_ok - timedelta(days=3)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if not after:
        print(f"[sync-erli:{name}] FULL resync — забираем все заказы с начала")

    async with pool.acquire() as conn:
        log_id = await conn.fetchval(
            "INSERT INTO sync_log (source, status) VALUES ($1, 'running') RETURNING id",
            f"erli:{name}"
        )

    new_count = 0
    upd_count = 0
    skip_count = 0
    pages = 0

    try:
        async with _http_session() as session:
            await _erli_load_delivery_times(session, account)
            cursor = after
            while True:
                orders = await _erli_fetch_orders(session, account, after=cursor, limit=200)
                if not orders:
                    break
                pages += 1
                if pages == 1:
                    print(f"[sync-erli:{name}] страница 1: {len(orders)} заказов, after={cursor}")

                async with pool.acquire() as conn:
                    for o in orders:
                        try:
                            parsed = _parse_erli_order(o, seller_name=name)
                            if not parsed["external_id"]:
                                skip_count += 1
                                continue
                            if ERLI_SINCE and parsed.get("external_created") and \
                                    parsed["external_created"] < ERLI_SINCE:
                                skip_count += 1
                                continue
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
                            print(f"[sync-erli:{name}] SKIP заказ {o.get('id', '?')}: {e_order}")

                # Курсор берём у последнего заказа страницы. Формат
                # "timestamp;id" гарантирует, что заказы с одинаковым
                # временем не потеряются.
                next_cursor = orders[-1].get("cursor")
                if not next_cursor:
                    upd = orders[-1].get("updated")
                    next_cursor = upd if upd else None
                if not next_cursor or next_cursor == cursor:
                    break
                cursor = next_cursor
                if len(orders) < 200:
                    break
                if pages >= 200:  # предохранитель от бесконечного цикла
                    print(f"[sync-erli:{name}] стоп: 200 страниц, что-то не так с курсором")
                    break

        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='ok', orders_new=$1, orders_upd=$2, finished_at=NOW() WHERE id=$3",
                new_count, upd_count, log_id
            )
        print(f"[sync-erli:{name}] готово: +{new_count} новых, ~{upd_count} обновлено, "
              f"пропущено={skip_count}, страниц={pages}")

    except Exception as e:
        print(f"[sync-erli:{name}] ERROR: {e}")
        traceback.print_exc()
        async with pool.acquire() as conn:
            await conn.execute(
                "UPDATE sync_log SET status='error', error=$1, finished_at=NOW() WHERE id=$2",
                str(e)[:500], log_id
            )


async def sync_erli(full=False):
    """Синк всех настроенных магазинов Erli."""
    if not ERLI_ACCOUNTS:
        return
    for account in ERLI_ACCOUNTS:
        try:
            await _sync_erli_account(account, full=full)
        except Exception as e:
            print(f"[sync-erli:{account['name']}] FATAL: {e}")
            traceback.print_exc()


# ============================================================
# === СТРАНИЦЫ ===
# ============================================================

# ============================================================
# === Два вида интерфейса: новый и «классический» (старый) ===
# ============================================================
# Сервер и база одни. Классический вид — это старые шаблоны поверх тех же
# API, поэтому всё, что сделано в одном виде, сразу видно в другом.
# Выбор запоминается в cookie ui=classic|new.

UI_COOKIE = "ekomat_ui"


def _wants_classic(request: Request) -> bool:
    return request.cookies.get(UI_COOKIE) == "classic"


@app.get("/ui/{mode}")
async def ui_switch(mode: str, request: Request, next: str = Query("/")):
    if mode not in ("new", "classic"):
        return RedirectResponse("/", status_code=302)
    if not next.startswith("/") or next.startswith("//"):
        next = "/"
    if mode == "classic":
        target = "/classic/orders" if next.startswith("/orders") else "/classic"
    else:
        target = "/orders" if next.startswith("/classic/orders") or next.startswith("/orders") else "/"
    resp = RedirectResponse(target, status_code=302)
    resp.set_cookie(UI_COOKIE, mode, max_age=365 * 86400, httponly=True, samesite="lax",
                    secure=os.getenv("COOKIE_SECURE", "true").lower() != "false")
    return resp


@app.get("/classic", response_class=HTMLResponse)
async def classic_index(request: Request):
    user = await get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    if not has_perm(user, "dashboard"):
        if has_perm(user, "orders"):
            return RedirectResponse("/classic/orders", status_code=302)
        return templates.TemplateResponse(
            request=request, name="no_access.html", context={"user": user})
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        last_syncs = await conn.fetch("""
            SELECT DISTINCT ON (source) source, status, orders_new, orders_upd, finished_at
            FROM sync_log ORDER BY source, finished_at DESC NULLS LAST
        """)
    return templates.TemplateResponse(
        request=request, name="classic/index.html",
        context={"user": user, "last_syncs": last_syncs})


@app.get("/classic/orders", response_class=HTMLResponse)
async def classic_orders(request: Request):
    user = await get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    if not has_perm(user, "orders"):
        return RedirectResponse("/classic", status_code=302)
    return templates.TemplateResponse(
        request=request, name="classic/orders.html", context={"user": user})


@app.get("/", response_class=HTMLResponse)
async def index(request: Request):
    user = await get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    if _wants_classic(request):
        return RedirectResponse("/classic", status_code=302)
    # If user has no dashboard permission — redirect to orders (if they have it) or show empty
    if not has_perm(user, "dashboard"):
        if has_perm(user, "orders"):
            return RedirectResponse("/orders", status_code=302)
        return templates.TemplateResponse(
            request=request, name="no_access.html", context={"user": user}
        )
    pool = await get_db_pool()

    async with pool.acquire() as conn:
        # Только последний синк — всё остальное тянется динамически через /api/dashboard/stats
        last_syncs = await conn.fetch("""
            SELECT DISTINCT ON (source) source, status, orders_new, orders_upd, finished_at
            FROM sync_log ORDER BY source, finished_at DESC NULLS LAST
        """)

    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "user": user,
            "last_syncs": last_syncs,
        },
    )


@app.get("/orders", response_class=HTMLResponse)
async def orders_page(request: Request):
    user = await get_current_user(request)
    if not user:
        return RedirectResponse("/login", status_code=302)
    if _wants_classic(request) and not request.query_params.get("q"):
        return RedirectResponse("/classic/orders", status_code=302)
    if not has_perm(user, "orders"):
        return RedirectResponse("/", status_code=302)
    return templates.TemplateResponse(
        request=request,
        name="orders.html",
        context={"user": user},
    )


# ============================================================
# === API: Статистика ===
# ============================================================

@app.get("/api/stats")
async def api_stats(
    request: Request,
    date_from: str = Query(None),
    date_to:   str = Query(None),
    source:    str = Query(None),
    seller:    str = Query(None),
):
    user = await get_current_user(request)
    if not user or not (has_perm(user, "dashboard") or has_perm(user, "orders") or has_perm(user, "view_stats")):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    # Extra check: only users with view_stats can see stats data
    if not has_perm(user, "view_stats"):
        return JSONResponse({"error": "No stats permission"}, status_code=403)
    pool = await get_db_pool()
    d_from = date.fromisoformat(date_from) if date_from else date.today() - timedelta(days=30)
    d_to   = date.fromisoformat(date_to)   if date_to   else date.today()

    # Build source filter for orders
    source_filter = ""
    params = [d_from, d_to]
    if source or seller:
        sources = [s.strip() for s in source.split(",") if s.strip()] if source else []
        sellers = [s.strip() for s in seller.split(",") if s.strip()] if seller else []
        if sources and sellers:
            # Combined: (non-allegro sources) OR (allegro + specific sellers)
            non_allegro = [s for s in sources if s not in ("allegro", "erli")]
            or_parts = []
            if non_allegro:
                params.append(non_allegro)
                or_parts.append(f"source = ANY(${len(params)})")
            params.append(sellers)
            or_parts.append(f"(source IN ('allegro', 'erli') AND seller_account = ANY(${len(params)}))")
            source_filter += f" AND ({' OR '.join(or_parts)})"
        elif sources:
            params.append(sources)
            source_filter += f" AND source = ANY(${len(params)})"
        elif sellers:
            params.append(sellers)
            source_filter += f" AND (source IN ('allegro', 'erli') AND seller_account = ANY(${len(params)}))"

    async with pool.acquire() as conn:
        leads = await conn.fetchrow("""
            SELECT
                COUNT(*)                                              AS total,
                COUNT(*) FILTER (WHERE form_type = 'call')            AS calls,
                COUNT(*) FILTER (WHERE form_type IN ('form','chat'))  AS forms,
                COUNT(*) FILTER (WHERE status = 'new')                AS new_leads,
                COUNT(*) FILTER (WHERE status = 'processed')          AS processed
            FROM leads
            WHERE created_at::date >= $1 AND created_at::date <= $2
        """, d_from, d_to)

        orders = await conn.fetchrow(f"""
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(total), 0) AS revenue,
                COUNT(DISTINCT customer_email) FILTER (WHERE customer_email != '') AS unique_customers,
                COUNT(*) FILTER (WHERE source = 'dobraszklarnia') AS woo_count,
                COUNT(*) FILTER (WHERE source = 'oteko') AS oteko_count,
                COUNT(*) FILTER (WHERE source = 'cieplarnia') AS ciep_count,
                COUNT(*) FILTER (WHERE source = 'allegro') AS allegro_count,
                COUNT(*) FILTER (WHERE source = 'erli') AS erli_count
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
              {source_filter}
        """, *params)

    return JSONResponse({
        "leads": _safe_dict(leads),
        "orders": _safe_dict(orders),
        "date_from": d_from.isoformat(),
        "date_to": d_to.isoformat(),
    })


# ============================================================
# === API: Статистика по дням (для графика) ===
# ============================================================


@app.get("/api/dashboard/stats")
async def api_dashboard_stats(
    request: Request,
    date_from: str = Query(None),
    date_to:   str = Query(None),
):
    """Dynamic dashboard stats: totals + breakdown by source + by seller for allegro."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "dashboard"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    d_from = date.fromisoformat(date_from) if date_from else date.today() - timedelta(days=90)
    d_to   = date.fromisoformat(date_to)   if date_to   else date.today()

    show_prices = has_perm(user, "prices")

    async with pool.acquire() as conn:
        # Total orders + revenue for the period
        totals = await conn.fetchrow("""
            SELECT
                COUNT(*) AS total,
                COALESCE(SUM(total), 0) AS revenue,
                COUNT(*) FILTER (WHERE COALESCE(external_created, created_at)::date = CURRENT_DATE) AS today_orders
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
        """, d_from, d_to)

        # Breakdown by source
        by_source = await conn.fetch("""
            SELECT source, COUNT(*) AS cnt, COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
            GROUP BY source ORDER BY cnt DESC
        """, d_from, d_to)

        # Breakdown by Allegro seller accounts
        by_seller = await conn.fetch("""
            SELECT seller_account, COUNT(*) AS cnt, COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE source IN ('allegro', 'erli')
              AND COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
              AND seller_account IS NOT NULL AND seller_account != ''
            GROUP BY seller_account ORDER BY cnt DESC
        """, d_from, d_to)

        # Breakdown by traffic channel (utm_source/utm_medium) per store source
        by_channel = await conn.fetch("""
            SELECT
                source,
                COALESCE(NULLIF(utm_source, ''), 'direct / unknown') AS channel,
                COALESCE(NULLIF(utm_medium, ''), '') AS medium,
                COUNT(*) AS cnt,
                COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
            GROUP BY source, channel, medium
            ORDER BY source, cnt DESC
        """, d_from, d_to)

        # Breakdown by campaign (for Google Ads detail)
        by_campaign = await conn.fetch("""
            SELECT
                source,
                COALESCE(NULLIF(utm_source, ''), '') AS utm_src,
                COALESCE(NULLIF(utm_campaign, ''), '(not set)') AS campaign,
                COUNT(*) AS cnt,
                COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
              AND utm_source IS NOT NULL AND utm_source != ''
              AND utm_campaign IS NOT NULL AND utm_campaign != ''
            GROUP BY source, utm_src, campaign
            ORDER BY cnt DESC
            LIMIT 30
        """, d_from, d_to)

        # Device breakdown
        by_device = await conn.fetch("""
            SELECT
                source,
                COALESCE(NULLIF(device_type, ''), 'Unknown') AS device,
                COUNT(*) AS cnt,
                COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE COALESCE(external_created, created_at)::date >= $1
              AND COALESCE(external_created, created_at)::date <= $2
              AND device_type IS NOT NULL AND device_type != ''
            GROUP BY source, device
            ORDER BY source, cnt DESC
        """, d_from, d_to)

    result = {
        "total_orders": int(totals["total"]),
        "today_orders": int(totals["today_orders"]),
        "revenue": float(totals["revenue"]) if show_prices else None,
        "by_source": [
            {
                "source": r["source"],
                "cnt": int(r["cnt"]),
                "revenue": float(r["revenue"]) if show_prices else None,
            }
            for r in by_source
        ],
        "by_seller": [
            {
                "seller": r["seller_account"],
                "cnt": int(r["cnt"]),
                "revenue": float(r["revenue"]) if show_prices else None,
            }
            for r in by_seller
        ],
        "by_channel": [
            {
                "source": r["source"],
                "channel": r["channel"],
                "medium": r["medium"],
                "cnt": int(r["cnt"]),
                "revenue": float(r["revenue"]) if show_prices else None,
            }
            for r in by_channel
        ],
        "by_campaign": [
            {
                "source": r["source"],
                "utm_source": r["utm_src"],
                "campaign": r["campaign"],
                "cnt": int(r["cnt"]),
                "revenue": float(r["revenue"]) if show_prices else None,
            }
            for r in by_campaign
        ],
        "by_device": [
            {
                "source": r["source"],
                "device": r["device"],
                "cnt": int(r["cnt"]),
                "revenue": float(r["revenue"]) if show_prices else None,
            }
            for r in by_device
        ],
    }
    return JSONResponse(result)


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


@app.post("/api/track/order")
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


@app.options("/api/track/order")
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


@app.get("/api/dashboard/attribution")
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


@app.get("/api/orders/daily")
async def api_orders_daily(
    request: Request,
    date_from: str = Query(None),
    date_to:   str = Query(None),
    source:    str = Query(None),
):
    user = await get_current_user(request)
    if not user or not (has_perm(user, "dashboard") or has_perm(user, "orders")):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    d_from = date.fromisoformat(date_from) if date_from else date.today() - timedelta(days=30)
    d_to   = date.fromisoformat(date_to)   if date_to   else date.today()

    conditions = ["COALESCE(external_created, created_at)::date >= $1", "COALESCE(external_created, created_at)::date <= $2"]
    params = [d_from, d_to]
    if source:
        params.append(source)
        conditions.append(f"source = ${len(params)}")

    where = " AND ".join(conditions)

    async with pool.acquire() as conn:
        rows = await conn.fetch(f"""
            SELECT
                COALESCE(external_created, created_at)::date AS day,
                COUNT(*) AS orders_count,
                COALESCE(SUM(total), 0) AS revenue
            FROM orders
            WHERE {where}
            GROUP BY day
            ORDER BY day
        """, *params)

    return JSONResponse({
        "days": [r["day"].isoformat() for r in rows],
        "orders_count": [int(r["orders_count"]) for r in rows],
        "revenue": [float(r["revenue"]) for r in rows],
    })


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


@app.post("/api/orders/manual")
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


@app.put("/api/orders/manual/{order_id}")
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


@app.delete("/api/orders/manual/{order_id}")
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


# ============================================================
# === API: Update order comment ===
# ============================================================

@app.post("/api/orders/update-comment")
async def update_order_comment(request: Request):
    """Update comment for any order."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "edit_comments"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    order_id = body.get("id")
    comment = body.get("comment", "")
    if not order_id:
        return JSONResponse({"ok": False, "error": "no id"})
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        was = await conn.fetchval(
            "SELECT customer_comment FROM orders WHERE id=$1", int(order_id)
        )
        if (was or "") != (comment or ""):
            await conn.execute(
                "UPDATE orders SET customer_comment=$1, comment_by=$2, comment_at=NOW() WHERE id=$3",
                comment, (user.get("name") or user.get("email") or "") if comment else "", int(order_id),
            )
            await log_action(conn, user, "comment", [order_id],
                             old_value=was or "", new_value=comment or "",
                             label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True})


# ============================================================
# === API: Księgowość — отметка «чек/фактура пробиты» ===
# ============================================================
# Ставить и снимать может только тот, у кого право ksiegowosc
# (бухгалтер). Остальные видят отметку, но не могут её изменить.

# ——— Уведомления бухгалтеру ———
# Бухгалтер пробивает чеки по оплаченным заказам (PayU / online / opłacone).
# Если кто-то потом меняет комментарий или правит такой заказ, ей надо знать.
# Источник — action_log; «прочитано» — номер последней записи, по пользователю.

_NOTIF_ACTIONS = ("comment", "manual_edit")


@app.get("/api/notifications")
async def api_notifications(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "ksiegowosc"):
        return JSONResponse({"items": [], "unread": 0})
    me = user.get("email", "") or ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        seen = await conn.fetchval("SELECT value FROM app_settings WHERE key=$1", "notif_seen:" + me)
        try:
            seen_id = int(seen or 0)
        except Exception:
            seen_id = 0
        rows = await conn.fetch(f"""
            SELECT a.id, a.action, a.user_email, a.old_value, a.new_value, a.label, a.created_at,
                   o.id AS order_id, o.external_id, o.source, o.payment_method, o.fiscal_done,
                   COALESCE(u.name, a.user_email) AS who
            FROM action_log a
            JOIN orders o ON o.id = a.order_ids[1]
            LEFT JOIN users u ON u.email = a.user_email
            WHERE a.action = ANY($1::text[])
              AND COALESCE(a.user_email,'') <> $2
              AND a.created_at > NOW() - INTERVAL '14 days'
              AND ({PAY_BUCKET_SQL} IN ('payu','paid') OR o.fiscal_done)
            ORDER BY a.id DESC
            LIMIT 60
        """, list(_NOTIF_ACTIONS), me)
    items = [{
        "id": r["id"], "action": r["action"], "who": r["who"] or "",
        "old": r["old_value"] or "", "new": r["new_value"] or "", "label": r["label"] or "",
        "at": r["created_at"].isoformat() if r["created_at"] else "",
        "order_id": r["order_id"], "external_id": r["external_id"] or "",
        "source": r["source"] or "", "payment": r["payment_method"] or "",
        "fiscal_done": bool(r["fiscal_done"]), "new_flag": r["id"] > seen_id,
    } for r in rows]
    return JSONResponse({"items": items, "unread": sum(1 for x in items if x["new_flag"]),
                         "seen_id": seen_id})


@app.post("/api/notifications/seen")
async def api_notifications_seen(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "ksiegowosc"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    try:
        upto = int(body.get("upto") or 0)
    except Exception:
        upto = 0
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "INSERT INTO app_settings (key, value, updated_at) VALUES ($1, $2, NOW()) "
            "ON CONFLICT (key) DO UPDATE SET value=GREATEST(app_settings.value::bigint, EXCLUDED.value::bigint)::text, "
            "updated_at=NOW()",
            "notif_seen:" + (user.get("email", "") or ""), str(upto))
    return JSONResponse({"ok": True})


@app.post("/api/orders/toggle-fiscal")
async def toggle_fiscal(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "ksiegowosc"):
        return JSONResponse({"ok": False, "error": "Tylko księgowość"}, status_code=403)
    body = await request.json()
    order_id = int(body.get("id") or 0)
    done = bool(body.get("done"))
    if not order_id:
        return JSONResponse({"ok": False, "error": "no id"})
    who = user.get("name") or user.get("email") or ""
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        was = await conn.fetchval("SELECT fiscal_done FROM orders WHERE id=$1", order_id)
        await conn.execute(
            "UPDATE orders SET fiscal_done=$1, fiscal_at=CASE WHEN $1 THEN NOW() ELSE NULL END, "
            "fiscal_by=CASE WHEN $1 THEN $2 ELSE '' END WHERE id=$3", done, who, order_id)
        if bool(was) != done:
            await log_action(conn, user, "fiscal", [order_id],
                             old_value="1" if was else "0", new_value="1" if done else "0",
                             label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True, "done": done, "by": who if done else ""})


# ============================================================
# === API: Toggle exported status ===
# ============================================================

# ——— Статус обратно на сайт ———
# Заказы магазинов обрабатывают в панели. Чтобы сайт не висел вечно
# в «W realizacji», статус, выбранный в панели, отправляем в магазин,
# и только после ответа магазина меняем его у себя.

WOO_PUSH_STATUSES = ["processing", "on-hold", "completed", "cancelled", "refunded"]
# PrestaShop (cieplarnia): наш статус → id состояния в магазине
PRESTA_PUSH_STATES = {"processing": "3", "shipped": "4", "delivered": "5",
                      "cancelled": "6", "refunded": "7"}


def _shop_push_target(source):
    if source == "oteko":
        return ("woo", WOO_OTEKO_URL, WOO_OTEKO_KEY, WOO_OTEKO_SECRET)
    if source == "dobraszklarnia":
        return ("woo", WOO_URL, WOO_KEY, WOO_SECRET)
    if source == "cieplarnia":
        return ("presta", PRESTA_CIEP_URL, PRESTA_CIEP_KEY, "")
    return None


async def _push_status_to_shop(source, external_id, status):
    """Отправить статус в магазин. Возвращает None или текст ошибки."""
    t = _shop_push_target(source)
    if not t:
        return "Ten sklep nie obsługuje zmiany statusu"
    kind, base, key, secret = t
    if not key:
        return "Brak klucza API sklepu"
    try:
        async with _http_session(timeout=aiohttp.ClientTimeout(total=25)) as session:
            if kind == "woo":
                if status not in WOO_PUSH_STATUSES:
                    return "Nieznany status"
                url = f"{base}/wp-json/wc/v3/orders/{external_id}"
                async with session.put(url, headers=_woo_auth_header(key, secret),
                                       json={"status": status}, ssl=True) as resp:
                    if resp.status in (200, 201):
                        return None
                    txt = (await resp.text())[:300]
                    if resp.status in (401, 403):
                        return "Klucz API sklepu nie ma prawa zapisu (potrzebny Read/Write)"
                    return f"Sklep odpowiedział {resp.status}: {txt}"
            else:
                state = PRESTA_PUSH_STATES.get(status)
                if not state:
                    return "Nieznany status"
                xml = ('<?xml version="1.0" encoding="UTF-8"?><prestashop><order_history>'
                       f'<id_order>{int(external_id)}</id_order>'
                       f'<id_order_state>{state}</id_order_state>'
                       '</order_history></prestashop>')
                async with session.post(f"{base}/api/order_histories", params={"sendemail": "1"},
                                        data=xml.encode(), auth=aiohttp.BasicAuth(key, ""),
                                        headers={"Content-Type": "application/xml"}, ssl=True) as resp:
                    if resp.status in (200, 201):
                        return None
                    txt = (await resp.text())[:300]
                    if resp.status in (401, 403, 405):
                        return "Klucz Webservice nie ma prawa POST do order_histories"
                    return f"Sklep odpowiedział {resp.status}: {txt}"
    except ExternalCallBlocked:
        return "Wysyłanie do sklepów wyłączone na tej kopii"
    except Exception as e:
        return f"Błąd połączenia ze sklepem: {e}"


@app.get("/admin/shop-write-check")
async def shop_write_check(request: Request):
    """Можно ли писать статусы в магазины. Ничего не меняет:
    Woo — PUT последнего заказа с тем же статусом; Presta — права ключа из /api/."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    out = {}
    async with _http_session(timeout=aiohttp.ClientTimeout(total=25)) as session:
        for src in ("oteko", "dobraszklarnia"):
            kind, base, key, secret = _shop_push_target(src)
            if not key:
                out[src] = "brak klucza"; continue
            try:
                async with session.get(f"{base}/wp-json/wc/v3/orders", headers=_woo_auth_header(key, secret),
                                       params={"per_page": 1}, ssl=True) as r:
                    lst = await r.json(content_type=None) if r.status == 200 else []
                if not lst:
                    out[src] = "nie mogę odczytać zamówień"; continue
                o = lst[0]
                async with session.put(f"{base}/wp-json/wc/v3/orders/{o['id']}", headers=_woo_auth_header(key, secret),
                                       json={"status": o["status"]}, ssl=True) as r:
                    out[src] = "zapis OK" if r.status in (200, 201) else f"zapis NIE ({r.status})"
            except Exception as e:
                out[src] = f"błąd: {e}"
        kind, base, key, _ = _shop_push_target("cieplarnia")
        if not key:
            out["cieplarnia"] = "brak klucza"
        else:
            try:
                async with session.get(f"{base}/api/", auth=aiohttp.BasicAuth(key, ""), ssl=True) as r:
                    xml = await r.text()
                res = {}
                for name in ("order_histories", "orders"):
                    m = re.search(r"<%s\b([^>]*)>" % name, xml)
                    res[name] = dict(re.findall(r'(get|put|post|delete|head)="(\w+)"', m.group(1))) if m else "brak dostępu"
                out["cieplarnia"] = res
            except Exception as e:
                out["cieplarnia"] = f"błąd: {e}"
    return JSONResponse(out)


@app.post("/api/orders/set-status")
async def set_order_status(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "mark_delivery"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    try:
        order_id = int(body.get("id"))
    except Exception:
        return JSONResponse({"ok": False, "error": "no id"}, status_code=400)
    status = (body.get("status") or "").strip()
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT source, external_id, status FROM orders WHERE id=$1", order_id)
    if not row:
        return JSONResponse({"ok": False, "error": "not found"}, status_code=404)
    if row["status"] == status:
        return JSONResponse({"ok": True, "status": status})
    err = await _push_status_to_shop(row["source"], row["external_id"], status)
    if err:
        print(f"[status-push] {row['source']}#{row['external_id']} → {status}: {err}")
        return JSONResponse({"ok": False, "error": err}, status_code=502)
    async with pool.acquire() as conn:
        await conn.execute("UPDATE orders SET status=$1, updated_at=NOW() WHERE id=$2", status, order_id)
        try:
            await conn.execute(
                "INSERT INTO order_status_history (source, external_id, old_status, new_status, via, user_email) "
                "VALUES ($1,$2,$3,$4,'panel',$5)", row["source"], row["external_id"], row["status"] or "", status,
                (user or {}).get("email") if isinstance(user, dict) else getattr(user, "email", None))
        except Exception as e:
            print(f"[status-history] panel: {e}")
        await log_action(conn, user, "status", [order_id], old_value=row["status"] or "",
                         new_value=status, label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True, "status": status})


@app.post("/api/orders/toggle-exported")
async def toggle_exported(request: Request):
    """Toggle exported flag for an order."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "mark_delivery"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    order_id = body.get("id")
    exported = body.get("exported", False)
    if not order_id:
        return JSONResponse({"ok": False, "error": "no id"})
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        was = await conn.fetchval("SELECT exported FROM orders WHERE id=$1", int(order_id))
        await conn.execute(
            "UPDATE orders SET exported=$1, exported_at=$2 WHERE id=$3",
            exported,
            datetime.now() if exported else None,
            int(order_id),
        )
        if bool(was) != bool(exported):
            await log_action(conn, user, "exported", [order_id],
                             old_value="1" if was else "0",
                             new_value="1" if exported else "0",
                             label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True})


@app.post("/api/orders/mark-exported")
async def mark_exported(request: Request):
    """Mark multiple orders as exported (called after XLSX export)."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "export"):
        return JSONResponse({"ok": False, "error": "Access denied"}, status_code=403)
    body = await request.json()
    ids = body.get("ids", [])
    if not ids:
        return JSONResponse({"ok": False, "error": "no ids"})
    int_ids = [int(x) for x in ids if str(x).isdigit()]
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2)",
            datetime.now(), int_ids,
        )
        await log_action(conn, user, "export", int_ids, "", "mark-exported", f"{len(int_ids)} zam.")
    return JSONResponse({"ok": True, "marked": len(int_ids)})


# ── Журнал действий ──

# Какие действия умеем откатывать и как их показывать.
ACTION_KINDS = {
    "export":   "export",     # массовый экспорт в XLSX
    "exported": "exported",   # галочка «выгружено» вручную
    "priority": "priority",   # звёздочка
    "comment":  "comment",    # комментарий
    "manual_edit": "manual_edit",  # правка ручного заказа
}


async def log_action(conn, user, action, order_ids,
                     old_value="", new_value="", label=""):
    """Записать действие в журнал. Никогда не роняет основную операцию:
    журнал важен, но не важнее самой работы."""
    try:
        ids = [int(x) for x in (order_ids or [])]
        await conn.execute(
            "INSERT INTO action_log "
            "(user_email, action, order_ids, old_value, new_value, label) "
            "VALUES ($1, $2, $3, $4, $5, $6)",
            (user or {}).get("email", ""), action, ids,
            str(old_value or ""), str(new_value or ""), str(label or ""),
        )
    except Exception as e:
        print(f"[action_log] не записал {action}: {e}")


async def _order_label(conn, order_id):
    """Короткая подпись заказа для журнала: номер + имя покупателя."""
    try:
        r = await conn.fetchrow(
            "SELECT external_id, customer_name FROM orders WHERE id=$1", int(order_id)
        )
        if not r:
            return f"#{order_id}"
        num = r["external_id"] or f"#{order_id}"
        name = (r["customer_name"] or "").strip()
        return f"{num} · {name}" if name else str(num)
    except Exception:
        return f"#{order_id}"


@app.get("/api/action-log")
async def api_action_log(request: Request,
                         limit: int = Query(50, ge=1, le=200),
                         offset: int = Query(0, ge=0),
                         action: str = Query(None)):
    """Журнал действий. Только админ — в чужие правки лезть незачем."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)

    conds, params = [], []
    if action:
        params.append(action)
        conds.append(f"action = ${len(params)}")
    where = ("WHERE " + " AND ".join(conds)) if conds else ""

    pool = await get_db_pool()
    async with pool.acquire() as conn:
        total = await conn.fetchval(f"SELECT COUNT(*) FROM action_log {where}", *params)
        params2 = params + [limit, offset]
        rows = await conn.fetch(
            f"SELECT * FROM action_log {where} ORDER BY id DESC "
            f"LIMIT ${len(params2)-1} OFFSET ${len(params2)}",
            *params2
        )
    log = []
    for r in rows:
        log.append({
            "id": r["id"],
            "user_email": r["user_email"] or "",
            "action": r["action"] or "",
            "count": len(r["order_ids"] or []),
            "order_id": (r["order_ids"] or [None])[0],
            "old_value": r["old_value"] or "",
            "new_value": r["new_value"] or "",
            "label": r["label"] or "",
            "created_at": r["created_at"].isoformat() if r["created_at"] else None,
            "undone": bool(r["undone"]),
            "undone_at": r["undone_at"].isoformat() if r["undone_at"] else None,
            "undone_by": r["undone_by"] or "",
        })
    return JSONResponse({"total": total, "log": log})


@app.post("/api/action-log/{log_id}/undo")
async def api_action_undo(log_id: int, request: Request):
    """Откатить одно действие из журнала — вернуть значение, какое было до него."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can undo"}, status_code=403)

    pool = await get_db_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM action_log WHERE id=$1", log_id)
        if not row:
            return JSONResponse({"error": "not found"}, status_code=404)
        if row["undone"]:
            return JSONResponse({"error": "already undone"}, status_code=400)

        act = row["action"]
        ids = row["order_ids"] or []
        old = row["old_value"] or ""

        if act in ("export", "exported"):
            # Возвращаем ровно то состояние галочки, что было до действия.
            was_on = (old == "1")
            await conn.execute(
                "UPDATE orders SET exported=$1, exported_at=$2 WHERE id = ANY($3)",
                was_on, datetime.now() if was_on else None, ids,
            )
        elif act == "priority":
            await conn.execute(
                "UPDATE orders SET is_priority=$1 WHERE id = ANY($2)",
                old == "1", ids,
            )
        elif act == "comment":
            await conn.execute(
                "UPDATE orders SET customer_comment=$1 WHERE id = ANY($2)",
                old, ids,
            )
        else:
            return JSONResponse({"error": "this action cannot be undone"}, status_code=400)

        await conn.execute(
            "UPDATE action_log SET undone=TRUE, undone_at=$1, undone_by=$2 WHERE id=$3",
            datetime.now(), user.get("email", ""), log_id,
        )
    return JSONResponse({"ok": True, "reverted": len(ids)})


# ── Export history & undo ──

@app.get("/api/export-log")
async def api_export_log(request: Request, limit: int = Query(20)):
    """Get recent export log entries for undo capability."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "export"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, user_email, orders_count, created_at, undone, undone_at FROM export_log ORDER BY id DESC LIMIT $1",
            limit
        )
    log = []
    for r in rows:
        log.append({
            "id": r["id"],
            "user_email": r["user_email"],
            "orders_count": r["orders_count"],
            "created_at": r["created_at"].isoformat() if r["created_at"] else None,
            "undone": r["undone"],
            "undone_at": r["undone_at"].isoformat() if r.get("undone_at") else None,
        })
    return JSONResponse({"log": log})


@app.post("/api/export-log/{log_id}/undo")
async def api_undo_export(log_id: int, request: Request):
    """Undo an export — reset exported flag for all orders in that export batch."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can undo exports"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM export_log WHERE id=$1", log_id)
        if not row:
            return JSONResponse({"error": "Export log not found"}, status_code=404)
        if row["undone"]:
            return JSONResponse({"error": "Already undone"}, status_code=400)
        order_ids = row["order_ids"]
        if order_ids:
            await conn.execute(
                "UPDATE orders SET exported=FALSE, exported_at=NULL WHERE id = ANY($1)",
                order_ids,
            )
        await conn.execute(
            "UPDATE export_log SET undone=TRUE, undone_at=$1 WHERE id=$2",
            datetime.now(), log_id,
        )
    return JSONResponse({"ok": True, "reverted": len(order_ids) if order_ids else 0})


@app.post("/api/orders/reset-all-exported")
async def api_reset_all_exported(request: Request):
    """Emergency reset: clear ALL exported flags. Admin only."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can do this"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        result = await conn.execute(
            "UPDATE orders SET exported=FALSE, exported_at=NULL WHERE exported=TRUE"
        )
        count = int(result.split()[-1]) if result else 0
    return JSONResponse({"ok": True, "reset_count": count})


@app.get("/api/orders/exported-timestamps")
async def api_exported_timestamps(request: Request):
    """Show mass-export timestamps to help identify the bulk export to undo."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        # Group by exported_at rounded to the second — mass exports will have hundreds at the same second
        rows = await conn.fetch("""
            SELECT date_trunc('second', exported_at) AS ts,
                   COUNT(*) AS cnt
            FROM orders
            WHERE exported = TRUE AND exported_at IS NOT NULL
            GROUP BY date_trunc('second', exported_at)
            ORDER BY cnt DESC
            LIMIT 20
        """)
    result = []
    for r in rows:
        result.append({
            "timestamp": r["ts"].isoformat() if r["ts"] else None,
            "count": r["cnt"],
        })
    return JSONResponse({"timestamps": result})


@app.post("/api/orders/revert-bulk-export")
async def api_revert_bulk_export(request: Request):
    """Revert a mass export by timestamp — only reset orders exported at that exact second.
    Orders exported manually at other times are preserved."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can do this"}, status_code=403)
    body = await request.json()
    ts = body.get("timestamp")
    if not ts:
        return JSONResponse({"error": "timestamp required"}, status_code=400)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        target_ts = datetime.fromisoformat(ts)
        # Reset only orders exported at that exact second (±1 second tolerance)
        result = await conn.execute(
            """UPDATE orders SET exported=FALSE, exported_at=NULL
               WHERE exported=TRUE
                 AND exported_at >= $1
                 AND exported_at < $2""",
            target_ts, target_ts + timedelta(seconds=2),
        )
        count = int(result.split()[-1]) if result else 0
    return JSONResponse({"ok": True, "reverted": count, "timestamp": ts})


@app.post("/api/orders/restore-exported")
async def api_restore_exported(request: Request):
    """Restore exported flags for specific order IDs. Admin only."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can do this"}, status_code=403)
    body = await request.json()
    ids = body.get("ids", [])
    if not ids:
        return JSONResponse({"error": "ids required"}, status_code=400)
    int_ids = [int(x) for x in ids if str(x).isdigit()]
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        await conn.execute(
            "UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2)",
            datetime.now(), int_ids,
        )
    return JSONResponse({"ok": True, "restored": len(int_ids)})


# Recovery: 82 IDs from legitimate exports (June 1 before mass export + May 28 id=4317)
_RECOVERY_IDS = [4223,4225,4226,4227,4228,4229,4231,4232,4234,4237,4239,4242,4243,4246,4250,4256,4257,4265,4271,4273,4274,4275,4279,4284,4285,4286,4287,4290,4293,4295,4296,4297,4298,4302,4303,4306,4307,4308,4317,9686,9690,9693,9697,9700,9706,9710,9719,9721,9746,9747,9756,9762,9767,9769,9774,9775,9777,9782,9783,9792,9800,9815,9831,9832,9843,9848,9849,9850,9872,9873,9876,9878,9881,9885,9887,9892,9895,9905,9906,9908,9909,9910]


@app.post("/api/orders/recover-all")
async def api_recover_all(request: Request):
    """Full recovery: restore exported flags from all log data.

    Step 1: 82 specific IDs from individual exports (May 28 + June 1).
    Step 2: All dobraszklarnia orders from Feb 20 - May 21 (mass export on May 21).
    """
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can do this"}, status_code=403)
    pool = await get_db_pool()
    now = datetime.now()
    result = {"steps": []}
    async with pool.acquire() as conn:
        # Step 1: 82 specific IDs
        rows1 = await conn.fetch(
            "UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2) RETURNING id",
            now, _RECOVERY_IDS,
        )
        step1_ids = [r["id"] for r in rows1]
        result["steps"].append({
            "name": "specific_ids",
            "description": "82 IDs from individual exports (May 28 + June 1)",
            "requested": len(_RECOVERY_IDS),
            "updated": len(step1_ids),
            "ids": step1_ids,
        })

        # Step 2: dobraszklarnia mass export (May 21, range Feb 20 - May 21)
        rows2 = await conn.fetch(
            """UPDATE orders SET exported=TRUE, exported_at=$1
               WHERE source = 'dobraszklarnia'
                 AND created_at >= '2026-02-20'
                 AND created_at < '2026-05-22'
                 AND (exported IS NOT TRUE)
               RETURNING id""",
            now,
        )
        step2_ids = [r["id"] for r in rows2]
        result["steps"].append({
            "name": "dobraszklarnia_mass_export",
            "description": "dobraszklarnia orders Feb 20 - May 21 (mass export on May 21)",
            "updated": len(step2_ids),
            "ids": step2_ids,
        })

    total = len(step1_ids) + len(step2_ids)
    result["ok"] = True
    result["total_restored"] = total
    import logging
    logging.info(f"[RECOVERY] Restored {total} orders: {len(step1_ids)} specific + {len(step2_ids)} dobraszklarnia")
    return JSONResponse(result)


@app.get("/api/orders/recover-june1")
async def api_recover_june1(request: Request):
    """Legacy GET endpoint — redirect to POST recover-all."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Only admin can do this"}, status_code=403)
    pool = await get_db_pool()
    now = datetime.now()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "UPDATE orders SET exported=TRUE, exported_at=$1 WHERE id = ANY($2) RETURNING id",
            now, _RECOVERY_IDS,
        )
        updated_ids = [r["id"] for r in rows]
    return JSONResponse({"ok": True, "requested": len(_RECOVERY_IDS), "actually_updated": len(updated_ids), "ids": updated_ids})


@app.post("/api/orders/toggle-priority")
async def toggle_priority(request: Request):
    """Toggle priority flag for an order."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "orders"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    body = await request.json()
    order_id = body.get("id")
    is_priority = body.get("is_priority", False)
    if not order_id:
        return JSONResponse({"ok": False, "error": "no id"})
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        was = await conn.fetchval("SELECT is_priority FROM orders WHERE id=$1", int(order_id))
        await conn.execute(
            "UPDATE orders SET is_priority=$1 WHERE id=$2",
            is_priority, int(order_id),
        )
        if bool(was) != bool(is_priority):
            await log_action(conn, user, "priority", [order_id],
                             old_value="1" if was else "0",
                             new_value="1" if is_priority else "0",
                             label=await _order_label(conn, order_id))
    return JSONResponse({"ok": True})


# ============================================================
# === API: Заказы (для таблицы + экспорт) ===
# ============================================================

@app.get("/api/orders")
async def api_orders(
    request: Request,
    limit:  int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    source: str = Query(None),
    seller: str = Query(None),
    status: str = Query(None),
    search: str = Query(None),
    date_from: str = Query(None),
    date_to:   str = Query(None),
    exported: str = Query(None),
    priority: str = Query(None),
    product_type: str = Query(None),
    invoice_type: str = Query(None),
    manual_type: str = Query(None),
    pay: str = Query(None),
):
    user = await get_current_user(request)
    if not user:
        return JSONResponse({"error": "Not authenticated"}, status_code=401)
    if not has_perm(user, "orders"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    conditions = ["1=1"]
    params = []

    # Filter by allowed sources for this user
    # allowed_sources can contain: "dobraszklarnia,allegro,allegro:mantrade,allegro:drogatrade"
    # Plain values (e.g. "allegro") filter by source column
    # Colon values (e.g. "allegro:mantrade") filter by source + seller_account
    user_sources = user.get("allowed_sources", "all") if user else "all"
    if user_sources and user_sources != "all":
        src_list = [s.strip() for s in user_sources.split(",") if s.strip()]
        if src_list:
            plain_sources = [s for s in src_list if ":" not in s]
            seller_pairs = [s.split(":", 1) for s in src_list if ":" in s]
            src_conds = []
            if plain_sources:
                params.append(plain_sources)
                src_conds.append(f"source = ANY(${len(params)})")
            for src, slr in seller_pairs:
                params.append(src)
                params.append(slr)
                src_conds.append(f"(source = ${len(params)-1} AND seller_account = ${len(params)})")
            if src_conds:
                conditions.append(f"({' OR '.join(src_conds)})")

    n_before_src = len(conditions)
    if source or seller:
        source_list = [s.strip() for s in source.split(",") if s.strip()] if source else []
        seller_list = [s.strip() for s in seller.split(",") if s.strip()] if seller else []
        if source_list and seller_list:
            # Combined filter: (non-allegro sources) OR (allegro + specific sellers)
            non_allegro = [s for s in source_list if s not in ("allegro", "erli")]
            or_parts = []
            if non_allegro:
                params.append(non_allegro)
                or_parts.append(f"source = ANY(${len(params)})")
            params.append(seller_list)
            or_parts.append(f"(source IN ('allegro', 'erli') AND seller_account = ANY(${len(params)}))")
            conditions.append(f"({' OR '.join(or_parts)})")
        elif source_list:
            if len(source_list) == 1:
                params.append(source_list[0])
                conditions.append(f"source = ${len(params)}")
            else:
                params.append(source_list)
                conditions.append(f"source = ANY(${len(params)})")
        elif seller_list:
            params.append(seller_list)
            conditions.append(f"(source IN ('allegro', 'erli') AND seller_account = ANY(${len(params)}))")
    # «Ręczne: szklarnie / poliwęglan / reklamacje» — ручные заказы по типу товара.
    # Вместе с другими отмеченными магазинами работает как «ИЛИ».
    mtypes = [_norm_product_type(x) for x in (manual_type or "").split(",") if x.strip()]
    if mtypes:
        params.append(mtypes)
        mcond = f"(source = 'manual' AND product_type = ANY(${len(params)}))"
        if len(conditions) > n_before_src:
            prev = conditions.pop()
            conditions.append(f"({prev} OR {mcond})")
        else:
            conditions.append(mcond)
    if status:
        params.append(status)
        conditions.append(f"status = ${len(params)}")
    if search and search.strip():
        # v1 искал только по имени, телефону и email. Менеджеры при этом
        # регулярно ищут по номеру заказа, названию товара, городу и по
        # собственному комментарию — раньше это просто не находилось.
        #
        # Каждое слово ищется отдельно и должно найтись хотя бы в одном поле:
        # "kowalski szklarnia" найдёт Ковальского, заказавшего теплицу.
        # Номер телефона в любом виде («+48 600 185 657», «0048600185657») — одним словом, как он хранится.
        # Чистые цифры (NIP, номер заказа) не трогаем — только записи с +, пробелами, дефисами или кодом 48.
        def _ph_q(m):
            t = m.group(0)
            dg = re.sub(r"\D", "", t)
            if t.startswith("+") or re.search(r"[\s\-./]", t) or (dg.startswith(("48", "0048")) and len(dg) in (11, 13)):
                return normalize_phone(t).split(",")[0]
            return t
        search = _PH_TOKEN.sub(_ph_q, search)
        terms = [t for t in search.strip().split() if t][:6]

        search_fields = [
            "customer_name", "customer_phone", "customer_email",
            "external_id", "customer_city", "customer_address",
            "customer_comment", "items_json", "product_type",
            "invoice_nip", "seller_account",
        ]
        for term in terms:
            params.append("%" + term + "%")
            idx = len(params)
            parts = ["COALESCE(%s, '') ILIKE $%d" % (f, idx) for f in search_fields]
            # Сумма заказа: менеджеры ищут заказ по цене, когда не помнят
            # ни имени, ни номера. NUMERIC приводим к тексту, чтобы
            # "2460" нашло и 2460.00.
            parts.append("COALESCE(total, 0)::text ILIKE $%d" % idx)
            # Телефон в базе лежит в разном виде (+48, пробелы, дефисы).
            # Если слово похоже на номер, сверяем только цифры.
            digits = "".join(ch for ch in term if ch.isdigit())
            if digits.startswith("0048") and len(digits) == 13:
                digits = digits[4:]
            elif digits.startswith("48") and len(digits) == 11:
                digits = digits[2:]
            if len(digits) >= 5:
                params.append("%" + digits + "%")
                parts.append(
                    "regexp_replace(COALESCE(customer_phone, ''), '[^0-9]', '', 'g') "
                    "ILIKE $%d" % len(params)
                )
            conditions.append("(" + " OR ".join(parts) + ")")
    if date_from:
        params.append(date.fromisoformat(date_from))
        conditions.append(f"COALESCE(external_created, created_at)::date >= ${len(params)}")
    if date_to:
        params.append(date.fromisoformat(date_to))
        conditions.append(f"COALESCE(external_created, created_at)::date <= ${len(params)}")
    if exported == "yes":
        conditions.append("exported = TRUE")
    elif exported == "no":
        conditions.append("(exported IS NULL OR exported = FALSE)")
    if priority == "yes":
        conditions.append("is_priority = TRUE")
    if product_type:
        params.append(product_type)
        conditions.append(f"product_type = ${len(params)}")
    if invoice_type:
        # "faktura" — любая фактура, и на фирму, и именная: бухгалтеру нужно
        # видеть одним списком всё, по чему надо выписать документ.
        if invoice_type == "faktura":
            conditions.append("invoice_type IN ('company', 'person')")
        elif invoice_type == "unknown":
            conditions.append("(invoice_type IS NULL OR invoice_type = '')")
        else:
            params.append(invoice_type)
            conditions.append(f"invoice_type = ${len(params)}")

    pays = [x.strip() for x in (pay or "").split(",") if x.strip() in PAY_BUCKETS]
    if pays and len(pays) < len(PAY_BUCKETS):
        params.append(pays)
        conditions.append(f"{PAY_BUCKET_SQL} = ANY(${len(params)})")

    where = " AND ".join(conditions)

    params.extend([limit, offset])
    q = f"""
        SELECT * FROM orders
        WHERE {where}
        ORDER BY is_priority DESC NULLS LAST, COALESCE(external_created, created_at) DESC
        LIMIT ${len(params)-1} OFFSET ${len(params)}
    """

    async with pool.acquire() as conn:
        rows = await conn.fetch(q, *params)
        total = await conn.fetchval(
            f"SELECT COUNT(*) FROM orders WHERE {where}",
            *params[:-2]
        )

    orders = [_safe_dict(r) for r in rows]

    # Возможные дубли: тот же телефон, та же сумма, ±48 часов, оба не отменены.
    # Только подсказка в списке — сами заказы не трогаем.
    try:
        ids = [o["id"] for o in orders]
        if ids:
            async with pool.acquire() as conn:
                dups = await conn.fetch(f"""
                    WITH page AS (
                        SELECT id, total, COALESCE(external_created, created_at) AS t,
                               right(regexp_replace(COALESCE(customer_phone,''), '[^0-9]', '', 'g'), 9) AS ph
                        FROM orders
                        WHERE id = ANY($1) AND COALESCE(total, 0) > 0
                          AND length(regexp_replace(COALESCE(customer_phone,''), '[^0-9]', '', 'g')) >= 9
                          AND NOT (lower(COALESCE(status,'')) ~ '{assistant.INVALID_RE}')
                    ), cand AS (
                        SELECT id, total, COALESCE(external_id, id::text) AS ext,
                               COALESCE(external_created, created_at) AS t,
                               right(regexp_replace(COALESCE(customer_phone,''), '[^0-9]', '', 'g'), 9) AS ph
                        FROM orders
                        WHERE COALESCE(external_created, created_at)
                              BETWEEN (SELECT MIN(t) FROM page) - INTERVAL '48 hours'
                                  AND (SELECT MAX(t) FROM page) + INTERVAL '48 hours'
                          AND total IN (SELECT total FROM page)
                          AND NOT (lower(COALESCE(status,'')) ~ '{assistant.INVALID_RE}')
                    )
                    SELECT p.id, array_agg(DISTINCT c.ext) AS twins
                    FROM page p JOIN cand c
                      ON c.id <> p.id AND c.total = p.total AND c.ph = p.ph
                     AND c.t BETWEEN p.t - INTERVAL '48 hours' AND p.t + INTERVAL '48 hours'
                    GROUP BY p.id""", ids)
            twins = {r["id"]: list(r["twins"]) for r in dups}
            for o in orders:
                if o["id"] in twins:
                    o["dup_with"] = twins[o["id"]]
    except Exception as e:
        print(f"[orders] проверка дублей не удалась: {e}")

    # Hide prices if no "prices" permission
    if not has_perm(user, "prices"):
        for o in orders:
            o["total"] = None
            o["shipping_cost"] = None

    # Hide phones if no "phones" permission
    if not has_perm(user, "phones"):
        for o in orders:
            o["customer_phone"] = None
            o["customer_email"] = None

    return JSONResponse({
        "total": total,
        "orders": orders,
        "permissions": user.get("permissions", ""),
    })


# ============================================================
# === API: Диагностика NIP ===
# ============================================================

@app.get("/api/debug/utm")
async def debug_utm(request: Request):
    """Диагностика: показать raw meta_data из 5 последних WooCommerce заказов (ищем UTM/attribution)."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "superadmin only"}, status_code=403)

    # Fetch 5 latest WooCommerce orders raw from API
    if not WOO_KEY or not WOO_SECRET:
        return JSONResponse({"error": "WooCommerce not configured"})

    results = []
    try:
        async with _http_session() as session:
            async with session.get(
                f"{WOO_URL}/wp-json/wc/v3/orders",
                params={"per_page": 5, "orderby": "date", "order": "desc"},
                auth=aiohttp.BasicAuth(WOO_KEY, WOO_SECRET),
                ssl=False, timeout=aiohttp.ClientTimeout(total=30)
            ) as resp:
                if resp.status != 200:
                    return JSONResponse({"error": f"WooCommerce API returned {resp.status}"})
                orders = await resp.json()

                for woo in orders:
                    meta = woo.get("meta_data", [])
                    # Filter to show only attribution-related meta keys
                    attribution_meta = [
                        {"key": m.get("key"), "value": m.get("value")}
                        for m in meta
                        if any(kw in (m.get("key") or "").lower() for kw in
                               ("utm", "attribution", "source", "medium", "campaign", "referrer", "gclid", "fbclid", "session"))
                    ]
                    results.append({
                        "order_id": woo.get("id"),
                        "date": woo.get("date_created"),
                        "attribution_meta": attribution_meta,
                        "all_meta_keys": [m.get("key") for m in meta],
                    })
    except Exception as e:
        return JSONResponse({"error": str(e)})

    # Also show current DB UTM stats
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        utm_stats = await conn.fetch("""
            SELECT source,
                   COUNT(*) FILTER (WHERE utm_source IS NOT NULL AND utm_source != '') AS has_utm,
                   COUNT(*) AS total
            FROM orders GROUP BY source ORDER BY source
        """)

    return JSONResponse({
        "woo_raw_samples": results,
        "db_utm_stats": [{"source": r["source"], "has_utm": r["has_utm"], "total": r["total"]} for r in utm_stats],
    })


@app.get("/api/debug/nip")
async def debug_nip(request: Request):
    """Диагностика: показать заказы с NIP в БД."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "superadmin only"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, source, external_id, customer_name, invoice_nip FROM orders WHERE invoice_nip IS NOT NULL AND invoice_nip != '' LIMIT 50"
        )
        total = await conn.fetchval(
            "SELECT COUNT(*) FROM orders WHERE invoice_nip IS NOT NULL AND invoice_nip != ''"
        )
        by_source = await conn.fetch(
            "SELECT source, COUNT(*) as cnt FROM orders WHERE invoice_nip IS NOT NULL AND invoice_nip != '' GROUP BY source"
        )
    return JSONResponse({
        "total_with_nip": total,
        "by_source": {r["source"]: r["cnt"] for r in by_source},
        "samples": [_safe_dict(r) for r in rows]
    })


# ============================================================
# === API: Экспорт заказов в CSV ===
# ============================================================

@app.get("/api/orders/export")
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
        "Produkt", "Telefon", "Adres", "NIP", "Dane do faktury", "Komentarz",
        "Nr zamówienia", "Źródło", "Konto", "Klient", "Waga (kg)"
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
        price_parts = []
        brutto_sum = 0.0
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
            product_str,                                    # Produkt (concatenated)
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
        ]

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
    col_widths = [18, 16, 18, 14, 12, 14, 22, 20, 55, 16, 35, 16, 30, 30, 14, 14, 14, 20, 11]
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


# ============================================================
# === API: Клиенты ===
# ============================================================

@app.get("/api/customers")
async def api_customers(
    request: Request,
    limit:  int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    search: str = Query(None),
):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    conditions = ["1=1"]
    params = []

    if search:
        params.append(f"%{search}%")
        conditions.append(f"(name ILIKE ${len(params)} OR phone ILIKE ${len(params)} OR email ILIKE ${len(params)})")

    where = " AND ".join(conditions)
    params.extend([limit, offset])

    async with pool.acquire() as conn:
        rows = await conn.fetch(
            f"SELECT * FROM customers WHERE {where} ORDER BY last_order DESC NULLS LAST LIMIT ${len(params)-1} OFFSET ${len(params)}",
            *params
        )
        total = await conn.fetchval(
            f"SELECT COUNT(*) FROM customers WHERE {where}",
            *params[:-2]
        )

    return JSONResponse({"total": total, "customers": [_safe_dict(r) for r in rows]})


# ============================================================
# === API: Лиды (оставляем из оригинала) ===
# ============================================================

@app.get("/api/leads")
async def api_leads(
    request: Request,
    limit:  int = Query(100, ge=1, le=1000),
    offset: int = Query(0, ge=0),
    status: str = Query(None),
):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    pool = await get_db_pool()
    conditions = ["1=1"]
    params = []

    if status:
        params.append(status)
        conditions.append(f"status = ${len(params)}")

    params.extend([limit, offset])
    q = f"""
        SELECT * FROM leads
        WHERE {' AND '.join(conditions)}
        ORDER BY created_at DESC
        LIMIT ${len(params)-1} OFFSET ${len(params)}
    """

    async with pool.acquire() as conn:
        rows = await conn.fetch(q, *params)
        total = await conn.fetchval(
            f"SELECT COUNT(*) FROM leads WHERE {' AND '.join(conditions)}",
            *params[:-2]
        )

    return JSONResponse({
        "total": total,
        "leads": [dict(r) | {"created_at": r["created_at"].isoformat()} for r in rows],
    })


# ============================================================
# === Webhooks ===
# ============================================================

@app.api_route("/api/webhook/lead", methods=["GET", "POST"])
async def webhook_lead(request: Request):
    # Не используется (лидов в базе нет). Без LEAD_WEBHOOK_TOKEN вход закрыт,
    # иначе любой может засыпать базу мусором.
    tok = os.getenv("LEAD_WEBHOOK_TOKEN", "").strip()
    if not tok or not hmac.compare_digest(request.query_params.get("token", ""), tok):
        return JSONResponse({"ok": False, "error": "forbidden"}, status_code=403)
    data = {}
    data.update(dict(request.query_params))
    raw = await request.body()
    if raw:
        ct = request.headers.get("content-type", "")
        if "json" in ct:
            data.update(json.loads(raw))
        elif "form" in ct or "urlencoded" in ct:
            from urllib.parse import parse_qs
            for k, v in parse_qs(raw.decode()).items():
                data[k] = v[0] if len(v) == 1 else v

    name  = data.get("name", "")
    phone = data.get("phone", "")
    email = data.get("email", "")

    utm_source   = data.get("utm_source", "")
    utm_medium   = data.get("utm_medium", "")
    utm_campaign = data.get("utm_campaign", "")
    utm_term     = data.get("utm_term", "")
    gclid        = data.get("gclid", "")
    landing      = data.get("landing_page") or data.get("referer") or ""

    if not phone and not email:
        return JSONResponse({"ok": False, "error": "phone or email required"}, status_code=400)

    pool = await get_db_pool()
    async with pool.acquire() as conn:
        lead_id = await conn.fetchval("""
            INSERT INTO leads (name, phone, email, utm_source, utm_medium,
                               utm_campaign, utm_term, gclid, landing_page)
            VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
            RETURNING id
        """, name, phone, email, utm_source, utm_medium,
             utm_campaign, utm_term, gclid, landing)

    print(f"[webhook] new lead #{lead_id}")
    return JSONResponse({"ok": True, "lead_id": lead_id})


@app.api_route("/api/webhook/call", methods=["GET", "POST"])
async def webhook_call(request: Request):
    # Не используется (лидов в базе нет). Без LEAD_WEBHOOK_TOKEN вход закрыт,
    # иначе любой может засыпать базу мусором.
    tok = os.getenv("LEAD_WEBHOOK_TOKEN", "").strip()
    if not tok or not hmac.compare_digest(request.query_params.get("token", ""), tok):
        return JSONResponse({"ok": False, "error": "forbidden"}, status_code=403)
    raw = await request.body()
    data = dict(request.query_params)
    if raw:
        ct = request.headers.get("content-type", "")
        if "json" in ct:
            data.update(json.loads(raw))
        elif "form" in ct or "urlencoded" in ct:
            from urllib.parse import parse_qs
            for k, v in parse_qs(raw.decode()).items():
                data[k] = v[0]

    phone = data.get("phone", "")
    lead_id = None
    if phone:
        pool = await get_db_pool()
        async with pool.acquire() as conn:
            lead_id = await conn.fetchval(
                "SELECT id FROM leads WHERE phone = $1 ORDER BY created_at DESC LIMIT 1", phone
            )
            if lead_id:
                await conn.execute("""
                    UPDATE leads SET form_type = 'call', device = 'phone', updated_at = NOW()
                    WHERE id = $1
                """, lead_id)

    return JSONResponse({"ok": True, "matched_lead": lead_id})


@app.api_route("/api/webhook/woo", methods=["POST"])
async def webhook_woo(request: Request):
    """Webhook от WooCommerce dobraszklarnia.pl — мгновенный приём нового заказа."""
    return await _handle_woo_webhook(request, "dobraszklarnia", WOO_WEBHOOK_SECRET)


@app.api_route("/api/webhook/woo/oteko", methods=["POST"])
async def webhook_woo_oteko(request: Request):
    """Webhook от WooCommerce oteko.pl."""
    return await _handle_woo_webhook(request, "oteko", WOO_OTEKO_WEBHOOK_SECRET, unit_price=True)


async def _handle_woo_webhook(request: Request, source: str, secret: str, unit_price: bool = False):
    if not WEBHOOKS_ENABLED:
        return JSONResponse(
            {"ok": False, "error": "webhooks disabled on this instance"},
            status_code=503,
        )
    raw = await request.body()
    if not raw:
        return JSONResponse({"ok": False, "error": "empty body"}, status_code=400)

    # Без секрета webhook не принимаем: иначе кто угодно может прислать
    # «заказ», и он попадёт в панель. Заказы всё равно приходят синком раз в 15 минут.
    if not secret:
        print(f"[webhook-woo:{source}] отклонён: не задан секрет webhook")
        return JSONResponse({"ok": False, "error": "webhook secret not configured"}, status_code=403)
    if secret:
        signature = request.headers.get("X-WC-Webhook-Signature", "")
        expected = b64encode(
            hmac.new(secret.encode(), raw, hashlib.sha256).digest()
        ).decode()
        if not hmac.compare_digest(signature, expected):
            print(f"[webhook-woo:{source}] invalid signature!")
            return JSONResponse({"ok": False, "error": "invalid signature"}, status_code=401)

    data = json.loads(raw)

    # WooCommerce шлёт ping при создании webhook — игнорируем
    if not data.get("id"):
        return JSONResponse({"ok": True, "note": "ping acknowledged"})

    parsed = _parse_woo_order(data, unit_price=unit_price)

    pool = await get_db_pool()
    async with pool.acquire() as conn:
        result = await _save_order(conn, source, parsed)
        if result == "new":
            await _upsert_customer(
                conn, source,
                parsed["customer_name"], parsed["customer_email"],
                parsed["customer_phone"], parsed["customer_city"],
                parsed["total"], parsed["external_created"]
            )

    print(f"[webhook-woo:{source}] order #{parsed['external_id']} — {result}")
    return JSONResponse({"ok": True, "order_id": parsed["external_id"], "result": result})


# ============================================================
# === Ручной синк + лог ===
# ============================================================

# GET, который меняет данные, — дыра. Cookie сессии стоит SameSite=lax,
# а это значит, что при переходе по внешней ссылке браузер всё равно
# приложит cookie. Достаточно было подсунуть залогиненному админу
# ссылку — и запрос выполнялся от его имени. POST браузер cross-site
# уже не отправит вместе с cookie.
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


@app.post("/admin/status-study")
async def admin_status_study(request: Request, since: str = Query(None)):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if _STUDY["state"] == "running":
        return JSONResponse({"state": "running", "lines": len(_STUDY["lines"])})
    d = date.fromisoformat(since) if since else date.today() - timedelta(days=61)
    asyncio.create_task(_study_run(d))
    return JSONResponse({"state": "started", "since": d.isoformat()})


@app.get("/admin/status-study")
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


@app.post("/admin/status-study/push")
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


@app.get("/admin/erli/raw")
async def admin_erli_raw(request: Request, id: str = Query(...)):
    """Сырой заказ Erli + наш прогноз доставки — для сверки с панелью Erli."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    for account in ERLI_ACCOUNTS:
        async with _http_session() as session:
            await _erli_load_delivery_times(session, account)
            async with session.get(f"{ERLI_API_URL}/orders/{id}", headers=_erli_headers(account), ssl=True) as resp:
                if resp.status != 200:
                    continue
                o = await resp.json()
        f, t = _erli_delivery_eta(o)
        return JSONResponse({"account": account["name"], "eta": [str(f), str(t)],
                             "times": {k: list(v) for k, v in ERLI_DELIVERY_TIMES.items()},
                             "order": o})
    return JSONResponse({"error": "not found"}, status_code=404)


@app.post("/admin/sync")
async def manual_sync(request: Request, source: str = Query(None), full: bool = Query(False)):
    """Ручной запуск синхронизации. /admin/sync?source=allegro&full=true"""
    user = await get_current_user(request)
    if not user or not has_perm(user, "sync"):
        return JSONResponse({"error": "Access denied"}, status_code=403)
    if not SYNC_ENABLED and source != "erli":
        # Иначе кнопка «Синхр.» в интерфейсе v2 дёрнет Allegro и провернёт
        # refresh_token, которым прямо сейчас пользуется прод.
        # Erli — исключение: ключ не ротируется, а сокет-барьер
        # пропускает к нему только чтение и поиск.
        return JSONResponse({
            "error": "Синхронизация отключена на этом инстансе (SYNC_ENABLED=false). "
                     "Это копия для разработки: она намеренно не обращается "
                     "к Allegro, WooCommerce и PrestaShop.",
        }, status_code=503)
    if source == "dobraszklarnia":
        asyncio.create_task(sync_woocommerce(full=full))
        return JSONResponse({"ok": True, "message": f"WooCommerce sync started (full={full})"})
    elif source == "oteko":
        asyncio.create_task(sync_presta_oteko(full=full))
        return JSONResponse({"ok": True, "message": f"Oteko sync started (full={full})"})
    elif source == "cieplarnia":
        asyncio.create_task(sync_presta_ciep(full=full))
        return JSONResponse({"ok": True, "message": f"Cieplarnia sync started (full={full})"})

    elif source == "erli":
        # Все магазины Erli, либо один конкретный через ?seller=name
        seller = request.query_params.get("seller", "")
        if seller:
            acc = next((a for a in ERLI_ACCOUNTS if a["name"] == seller), None)
            if not acc:
                return JSONResponse({"ok": False, "error": f"Erli account '{seller}' not found"}, status_code=404)
            asyncio.create_task(_sync_erli_account(acc, full=full))
            return JSONResponse({"ok": True, "message": f"Erli:{seller} sync started (full={full})"})
        if not ERLI_ACCOUNTS:
            return JSONResponse({"ok": False, "error": "Erli не настроен: нет ERLI_KEY в окружении"}, status_code=400)
        asyncio.create_task(sync_erli(full=full))
        names = [a["name"] for a in ERLI_ACCOUNTS]
        return JSONResponse({"ok": True, "message": f"Erli sync started for {names} (full={full})"})

    elif source == "allegro":
        # Sync all Allegro accounts, or a specific one via ?seller=name
        seller = request.query_params.get("seller", "")
        if seller:
            acc = next((a for a in ALLEGRO_ACCOUNTS if a["name"] == seller), None)
            if acc:
                asyncio.create_task(_sync_allegro_account(acc, full=full))
                return JSONResponse({"ok": True, "message": f"Allegro:{seller} sync started (full={full})"})
            else:
                return JSONResponse({"ok": False, "error": f"Allegro account '{seller}' not found"}, status_code=404)
        asyncio.create_task(sync_allegro(full=full))
        names = [a["name"] for a in ALLEGRO_ACCOUNTS]
        return JSONResponse({"ok": True, "message": f"Allegro sync started for {names} (full={full})"})
    else:
        # Синк всех
        asyncio.create_task(sync_woocommerce(full=full))
        asyncio.create_task(sync_presta_oteko(full=full))
        asyncio.create_task(sync_presta_ciep(full=full))
        asyncio.create_task(sync_allegro(full=full))
        if ERLI_ACCOUNTS:
            asyncio.create_task(sync_erli(full=full))
        names = [a["name"] for a in ALLEGRO_ACCOUNTS]
        return JSONResponse({"ok": True, "message": f"All syncs started (full={full}), allegro accounts: {names}"})


@app.get("/api/sync-log")
async def api_sync_log(request: Request, limit: int = Query(20, ge=1, le=500)):
    if not await get_current_user(request):
        return JSONResponse({"error": "Not authenticated"}, status_code=401)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        rows = await conn.fetch(
            "SELECT * FROM sync_log ORDER BY started_at DESC LIMIT $1", limit
        )

    return JSONResponse({"log": [_safe_dict(r) for r in rows]})


# ============================================================
# === Утилита: debug — raw WooCommerce order data ===
# ============================================================

@app.get("/admin/woo-debug")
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
@app.post("/admin/fix-seller-account")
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

@app.get("/admin/presta-states")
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


# ============================================================
# === Миграции / Healthcheck ===
# ============================================================

# GET, который меняет данные, — дыра. Cookie сессии стоит SameSite=lax,
# а это значит, что при переходе по внешней ссылке браузер всё равно
# приложит cookie. Достаточно было подсунуть залогиненному админу
# ссылку — и запрос выполнялся от его имени. POST браузер cross-site
# уже не отправит вместе с cookie.
@app.post("/admin/migrate")
async def run_migration(request: Request):
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        migrations = [
            "ALTER TABLE leads ADD COLUMN IF NOT EXISTS status VARCHAR(50) DEFAULT 'new'",
            "ALTER TABLE leads ADD COLUMN IF NOT EXISTS campaign_id VARCHAR(100)",
            "ALTER TABLE leads ADD COLUMN IF NOT EXISTS ad_id VARCHAR(100)",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS shipping_method VARCHAR(200)",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS customer_zip VARCHAR(20)",
            "ALTER TABLE customers ADD COLUMN IF NOT EXISTS source VARCHAR(50)",
            # v2 — new fields for detailed order view
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS product_type VARCHAR(100) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS configuration TEXT DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS shipping_cost NUMERIC(10,2) DEFAULT 0",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS seller_account VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS customer_comment TEXT DEFAULT ''",
            # v3 — exported flag (order picked up for delivery)
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS exported BOOLEAN DEFAULT FALSE",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS exported_at TIMESTAMP",
            # v3.1 — priority flag
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS is_priority BOOLEAN DEFAULT FALSE",
            # v3.2 — invoice NIP + created_by
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS invoice_nip VARCHAR(50) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS created_by_email VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_source VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_medium VARCHAR(200) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_campaign VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_content VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS utm_term VARCHAR(500) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS traffic_source_type VARCHAR(50) DEFAULT ''",
            "ALTER TABLE orders ADD COLUMN IF NOT EXISTS device_type VARCHAR(50) DEFAULT ''",
            # v4 — user source access
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS allowed_sources TEXT DEFAULT 'all'",
            # v5 — permission-based access
            "ALTER TABLE users ADD COLUMN IF NOT EXISTS permissions TEXT DEFAULT ''",
        ]
        results = []
        for m in migrations:
            try:
                await conn.execute(m)
                results.append(f"OK: {m[:80]}")
            except Exception as e:
                results.append(f"ERR: {m[:80]} — {e}")

    return JSONResponse({"migrations": results})


@app.get("/api/instance")
async def api_instance():
    """Режим инстанса. Нужен интерфейсу, чтобы отличать копию от прода."""
    return JSONResponse({
        "instance_name": INSTANCE_NAME,
        "instance_id": INSTANCE_ID,
        "is_prod_instance": IS_PROD_INSTANCE,
        "sync_enabled": SYNC_ENABLED,
        "webhooks_enabled": WEBHOOKS_ENABLED,
        "trgm": TRGM_AVAILABLE,
    })


@app.get("/admin/allegro/status")
async def admin_allegro_status(request: Request):
    """Состояние токенов Allegro. Сам токен не показываем — только факт,
    длину, когда последний раз ротировался и не было ли ошибки."""
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)

    out = []
    pool = await get_db_pool()
    async with pool.acquire() as conn:
        for acc in ALLEGRO_ACCOUNTS:
            name = acc["name"]
            key = _allegro_key(name)
            row = await conn.fetchrow(
                "SELECT value, updated_at FROM app_settings WHERE key=$1", key
            )
            last = await conn.fetchval(
                "SELECT value FROM app_settings WHERE key=$1", key + "__last"
            )
            last_at, last_status, last_detail = "", "", ""
            if last:
                parts = last.split("|", 2)
                last_at = parts[0] if len(parts) > 0 else ""
                last_status = parts[1] if len(parts) > 1 else ""
                last_detail = parts[2] if len(parts) > 2 else ""
            out.append({
                "account": name,
                "db_key": key,
                "token_present": bool(row and row["value"]),
                "token_len": len(row["value"]) if row and row["value"] else 0,
                "rotated_at": row["updated_at"].isoformat() if row and row["updated_at"] else None,
                "last_attempt_at": last_at,
                "last_attempt_status": last_status,
                "last_attempt_detail": last_detail,
            })

    return JSONResponse({
        "instance_id": INSTANCE_ID,
        "is_prod_instance": IS_PROD_INSTANCE,
        "sync_enabled": SYNC_ENABLED,
        "accounts": out,
    })


@app.post("/admin/allegro/set-refresh-token")
async def admin_allegro_set_refresh_token(request: Request):
    """Вставить свежий refresh_token руками — восстановление за минуту,
    без правки переменных и редеплоя.

    Тело: {"account": "mantrade", "refresh_token": "..."}
    """
    user = await get_current_user(request)
    if not user or not has_perm(user, "manage_users"):
        return JSONResponse({"error": "Admin access required"}, status_code=403)

    try:
        body = await request.json()
    except Exception:
        return JSONResponse({"error": "Ожидается JSON"}, status_code=400)

    account = (body.get("account") or "").strip()
    token = (body.get("refresh_token") or "").strip()
    if not account or not token:
        return JSONResponse(
            {"error": "Нужны поля account и refresh_token"}, status_code=400
        )
    known = [a["name"] for a in ALLEGRO_ACCOUNTS]
    if known and account not in known:
        return JSONResponse(
            {"error": f"Аккаунт '{account}' не настроен", "known": known},
            status_code=404,
        )

    await _allegro_db_save_refresh_token(account, token)
    _allegro_tokens.pop(account, None)   # сбросить кеш, чтобы взялся новый
    await _allegro_note(account, "manual", f"задан вручную: {user.get('email', '?')}")
    print(f"[allegro:{account}] refresh_token задан вручную ({user.get('email', '?')})")
    return JSONResponse({
        "ok": True,
        "account": account,
        "db_key": _allegro_key(account),
        "note": "Кеш сброшен. Следующий синк возьмёт новый токен.",
    })


@app.get("/health")
async def health():
    try:
        pool = await get_db_pool()
        async with pool.acquire() as conn:
            await conn.fetchval("SELECT 1")
        return JSONResponse({"status": "ok", "db": "connected"})
    except Exception as e:
        return JSONResponse({"status": "error", "db": str(e)}, status_code=500)


# ============================================================
# === Бэкап базы ===
# Ночная выгрузка всей базы в приватный репозиторий на GitHub.
# Выключен, пока не заданы BACKUP_GITHUB_TOKEN и BACKUP_GITHUB_REPO.
# ============================================================
configure_backup(
    get_db_pool=get_db_pool,
    http_session=_http_session,
    tz=TZ,
    instance_id=INSTANCE_ID,
)
app.include_router(backup_router)

import gdrive
gdrive.configure_gdrive(get_db_pool=get_db_pool, http_session=_http_session,
                        instance_id=INSTANCE_ID)
app.include_router(gdrive.gdrive_router)


# ============================================================
# === MCP: удалённый коннектор для Claude ===
# Подключается по адресу  https://<домен>/mcp/<MCP_TOKEN>
# Выключен, пока в окружении не задана переменная MCP_TOKEN.
# ============================================================
configure_mcp(
    get_db_pool=get_db_pool,
    sync_map={
        "dobraszklarnia": sync_woocommerce,
        "oteko": sync_presta_oteko,
        "cieplarnia": sync_presta_ciep,
        "allegro": sync_allegro,
        "erli": sync_erli,
    },
    tz=TZ,
    instance_id=INSTANCE_ID,
    sync_enabled=SYNC_ENABLED,
)
app.include_router(mcp_router)
print("[startup] MCP: %s" % ("включён на /mcp/<token>" if os.getenv("MCP_TOKEN") else "выключен (нет MCP_TOKEN)"))


# Помощник: зависимости из main (журнал действий, подписи заказов, статусы)
assistant.configure(get_pool=get_db_pool, log_action=log_action,
                    order_label=_order_label, status_pl=_status_pl)


# Здоровье синка: плашка в панели + Telegram (TG_ALERT_BOT_TOKEN / TG_ALERT_CHAT_ID)
sync_alerts.configure(get_pool=get_db_pool, get_current_user=get_current_user, has_perm=has_perm)
app.include_router(sync_alerts.router)
