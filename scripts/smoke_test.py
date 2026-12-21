"""
Быстрая проверка перед выкладкой. Запускать на ЛОКАЛЬНОЙ копии, не на проде
(тест ставит и снимает звёздочку у первого заказа).

    python3 scripts/smoke_test.py http://localhost:8079 admin@ekomat.pl test1234

Выход 0 — всё в порядке, 1 — что-то сломано (список в выводе).
"""
import sys

import requests

base, email, password = sys.argv[1].rstrip("/"), sys.argv[2], sys.argv[3]
if "bd-subbota.info" in base:
    sys.exit("Это прод. Смоук-тест запускается только на локальной копии.")

fails = []


def check(name, ok, info=""):
    print(("OK   " if ok else "FAIL ") + name + (f" — {info}" if info and not ok else ""))
    if not ok:
        fails.append(name)


anon = requests.Session()
# 1. Без логина закрыто всё, что содержит данные
for path in ["/api/orders", "/api/customers", "/api/leads", "/api/sync-log", "/api/sync-health",
             "/api/stats", "/api/dashboard/stats"]:
    r = anon.get(base + path, allow_redirects=False)
    check(f"без входа закрыто {path}", r.status_code in (302, 401, 403), r.status_code)
r = anon.post(base + "/api/orders/mark-exported", json={"ids": [1]})
check("без входа нельзя пометить выгруженным", r.status_code in (401, 403), r.status_code)
r = anon.post(base + "/api/webhook/woo", json={"id": 1})
check("webhook Woo без подписи отклонён", r.status_code in (401, 403, 503), r.status_code)
check("/health", anon.get(base + "/health").json().get("status") == "ok")

# 2. Вход
s = requests.Session()
r = s.post(base + "/login", data={"email": email, "password": password}, allow_redirects=False)
check("вход", r.status_code == 302 and "session_token" in s.cookies, r.status_code)

for path in ["/", "/orders", "/products"]:
    r = s.get(base + path)
    check(f"страница {path}", r.status_code == 200, r.status_code)

r = s.get(base + "/api/orders", params={"limit": 5})
ok = r.status_code == 200 and "orders" in r.json()
check("список заказов", ok, r.status_code)
orders = r.json().get("orders", []) if ok else []

# 3. Звёздочка: поставить и вернуть как было
if orders:
    o = orders[0]
    before = bool(o.get("is_priority"))
    r1 = s.post(base + "/api/orders/toggle-priority", json={"id": o["id"], "is_priority": not before})
    mid = next((x for x in s.get(base + "/api/orders", params={"limit": 5}).json()["orders"]
                if x["id"] == o["id"]), {})
    r2 = s.post(base + "/api/orders/toggle-priority", json={"id": o["id"], "is_priority": before})
    after = next((x for x in s.get(base + "/api/orders", params={"limit": 5}).json()["orders"]
                  if x["id"] == o["id"]), {})
    check("звёздочка ставится и снимается", r1.ok and r2.ok and bool(mid.get("is_priority")) != before
          and bool(after.get("is_priority")) == before)
else:
    print("SKIP звёздочка — в базе нет заказов")

for path in ["/api/sync-log?limit=2", "/api/sync-health", "/api/dashboard/stats", "/api/products?limit=2"]:
    r = s.get(base + path)
    check(f"API {path}", r.status_code == 200, r.status_code)

r = s.post(base + "/api/assistant/ask", json={"q": "сводка за сегодня", "lang": "ru"})
check("помощник отвечает", r.ok and "Сводка" in r.json().get("text", ""), r.text[:100])

print("\nИтог:", "всё в порядке" if not fails else f"сломано {len(fails)}: {', '.join(fails)}")
sys.exit(1 if fails else 0)
