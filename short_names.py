"""
Короткие названия товаров для склада и водителей.

Шаблон: «товар, цвет, толщина, длина*ширина» — без лишних слов из магазинов.
    Poliwęglan lity grafit 10mm (Długość: 3050 mm)          → lity grafit 10mm - 3050*2050 mm
    Profil aluminiowy typ F 16 mm - 6 m                      → Profil alum F 16mm 6 m
    Profil poliwęglanowy łączący bezbarwny typu H 16mm 6 m   → Profil bezbarwny H 16mm 6 m
    Podkładki grzybkowe do poliwęglanu bezbarwne (25 szt.)   → Podkładki grzybkowe bezbarwne
    Taśma nieprzepuszczająca pełna szara 38 mm 25 metrow     → Taśma pełna szara 38mm 25 m

Не распознали — возвращаем название как есть. Оригинал в заказе не меняется.
"""
import re

LITY_WIDTH = 2050      # ширина листа литого поликарбоната, если в названии только длина
KOMOR_WIDTH = 2100     # ширина листа сотового

_COLORS = [
    (r"dymion\w*\s+grafit\w*|grafit\w*(\s+szar\w*)?", "grafit"),
    (r"dymion\w*\s+br[aą]z\w*|br[aą]z\w*", "brąz"),
    (r"opal\w*|mleczn\w*", "opal"),
    (r"bezbarwn\w*|przezroczyst\w*|transparent\w*", "bezbarwny"),
    (r"czarn\w*", "czarny"),
    (r"bia[lł]\w*", "biały"),
    (r"antracyt\w*|antracy\b", "antracyt"),
    (r"szar\w*", "szary"),
    (r"niebiesk\w*", "niebieski"),
    (r"zielon\w*", "zielony"),
    (r"czerwon\w*", "czerwony"),
]


def _num(s):
    return float(str(s).replace(",", "."))


def _fmt(v):
    v = round(v, 3)
    return str(int(v)) if v == int(v) else ("%g" % v).replace(".", ",")


def _color(n):
    for pat, name in _COLORS:
        if re.search(r"\b(" + pat + r")", n, re.I):
            return name
    return ""


def _mm(v):
    """Размер в мм: 2,05 / 3.05 (метры) → 2050 / 3050; 2050 → 2050."""
    v = _num(v)
    return int(round(v * 1000)) if v < 20 else int(round(v))


def _thick(n):
    m = re.search(r"Grubo[sś][cć]:\s*(\d+(?:[.,]\d+)?)\s*mm", n, re.I) \
        or re.search(r"(?<![\d.,x×])(\d+(?:[.,]\d+)?)\s*mm\b", n, re.I)
    return _fmt(_num(m.group(1))) + "mm" if m else ""


def _sheet(n, kind, default_w):
    color = _color(n)
    t = _thick(n)
    L = W = None
    sz = re.search(r"Szeroko[sś][cć]:\s*(\d+(?:[.,]\d+)?)", n, re.I)
    dl = re.search(r"D[lł]ugo[sś][cć]:\s*(\d+(?:[.,]\d+)?)\s*(mm)?", n, re.I)
    if sz:
        W = _mm(sz.group(1))
    if dl:
        L = _mm(dl.group(1)) if not dl.group(2) else int(_num(dl.group(1)))
    if L is None and W is None:
        dims = [int(x) for x in re.findall(r"(?<![\d.,])(\d{3,4})\s*[x×*]\s*(\d{3,4})(?![\d])", n) for x in x]
        if len(dims) >= 2:
            a, b = dims[0], dims[1]
            L, W = max(a, b), min(a, b)
        else:
            m = re.search(r"-\s*(\d{3,4})\s*mm", n)
            if m:
                L = int(m.group(1))
    if L and not W:
        W = default_w
    if L and W and W > L:
        L, W = W, L
    parts = [kind]
    if color:
        parts.append(color)
    if t:
        parts.append(t)
    s = " ".join(parts)
    if L and W:
        s += f" - {L}*{W} mm"
    return s


def _length_m(n):
    m = (re.search(r"L\s*=\s*(\d+(?:[.,]\d+)?)\s*m\b", n, re.I)
         or re.search(r"D[lł]ugo[sś][cć](?: profilu)?:\s*(\d+(?:[.,]\d+)?)\s*m\b", n, re.I)
         or re.search(r"(\d+(?:[.,]\d+)?)\s*(?:mb|metr\w*|m)\b(?!m)", n, re.I))
    return _fmt(_num(m.group(1))) + " m" if m else ""


def _profile(n):
    alu = re.search(r"alumin", n, re.I)
    typ = ""
    m = re.search(r"\btyp\w*\s+([HUF])\s*(\d+)?", n, re.I) or re.search(r"\b([HUF])\s*(\d+)?\s*(?:mm|\b)", n)
    thick = ""
    if m:
        typ = m.group(1).upper()
        if m.group(2):
            thick = m.group(2) + "mm"
    rng = re.search(r"(\d+)\s*[–-]\s*(\d+)\s*mm", n)
    if rng:
        thick = f"{rng.group(1)}–{rng.group(2)}mm"
    elif not thick:
        t = re.search(r"(?<![\d.,=])(\d+)\s*mm", n)
        if t:
            thick = t.group(1) + "mm"
    color = "" if alu else _color(n)
    parts = ["Profil alum" if alu else "Profil"]
    if color:
        parts.append(color)
    if typ:
        parts.append(typ)
    if thick:
        parts.append(thick)
    L = _length_m(re.sub(r"\d+\s*[–-]\s*\d+\s*mm", "", n))
    if L:
        parts.append(L)
    return " ".join(parts)


def _washer(n):
    if re.search(r"epdm", n, re.I):
        return "Podkładki EPDM"
    c = _color(n)
    c = {"bezbarwny": "bezbarwne", "grafit": "grafitowe", "czarny": "czarne", "biały": "białe",
         "brąz": "brązowe", "opal": "opal", "szary": "szare"}.get(c, c)
    return "Podkładki grzybkowe" + (" " + c if c else "")


def _tape(n):
    if re.search(r"pian", n, re.I):
        kind = "Taśma piankowa"
    elif re.search(r"filtr|paroprzepuszcz", n, re.I):
        kind = "Taśma filtracyjna"
    elif re.search(r"pe[lł]n|nieprzepuszcz|paroizol", n, re.I):
        kind = "Taśma pełna" + (" szara" if re.search(r"szar", n, re.I) else "")
    else:
        kind = "Taśma"
    w = re.search(r"Szeroko[sś][cć]:\s*(\d+)\s*mm", n, re.I) or re.search(r"(?:szer\.?\s*)?(\d{2})\s*mm", n, re.I)
    ln = re.search(r"D[lł]ugo[sś][cć]:\s*(\d+(?:[.,]\d+)?)", n, re.I) \
        or re.search(r"L\s*=\s*(\d+(?:[.,]\d+)?)\s*m\b", n, re.I) \
        or re.search(r"(\d+(?:[.,]\d+)?)\s*(?:metr\w*|mb|m)\b(?!m)", n, re.I)
    s = kind
    if w:
        s += f" {w.group(1)}mm"
    if ln:
        s += f" {_fmt(_num(ln.group(1)))} m"
    return s


def short_name(name: str) -> str:
    n = re.sub(r"\s+", " ", (name or "")).strip()
    if not n:
        return n
    # Ручной текст менеджера (кол-во, цены внутри) — не трогаем
    if re.match(r"^\d+\s*szt", n, re.I) or re.search(r"z[lł]\b|pln|\+", n, re.I):
        return n
    try:
        low = n.lower()
        if "szklarni" in low:
            return n                      # у теплиц название из каталога и так короткое
        # Сначала аксессуары: в их названиях бывает «do poliwęglanu litego»
        if re.search(r"podk[lł]adk", low):
            return _washer(n)
        if low.startswith("profil"):
            return _profile(n)
        if low.startswith("taśma") or low.startswith("tasma"):
            return _tape(n)
        if re.search(r"poliw[eę]glan\w*\s+lit|\blity\b", low):
            return _sheet(n, "lity", LITY_WIDTH)
        if re.search(r"komorow", low):
            return _sheet(n, "komorowy", KOMOR_WIDTH)
    except Exception:
        return n
    return n


def short_line(qty, name: str) -> str:
    try:
        q = int(float(qty or 1))
    except (TypeError, ValueError):
        q = 1
    return f"{q}szt {short_name(name)}"


# ── Taśma do szklarni (логист, 22.12.2026) ──
# К теплице идёт лента. Свои сайты и телефон (oteko, dobraszklarnia, cieplarnia, ручные) —
# «tasma zestawN», N = длина теплицы с шагом 2 м (3x4 → 4, 3,5x8 → 8, 3x5 → 6).
# Allegro, Erli и другие площадки — просто «tasma».
OWN_SOURCES = {"oteko", "dobraszklarnia", "cieplarnia", "manual"}
_GH_DIMS = re.compile(r"(?<![\d.,])(\d+(?:[.,]\d+)?)\s*m?\s*[x×]\s*(\d+(?:[.,]\d+)?)\s*m?(?![\d])", re.I)


def greenhouse_length(name: str):
    """Длина теплицы в метрах из названия или None, если это не теплица."""
    n = name or ""
    low = n.lower()
    if re.search(r"z[lł]\b|pln|\+", low):
        return None                       # ручной текст менеджера с ценами — не трогаем
    if "szklarn" not in low and not re.search(r"[sś]cian|tunel|wysok", low):
        return None
    for m in _GH_DIMS.finditer(n):
        a, b = _num(m.group(1)), _num(m.group(2))
        if 1 <= a <= 12 and 1 <= b <= 20:      # 40x20 (профиль) и 3000x2100 (лист) не подходят
            return max(a, b)
    return None


def tasma_suffix(name: str, source: str) -> str:
    L = greenhouse_length(name)
    if L is None:
        return ""
    if (source or "") in OWN_SOURCES:
        n = int(-(-L // 2) * 2)          # вверх до чётного: 4→4, 5→6, 8→8
        return f" - tasma zestaw{max(n, 2)}"
    return " - tasma"


def order_has_greenhouse(items) -> bool:
    return any(greenhouse_length(it.get("full_name") or it.get("name") or "") for it in items or [])


def short_item(qty, name: str, source: str, has_greenhouse: bool) -> str:
    """Одна позиция заказа коротко. Лента в заказе с теплицей — просто «tasma»
    (на складе знают, какая к какой теплице); в обычном заказе — тип, ширина, длина."""
    if re.match(r"^\d+\s*szt\b", name or "", re.I):
        return name
    low = (name or "").lower().strip()
    if has_greenhouse and (low.startswith("taśma") or low.startswith("tasma")) \
            and not re.search(r"z[lł]\b|pln|\+", low):
        try:
            q = int(float(qty or 1))
        except (TypeError, ValueError):
            q = 1
        return f"{q}szt tasma"
    return short_line(qty, name) + tasma_suffix(name, source)


def order_short_lines(items, source: str):
    """Короткие строки заказа для склада/водителя: «1szt LUX 3x4 6mm - tasma zestaw4»."""
    gh = order_has_greenhouse(items)
    return [short_item(it.get("qty", 1), it.get("full_name") or it.get("name") or "", source, gh)
            for it in items or []]
