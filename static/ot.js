/*
 * EKOMAT — трекер источника заказа (ot.js) v1
 *
 * 1. На каждой странице магазина запоминает, откуда пришёл человек: gclid/gbraid/wbraid (Google Ads),
 *    fbclid, utm_*, внешний referrer, страницу входа. Первое и последнее касание, cookie на 90 дней.
 *    Прямой заход («набрал адрес») последнее касание не перетирает.
 * 2. На странице «Спасибо за заказ» (PrestaShop: order-confirmation?id_order=…,
 *    WooCommerce: /order-received/<id>/) один раз шлёт номер заказа + источник:
 *      — в панель заказов EKOMAT (дашборд «Skąd sprzedaż»);
 *      — в Субботу (gclid уходит в Google Ads вместе с суммой заказа из админки).
 *    Запрос text/plain без кук — без CORS-preflight, сайт не тормозит, при ошибке ничего не ломается.
 *
 * ПОДКЛЮЧЕНИЕ (GTM, тег «Пользовательский HTML», триггер All Pages):
 *   <script src="https://ekomat.bd-subbota.info/static/ot.js" data-adshub="ekomat-cieplarnia" async>
 *   + закрывающий тег script
 *   data-adshub — id проекта в Субботе: ekomat-oteko / ekomat-dobraszklarnia / ekomat-cieplarnia.
 *   Магазин панель определяет сама по домену сайта.
 *
 * ПРОВЕРКА: открыть сайт с ?utm_source=test&utm_medium=test, в консоли: localStorage.ek_lt
 */
(function () {
  'use strict';
  if (window._ekOtLoaded) return;
  window._ekOtLoaded = true;

  var cs = document.currentScript || document.querySelector('script[src*="/static/ot.js"]');
  var PANEL = 'https://ekomat.bd-subbota.info';
  var ADSHUB = 'https://ads.bd-subbota.info';
  // GTM при вставке тега срезает data-атрибуты — поэтому проект Субботы по умолчанию берём по домену.
  var BY_HOST = { 'oteko.pl': 'ekomat-oteko', 'dobraszklarnia.pl': 'ekomat-dobraszklarnia', 'cieplarnia.pl': 'ekomat-cieplarnia' };
  var ADS_PROJECT = (cs && cs.getAttribute('data-adshub')) || (window.EKOMAT_OT && window.EKOMAT_OT.adshub) ||
                    BY_HOST[location.hostname.replace(/^www\./, '')] || '';
  var DAYS = 90;
  var KEYS = ['gclid', 'gbraid', 'wbraid', 'fbclid', 'msclkid', 'utm_source', 'utm_medium', 'utm_campaign', 'utm_content', 'utm_term'];

  function getCookie(n) {
    var m = document.cookie.match('(?:^|; )' + n + '=([^;]*)');
    return m ? decodeURIComponent(m[1]) : '';
  }
  function setCookie(n, v) {
    var host = location.hostname.replace(/^www\./, '');
    document.cookie = n + '=' + encodeURIComponent(v) + '; max-age=' + (DAYS * 86400) + '; path=/; domain=.' + host + '; SameSite=Lax';
  }
  function load(n) {
    var v = '';
    try { v = localStorage.getItem(n) || ''; } catch (e) {}
    if (!v) v = getCookie(n);
    try { return v ? JSON.parse(v) : null; } catch (e) { return null; }
  }
  function save(n, obj) {
    var v = JSON.stringify(obj);
    try { localStorage.setItem(n, v); } catch (e) {}
    try { setCookie(n, v); } catch (e) {}
  }
  function cut(s, n) { return String(s || '').slice(0, n || 300); }

  // ---------- 1. касание
  try {
    var qs = new URLSearchParams(location.search);
    var t = {};
    var hasParams = false;
    KEYS.forEach(function (k) { var v = qs.get(k); if (v) { t[k] = cut(v, 500); hasParams = true; } });
    var ref = document.referrer || '';
    var refHost = '';
    try { refHost = ref ? new URL(ref).hostname.replace(/^www\./, '') : ''; } catch (e) {}
    var ownHost = location.hostname.replace(/^www\./, '');
    var external = refHost && refHost !== ownHost &&
      !/(payu|przelewy24|paynow|tpay|blik|imoje|paypal|dotpay|autopay|bluemedia|stripe)\./i.test(refHost);
    if (hasParams || external) {
      t.referrer = cut(ref, 500);
      t.landing = cut(location.href, 500);
      t.ts = new Date().toISOString();
      save('ek_lt', t);
      if (!load('ek_ft')) save('ek_ft', t);
    }
    var vis = 0;
    try {
      if (!sessionStorage.getItem('ek_s')) {
        sessionStorage.setItem('ek_s', '1');
        vis = (parseInt(localStorage.getItem('ek_v') || '0', 10) || 0) + 1;
        localStorage.setItem('ek_v', String(vis));
      }
    } catch (e) {}
  } catch (e) {}

  // ---------- 2. страница «Спасибо»
  function orderId() {
    try {
      var qs2 = new URLSearchParams(location.search);
      var pageName = window.prestashop && prestashop.page && prestashop.page.page_name;
      if (qs2.get('id_order') && (pageName === 'order-confirmation' || /confirm|potwierdz/i.test(location.pathname + location.search)))
        return qs2.get('id_order');
      var m = location.pathname.match(/order-received\/(\d+)/);
      if (m) return m[1];
    } catch (e) {}
    return '';
  }

  function send(url, body) {
    try {
      if (window.fetch) {
        fetch(url, { method: 'POST', mode: 'no-cors', keepalive: true, credentials: 'omit',
                     headers: { 'Content-Type': 'text/plain;charset=UTF-8' }, body: body });
      } else if (navigator.sendBeacon) {
        navigator.sendBeacon(url, new Blob([body], { type: 'text/plain;charset=UTF-8' }));
      }
    } catch (e) {}
  }

  var oid = orderId();
  if (oid) {
    var flag = 'ek_sent_' + oid;
    var sent = false;
    try { sent = !!localStorage.getItem(flag); } catch (e) {}
    if (!sent) {
      var payload = JSON.stringify({
        order_id: oid,
        lt: load('ek_lt'),
        ft: load('ek_ft'),
        visits: (function () { try { return parseInt(localStorage.getItem('ek_v') || '0', 10) || 0; } catch (e) { return 0; } })(),
        mobile: /Mobi|Android|iPhone/i.test(navigator.userAgent || ''),
        page: cut(location.origin + location.pathname, 300)
      });
      send(PANEL + '/api/track/order', payload);
      if (ADS_PROJECT) send(ADSHUB + '/o/' + encodeURIComponent(ADS_PROJECT), payload);
      try { localStorage.setItem(flag, '1'); } catch (e) {}
    }
  }
})();
