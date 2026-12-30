// ================================================================
// 「프로모션 클릭 데이터」 (2026.12)  —  첫 적용: 2027년 1월 프로모션  ·  보는 화면: /promo-click-admin.html
//
//  · 프로모션 페이지의 '클릭 데이터' 스크립트가 보낸 것을 한국 날짜별로 쌓는다.
//      promoClicks        클릭 한 번에 한 문서 : 날짜 · 기기 · 구역 · 버튼 · 구역 안 위치
//      promoClickPeople   하루에 한 사람(브라우저) 한 문서 : 연 횟수 · 본 구역
//      promoClickMoves    마우스가 지나간 자리 : 날짜 · 구역마다 한 문서에 20px 칸별 횟수
//  · 회사 IP 는 세지 않는다. 주소는 배너 히트맵이 쓰는 '제외 IP 목록'(ipExcludes)을 같이 쓴다 — 저장소가 공개라 코드에 적지 않는다.
//  · 회원 아이디와 IP 는 저장하지 않는다. v 는 브라우저마다 만든 임의의 값이다.
//  · 위치 : PC 는 가운데에서 몇 px(왼쪽이 -), 모바일은 화면 폭을 390 으로 본 px. 세로는 구역 맨 위에서 몇 px.
//    버튼은 '버튼 안 어디쯤'(0~1)으로 받아 지도 그림의 그 버튼 위로 옮겨 적는다 (화면 폭이 달라도 어긋나지 않게).
//  · 상품 분류(탭 + 상품)는 상품이 늘 바뀌어서 화면 그림을 쓰지 않는다. 클릭에 '탭-상품번호'(item)와 상품 칸 안 어디쯤인지를 남기고
//    (x 0~1000 = 가로, y 0~1000 = 사진 · 1000~2000 = 이름과 가격), 관리 화면이 상품 목록을 그려 그 위에 얹는다.
//    탭 이름·개수와 상품 이름·사진·순서는 상품 파일(goods.url)을 읽어 promoClickGoods 에 둔다. 페이지에서 탭을 바꿔도 여기는 안 고쳐도 된다.
//    (탭은 9개까지. 프로모션 도중에 탭 순서를 바꾸면 그 전 클릭은 예전 번호 자리에 남는다) 마우스는 구역을 g1~g9(탭)로 해서 같은 곳에 쌓는다.
//  · 다음 프로모션에도 쓰려면 PAGES 에 하나 더 넣고, 페이지 스크립트의 PAGE 와
//    public/promo-click/<페이지>/ (화면 그림 pc.webp · m.webp 와 layout.json)를 맞추면 된다.
// ================================================================
'use strict';

const crypto = require('crypto');
const express = require('express');
const axios = require('axios');
const cheerio = require('cheerio');

const CLICKS = 'promoClicks';
const PEOPLE = 'promoClickPeople';
const MOVES = 'promoClickMoves';
const GOODS = 'promoClickGoods';
const CELL = 20;                       // 마우스 분포 한 칸(px). 페이지 스크립트와 같아야 한다

const PAGES = {
  '2027-01': {
    title: '2027년 1월 프로모션',
    from: '2027-01-01',
    to: '2027-01-17',
    parts: {
      kv: '메인 비주얼', tabs: '탭바', benefit: '혜택 5가지', saju: '사주 메이트', coupon: '요기복 쿠폰',
      online: '온라인 단독', set: '추천 조합', charm: '행운 부적 키링', new: '신규 회원 · 매장', foot: '하단 유의사항', goods: '상품 분류',
    },
    buttons: {                         // 버튼 이름표(페이지의 data-link 등) → [구역, 화면에 보일 이름]
      'tab-saju': ['tabs', '탭 : 2027 사주 보기'],
      'tab-coupon': ['tabs', '탭 : 쿠폰 혜택'],
      'tab-online': ['tabs', '탭 : 온라인 단독'],
      'tab-set': ['tabs', '탭 : 추천 조합'],
      'tab-charm': ['tabs', '탭 : 행운 부적'],
      card: ['saju', '사주 메이트 카드 넘기기'],
      saju: ['saju', '2027년 사주 보기'],
      'coupon-all': ['coupon', '쿠폰 한 번에 다운받기'],
      'coupon-shipping': ['coupon', '무료 배송 쿠폰'],
      fold: ['coupon', '유의사항 펼치기'],
      'slim-1': ['online', '요기보 슬림'],
      'slim-2': ['online', '요기보 슬림 프리미엄'],
      'slim-3': ['online', '요기보 슬림 프리미엄 플러스'],
      'set-1': ['set', '슬림 + 지퍼롤'],
      'set-2': ['set', '미니 프리미엄 + 서포트 프리미엄'],
      'set-3': ['set', '맥스 프리미엄 + 롤 맥스 프리미엄'],
      'new-member': ['new', '신규 회원 혜택 받기'],
      store: ['new', '매장 찾기'],
      'goods-item': ['goods', '상품 (모두 합쳐서)'],
    },
    goods: { url: 'https://yogibo.kr/event/yogibo/2027/goods/1_promotion.html' },
  },
};
const own = (o, k) => typeof k === 'string' && Object.prototype.hasOwnProperty.call(o, k);

// 지도 그림 속 구역·버튼 자리 (화면을 찍을 때 같이 만든 파일)
const LAYOUT = {};
for (const id of Object.keys(PAGES)) {
  try { LAYOUT[id] = require(`./public/promo-click/${id}/layout.json`); }
  catch (e) { console.warn(`⚠️ [프로모션 클릭] ${id} layout.json 을 못 읽음 — 버튼 위치는 받은 px 그대로 적습니다:`, e.message); }
}
function onButton(id, dev, key, fx, fy) {
  const map = LAYOUT[id] && LAYOUT[id][dev];
  const box = map && key ? map.buttons[key] : null;
  if (!box || !Number.isFinite(fx) || !Number.isFinite(fy) || fx < 0 || fx > 1 || fy < 0 || fy > 1) return null;
  return [box[0] + box[2] * fx - (dev === 'pc' ? map.w / 2 : 0), box[1] + box[3] * fy - map.parts[PAGES[id].buttons[key][0]][0]];
}
// 상품 파일에서 탭 이름과, 탭마다 [상품번호, 이름, 사진] 을 화면에 놓인 순서대로
function readGoods(html) {
  const $ = cheerio.load(html), out = [];
  $('.tab-btn').each((i, btn) => {
    const n = +((/^content-([1-9])$/.exec($(btn).attr('data-tab') || '') || [])[1]);
    if (!n || out.some(t => t.n === n)) return;
    const box = $('#content-' + n), items = [], had = new Set();
    const name = $(btn).text().replace(/[[\]]/g, '').replace(/\s+/g, ' ').trim().slice(0, 30) || '분류 ' + n;
    box.find('li.goods_list').each((i, li) => {
      const no = (/^anchorBoxId_(\d{1,8})$/.exec($(li).attr('id') || '') || [])[1], pic = $(li).find('img.goods_info_prd').first();
      if (!no || had.has(no)) return;
      had.add(no);
      const src = String(pic.attr('src') || '').replace(/^\/\//, 'https://').replace(/^\/(?!\/)/, 'https://yogibo.kr/');
      items.push([no, String(pic.attr('alt') || '').trim().slice(0, 80) || '상품 ' + no, /^https:\/\//.test(src) ? src : '']);
    });
    out.push({ n, name, cols: box.find('ul.yogiboGrid3').length ? 3 : 2, items });
  });
  return out;
}
const kstDay = (t = Date.now()) => new Date(t + 9 * 3600 * 1000).toISOString().slice(0, 10);

/* ── 세지 않을 것 ── */
const ROBOT = /(?<!cu)bot\b|crawl|spider|slurp|scrap|facebookexternalhit|headless|lighthouse|pagespeed|yeti\/|daumoa/i;
const clientIp = req => String(req.headers['x-forwarded-for'] || req.ip || '').split(',')[0].trim().replace(/^::ffff:/i, '');
const originOk = req => /^https?:\/\/([a-z0-9-]+\.)*yogibo\.kr$/i.test(req.get('origin') || '');

// 같은 브라우저가 같은 곳을 5분 안에 또 누른 것(새로고침 포함)은 한 번으로. 서버가 다시 뜨면 비워진다
const AGAIN_MS = 5 * 60 * 1000;
const recent = new Map();              // 먼저 끝나는 것이 앞에 온다
function fresh(key) {
  const now = Date.now();
  const until = recent.get(key) || 0;
  recent.delete(key);
  recent.set(key, now + AGAIN_MS);
  return until <= now;
}
// 한 주소에서 1분에 600번 넘게 오면 버린다
const hits = new Map();
function tooMany(ip) {
  const min = Math.floor(Date.now() / 60000);
  const h = hits.get(ip);
  if (!h || h.min !== min) { hits.set(ip, { min, n: 1 }); return false; }
  return ++h.n > 600;
}
function sweep() {
  const now = Date.now();
  for (const [k, until] of recent) { if (until > now) break; recent.delete(k); }
  const min = Math.floor(now / 60000);
  for (const [ip, h] of hits) if (h.min !== min) hits.delete(ip);
}

/* ── 관리 키 : 윈터페스타 관리 화면과 같은 키 ── */
let ADMIN_KEY = String(process.env.WINTER_DRAW_ADMIN_KEY || process.env.CHUSEOK_ADMIN_KEY || process.env.REST_MOMENT_ADMIN_KEY || '').trim();
if (ADMIN_KEY && !/^[\x21-\x7E]+$/.test(ADMIN_KEY)) {
  console.error('★ [프로모션 클릭] 관리 키는 영문·숫자·기호(ASCII)만 됩니다 — 관리 화면을 닫습니다');
  ADMIN_KEY = '';
}
function keyEq(given, expected) {
  if (!expected || !given) return false;
  const a = Buffer.from(String(given)), b = Buffer.from(String(expected));
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

const itemOk = (page, item) => !!page.goods && typeof item === 'string' && /^[1-9]-\d{1,8}$/.test(item);

async function mount(app, deps) {
  const { getDb } = deps;
  const col = name => getDb().collection(name);

  try {
    await col(CLICKS).createIndex({ page: 1, day: 1, dev: 1 });
    await col(PEOPLE).createIndex({ page: 1, day: 1, dev: 1 });
    await col(MOVES).createIndex({ page: 1, day: 1 });
    console.log('✅ promoClick Index 확인 완료');
  } catch (e) {
    console.warn('⚠️ promoClick Index 생성 경고:', e.message);
  }
  setInterval(sweep, 60 * 1000).unref();

  /* ── 회사 IP : 제외 IP 목록을 1분마다 다시 읽는다. 처음에 못 읽으면 읽힐 때까지 세지 않는다 ── */
  let ipList = null, ipAt = 0, ipBusy = null;
  async function excluded(ip) {
    if (!ipList || Date.now() - ipAt > 60 * 1000) {
      if (!ipBusy) {
        ipBusy = col('ipExcludes').find({}, { projection: { ip: 1 } }).toArray()
          .then(rows => { ipList = new Set(rows.map(r => String(r.ip || '').trim()).filter(Boolean)); ipAt = Date.now(); })
          .finally(() => { ipBusy = null; });
        if (ipList) ipBusy.catch(() => {});
      }
      if (!ipList) await ipBusy;
    }
    return ipList.has(ip);
  }

  // 저장소를 막아 둔 브라우저는 임의의 값이 없다 → 그날만 쓰는 섞은 값. 소금이 서버 메모리에만 있어 되돌릴 수 없다
  const salt = crypto.randomBytes(16);
  const anon = (req, ip, day) => crypto.createHmac('sha256', salt).update(day + '|' + ip + '|' + (req.get('user-agent') || '')).digest('hex').slice(0, 32);

  // 같은 문서를 동시에 만들면 한쪽이 중복 오류(11000)로 떨어진다 → 한 번 더 하면 있는 문서에 더해진다
  async function upsert(name, id, change) {
    try { await col(name).updateOne({ _id: id }, change, { upsert: true }); }
    catch (e) { if (!e || e.code !== 11000) throw e; await col(name).updateOne({ _id: id }, change, { upsert: true }); }
  }

  /* ── 모으기 ── */
  async function collect(req) {
    let b;
    try { b = JSON.parse(req.body); } catch (e) { return; }
    if (!b || typeof b !== 'object' || !own(PAGES, b.p) || !getDb()) return;
    const ip = clientIp(req);
    if (!originOk(req) || ROBOT.test(req.get('user-agent') || '') || tooMany(ip) || await excluded(ip)) return;

    const page = PAGES[b.p], day = kstDay(), dev = b.d === 'pc' ? 'pc' : 'm';
    const v = typeof b.v === 'string' && /^[0-9a-f]{32}$/.test(b.v) ? b.v : anon(req, ip, day);
    const jobs = [];

    // 방문 · 본 구역
    const seen = Array.isArray(b.s) ? [...new Set(b.s)].filter(s => own(page.parts, s)) : [];
    if (b.n === 1 || seen.length) {
      const change = { $setOnInsert: { page: b.p, day, dev, v, at: new Date() } };
      change.$inc = { views: b.n === 1 && fresh(`${b.p}|${day}|${v}|open`) ? 1 : 0 };
      if (seen.length) change.$addToSet = { seen: { $each: seen } };
      jobs.push(upsert(PEOPLE, `${b.p}|${day}|${v}`, change));
    }

    // 상품 분류 클릭 : ['goods', 'gtab-탭' | 'goods-item' | '', x, y, 칸 안 가로 0~1, 세로 0~2, '탭-상품번호']
    if (Array.isArray(b.c) && b.c[0] === 'goods' && page.goods) {
      const item = b.c[1] === 'goods-item' && itemOk(page, b.c[6]) ? b.c[6] : '';
      const key = item ? 'goods-item' : /^gtab-[1-9]$/.test(b.c[1]) ? b.c[1] : '';
      const [x, y] = item ? [b.c[4] * 1000, b.c[5] * 1000] : [0, 0];
      const spot = Number.isFinite(b.c[2]) && Number.isFinite(b.c[3]) ? `${Math.floor(b.c[2] / 40)}:${Math.floor(b.c[3] / 40)}` : '';
      if ((key || spot) && Number.isFinite(x) && Number.isFinite(y) && x >= 0 && x <= 1000 && y >= 0 && y <= 2000 && fresh(`${b.p}|${day}|${v}|${item || key || 'goods:' + spot}`)) {
        jobs.push(col(CLICKS).insertOne({ page: b.p, day, at: new Date(), dev, sec: 'goods', key, ...(item && { item }), x: Math.round(x), y: Math.round(y), v }));
      }
    }

    // 클릭 : [구역, 버튼, x, y, 버튼 안 가로 0~1, 세로 0~1]
    else if (Array.isArray(b.c)) {
      const key = own(page.buttons, b.c[1]) ? b.c[1] : '';
      const sec = key ? page.buttons[key][0] : b.c[0];
      const [x, y] = onButton(b.p, dev, key, b.c[4], b.c[5]) || [b.c[2], b.c[3]];
      if (own(page.parts, sec) && Number.isFinite(x) && Number.isFinite(y) && Math.abs(x) <= 3000 && y >= -50 && y <= 6000) {
        const place = key || `${sec}:${Math.floor(x / 40)}:${Math.floor(y / 40)}`;
        if (fresh(`${b.p}|${day}|${v}|${place}`)) {
          jobs.push(col(CLICKS).insertOne({ page: b.p, day, at: new Date(), dev, sec, key, x: Math.round(x), y: Math.round(y), v }));
        }
      }
    }

    // 마우스 : { '구역,가로칸,세로칸': 횟수 } · 상품은 { 'goods,탭-상품번호,가로 0~9,세로 0~19': 횟수 }
    if (dev === 'pc' && b.m && typeof b.m === 'object') {
      const add = {};
      for (const [k, n] of Object.entries(b.m).slice(0, 2500)) {
        const g = /^goods,(\d-\d{1,8}),(\d),(1?\d)$/.exec(k);
        if (g && n > 0 && itemOk(page, g[1])) {
          const sec = 'g' + g[1][0];
          (add[sec] = add[sec] || {})[`n.${g[1].slice(2)}_${+g[2]}_${+g[3]}`] = Math.min(Math.floor(n), 2000);
          continue;
        }
        const m = /^([a-z]+),(-?\d{1,3}),(\d{1,3})$/.exec(k);
        if (!m || !own(page.parts, m[1]) || !(n > 0) || Math.abs(+m[2]) > 100 || +m[3] > 250) continue;
        (add[m[1]] = add[m[1]] || {})[`n.${+m[2]}_${+m[3]}`] = Math.min(Math.floor(n), 2000);
      }
      for (const sec of Object.keys(add)) {
        jobs.push(upsert(MOVES, `${b.p}|${day}|${sec}`, { $setOnInsert: { page: b.p, day, sec }, $inc: add[sec] }));
      }
    }
    await Promise.all(jobs);
  }
  let quietUntil = 0;
  app.post('/api/promo-click', express.text({ type: () => true, limit: '64kb' }), (req, res) => {
    res.status(204).end();             // 페이지는 답을 기다리지 않는다
    collect(req).catch(e => {
      if (Date.now() < quietUntil) return;
      quietUntil = Date.now() + 60 * 1000;
      console.error('[프로모션 클릭] 저장 오류:', e.message);
    });
  });

  /* ── 관리 화면 (보기 전용) ── */
  const guard = (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    // 503 은 클라우드타입이 자기 에러 페이지로 바꿔치기한다 — 상태는 4xx JSON 으로 알린다
    if (!ADMIN_KEY) return res.status(403).json({ ok: false, message: '서버에 관리 키가 없습니다.' });
    if (!keyEq(req.get('x-promo-admin-key'), ADMIN_KEY)) return res.status(401).json({ ok: false, message: '관리 키가 맞지 않습니다.' });
    next();
  };
  const isDay = d => typeof d === 'string' && /^\d{4}-\d{2}-\d{2}$/.test(d);
  function range(req) {
    const id = own(PAGES, req.query.page) ? req.query.page : Object.keys(PAGES).pop();
    const match = { page: id, day: { $gte: isDay(req.query.from) ? req.query.from : '2000-01-01', $lte: isDay(req.query.to) ? req.query.to : '2999-12-31' } };
    const dev = req.query.dev === 'pc' || req.query.dev === 'm' ? req.query.dev : '';
    return { id, page: PAGES[id], match, byDev: dev ? { ...match, dev } : match, dev };
  }
  const run = (name, steps) => col(name).aggregate(steps, { allowDiskUse: true }).toArray();
  const toMap = rows => Object.fromEntries(rows.map(r => [r._id, r.n]));
  const reply = fn => async (req, res) => {
    try { res.json({ ok: true, ...await fn(range(req), req) }); }
    catch (e) { console.error('[프로모션 클릭] 조회 오류:', e.message); res.status(500).json({ ok: false, message: '불러오지 못했습니다.' }); }
  };
  // 버튼마다 몇 사람이 눌렀나 (여러 번 눌러도 한 사람)
  const pressedBy = m => run(CLICKS, [{ $match: { ...m, key: { $ne: '' } } }, { $group: { _id: { k: '$key', v: '$v' } } }, { $group: { _id: '$_id.k', n: { $sum: 1 } } }]);
  const seenBy = m => run(PEOPLE, [{ $match: m }, { $unwind: '$seen' }, { $group: { _id: { s: '$seen', v: '$v' } } }, { $group: { _id: '$_id.s', n: { $sum: 1 } } }]);
  const countOf = async (name, m) => ((await run(name, [{ $match: m }, { $group: { _id: '$v' } }, { $count: 'n' }]))[0] || { n: 0 }).n;

  /* ── 상품 분류의 탭 이름·상품 목록 : 상품 파일을 10분에 한 번 읽는다 ── */
  const goodsAt = {}, goodsBusy = {};  // 페이지마다 마지막으로 읽은 시각 · 지금 읽는 중인 것
  async function readNow(id, page, saved) {
    try {
      const { data } = await axios.get(page.goods.url, { timeout: 15000, responseType: 'text', maxContentLength: 10 * 1024 * 1024 });
      const tabs = readGoods(data);
      if (!tabs.some(t => t.items.length)) throw new Error('상품이 하나도 없음');
      const names = { ...(saved && saved.names) };        // 목록에서 빠진 상품도 이름은 남긴다
      for (const t of tabs) for (const [no, name, img] of t.items) names[no] = [name, img];
      await col(GOODS).updateOne({ _id: id }, { $set: { tabs, names, at: new Date() } }, { upsert: true });
      goodsAt[id] = Date.now();
      return { tabs, names };
    } catch (e) {
      goodsAt[id] = Date.now() - 9 * 60 * 1000;           // 1분 뒤에 다시
      console.warn('⚠️ [프로모션 클릭] 상품 파일을 못 읽음 — 전에 읽은 목록을 씁니다:', e.message);
      return saved;
    }
  }
  async function goodsOf(id, page) {
    if (!page.goods) return null;
    if (goodsBusy[id]) return goodsBusy[id];
    const saved = await col(GOODS).findOne({ _id: id });
    if (goodsBusy[id]) return goodsBusy[id];
    // 프로모션이 끝나면 상품 파일이 다른 내용으로 바뀔 수 있어 마지막에 읽은 것을 그대로 쓴다
    if ((saved && kstDay() > page.to) || Date.now() - (goodsAt[id] || 0) < 10 * 60 * 1000) return saved;
    goodsBusy[id] = readNow(id, page, saved).finally(() => { delete goodsBusy[id]; });
    return goodsBusy[id];
  }
  // 버튼 이름표에 상품 분류 탭을 끼운다. 지금은 없는 탭도 눌린 적이 있으면 번호로 보인다
  function withTabs(page, list, used) {
    if (!page.goods) return page.buttons;
    const tabs = list ? list.tabs.map(t => ['gtab-' + t.n, t.name || '분류 ' + t.n]) : [], out = {};
    for (const k of [...new Set(used)].filter(k => /^gtab-/.test(k)).sort()) if (!tabs.some(t => t[0] === k)) tabs.push([k, '분류 ' + k.slice(5)]);
    for (const k of Object.keys(page.buttons)) {
      if (k === 'goods-item') for (const [t, name] of tabs) out[t] = ['goods', '탭 : ' + name];
      out[k] = page.buttons[k];
    }
    return out;
  }

  // 날짜 × 버튼
  app.get('/api/promo-click/admin/data', guard, reply(async ({ id, page, byDev }) => {
    const [days, people, clicks, pressed, pressedAny, list] = await Promise.all([
      run(PEOPLE, [{ $match: byDev }, { $group: { _id: '$day', people: { $sum: 1 }, views: { $sum: '$views' } } }, { $sort: { _id: 1 } }]),
      countOf(PEOPLE, byDev),
      run(CLICKS, [{ $match: { ...byDev, key: { $ne: '' } } }, { $group: { _id: { d: '$day', k: '$key' }, n: { $sum: 1 } } }]),
      pressedBy(byDev),
      countOf(CLICKS, { ...byDev, key: { $ne: '' } }),
      goodsOf(id, page),
    ]);
    return {
      today: kstDay(),
      page: { id, title: page.title, from: page.from, to: page.to, parts: page.parts, buttons: withTabs(page, list, clicks.map(c => c._id.k)) },
      pages: Object.keys(PAGES).map(k => ({ id: k, title: PAGES[k].title })),
      days: days.map(d => ({ day: d._id, people: d.people, views: d.views })),
      clicks: clicks.map(c => [c._id.d, c._id.k, c.n]),
      people, pressed: toMap(pressed), pressedAny,
    };
  }));

  // 분포 지도 : 기기 하나의 점들 + 구역별 숫자
  app.get('/api/promo-click/admin/map', guard, reply(async ({ match, dev }, req) => {
    const m = { ...match, dev: dev || 'pc' };
    const cut = f => ({ $floor: { $divide: ['$' + f, 6] } });
    const [people, seen, bySec, byKey] = await Promise.all([
      countOf(PEOPLE, m), seenBy(m),
      run(CLICKS, [{ $match: m }, { $group: { _id: { s: '$sec', b: { $ne: ['$key', ''] } }, n: { $sum: 1 } } }]),
      run(CLICKS, [{ $match: { ...m, key: { $ne: '' } } }, { $group: { _id: '$key', n: { $sum: 1 } } }]),
    ]);
    let points, goodsMoves = 0;                       // 상품 분류는 지도 그림에 없어서 점 대신 합계만
    if (req.query.kind === 'move') {
      const sum = new Map();
      if (m.dev === 'pc') {
        for await (const d of col(MOVES).find(match)) {
          if (/^g\d$/.test(d.sec)) { for (const k of Object.keys(d.n || {})) goodsMoves += d.n[k]; continue; }
          for (const k of Object.keys(d.n || {})) sum.set(d.sec + '_' + k, (sum.get(d.sec + '_' + k) || 0) + d.n[k]);
        }
      }
      points = [...sum].map(([k, n]) => { const [s, x, y] = k.split('_'); return [s, +x * CELL + CELL / 2, +y * CELL + CELL / 2, n]; });
    } else {
      points = (await run(CLICKS, [{ $match: { ...m, sec: { $ne: 'goods' } } }, { $group: { _id: { s: '$sec', x: cut('x'), y: cut('y') }, n: { $sum: 1 } } }]))
        .map(p => [p._id.s, p._id.x * 6 + 3, p._id.y * 6 + 3, p.n]);
    }
    const parts = {};
    for (const r of bySec) { const p = parts[r._id.s] = parts[r._id.s] || { button: 0, other: 0 }; p[r._id.b ? 'button' : 'other'] += r.n; }
    return { people, seen: toMap(seen), parts, buttons: toMap(byKey), points, goodsMoves };
  }));

  /* ── 상품 분류 : 상품 이름·사진·순서 + 상품마다 날짜별 클릭 + 고른 탭의 점들 ── */
  app.get('/api/promo-click/admin/goods', guard, reply(async ({ id, page, match, byDev }, req) => {
    if (!page.goods) return { tabs: [] };
    const tab = Math.min(Math.max(parseInt(req.query.tab, 10) || 1, 1), 9), mine = { ...byDev, item: { $exists: true } };
    const cut = f => ({ $floor: { $divide: ['$' + f, 40] } });
    const [list, clicks, pressed, points] = await Promise.all([
      goodsOf(id, page),
      run(CLICKS, [{ $match: mine }, { $group: { _id: { d: '$day', i: '$item' }, n: { $sum: 1 } } }]),
      run(CLICKS, [{ $match: mine }, { $group: { _id: { i: '$item', v: '$v' } } }, { $group: { _id: '$_id.i', n: { $sum: 1 } } }]),
      req.query.kind === 'move'
        ? col(MOVES).find({ ...match, sec: 'g' + tab }).toArray().then(docs => {
          const sum = new Map();
          for (const d of docs) for (const k of Object.keys(d.n || {})) sum.set(k, (sum.get(k) || 0) + d.n[k]);
          return [...sum].map(([k, n]) => { const [no, x, y] = k.split('_'); return [no, (+x + 0.5) / 10, (+y + 0.5) / 10, n]; });
        })
        : run(CLICKS, [{ $match: { ...byDev, item: { $regex: '^' + tab + '-' } } }, { $group: { _id: { i: '$item', x: cut('x'), y: cut('y') }, n: { $sum: 1 } } }])
          .then(rows => rows.map(p => [p._id.i.slice(2), Math.min((p._id.x * 40 + 20) / 1000, 1), Math.min((p._id.y * 40 + 20) / 1000, 2), p.n])),
    ]);
    return {
      today: kstDay(), tab,
      tabs: list ? list.tabs : [{ n: 1, name: '상품', cols: 3, items: [] }],
      names: list ? list.names : {},
      clicks: clicks.map(c => [c._id.d, c._id.i, c.n]), pressed: toMap(pressed), points,
    };
  }));
}

module.exports = { mount, PAGES };
// 시험용
module.exports.__internals = { CLICKS, PEOPLE, MOVES, GOODS, readGoods, kstDay, fresh, recent, hits };
