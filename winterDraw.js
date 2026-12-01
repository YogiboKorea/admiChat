// ================================================================
// 「윈터페스타 쇼핑지원금 뽑기」 이벤트 모듈  (2026.12.04 ~ 12.27)
//   페이지: 카페24 윈터페스타 index.html (뽑기 섹션)  ·  시안: public/yogibo/12.html + recentCoupon.js
//
//  1회차 — 로그인 회원당 1번. 어떤 쿠폰인지는 서버가 정한다 (위에서부터 먼저 맞는 것 하나):
//     ① 요기보 구매 이력이 있는 회원            → 커버/리필 비즈 30% 쿠폰
//     ② 가장 최근 본 상품이 커버·비즈(충전재)     → 커버/리필 비즈 30% 쿠폰
//     ③ 가장 최근 본 상품의 판매가 구간           → 2천 / 5천 / 1만 / 1.2만 / 2.5만원 쿠폰
//     ④ 최근 본 상품도 구매 이력도 없음           → ③의 5종 중 랜덤 (같은 확률)
//     쿠폰 발급은 페이지가 카페24 다운로드 주소(/exec/front/newcoupon/IssueDownload)로 한다.
//     발급이 끝나면 페이지가 /first/issued 로 알린다. 그 전에는 다시 눌러도 같은 쿠폰을 다시 받는다 (다시 뽑지 않는다).
//  2회차 — 카카오톡 공유를 하면 1번 더. 적립금 3,000원을 서버가 지급한다 (사유 '12월프로모션 적립금').
//     공유를 실제로 보냈는지는 브라우저에서 알 수 없어, 공유 창을 연 것으로 본다. 공유는 1회차 전에 해도 된다.
//     중복 지급 방지: 회원당 문서 하나(memberId unique) + 지급 전에 먼저 '예약'을 기록하고 카페24를 부른다.
//       동시에 두 번 눌러도 예약은 하나만 잡히고, 카페24 응답이 끊기면 '확인 중'으로 잠가 다시 부르지 않는다.
//       (0428 적립금 이벤트와 같은 카페24 호출, 순서는 추석 AI 사진관과 같다)
//
//  · 구매 이력: 카페24 주문을 백그라운드로 훑어 구매 회원 목록(winterDrawBuyers)을 만들어 두고 본다.
//    회원마다 주문을 조회하면(카페24는 90일씩만 조회됨) 사람이 몰릴 때 API 한도에 걸리고 다른 기능까지 느려지기 때문.
//    처음 배포하면 WINTER_DRAW_BUYER_SINCE(기본 2019-01-01)부터 훑고, 그 뒤 1시간마다 최근 며칠만 다시 본다.
//    목록이 다 만들어지기 전에는 '구매 이력 없음'으로 보고 넘어간다 (진행 상황: GET /api/winter-draw/health).
//  · 커버·비즈 상품: 쇼핑몰 분류 커버(530·560)·비즈(충전재)(531)·커버&비즈(228)의 상품 번호를 6시간마다 받아 둔다.
//    이너 & 비즈 패키지·365 케어 서비스는 넣지 않는다 (2026-12-01 결정).
//  · 최근 본 상품은 브라우저 쿠키(recent_plist)라 페이지가 상품번호를 보낸다. 가격은 서버가 다시 조회한다.
//  · 엑셀의 '최근 본 상품 없음(중립) 3,000원 쿠폰(6086913009200001387)'은 랜덤 발급으로 바뀌어 쓰지 않는다.
//  · 테스트 계정(testid)은 1회차를 누를 때마다 다시 해 볼 수 있다 — 흐름 확인용. 적립금은 테스트 계정도 한 번만.
//  · memberId 는 브라우저가 보내는 값이다 (다른 이벤트와 같다).
//
//  라우트는 server.js 에서 mount(app, deps) 로 붙인다. 경로는 /api/winter-draw/*
// ================================================================
'use strict';

const crypto = require('crypto');
const axios = require('axios');

const COLLECTION = 'winterDrawEvent';      // 회원당 한 문서 (memberId unique)
const BUYERS = 'winterDrawBuyers';         // 구매 이력 회원 { _id: memberId }
const META = 'winterDrawMeta';             // 구매 회원 목록을 어디까지 훑었는지

// ── 1회차 쿠폰 (뽑기 이벤트 쿠폰리스트_261130.xlsx) ──
const COUPONS = {
  t2000:  { couponNo: '6086912979700001382', name: '[D-2] 20,000원 이상 구매 시 2,000원 추가 할인 쿠폰' },
  t5000:  { couponNo: '6086912983500001383', name: '[D-2] 70,000원 이상 구매 시 5,000원 추가 할인 쿠폰' },
  t10000: { couponNo: '6086912997200001384', name: '[D-2] 150,000원 이상 구매 시 10,000원 추가 할인 쿠폰' },
  t12000: { couponNo: '6086913000400001385', name: '[D-2] 200,000원 이상 구매 시 12,000원 추가 할인 쿠폰' },
  t25000: { couponNo: '6086913004400001386', name: '[D-2] 400,000원 이상 구매 시 25,000원 추가 할인 쿠폰' },
  care:   { couponNo: '6086913031100001388', name: '[D-2] 커버/리필 비즈 30% 할인 쿠폰' },
};
// 최근 본 상품 판매가 구간 (min 이상) — 높은 것부터
const PRICE_TIERS = [
  { min: 400000, key: 't25000' },   // 40만원 이상
  { min: 250000, key: 't12000' },   // 25만 ~ 40만원
  { min: 150000, key: 't10000' },   // 15만 ~ 25만원
  { min: 50000,  key: 't5000' },    // 5만 ~ 15만원
  { min: 0,      key: 't2000' },    // 5만원 아래
];
const RANDOM_KEYS = ['t2000', 't5000', 't10000', 't12000', 't25000'];
const CARE_CATEGORIES = [530, 560, 531, 228];   // 케어 > 커버 · 커버 · 비즈(충전재) · 커버 & 비즈(충전재)

// ── 2회차 적립금 ──
const MAX_POINT = 100000;                       // 설정 오타(0 하나 더)로 큰돈이 나가지 않게
const POINT = Math.min(Math.max(Number(process.env.WINTER_DRAW_POINT) || 3000, 0), MAX_POINT);
// 카페24 적립금 내역에 보이는 이름 — 이벤트가 끝난 뒤 이 이름으로 골라 정리한다 (2026-12-01 사용자 지정)
const POINT_REASON = '12월프로모션 적립금';

const TEST_IDS = (process.env.WINTER_DRAW_TEST_IDS || 'testid')
  .split(',').map(s => s.trim().toLowerCase()).filter(Boolean);
const FRONT_APP_KEY = process.env.WINTER_DRAW_FRONT_KEY || 'R4as6neTNyXXjVfpfUj9lE';   // 페이지에도 들어 있는 공개 앱 키
const BUYER_SINCE = /^\d{4}-\d{2}-\d{2}$/.test(process.env.WINTER_DRAW_BUYER_SINCE || '')
  ? process.env.WINTER_DRAW_BUYER_SINCE : '2019-01-01';
const CHUNK_DAYS = 15;            // 주문 조회 한 구간 — 카페24 offset 한도(1.5만 건) 안에 들도록 짧게
const PACE_MS = 1000;             // 주문 조회 사이 쉬는 시간 — 같은 토큰을 쓰는 다른 기능(챗봇 등) 몫을 남긴다
const RESCAN_MS = 60 * 60 * 1000; // 구매 회원 목록 새로 보기
const CARE_REFRESH_MS = 6 * 60 * 60 * 1000;

const sleep = ms => new Promise(r => setTimeout(r, ms));

// Cafe24 아이디는 영문 소문자·숫자라 소문자로 맞춘다 — 대소문자만 바꿔 기회를 늘리지 못하게.
function normId(v) {
  if (v == null) return null;
  const s = String(v).trim().toLowerCase();
  return s && s !== 'null' && s !== 'undefined' && s !== 'guest' && !s.startsWith('guest_') ? s : null;
}

// 쓰기 요청을 받을 오리진 — 몰 도메인 + Cafe24 스킨 미리보기. `*` 는 서브도메인 한 칸.
const ALLOWED_ORIGINS = (process.env.WINTER_DRAW_ALLOWED_ORIGINS || [
  'https://yogibo.kr',
  'https://www.yogibo.kr',
  'https://m.yogibo.kr',
  'https://yogibo.cafe24.com',
  'https://*.yogibo.cafe24.com',
  'http://yogibo.cafe24.com',
  'http://*.yogibo.cafe24.com',
].join(',')).split(',').map(s => s.trim()).filter(Boolean);

function originAllowed(origin) {
  if (!origin) return true;                    // 서버 간 호출·직접 접속
  return ALLOWED_ORIGINS.some(rule => {
    if (rule === origin) return true;
    if (!rule.includes('*')) return false;
    const re = new RegExp('^' + rule.split('*').map(s =>
      s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&')).join('[^.]+') + '$');
    return re.test(origin);
  });
}

// 한국 날짜 'YYYY-MM-DD'
function kstDay(d) { return new Date(d.getTime() + 9 * 3600 * 1000).toISOString().slice(0, 10); }
function addDays(day, n) {
  const t = Date.UTC(+day.slice(0, 4), +day.slice(5, 7) - 1, +day.slice(8, 10)) + n * 86400000;
  return new Date(t).toISOString().slice(0, 10);
}

// 2차 예약이 API 를 부르기 전 단계(reserved)에서 2분 넘게 멈췄으면 되돌려도 된다 — 서버가 그 사이 죽은 경우.
// calling 에서 멈춘 것은 Cafe24 가 지급했을 수 있으므로 자동으로 풀지 않는다.
function staleReserve(s) {
  return !!s && s.settled === false && s.phase === 'reserved' &&
    Date.now() - new Date(s.reservedAt || 0).getTime() > 2 * 60 * 1000;
}

// 페이지에 돌려주는 진행 상태
function view(doc) {
  const f = doc && doc.first;
  const s = doc && doc.second && !staleReserve(doc.second) ? doc.second : null;
  return {
    test: !!(doc && doc.test),
    first: f ? { key: f.key, couponNo: (COUPONS[f.key] || {}).couponNo || f.couponNo, reason: f.reason, issued: !!f.issuedAt } : null,
    shared: !!(doc && doc.shared),
    second: s ? (s.settled === true ? { done: true, amount: s.amount } : { pending: true }) : null,
  };
}

function mount(app, deps) {
  const { getDb, apiRequest, mallId } = deps;
  const col = () => getDb().collection(COLLECTION);
  const buyersCol = () => getDb().collection(BUYERS);
  const metaCol = () => getDb().collection(META);

  const allowRead = (req, res, next) => {
    const origin = req.headers.origin;
    if (origin) { res.setHeader('Access-Control-Allow-Origin', origin); res.setHeader('Vary', 'Origin'); }
    res.set('Cache-Control', 'no-store');      // 회원마다 답이 다르다
    next();
  };
  const allowWrite = (req, res, next) => {
    const origin = req.headers.origin;
    if (!originAllowed(origin)) {
      console.warn('[윈터뽑기] 차단된 오리진:', origin);
      return res.status(403).json({ ok: false, message: '허용되지 않은 요청입니다.' });
    }
    if (origin) { res.setHeader('Access-Control-Allow-Origin', origin); res.setHeader('Vary', 'Origin'); }
    res.set('Cache-Control', 'no-store');
    next();
  };

  // 한도(429)·일시 오류는 잠깐 쉬었다 다시
  async function withRetry(fn) {
    for (let i = 0; ; i++) {
      try { return await fn(); } catch (e) {
        const st = e && e.response && e.response.status;
        if (i < 5 && (st === 429 || !st || st >= 500)) { await sleep(5000 * (i + 1)); continue; }
        throw e;
      }
    }
  }

  // ── 커버·비즈 상품 번호 (프론트 API — 공개 상품 목록) ──
  let careSet = new Set();
  let careLoadedAt = null;
  async function loadCare() {
    const set = new Set();
    for (const cat of CARE_CATEGORIES) {
      for (let offset = 0; offset < 5000; offset += 100) {
        const r = await withRetry(() => axios.get(`https://${mallId}.cafe24api.com/api/v2/products`, {
          params: { category: cat, limit: 100, offset, fields: 'product_no', cafe24_app_key: FRONT_APP_KEY }, timeout: 15000,
        }));
        const list = (r.data && r.data.products) || [];
        list.forEach(p => set.add(Number(p.product_no)));
        if (list.length < 100) break;
        await sleep(1500);
      }
      await sleep(1500);                         // 프론트 API 는 한도가 작다
    }
    if (set.size) { careSet = set; careLoadedAt = new Date(); }
    console.log(`[윈터뽑기] 커버·비즈 상품 ${set.size}개`);
  }
  function careLoop() {
    loadCare().catch(e => console.error('[윈터뽑기] 커버·비즈 상품 목록 오류:', e.message))
      .finally(() => setTimeout(careLoop, careSet.size ? CARE_REFRESH_MS : 10 * 60 * 1000));
  }

  // ── 구매 회원 목록 (관리자 주문 API 를 구간별로 훑는다) ──
  let scanning = false;
  let buyerReady = false;
  async function scanRange(from, to) {
    let offset = 0;
    let found = 0;
    for (;;) {
      const d = await withRetry(() => apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/orders`, {},
        { shop_no: 1, start_date: from, end_date: to, limit: 100, offset }, { timeout: 30000 }));
      const orders = (d && d.orders) || [];
      const ids = new Set();
      for (const o of orders) {
        if (o.paid === 'F' || o.canceled === 'T') continue;   // 결제 안 된 주문·취소 주문은 빼고
        const id = normId(o.member_id);
        if (id) ids.add(id);
      }
      if (ids.size) {
        await buyersCol().bulkWrite([...ids].map(id => ({
          updateOne: { filter: { _id: id }, update: { $setOnInsert: { at: new Date() } }, upsert: true },
        })), { ordered: false });
        found += ids.size;
      }
      if (orders.length < 100) break;
      offset += 100;
      if (offset >= 15000) { console.warn(`[윈터뽑기] ${from}~${to} 주문이 1.5만 건을 넘어 뒤쪽이 잘렸어요`); break; }
      await sleep(PACE_MS);
    }
    return found;
  }
  async function scanPass() {
    if (scanning) return;
    scanning = true;
    const started = Date.now();
    try {
      const meta = (await metaCol().findOne({ _id: 'buyerScan' })) || {};
      const today = kstDay(new Date());
      // 지난번에 본 날의 이틀 전부터 — 늦게 결제된 주문까지 잡는다. 시작일이 바뀌면 처음부터.
      let from = meta.since === BUYER_SINCE && meta.through ? addDays(meta.through, -2) : BUYER_SINCE;
      if (from < BUYER_SINCE) from = BUYER_SINCE;
      let n = 0;
      while (from <= today) {
        const to = addDays(from, CHUNK_DAYS - 1) < today ? addDays(from, CHUNK_DAYS - 1) : today;
        try {
          await scanRange(from, to);
        } catch (e) {
          const st = e && e.response && e.response.status;
          if (!(st >= 400 && st < 500 && st !== 429)) throw e;   // 일시 오류는 이번 회차를 멈추고 다음에 이어서
          console.warn(`[윈터뽑기] ${from}~${to} 주문 조회 건너뜀 (${st})`);   // 조회가 안 되는 오래된 기간 등
        }
        await metaCol().updateOne({ _id: 'buyerScan' },
          { $set: { since: BUYER_SINCE, through: to, updatedAt: new Date() } }, { upsert: true });
        if (++n % 12 === 0) console.log(`[윈터뽑기] 구매 회원 목록 ${to} 까지 확인`);
        from = addDays(to, 1);
        await sleep(PACE_MS);
      }
      buyerReady = true;
      console.log(`[윈터뽑기] 구매 회원 목록 완료 · ${await buyersCol().estimatedDocumentCount()}명 · ${Math.round((Date.now() - started) / 1000)}초`);
    } catch (e) {
      console.error('[윈터뽑기] 구매 회원 목록 오류 — 다음에 이어서:', e.message);
    } finally {
      scanning = false;
    }
  }
  function scanLoop() {
    scanPass().finally(() => setTimeout(scanLoop, buyerReady ? RESCAN_MS : 10 * 60 * 1000));
  }
  // true = 구매 회원, false = 아님, null = 목록을 아직 만드는 중이라 모름
  async function buyerState(memberId) {
    if (await buyersCol().findOne({ _id: memberId }, { projection: { _id: 1 } })) return true;
    if (!buyerReady) {
      const meta = await metaCol().findOne({ _id: 'buyerScan' });
      buyerReady = !!(meta && meta.since === BUYER_SINCE && meta.through >= addDays(kstDay(new Date()), -3));
    }
    return buyerReady ? false : null;
  }

  // 상품 판매가 조회. 없거나 지워진 상품이면 null — 그 앞에 본 상품으로 넘어간다.
  async function priceOf(productNo) {
    try {
      const d = await apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/products/${productNo}`, {},
        { shop_no: 1, fields: 'product_no,product_name,price' }, { timeout: 10000 });
      const p = d && d.product;
      const price = p ? Number(p.price) : NaN;
      return Number.isFinite(price) ? { productNo: Number(productNo), productName: p.product_name || '', price: Math.round(price) } : null;
    } catch (e) {
      return null;
    }
  }

  // 1회차 쿠폰 정하기
  async function decide(memberId, productNos) {
    const buyer = await buyerState(memberId);
    if (buyer === true) return { key: 'care', reason: 'buyer' };
    let found = null;
    for (const no of productNos) { found = await priceOf(no); if (found) break; }
    const base = { buyer: buyer === null ? 'unknown' : false };
    if (found) {
      if (careSet.has(found.productNo)) return { ...base, key: 'care', reason: 'care', product: found };
      const tier = PRICE_TIERS.find(t => found.price >= t.min);
      return { ...base, key: tier.key, reason: 'price', product: found };
    }
    return { ...base, key: RANDOM_KEYS[crypto.randomInt(0, RANDOM_KEYS.length)], reason: 'random' };
  }

  // ── 진행 상태 ──
  app.get('/api/winter-draw/status', allowRead, async (req, res) => {
    try {
      const memberId = normId(req.query.memberId);
      const doc = memberId ? await col().findOne({ memberId }) : null;
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 상태 조회 오류:', err.message);
      return res.status(500).json({ ok: false });
    }
  });

  // ── 준비 상태 (개인정보 없음) — 배포 후 구매 회원 목록이 다 만들어졌는지 보는 용도 ──
  app.get('/api/winter-draw/health', allowRead, async (req, res) => {
    try {
      const meta = (await metaCol().findOne({ _id: 'buyerScan' })) || {};
      return res.json({
        ok: true,
        buyers: { ready: buyerReady, scanning, since: meta.since || null, through: meta.through || null, count: await buyersCol().estimatedDocumentCount() },
        care: { count: careSet.size, loadedAt: careLoadedAt },
        point: POINT,
      });
    } catch (err) {
      return res.status(500).json({ ok: false });
    }
  });

  // ── 1회차: 쿠폰 정하기 ── productNos 는 최근 본 순서(가장 최근이 앞)
  app.post('/api/winter-draw/first', allowWrite, async (req, res) => {
    const body = req.body || {};
    const memberId = normId(body.memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 참여할 수 있어요.' });
    try {
      const test = TEST_IDS.includes(memberId);
      // 테스트 계정은 1회차부터 다시 — 단 적립금 기록(second)은 남겨 테스트 계정도 적립금은 한 번만 받는다
      if (test) await col().updateOne({ memberId }, { $unset: { first: '', shared: '' } });

      const had = await col().findOne({ memberId });
      if (had && had.first) return res.json({ ok: true, already: true, ...view(had) });   // 같은 쿠폰 다시 받기

      const nos = [].concat(body.productNos || []).map(String).filter(s => /^\d{1,9}$/.test(s)).slice(0, 5);
      const d = await decide(memberId, nos);
      const first = { key: d.key, couponNo: COUPONS[d.key].couponNo, reason: d.reason, at: new Date() };
      if (d.product) first.product = d.product;
      if (d.buyer === 'unknown') first.buyerUnknown = true;

      try {
        // 공유를 먼저 해서 문서가 이미 있을 수 있다. first 가 없을 때만 넣는다 (unique 가 동시 클릭을 막는다)
        await col().updateOne({ memberId, first: { $exists: false } },
          { $set: { first, test }, $setOnInsert: { memberId, createdAt: new Date() } }, { upsert: true });
      } catch (e) {
        if (e.code !== 11000) throw e;
      }
      const doc = await col().findOne({ memberId });
      console.log(`[윈터뽑기] 1회차: ${memberId} → ${doc.first.key} (${doc.first.reason}${d.product ? ' · ' + d.product.productNo + ' ' + d.product.price + '원' : ''})`);
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 1회차 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // ── 1회차: 쿠폰이 쿠폰함에 들어갔다고 페이지가 알림 ──
  app.post('/api/winter-draw/first/issued', allowWrite, async (req, res) => {
    const body = req.body || {};
    const memberId = normId(body.memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true });
    try {
      await col().updateOne({ memberId, first: { $exists: true }, 'first.issuedAt': { $exists: false } },
        { $set: { 'first.issuedAt': new Date(), 'first.issueMsg': String(body.msg || '').slice(0, 120) } });
      const doc = await col().findOne({ memberId });
      if (!doc || !doc.first) return res.status(400).json({ ok: false, message: '먼저 뽑기를 해주세요.' });
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 발급 기록 오류:', err.message);
      return res.status(500).json({ ok: false });
    }
  });

  // ── 카카오톡 공유 → 2회차 기회 (최초 1번만) ──
  app.post('/api/winter-draw/share', allowWrite, async (req, res) => {
    const memberId = normId((req.body || {}).memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 참여할 수 있어요.' });
    try {
      try {
        await col().updateOne({ memberId, shared: { $exists: false } },
          { $set: { shared: { at: new Date() } }, $setOnInsert: { memberId, createdAt: new Date() } }, { upsert: true });
      } catch (e) {
        if (e.code !== 11000) throw e;               // 이미 공유한 회원 — 그대로 둔다
      }
      return res.json({ ok: true, ...view(await col().findOne({ memberId })) });
    } catch (err) {
      console.error('[윈터뽑기] 공유 기록 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // ── 2회차: 적립금 지급 ──
  // 예약 → 카페24 호출 → 확정. 동시에 두 번 눌러도 예약은 하나만 잡힌다.
  app.post('/api/winter-draw/second', allowWrite, async (req, res) => {
    const memberId = normId((req.body || {}).memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 참여할 수 있어요.' });
    if (!POINT) return res.json({ ok: false, message: '적립금 이벤트를 준비하고 있어요.' });

    const PENDING_MSG = '적립 결과를 확인하고 있어요. 잠시 후 마이페이지에서 확인해주세요.';
    const answer = s => s.settled === true
      ? res.status(400).json({ ok: false, alreadyDone: true, amount: s.amount, message: '이미 적립금을 받으셨어요.' })
      : res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });

    try {
      let doc = await col().findOne({ memberId });
      if (!doc || !doc.first || !doc.first.issuedAt) return res.status(400).json({ ok: false, message: '먼저 1회 뽑기를 해주세요.' });
      if (!doc.shared) return res.status(400).json({ ok: false, needShare: true, message: '카카오톡으로 공유하면 한 번 더 뽑을 수 있어요.' });
      if (doc.second) {
        if (!staleReserve(doc.second)) return answer(doc.second);
        await col().updateOne({ _id: doc._id, 'second.phase': 'reserved' }, { $unset: { second: '' } });
      }

      const amount = POINT;
      const r = await col().updateOne({ _id: doc._id, second: { $exists: false } },
        { $set: { second: { amount, settled: false, phase: 'reserved', reservedAt: new Date() } } });
      if (!r.modifiedCount) {                       // 다른 요청이 먼저 잡았다
        doc = await col().findOne({ _id: doc._id });
        return answer(doc.second);
      }

      await col().updateOne({ _id: doc._id }, { $set: { 'second.phase': 'calling', 'second.apiStartedAt': new Date() } });
      try {
        await apiRequest('POST', `https://${mallId}.cafe24api.com/api/v2/admin/points`, {
          shop_no: 1,
          request: { member_id: memberId, order_id: null, amount, type: 'increase', reason: POINT_REASON },
        }, {}, { timeout: 20000 });
      } catch (apiErr) {
        const st = apiErr && apiErr.response && apiErr.response.status;
        if (st >= 400 && st < 500) {
          // 카페24가 명시적으로 거절(요청 한도 429 포함) — 지급 안 됨이 확실하니 예약을 되돌린다 (다시 누를 수 있다)
          await col().updateOne({ _id: doc._id }, { $unset: { second: '' } });
          console.error('[윈터뽑기] 적립금 거절:', memberId, st, JSON.stringify((apiErr.response && apiErr.response.data) || {}));
          return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
        }
        // 응답 없음·5xx·타임아웃 — 지급됐는지 알 수 없다. 잠가 두고 정산 대상으로 표시한다.
        await col().updateOne({ _id: doc._id },
          { $set: { 'second.settled': 'unknown', 'second.lastError': String((apiErr && apiErr.message) || apiErr), 'second.failedAt': new Date() } });
        console.error('[윈터뽑기] ★ 적립금 결과 불명 — 정산 필요:', memberId, amount);
        return res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });
      }

      // 확정. 여기서 실패해도 지급은 이미 됐으므로 예약을 지우지 않는다.
      try {
        await col().updateOne({ _id: doc._id }, { $set: { 'second.settled': true, 'second.phase': 'settled', 'second.settledAt': new Date() } });
      } catch (dbErr) {
        console.error('[윈터뽑기] ★ 지급 후 확정 실패 — 정산 필요:', memberId, amount, dbErr.message);
        return res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });
      }
      console.log(`[윈터뽑기] 2회차: ${memberId} 적립금 ${amount}원 지급`);
      return res.json({ ok: true, amount, message: `적립금 ${amount.toLocaleString('ko-KR')}원이 지급되었어요!` });
    } catch (err) {
      console.error('[윈터뽑기] 2회차 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // 서버가 뜬 뒤 조금 있다가 목록 만들기 시작 — 시작 직후 다른 초기화와 겹치지 않게
  setTimeout(careLoop, 15 * 1000);
  setTimeout(scanLoop, 30 * 1000);

  console.log(`✅ [윈터뽑기] 라우트 등록 완료 · 2회차 적립금 ${POINT}원 · 구매 회원 목록 ${BUYER_SINCE}~`);
}

module.exports = { mount, COLLECTION, BUYERS };

// 테스트용 내부 진입점 (라우트에는 쓰지 않는다)
module.exports.__internals = { normId, originAllowed, view, kstDay, addDays, COUPONS, PRICE_TIERS, RANDOM_KEYS, CARE_CATEGORIES };
