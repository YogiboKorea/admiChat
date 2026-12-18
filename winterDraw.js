// ================================================================
// 「윈터페스타 쇼핑지원금 뽑기」 이벤트 모듈  (2026.12.04 ~ 12.27)
//   페이지: 카페24 윈터페스타 index.html (뽑기 섹션)  ·  시안: public/yogibo/12.html + recentCoupon.js
//
//  1회차 — 로그인 회원당 1번. 어떤 쿠폰인지는 서버가 정한다 (위에서부터 먼저 맞는 것 하나 · 2026-12-02 엑셀 개정판):
//     ① 최근 3개월 안에 빈백(소파)·바디필로우를 산 회원  → 커버/리필 비즈 30% 쿠폰
//     ② 가장 최근 본 상품이 커버·비즈(충전재)            → 커버/리필 비즈 30% 쿠폰
//     ③ 가장 최근 본 상품의 판매가 구간                  → 2천 / 5천 / 1만 / 1.2만 / 2.5만원 쿠폰
//     ④ 위 어디에도 해당 없음 (최근 본 상품 없음·조회 안 됨) → 중립 쿠폰 (5만원 이상 구매 시 3,000원)
//     쿠폰 발급은 페이지가 카페24 다운로드 주소(/exec/front/newcoupon/IssueDownload)로 한다.
//     발급이 끝나면 페이지가 /first/issued 로 알린다. 그 전에는 다시 눌러도 같은 쿠폰을 다시 받는다 (다시 뽑지 않는다).
//  2회차 — 카카오톡 공유를 하면 1번 더. 적립금 3,000원을 서버가 지급한다 (사유 '12월프로모션 적립금').
//     공유를 실제로 보냈는지는 브라우저에서 알 수 없어, 공유 창을 연 것으로 본다. 공유는 1회차 전에 해도 된다.
//     중복 지급 방지: 회원당 문서 하나(memberId unique) + 지급 전에 먼저 '예약'을 기록하고 카페24를 부른다.
//       동시에 두 번 눌러도 예약은 하나만 잡히고, 카페24 응답이 끊기면 '확인 중'으로 잠가 다시 부르지 않는다.
//       (0428 적립금 이벤트와 같은 카페24 호출, 순서는 추석 AI 사진관과 같다)
//
//  · 구매 이력: 카페24 주문(최근 3개월)을 백그라운드로 훑어 빈백·바디필로우를 산 회원과 마지막 주문일을
//    winterDrawSofaBuyers 에 둔다. 회원마다 주문을 조회하면 사람이 몰릴 때 API 한도에 걸리고 다른 기능까지 느려지기 때문.
//    빈백·바디필로우인지는 주문 상품 이름으로 본다(isSofaOrPillow) — 반값딜·예비맘·협력사·리퍼·세트 상품은
//    쇼핑몰의 소파·바디필로우 분류에 들어 있지 않아서. 결제 안 된 주문·취소·반품된 상품은 뺀다.
//    처음 배포하면 3개월 전부터 훑고, 그 뒤 1시간마다 최근 7일을 다시 본다 (입금이 늦은 주문까지).
//    목록이 다 만들어지기 전에는 '구매 이력 없음'으로 보고 넘어간다 (진행 상황: GET /api/winter-draw/health).
//    예전(12-01) 전체 구매 회원 목록 winterDrawBuyers 는 더 쓰지 않는다 (DB 에서 지워도 됨).
//  · 커버·비즈 상품: 쇼핑몰 분류 커버(530·560)·비즈(충전재)(531)·커버&비즈(228)의 상품 번호를 6시간마다 받아 둔다.
//    이너 & 비즈 패키지·365 케어 서비스는 넣지 않는다 (2026-12-01 결정).
//  · 최근 본 상품은 브라우저 쿠키(recent_plist)라 페이지가 상품번호를 보낸다. 가격은 서버가 다시 조회한다.
//  · 판매가가 0원이거나 지워진 상품은 '조회 안 됨'으로 보고 그 앞에 본 상품으로 넘어간다.
//  · 테스트 계정(testid)은 1회차를 누를 때마다 다시 해 볼 수 있다 — 흐름 확인용. 적립금은 테스트 계정도 한 번만.
//  · memberId 는 브라우저가 보내는 값이다 (다른 이벤트와 같다).
//
//  라우트는 server.js 에서 mount(app, deps) 로 붙인다. 경로는 /api/winter-draw/*
// ================================================================
'use strict';

const axios = require('axios');

const COLLECTION = 'winterDrawEvent';      // 회원당 한 문서 (memberId unique)
const BUYERS = 'winterDrawSofaBuyers';     // 최근 빈백·바디필로우 구매 회원 { _id: memberId, last: 'YYYY-MM-DD', product }
const META = 'winterDrawMeta';             // 구매 회원 목록을 어디까지 훑었는지
const SCAN_META = 'sofaBuyerScan';         // META 안의 문서 _id (12-01 전체 구매 목록은 'buyerScan' — 안 씀)

// ── 1회차 쿠폰 (뽑기 이벤트 쿠폰리스트_261130.xlsx) ──
const COUPONS = {
  t2000:  { couponNo: '6086912979700001382', name: '[D-2] 20,000원 이상 구매 시 2,000원 추가 할인 쿠폰' },
  t5000:  { couponNo: '6086912983500001383', name: '[D-2] 70,000원 이상 구매 시 5,000원 추가 할인 쿠폰' },
  t10000: { couponNo: '6086912997200001384', name: '[D-2] 150,000원 이상 구매 시 10,000원 추가 할인 쿠폰' },
  t12000: { couponNo: '6086913000400001385', name: '[D-2] 200,000원 이상 구매 시 12,000원 추가 할인 쿠폰' },
  t25000: { couponNo: '6086913004400001386', name: '[D-2] 400,000원 이상 구매 시 25,000원 추가 할인 쿠폰' },
  care:   { couponNo: '6086913031100001388', name: '[D-2] 커버/리필 비즈 30% 할인 쿠폰' },
  neutral: { couponNo: '6086938096500001391', name: '[D-2] 50,000원 이상 구매 시 3,000원 추가 할인 쿠폰' },   // 12-10 전까지 해당 없음 쿠폰 — 이제 안 줌(이미 받은 기록 보기용)
};
// 최근 본 상품 판매가 구간 (min 이상) — 높은 것부터
// 해당 없음(최근 본 상품 없음·조회 안 됨) — 12-10 사용자 요청: 중립 3천원(neutral) 대신 7만원 이상 5천원 쿠폰
const NONE_KEY = 't5000';
const PRICE_TIERS = [
  { min: 400000, key: 't25000' },   // 40만원 이상
  { min: 250000, key: 't12000' },   // 25만 ~ 40만원
  { min: 150000, key: 't10000' },   // 15만 ~ 25만원
  { min: 50000,  key: 't5000' },    // 5만 ~ 15만원
  { min: 0,      key: 't2000' },    // 5만원 아래
];
const SHIP_COUPON_NO = '6086912904100001381';   // BENEFIT 02 무료배송 쿠폰 (페이지의 shipCouponNo 와 같은 번호)
const CARE_CATEGORIES = [530, 560, 531, 228];   // 케어 > 커버 · 커버 · 비즈(충전재) · 커버 & 비즈(충전재)

// ── 1회차 ①: 최근 3개월 빈백(소파)·바디필로우 구매 ──
const BUY_MONTHS = 3;
const SCAN_RULE = 'sofa-pillow-3m-v1';    // 고르는 규칙을 바꾸면 이 값도 바꾼다 → 목록을 비우고 3개월 전부터 다시 훑는다
// 빈백·바디필로우 모델 — 커버·이너·리필 비즈가 따로 팔리는 모델 (= 30% 쿠폰을 쓸 수 있는 상품)
const SOFA_PILLOW_MODELS = ['맥스', '미디', '미니', '슬림', '라운저', '드롭', '버블', '피라미드', '팟', '프라임', '허기보', '오토만', '서포트'];
const CARE_WORDS = /커버|이너|비즈|케어|리필|충전재|패키지|서비스/;
const NOT_SOFA_WORDS = ['볼', '필로우', '쿠션', '러그', '도기보'];   // 볼 미니·미니 하트 필로우·캔버스 쿠션 미니·도기보 미니 등
// 주문 상품 이름으로 빈백·바디필로우인지 본다. [반값딜]·(프리미엄 비즈) 같은 괄호 안은 떼고 낱말로 비교.
// 2026-12-02 쇼핑몰 상품 529개로 확인: 소파·바디필로우 분류 121개 전부 맞음, 케어 분류 130개 전부 아님.
// 모듀(모듈러 소파)·메이트 인형·롤 닷·지퍼롤·롤 스마일은 넣지 않는다 (소파·바디필로우 분류에 없음).
function isSofaOrPillow(name) {
  const base = String(name || '').replace(/\[[^\]]*\]/g, ' ').replace(/\([^)]*\)/g, ' ');
  if (CARE_WORDS.test(base)) return false;
  const words = base.split(/[\s+\/,&]+/).filter(Boolean);
  if (words.some(w => NOT_SOFA_WORDS.includes(w))) return false;
  if (words.some(w => SOFA_PILLOW_MODELS.includes(w))) return true;     // 롤 맥스·롤 미디·롤 미니도 여기서
  return words.some((w, i) => w === '롤' && words[i + 1] === '메이트');  // 판다 롤 메이트 등
}

// ── 2회차 적립금 ──
const MAX_POINT = 100000;                       // 설정 오타(0 하나 더)로 큰돈이 나가지 않게
const POINT = Math.min(Math.max(Number(process.env.WINTER_DRAW_POINT) || 3000, 0), MAX_POINT);
// 카페24 적립금 내역에 보이는 이름 — 이벤트가 끝난 뒤 이 이름으로 골라 정리한다 (2026-12-01 사용자 지정)
const POINT_REASON = '12월프로모션 적립금';

const TEST_IDS = (process.env.WINTER_DRAW_TEST_IDS || 'testid')
  .split(',').map(s => s.trim().toLowerCase()).filter(Boolean);
const FRONT_APP_KEY = process.env.WINTER_DRAW_FRONT_KEY || 'R4as6neTNyXXjVfpfUj9lE';   // 페이지에도 들어 있는 공개 앱 키
const CHUNK_DAYS = 7;             // 주문 조회 한 구간 — 카페24 offset 한도(1.5만 건) 안에 들도록 짧게
const PACE_MS = 1000;             // 주문 조회 사이 쉬는 시간 — 같은 토큰을 쓰는 다른 기능(챗봇 등) 몫을 남긴다
const RESCAN_MS = 60 * 60 * 1000; // 구매 회원 목록 새로 보기
const RESCAN_BACK_DAYS = 7;       // 새로 볼 때 지난번 끝난 날의 며칠 전부터 — 늦게 입금된 주문까지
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
// n개월 전·후 같은 날 — 그 달에 없는 날(9/31 등)은 그 달 마지막 날
function addMonths(day, n) {
  const y = +day.slice(0, 4), m = +day.slice(5, 7) - 1 + n, d = +day.slice(8, 10);
  const last = new Date(Date.UTC(y, m + 1, 0)).getUTCDate();
  return new Date(Date.UTC(y, m, Math.min(d, last))).toISOString().slice(0, 10);
}
// 이 날짜(포함) 이후 주문이면 '최근 3개월 구매'
function buySince() { return addMonths(kstDay(new Date()), -BUY_MONTHS); }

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

  // ── 최근 빈백·바디필로우 구매 회원 목록 (관리자 주문 API 를 상품까지 받아 구간별로 훑는다) ──
  let scanning = false;
  let buyerReady = false;
  async function scanRange(from, to) {
    let offset = 0;
    let found = 0;
    for (;;) {
      const d = await withRetry(() => apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/orders`, {},
        { shop_no: 1, start_date: from, end_date: to, embed: 'items', limit: 100, offset }, { timeout: 30000 }));
      const orders = (d && d.orders) || [];
      const hits = new Map();                                 // memberId → { last, product } (이 페이지에서 가장 늦은 주문)
      for (const o of orders) {
        if (o.paid === 'F' || o.canceled === 'T') continue;   // 결제 안 된 주문·취소 주문은 빼고
        const id = normId(o.member_id);
        if (!id) continue;
        const item = (o.items || []).find(it =>
          !/^[CR]/.test(String(it.order_status || '')) &&    // 취소(C)·반품(R)된 상품 빼고
          it.gift !== 'T' &&                                  // 사은품 빼고
          isSofaOrPillow(it.product_name || it.product_name_default));
        if (!item) continue;
        const day = /^\d{4}-\d{2}-\d{2}/.test(String(o.order_date || '')) ? String(o.order_date).slice(0, 10) : to;
        const had = hits.get(id);
        if (!had || had.last < day) hits.set(id, { last: day, product: String(item.product_name || item.product_name_default || '').slice(0, 80) });
      }
      if (hits.size) {
        await buyersCol().bulkWrite([...hits].map(([id, h]) => ({
          updateOne: { filter: { _id: id }, update: { $max: { last: h.last }, $set: { product: h.product, at: new Date() } }, upsert: true },
        })), { ordered: false });
        found += hits.size;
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
      const meta = (await metaCol().findOne({ _id: SCAN_META })) || {};
      const today = kstDay(new Date());
      const start = addMonths(today, -BUY_MONTHS);
      if (meta.through && meta.rule !== SCAN_RULE) {           // 고르는 규칙이 바뀌었다 → 목록을 비우고 처음부터
        await buyersCol().deleteMany({});
        await metaCol().deleteOne({ _id: SCAN_META });
        buyerReady = false;
        console.log('[윈터뽑기] 구매 회원 고르는 규칙이 바뀌어 목록을 다시 만듭니다');
      }
      // 지난번에 본 날의 7일 전부터 — 늦게 입금된 주문까지 잡는다. 처음이면 3개월 전부터.
      let from = meta.rule === SCAN_RULE && meta.through ? addDays(meta.through, -RESCAN_BACK_DAYS) : start;
      if (from < start) from = start;
      let n = 0;
      while (from <= today) {
        const to = addDays(from, CHUNK_DAYS - 1) < today ? addDays(from, CHUNK_DAYS - 1) : today;
        // 오류가 나면 이번 회차를 멈추고 다음에 이어서 (구간을 건너뛰고 '다 됐다'고 하지 않는다)
        await scanRange(from, to);
        await metaCol().updateOne({ _id: SCAN_META },
          { $set: { rule: SCAN_RULE, through: to, updatedAt: new Date() } }, { upsert: true });
        if (++n % 4 === 0) console.log(`[윈터뽑기] 빈백·바디필로우 구매 회원 ${to} 까지 확인`);
        from = addDays(to, 1);
        await sleep(PACE_MS);
      }
      buyerReady = true;
      console.log(`[윈터뽑기] 빈백·바디필로우 구매 회원 목록 완료 (${start}~) · ${await buyersCol().estimatedDocumentCount()}명 · ${Math.round((Date.now() - started) / 1000)}초`);
    } catch (e) {
      const st = e && e.response && e.response.status;
      console.error('[윈터뽑기] 구매 회원 목록 오류 — 다음에 이어서:', st || '', e.message,
        st ? JSON.stringify((e.response && e.response.data) || {}).slice(0, 300) : '');
    } finally {
      scanning = false;
    }
  }
  function scanLoop() {
    scanPass().finally(() => setTimeout(scanLoop, buyerReady ? RESCAN_MS : 10 * 60 * 1000));
  }
  // 최근 3개월 안에 빈백·바디필로우를 샀으면 그 기록 { last, product }, 아니면 false, 목록을 아직 만드는 중이면 null
  async function buyerState(memberId) {
    const b = await buyersCol().findOne({ _id: memberId });
    if (b && b.last >= buySince()) return b;
    if (!buyerReady) {
      const meta = await metaCol().findOne({ _id: SCAN_META });
      buyerReady = !!(meta && meta.rule === SCAN_RULE && meta.through >= addDays(kstDay(new Date()), -3));
    }
    return buyerReady ? false : null;
  }

  // 상품 판매가 조회. 없거나 지워졌거나 0원인 상품이면 null — 그 앞에 본 상품으로 넘어간다.
  async function priceOf(productNo) {
    try {
      const d = await apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/products/${productNo}`, {},
        { shop_no: 1, fields: 'product_no,product_name,price' }, { timeout: 10000 });
      const p = d && d.product;
      const price = p ? Number(p.price) : NaN;
      return Number.isFinite(price) && price > 0 ? { productNo: Number(productNo), productName: p.product_name || '', price: Math.round(price) } : null;
    } catch (e) {
      return null;
    }
  }

  // 1회차 쿠폰 정하기
  //   12-18 사용자 요청: 커버/리필 비즈 30%(care) 쿠폰은 뺀다 — 빈백·바디필로우 구매 회원·최근 본 커버·비즈도 판매가 구간대로.
  //   (옛 규칙은 주석으로 남김. 이미 care 를 받은 기록은 그대로 둔다)
  async function decide(memberId, productNos) {
    // const buyer = await buyerState(memberId);
    // if (buyer) return { key: 'care', reason: 'buyer', bought: { last: buyer.last, product: buyer.product || '' } };
    let found = null;
    for (const no of productNos) { found = await priceOf(no); if (found) break; }
    const base = {};
    if (found) {
      // if (careSet.has(found.productNo)) return { ...base, key: 'care', reason: 'care', product: found };
      const tier = PRICE_TIERS.find(t => found.price >= t.min);
      return { ...base, key: tier.key, reason: 'price', product: found };
    }
    return { ...base, key: NONE_KEY, reason: 'none' };    // 최근 본 상품이 없거나 조회가 안 됨 → 5천원 쿠폰 (12-10 전엔 중립 3천원)
  }

  // ── 진행 상태 ──
  app.get('/api/winter-draw/status', allowRead, async (req, res) => {
    try {
      const memberId = normId(req.query.memberId);
      let doc = memberId ? await col().findOne({ memberId }) : null;
      if (doc && doc.first && doc.first.issuedAt && !doc.first.issuedBy) doc = await recheckOld(doc);
      doc = await moveNeutral(doc);
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 상태 조회 오류:', err.message);
      return res.status(500).json({ ok: false });
    }
  });

  // ── 준비 상태 (개인정보 없음) — 배포 후 구매 회원 목록이 다 만들어졌는지 보는 용도 ──
  app.get('/api/winter-draw/health', allowRead, async (req, res) => {
    try {
      const meta = (await metaCol().findOne({ _id: SCAN_META })) || {};
      return res.json({
        ok: true,
        // 최근 3개월 빈백·바디필로우 구매 회원 — since 부터 through 까지 확인함 (count 에는 3개월이 지난 회원도 섞여 있을 수 있음)
        buyers: { ready: buyerReady, scanning, rule: meta.rule || null, since: buySince(), through: meta.through || null, count: await buyersCol().estimatedDocumentCount() },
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

      const had = await moveNeutral(await col().findOne({ memberId }));
      if (had && had.first) {                              // 같은 쿠폰 다시 받기
        // 쿠폰함에는 들어갔는데 기록만 못 했을 수 있다 — 그러면 또 내려받지 않게 여기서 '받음'으로 적는다
        if (!had.first.issuedAt && await couponIssued(had.first, memberId, 1) === true) {
          await markIssued(memberId, '', 'cafe24');
          return res.json({ ok: true, already: true, ...view(await col().findOne({ memberId })) });
        }
        return res.json({ ok: true, already: true, ...view(had) });
      }

      const nos = [].concat(body.productNos || []).map(String).filter(s => /^\d{1,9}$/.test(s)).slice(0, 5);
      const d = await decide(memberId, nos);
      const first = { key: d.key, couponNo: COUPONS[d.key].couponNo, reason: d.reason, at: new Date() };
      if (d.product) first.product = d.product;
      if (d.bought) first.bought = d.bought;              // 최근 빈백·바디필로우 주문일·상품 (확인용)
      if (d.buyer === 'unknown') first.buyerUnknown = true;

      try {
        // 공유를 먼저 해서 문서가 이미 있을 수 있다. first 가 없을 때만 넣는다 (unique 가 동시 클릭을 막는다)
        await col().updateOne({ memberId, first: { $exists: false } },
          { $set: { first, test }, $setOnInsert: { memberId, createdAt: new Date() } }, { upsert: true });
      } catch (e) {
        if (e.code !== 11000) throw e;
      }
      const doc = await col().findOne({ memberId });
      console.log(`[윈터뽑기] 1회차: ${memberId} → ${doc.first.key} (${doc.first.reason}${d.product ? ' · ' + d.product.productNo + ' ' + d.product.price + '원' : ''}${d.bought ? ' · ' + d.bought.last + ' ' + d.bought.product : ''})`);
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 1회차 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // ── 쿠폰이 정말 쿠폰함에 들어갔나 — 카페24 발급내역에서 회원을 찾는다. true / false, 못 물어봤으면 null ──
  // (2026-12-02: 발급 전인 쿠폰인데 페이지가 '받음'으로 적은 일이 있었다)
  async function couponIssued(coupon, memberId, tries = 3) {
    const no = (COUPONS[coupon.key] || {}).couponNo || coupon.couponNo;
    const sinceDay = coupon.at ? kstDay(new Date(coupon.at)) : '';
    for (let i = 0; i < tries; i++) {
      if (i) await sleep(900);
      try {
        // 이 조회는 카페24가 답을 잠깐 기억해 두므로 limit 을 바꿔 가며 새로 묻는다
        const d = await apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/coupons/${no}/issues`, {},
          { shop_no: 1, member_id: memberId, limit: 20 + Math.floor(Math.random() * 80) }, { timeout: 8000 });
        if (!d || !Array.isArray(d.issues)) return null;
        if (d.issues.some(x => normId(x.member_id) === memberId && String(x.issued_date || '').slice(0, 10) >= sinceDay)) return true;
      } catch (e) {
        const code = e && e.response && e.response.status;
        if (code === 404) return false;                // 카페24에 없는 쿠폰
        console.error('[윈터뽑기] 쿠폰 발급 확인 실패:', no, code || '', e.message);
        return null;
      }
    }
    return false;
  }
  function markIssued(memberId, msg, by) {
    return col().updateOne({ memberId, first: { $exists: true }, 'first.issuedAt': { $exists: false } },
      { $set: { 'first.issuedAt': new Date(), 'first.issueMsg': String(msg || '').slice(0, 120), 'first.issuedBy': by } });
  }

  // 12-10 전에 중립 3천원으로 정해졌지만 아직 못 받은 회원 → 5천원 쿠폰으로 옮긴다.
  // 12-18 전에 커버/비즈 30%(care)로 정해졌지만 아직 못 받은 회원 → 1회차 기록을 지워 다시 뽑게 한다(판매가 구간대로 다시 정함).
  //   카페24에 예전 쿠폰이 이미 들어가 있으면 '받음'으로만 적고 그대로 둔다(두 장 주지 않게). 확인이 안 되면 다음에 다시.
  async function moveNeutral(doc) {
    const f = doc && doc.first;
    if (!f || (f.key !== 'neutral' && f.key !== 'care') || f.issuedAt) return doc;
    const got = await couponIssued(f, doc.memberId, 1);
    if (got === null) return doc;
    if (got) await markIssued(doc.memberId, '', 'cafe24');
    else if (f.key === 'care') {
      await col().updateOne({ memberId: doc.memberId, 'first.key': 'care', 'first.issuedAt': { $exists: false } },
        { $set: { droppedCare: { ...f, droppedAt: new Date() } }, $unset: { first: '' } });
      console.log(`[윈터뽑기] 커버 30% 못 받은 기록 → 다시 뽑기로: ${doc.memberId}`);
    } else {
      await col().updateOne({ memberId: doc.memberId, 'first.key': 'neutral', 'first.issuedAt': { $exists: false } },
        { $set: { 'first.key': NONE_KEY, 'first.couponNo': COUPONS[NONE_KEY].couponNo, 'first.movedFrom': 'neutral', 'first.movedAt': new Date() } });
      console.log(`[윈터뽑기] 중립 → 5천원 쿠폰으로 옮김: ${doc.memberId}`);
    }
    return col().findOne({ memberId: doc.memberId });
  }

  // 확인 없이 '받음'으로 적힌 예전 기록(issuedBy 없음) — 카페24에 정말 없으면 '받음'을 지워 다시 받을 수 있게 한다
  async function recheckOld(doc) {
    const got = await couponIssued(doc.first, doc.memberId, 1);
    if (got === null) return doc;
    const old = { memberId: doc.memberId, 'first.issuedAt': { $exists: true }, 'first.issuedBy': { $exists: false } };
    await col().updateOne(old, got ? { $set: { 'first.issuedBy': 'cafe24' } }
      : { $set: { 'first.failMsg': doc.first.issueMsg || '', 'first.failAt': new Date() }, $unset: { 'first.issuedAt': '', 'first.issueMsg': '' } });
    return col().findOne({ memberId: doc.memberId });
  }

  // ── 1회차: 쿠폰이 쿠폰함에 들어갔다고 페이지가 알림 ──
  // sure = 카페24가 '발급되었습니다'처럼 분명히 답함. 아니면 발급내역에 있을 때만 '받음'으로 적는다
  app.post('/api/winter-draw/first/issued', allowWrite, async (req, res) => {
    const body = req.body || {};
    const memberId = normId(body.memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true });
    try {
      let doc = await col().findOne({ memberId });
      if (!doc || !doc.first) return res.status(400).json({ ok: false, message: '먼저 뽑기를 해주세요.' });
      if (!doc.first.issuedAt) {
        const got = body.sure === true ? true : await couponIssued(doc.first, memberId);
        if (got !== true) {
          await col().updateOne({ memberId, 'first.issuedAt': { $exists: false } },      // 왜 못 받았는지 — 관리 화면에서 본다
            { $set: { 'first.failMsg': String(body.msg || '').slice(0, 200), 'first.failAt': new Date() } });
          console.log(`[윈터뽑기] 쿠폰 미발급: ${memberId} ${doc.first.key} (${got === false ? '발급내역에 없음' : '확인 못 함'}) 카페24 답: ${String(body.msg || '').slice(0, 120) || '-'}`);
          return res.json({ ok: false, notIssued: got === false, unknown: got === null, ...view(doc) });
        }
        await markIssued(memberId, body.msg, body.sure === true ? 'page' : 'cafe24');
        doc = await col().findOne({ memberId });
      }
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[윈터뽑기] 발급 기록 오류:', err.message);
      return res.status(500).json({ ok: false });
    }
  });

  // ── BENEFIT 02 무료배송 쿠폰: 카페24 답이 분명하지 않을 때 쿠폰함에 들어갔는지 확인 (기록은 남기지 않음) ──
  app.post('/api/winter-draw/ship/issued', allowWrite, async (req, res) => {
    const memberId = normId((req.body || {}).memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true });
    return res.json({ ok: true, issued: await couponIssued({ couponNo: SHIP_COUPON_NO }, memberId) });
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

  // ── 관리 화면 (/winter-admin.html) ── 파일이 빠져 있어도 이벤트는 그대로 돌게 따로 감싼다
  try {
    require('./winterDrawAdmin').mountAdmin(app, { col, apiRequest, mallId, COUPONS, TEST_IDS, withRetry, kstDay, normId });
  } catch (e) {
    console.error('[윈터뽑기] 관리 화면을 열지 못했어요 (이벤트는 정상):', e.message);
  }

  // 서버가 뜬 뒤 조금 있다가 목록 만들기 시작 — 시작 직후 다른 초기화와 겹치지 않게
  // 12-18 커버 30% 쿠폰을 빼서 커버·비즈 상품 목록과 빈백·바디필로우 구매 회원 목록은 더 쓰지 않는다 (카페24 호출을 아끼려고 멈춤)
  // setTimeout(careLoop, 15 * 1000);
  // setTimeout(scanLoop, 30 * 1000);

  console.log(`✅ [윈터뽑기] 라우트 등록 완료 · 2회차 적립금 ${POINT}원 · 빈백·바디필로우 구매 ${BUY_MONTHS}개월 (${buySince()}~)`);
}

module.exports = { mount, COLLECTION, BUYERS };

// 테스트용 내부 진입점 (라우트에는 쓰지 않는다)
module.exports.__internals = { normId, originAllowed, view, kstDay, addDays, addMonths, isSofaOrPillow, COUPONS, PRICE_TIERS, CARE_CATEGORIES, SCAN_RULE };
