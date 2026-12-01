// ================================================================
// 「최근 본 상품 쿠폰」 이벤트 모듈  (2026.11)
//
//  1차 — 로그인 회원당 1번. 최근 본 상품의 판매가에 맞춰 다운로드 쿠폰 하나를 받는다.
//        가격 구간과 쿠폰번호는 페이지(public/yogibo/12.html 의 COUPONS)가 정한다.
//        서버는 상품 판매가를 카페24에서 조회해 돌려주고, 1차 기회를 썼다고 기록한다.
//        최근 본 상품이 없으면(조회되는 상품이 없어도) 페이지가 미리 뽑아 보낸 랜덤 쿠폰 구간(randomMin)을 기록한다 (2026-11-24 결정).
//        쿠폰 발급은 카페24 다운로드 주소(/exec/front/newcoupon/IssueDownload)가 한다.
//  2차 — 카카오톡 공유를 하면 1번 더. 랜덤 적립금을 서버가 지급한다.
//        공유를 실제로 보냈는지는 브라우저에서 알 수 없어, 공유 창을 연 것으로 본다.
//
//  · 적립금 구성: RECENT_COUPON_POINTS=1000:60,3000:30,5000:10 (금액:비율). 없으면 2차는 열리지 않는다.
//  · 최근 본 상품은 브라우저 쿠키(recent_plist)라 페이지가 상품번호를 보낸다. 가격은 서버가 다시 조회한다.
//  · 테스트 계정(testid)은 1차를 누를 때마다 처음부터 다시 — 흐름 확인용.
//  · memberId 는 브라우저가 보내는 값이다 (다른 이벤트와 같다).
//
//  라우트는 server.js 에서 mount(app, deps) 로 붙인다. 경로는 /api/recent-coupon/*
// ================================================================
'use strict';

const crypto = require('crypto');

const COLLECTION = 'recentCouponEvent';
const DEFAULT_MIN_PRICE = 50000;
const MAX_POINT = 100000;                       // 한 번에 줄 수 있는 적립금 상한 — 설정 오타(0 하나 더)로 큰돈이 나가지 않게
const TEST_IDS = (process.env.RECENT_COUPON_TEST_IDS || 'testid')
  .split(',').map(s => s.trim().toLowerCase()).filter(Boolean);

// 2차 적립금 — "금액:비율" 을 쉼표로 잇는다. 예) 1000:60,3000:30,5000:10 → 1천원 60%, 3천원 30%, 5천원 10%
function parsePointTable(v) {
  return String(v || '').split(',').map(s => s.trim()).filter(Boolean).map(s => {
    const [a, w] = s.split(':').map(x => Number(String(x).trim()));
    return { amount: a, weight: w };
  }).filter(x => Number.isInteger(x.amount) && x.amount > 0 && x.amount <= MAX_POINT && x.weight > 0);
}
const POINT_TABLE = parsePointTable(process.env.RECENT_COUPON_POINTS);

function drawPoint() {
  const total = POINT_TABLE.reduce((s, x) => s + x.weight, 0);
  let r = (crypto.randomInt(0, 1000000) / 1000000) * total;
  for (const x of POINT_TABLE) { r -= x.weight; if (r < 0) return x.amount; }
  return POINT_TABLE[POINT_TABLE.length - 1].amount;
}

// Cafe24 아이디는 영문 소문자·숫자라 소문자로 맞춘다 — 대소문자만 바꿔 기회를 늘리지 못하게.
function normId(v) {
  if (v == null) return null;
  const s = String(v).trim().toLowerCase();
  return s && s !== 'null' && s !== 'undefined' && s !== 'guest' && !s.startsWith('guest_') ? s : null;
}

// 쓰기 요청을 받을 오리진 — 몰 도메인 + Cafe24 스킨 미리보기. `*` 는 서브도메인 한 칸.
const ALLOWED_ORIGINS = (process.env.RECENT_COUPON_ALLOWED_ORIGINS || [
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
    secondReady: POINT_TABLE.length > 0,
    first: f ? (f.random
      ? { random: true, couponMin: f.couponMin }                 // 최근 본 상품이 없어 랜덤으로 뽑은 쿠폰 구간
      : { productNo: f.productNo, productName: f.productName, price: f.price }) : null,
    shared: !!(doc && doc.shared),
    second: s ? (s.settled === true ? { done: true, amount: s.amount } : { pending: true }) : null,
  };
}

function mount(app, deps) {
  const { getDb, apiRequest, mallId } = deps;
  const col = () => getDb().collection(COLLECTION);

  const allowRead = (req, res, next) => {
    const origin = req.headers.origin;
    if (origin) { res.setHeader('Access-Control-Allow-Origin', origin); res.setHeader('Vary', 'Origin'); }
    res.set('Cache-Control', 'no-store');      // 회원마다 답이 다르다
    next();
  };
  const allowWrite = (req, res, next) => {
    const origin = req.headers.origin;
    if (!originAllowed(origin)) {
      console.warn('[최근본상품쿠폰] 차단된 오리진:', origin);
      return res.status(403).json({ ok: false, message: '허용되지 않은 요청입니다.' });
    }
    if (origin) { res.setHeader('Access-Control-Allow-Origin', origin); res.setHeader('Vary', 'Origin'); }
    res.set('Cache-Control', 'no-store');
    next();
  };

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

  // ── 진행 상태 ──
  app.get('/api/recent-coupon/status', allowRead, async (req, res) => {
    try {
      const memberId = normId(req.query.memberId);
      const doc = memberId ? await col().findOne({ memberId }) : null;
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[최근본상품쿠폰] 상태 조회 오류:', err.message);
      return res.status(500).json({ ok: false });
    }
  });

  // ── 1차: 최근 본 상품 판매가 확인 + 기회 기록 ──
  // productNos 는 최근 본 순서(가장 최근이 앞). minPrice 는 페이지의 가장 낮은 쿠폰 구간 —
  // 그보다 싼 상품이면 기회를 쓰지 않은 채 돌려보낸다 (더 비싼 상품을 보고 다시 누를 수 있다).
  // randomMin 은 페이지가 미리 랜덤으로 뽑은 쿠폰 구간 — 조회되는 최근 본 상품이 없을 때만 쓴다.
  // (다운로드 쿠폰은 번호만 알면 누구나 받을 수 있어, 구간을 서버가 뽑아도 막을 수 있는 게 없다)
  app.post('/api/recent-coupon/first', allowWrite, async (req, res) => {
    const body = req.body || {};
    const memberId = normId(body.memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 받을 수 있어요.' });
    try {
      const test = TEST_IDS.includes(memberId);
      if (test) await col().deleteOne({ memberId });          // 테스트 계정은 처음부터 다시

      const had = await col().findOne({ memberId });
      if (had && had.first) return res.json({ ok: true, already: true, ...view(had) });

      const nos = [].concat(body.productNos || []).map(String).filter(s => /^\d{1,9}$/.test(s)).slice(0, 5);
      let found = null;
      for (const no of nos) { found = await priceOf(no); if (found) break; }

      let first;
      if (found) {
        const minPrice = Math.min(Math.max(Number(body.minPrice) || DEFAULT_MIN_PRICE, 0), 100000000);
        if (found.price < minPrice) {
          return res.json({ ok: false, low: true, price: found.price,
            message: `최근 본 상품이 ${minPrice.toLocaleString('ko-KR')}원 미만이에요. ${minPrice.toLocaleString('ko-KR')}원 이상 상품을 둘러본 뒤 다시 눌러주세요.` });
        }
        first = { ...found, at: new Date() };
      } else {
        // 최근 본 상품 없음 → 페이지가 뽑아 보낸 랜덤 구간으로
        const randomMin = Number(body.randomMin);
        if (!Number.isInteger(randomMin) || randomMin < 0 || randomMin > 100000000) {
          return res.json({ ok: false, noProduct: true, message: '최근 본 상품이 없어요. 상품을 둘러본 뒤 다시 눌러주세요.' });
        }
        first = { random: true, couponMin: randomMin, at: new Date() };
      }

      const doc = { memberId, first, test, createdAt: new Date() };
      try {
        await col().insertOne(doc);
      } catch (e) {
        if (e.code === 11000) return res.json({ ok: true, already: true, ...view(await col().findOne({ memberId })) });
        throw e;
      }
      console.log('[최근본상품쿠폰] 1차:', memberId, found ? found.productNo + ' ' + found.price + '원' : '최근 본 상품 없음 → 랜덤 ' + first.couponMin + '원 구간');
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[최근본상품쿠폰] 1차 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // ── 카카오톡 공유 → 2차 기회 열기 ──
  app.post('/api/recent-coupon/share', allowWrite, async (req, res) => {
    const memberId = normId((req.body || {}).memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 참여할 수 있어요.' });
    try {
      await col().updateOne({ memberId, first: { $exists: true }, shared: { $exists: false } }, { $set: { shared: { at: new Date() } } });
      const doc = await col().findOne({ memberId });
      if (!doc || !doc.first) return res.status(400).json({ ok: false, message: '먼저 1차 쿠폰을 받아주세요.' });
      return res.json({ ok: true, ...view(doc) });
    } catch (err) {
      console.error('[최근본상품쿠폰] 공유 기록 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  // ── 2차: 랜덤 적립금 지급 ──
  // 예약 → 카페24 호출 → 확정. 동시에 두 번 눌러도 예약은 하나만 잡힌다.
  app.post('/api/recent-coupon/second', allowWrite, async (req, res) => {
    const memberId = normId((req.body || {}).memberId);
    if (!memberId) return res.status(401).json({ ok: false, needLogin: true, message: '로그인 후 참여할 수 있어요.' });
    if (!POINT_TABLE.length) return res.json({ ok: false, notReady: true, message: '적립금 이벤트를 준비하고 있어요.' });

    const PENDING_MSG = '적립 결과를 확인하고 있어요. 잠시 후 마이페이지에서 확인해주세요.';
    const answer = s => s.settled === true
      ? res.status(400).json({ ok: false, alreadyDone: true, amount: s.amount, message: '이미 적립금을 받으셨어요.' })
      : res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });

    try {
      let doc = await col().findOne({ memberId });
      if (!doc || !doc.first) return res.status(400).json({ ok: false, message: '먼저 1차 쿠폰을 받아주세요.' });
      if (!doc.shared) return res.status(400).json({ ok: false, message: '카카오톡으로 공유하면 한 번 더 참여할 수 있어요.' });
      if (doc.second) {
        if (!staleReserve(doc.second)) return answer(doc.second);
        await col().updateOne({ _id: doc._id, 'second.phase': 'reserved' }, { $unset: { second: '' } });
      }

      const amount = drawPoint();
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
          request: { member_id: memberId, order_id: null, amount, type: 'increase', reason: '최근 본 상품 쿠폰 이벤트 카카오톡 공유 적립금' },
        }, {}, { timeout: 20000 });
      } catch (apiErr) {
        const st = apiErr && apiErr.response && apiErr.response.status;
        if (st >= 400 && st < 500) {
          // 카페24가 명시적으로 거절 — 지급 안 됨이 확실하니 예약을 되돌린다 (다시 누를 수 있다)
          await col().updateOne({ _id: doc._id }, { $unset: { second: '' } });
          console.error('[최근본상품쿠폰] 적립금 거절:', memberId, st, JSON.stringify((apiErr.response && apiErr.response.data) || {}));
          return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
        }
        // 응답 없음·5xx·타임아웃 — 지급됐는지 알 수 없다. 잠가 두고 정산 대상으로 표시한다.
        await col().updateOne({ _id: doc._id },
          { $set: { 'second.settled': 'unknown', 'second.lastError': String((apiErr && apiErr.message) || apiErr), 'second.failedAt': new Date() } });
        console.error('[최근본상품쿠폰] ★ 적립금 결과 불명 — 정산 필요:', memberId, amount);
        return res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });
      }

      // 확정. 여기서 실패해도 지급은 이미 됐으므로 예약을 지우지 않는다.
      try {
        await col().updateOne({ _id: doc._id }, { $set: { 'second.settled': true, 'second.phase': 'settled', 'second.settledAt': new Date() } });
      } catch (dbErr) {
        console.error('[최근본상품쿠폰] ★ 지급 후 확정 실패 — 정산 필요:', memberId, amount, dbErr.message);
        return res.status(202).json({ ok: false, pending: true, message: PENDING_MSG });
      }
      console.log(`[최근본상품쿠폰] 2차: ${memberId} 적립금 ${amount}원 지급`);
      return res.json({ ok: true, amount, message: `적립금 ${amount.toLocaleString('ko-KR')}원이 지급되었어요!` });
    } catch (err) {
      console.error('[최근본상품쿠폰] 2차 오류:', err.message);
      return res.status(500).json({ ok: false, message: '잠시 후 다시 시도해주세요.' });
    }
  });

  console.log('✅ [최근본상품쿠폰] 라우트 등록 완료 · 2차 적립금',
    POINT_TABLE.length ? POINT_TABLE.map(x => `${x.amount}원(${x.weight})`).join(' · ') : '미설정 — RECENT_COUPON_POINTS 를 넣어야 2차가 열린다');
}

module.exports = { mount, COLLECTION };

// 테스트용 내부 진입점 (라우트에는 쓰지 않는다)
module.exports.__internals = { parsePointTable, normId, originAllowed, view };
