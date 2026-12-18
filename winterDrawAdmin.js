// ================================================================
// 「윈터페스타 쇼핑지원금 뽑기」 관리 화면 API  —  화면: /winter-admin.html
//
//  · 몇 명이 받았는지(쿠폰별·날짜별), 어떤 아이디가 어떤 쿠폰을 왜 받았는지 본다. 보기 전용 — 기록을 고치거나 지우지 않는다.
//  · 숫자는 두 가지다.
//      뽑기 기록   = 이 서버 DB(winterDrawEvent). 페이지가 "쿠폰 받았다"고 알려 온 것. 바로 나온다.
//      카페24 발급 = 카페24 쿠폰 발급내역(admin/coupons/{번호}/issues). 실제로 쿠폰함에 들어간 것과 쓴 것.
//                    무료배송 쿠폰은 뽑기 기록이 없어서 이쪽으로만 본다. 버튼을 눌렀을 때만 부르고 5분 동안 다시 쓴다.
//  · 관리 키: 헤더 x-winter-admin-key. 값은 WINTER_DRAW_ADMIN_KEY, 없으면 추석·쉼 순간 관리 키를 같이 쓴다.
//    (저장소가 공개라 코드에 키를 두지 않는다. 아이디가 보이는 화면이라 키 없이는 열지 않는다)
//
//  winterDraw.js 의 mount 가 붙인다. 경로는 /api/winter-draw/admin/*
// ================================================================
'use strict';

const crypto = require('crypto');
const ExcelJS = require('exceljs');

let ADMIN_KEY = String(process.env.WINTER_DRAW_ADMIN_KEY || process.env.CHUSEOK_ADMIN_KEY || process.env.REST_MOMENT_ADMIN_KEY || '').trim();
if (ADMIN_KEY && !/^[\x21-\x7E]+$/.test(ADMIN_KEY)) {
  console.error('★ [윈터뽑기] 관리 키는 영문·숫자·기호(ASCII)만 됩니다 — 관리 API 를 닫습니다');
  ADMIN_KEY = '';
}
function keyEq(given, expected) {
  if (!expected || !given) return false;
  const a = Buffer.from(String(given)), b = Buffer.from(String(expected));
  return a.length === b.length && crypto.timingSafeEqual(a, b);
}

// 화면에 보이는 쿠폰 이름 — 번호는 winterDraw.js 의 COUPONS 에서 가져온다
const LABELS = {
  care:    { label: '커버/리필 비즈 30%', target: '빈백·바디필로우 구매 / 최근 본 커버·비즈 — 12-18 전까지 (이후 판매가 구간대로)' },
  t2000:   { label: '2,000원 (2만원 이상)', target: '최근 본 상품 5만원 아래' },
  t5000:   { label: '5,000원 (7만원 이상)', target: '최근 본 상품 5만~15만원 · 해당 없음(12-10부터)' },
  t10000:  { label: '10,000원 (15만원 이상)', target: '최근 본 상품 15만~25만원' },
  t12000:  { label: '12,000원 (20만원 이상)', target: '최근 본 상품 25만~40만원' },
  t25000:  { label: '25,000원 (40만원 이상)', target: '최근 본 상품 40만원 이상' },
  neutral: { label: '중립 3,000원 (5만원 이상)', target: '해당 없음 — 12-10 전까지 (이후 5,000원으로)' },
};
const ORDER = ['care', 't2000', 't5000', 't10000', 't12000', 't25000', 'neutral'];
const SHIP_KEY = 'ship';
const SHIP = { couponNo: '6086912904100001381', label: '무료배송 (5만원 이상)', target: '무료배송 버튼 · 사이트 쿠폰 배너' };

const ISSUE_TTL = 5 * 60 * 1000;      // 카페24 발급내역을 다시 쓰는 시간
const ISSUE_PAGE = 100;               // 카페24 한 번 요청 한도
const ISSUE_MAX_OFFSET = 8000;        // 카페24 offset 한도
const STALE_MS = 2 * 60 * 1000;

const sleep = ms => new Promise(r => setTimeout(r, ms));
const reEsc = s => s.replace(/[.*+?^${}()|[\]\\]/g, '\\$&');
const won = n => Number(n || 0).toLocaleString('ko-KR') + '원';
const couponLabel = key => (LABELS[key] || {}).label || key;

// 왜 이 쿠폰이 나왔는지
function reasonOf(first) {
  if (!first) return { text: '', detail: '' };
  const p = first.product;
  const seen = p ? `${p.productName || '상품 ' + p.productNo} · ${won(p.price)}` : '';
  switch (first.reason) {
    case 'buyer': return { text: '3개월 안 구매', detail: first.bought ? `${first.bought.last} ${first.bought.product || ''}`.trim() : '' };
    case 'care':  return { text: '최근 본 상품이 커버·비즈', detail: seen };
    case 'price': return { text: '최근 본 상품 가격', detail: seen };
    case 'none':  return { text: '해당 없음', detail: '최근 본 상품 없음' };
    case 'random': return { text: '랜덤', detail: '12-02 전 규칙' };
    default: return { text: first.reason || '', detail: '' };
  }
}

function pointState(second) {
  if (!second) return null;
  if (second.settled === true) return 'done';
  if (second.settled === 'unknown') return 'problem';
  const old = Date.now() - new Date(second.reservedAt || 0).getTime() > STALE_MS;
  return old && second.phase === 'calling' ? 'problem' : 'working';
}

function mountAdmin(app, ctx) {
  const { col, apiRequest, mallId, COUPONS, TEST_IDS, withRetry, kstDay, normId } = ctx;
  const couponNoOf = key => key === SHIP_KEY ? SHIP.couponNo : (COUPONS[key] || {}).couponNo;
  const isCoupon = key => key === SHIP_KEY || Object.prototype.hasOwnProperty.call(LABELS, key);

  const allowAdmin = (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    // 503 은 클라우드타입 게이트웨이가 자기 에러 페이지로 바꿔치기한다 — 앱 상태는 4xx JSON 으로 알린다
    if (!ADMIN_KEY) return res.status(403).json({ ok: false, notConfigured: true, message: '서버에 관리 키(WINTER_DRAW_ADMIN_KEY)가 없습니다.' });
    if (!keyEq(req.get('x-winter-admin-key'), ADMIN_KEY)) return res.status(401).json({ ok: false, message: '관리 키가 맞지 않습니다.' });
    next();
  };

  // ── 카페24 실제 발급내역 ──
  const nul = v => (!v || v === 'null' ? null : v);   // 카페24 문서 예시에 글자 'null' 로 온다
  const issues = new Map();            // key → { rows, byMember, at, promise, progress, error, truncated }
  async function fetchIssues(key, st) {
    const no = couponNoOf(key);
    const rows = new Map();
    st.truncated = false;
    for (let offset = 0; ; offset += ISSUE_PAGE) {
      if (offset > ISSUE_MAX_OFFSET) { st.truncated = true; break; }
      const d = await withRetry(() => apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/coupons/${no}/issues`, {},
        { shop_no: 1, limit: ISSUE_PAGE, offset }, { timeout: 15000 }));
      if (!d || !Array.isArray(d.issues)) throw new Error('카페24 응답 모양이 달라요 (' + Object.keys(d || {}).join(',') + ')');
      for (const x of d.issues) {
        const id = normId(x.member_id) || '';
        rows.set(String(x.issue_no || id + '|' + x.issued_date), {
          memberId: id, issuedAt: x.issued_date || null, expireAt: x.expiration_date || null,
          used: x.used_coupon === 'T', usedAt: nul(x.used_date), orderId: nul(x.related_order_id),
        });
      }
      st.progress = rows.size;
      if (d.issues.length < ISSUE_PAGE) break;
      await sleep(300);                // 같은 토큰을 쓰는 다른 기능 몫을 남긴다
    }
    st.rows = [...rows.values()].sort((a, b) => String(b.issuedAt || '').localeCompare(String(a.issuedAt || '')));
    st.byMember = new Map();
    for (const r of st.rows) {          // 같은 회원이 여러 장이면 쓴 것을 우선
      const had = st.byMember.get(r.memberId);
      if (!had || (!had.used && r.used)) st.byMember.set(r.memberId, r);
    }
    st.at = Date.now();
  }
  function startIssues(key, force) {
    const st = issues.get(key) || {};
    issues.set(key, st);
    if (st.promise) return st.promise;
    if (st.at && Date.now() - st.at < (force ? 20 * 1000 : ISSUE_TTL)) return Promise.resolve();
    st.error = null; st.progress = 0;
    st.promise = fetchIssues(key, st)
      .catch(e => {
        const code = e && e.response && e.response.status;
        st.error = code === 403 ? '카페24 쿠폰 조회 권한이 없어요 (mall.read_promotion)' : code === 404 ? '카페24에서 쿠폰을 찾지 못했어요 (404)' : `카페24 조회 실패${code ? ' (' + code + ')' : ''}: ${e.message}`;
        console.error('[윈터뽑기] 카페24 발급내역 오류:', key, st.error);
      })
      .finally(() => { st.promise = null; });
    return st.promise;
  }
  let allRun = null;
  function startAll(force) {
    if (!allRun) {
      allRun = (async () => { for (const k of [...ORDER, SHIP_KEY]) await startIssues(k, force); })().finally(() => { allRun = null; });
    }
    return allRun;
  }
  function issueState(key) {
    const st = issues.get(key);
    if (!st) return { loaded: false, loading: false };
    return {
      loaded: !!st.at, loading: !!st.promise, progress: st.progress || 0, error: st.error || null, truncated: !!st.truncated,
      at: st.at || null, issued: st.rows ? st.rows.length : null, used: st.rows ? st.rows.filter(r => r.used).length : null,
    };
  }

  // ── 목록 조건 ── 테스트 계정은 따로 (숫자·명단에 섞이지 않게)
  const VIEWS = {
    issued:  () => ({ 'first.issuedAt': { $exists: true } }),
    waiting: () => ({ first: { $exists: true }, 'first.issuedAt': { $exists: false } }),
    shared:  () => ({ shared: { $exists: true } }),
    point:   () => ({ 'second.settled': true }),
    problem: () => ({ $or: [{ 'second.settled': 'unknown' },
      { 'second.settled': false, 'second.phase': 'calling', 'second.reservedAt': { $lt: new Date(Date.now() - STALE_MS) } }] }),
    all:     () => ({}),
  };
  function buildFilter(q) {
    const view = String(q.view || 'issued');
    if (view === 'test') return { view, filter: { memberId: { $in: TEST_IDS } } };
    const v = Object.prototype.hasOwnProperty.call(VIEWS, view) ? view : 'issued';
    const and = [{ memberId: { $nin: TEST_IDS } }, VIEWS[v]()];
    if (Object.prototype.hasOwnProperty.call(LABELS, String(q.coupon))) and.push({ 'first.key': String(q.coupon) });
    const text = String(q.q || '').trim().toLowerCase().slice(0, 60);
    if (text) and.push({ memberId: new RegExp(reEsc(text)) });     // 아이디는 소문자로 저장돼 있다
    return { view: v, filter: { $and: and } };
  }
  function toRow(d) {
    const f = d.first, s = d.second;
    const st = f && issues.get(f.key);
    const hit = st && st.byMember ? st.byMember.get(d.memberId) : undefined;
    const reason = reasonOf(f);
    return {
      memberId: d.memberId, test: TEST_IDS.includes(d.memberId),
      key: f ? f.key : null, coupon: f ? couponLabel(f.key) : null, couponNo: f ? f.couponNo : null,
      reason: reason.text, reasonDetail: reason.detail, buyerUnknown: !!(f && f.buyerUnknown),
      drawnAt: f ? f.at : null, issuedAt: f ? f.issuedAt || null : null, issueMsg: f ? f.issueMsg || '' : '', failMsg: f && !f.issuedAt ? f.failMsg || '' : '',
      sharedAt: d.shared ? d.shared.at || null : null,
      point: pointState(s), pointAmount: s ? s.amount : null, pointAt: s ? s.settledAt || s.reservedAt || null : null,
      // 카페24 사용 여부 — 발급내역을 불러온 쿠폰만 (undefined = 아직 모름)
      cafe24: st && st.byMember ? (hit ? { used: hit.used, usedAt: hit.usedAt, orderId: hit.orderId } : { missing: true }) : null,
    };
  }

  // ── 요약 ──
  app.get('/api/winter-draw/admin/stats', allowAdmin, async (req, res) => {
    try {
      const docs = await col().find({ memberId: { $nin: TEST_IDS } }).toArray();
      const t = { participants: 0, issued: 0, waiting: 0, shared: 0, pointMembers: 0, pointTotal: 0, problem: 0 };
      const coupons = {}; ORDER.forEach(k => { coupons[k] = { drawn: 0, issued: 0 }; });
      const days = new Map();
      const day = v => {
        const k = v ? kstDay(new Date(v)) : null;
        if (!k) return null;
        if (!days.has(k)) days.set(k, { day: k, drawn: 0, issued: 0, shared: 0, point: 0 });
        return days.get(k);
      };
      for (const d of docs) {
        if (d.first) {
          t.participants++;
          const c = coupons[d.first.key] || (coupons[d.first.key] = { drawn: 0, issued: 0 });
          c.drawn++;
          const a = day(d.first.at); if (a) a.drawn++;
          if (d.first.issuedAt) { t.issued++; c.issued++; const b = day(d.first.issuedAt); if (b) b.issued++; } else t.waiting++;
        }
        if (d.shared) { t.shared++; const a = day(d.shared.at); if (a) a.shared++; }
        const p = pointState(d.second);
        if (p === 'done') { t.pointMembers++; t.pointTotal += Number(d.second.amount) || 0; const a = day(d.second.settledAt); if (a) a.point++; }
        if (p === 'problem') t.problem++;
      }
      const rows = Object.keys(coupons).map(k => ({
        key: k, couponNo: couponNoOf(k) || null, label: couponLabel(k), target: (LABELS[k] || {}).target || '',
        drawn: coupons[k].drawn, issued: coupons[k].issued, cafe24: issueState(k),
      }));
      rows.push({ key: SHIP_KEY, couponNo: SHIP.couponNo, label: SHIP.label, target: SHIP.target, drawn: null, issued: null, cafe24: issueState(SHIP_KEY) });
      return res.json({ ok: true, totals: t, coupons: rows, days: [...days.values()].sort((a, b) => b.day.localeCompare(a.day)),
        loadingAll: !!allRun, testIds: TEST_IDS });
    } catch (err) {
      console.error('[윈터뽑기] 관리 요약 오류:', err.message);
      return res.status(500).json({ ok: false, message: '요약을 불러오지 못했습니다.' });
    }
  });

  // ── 누가 어떤 쿠폰을 ──
  app.get('/api/winter-draw/admin/entries', allowAdmin, async (req, res) => {
    try {
      const limit = Math.min(Math.max(Number(req.query.limit) || 50, 1), 200);
      const offset = Math.min(Math.max(Number(req.query.offset) || 0, 0), 100000);
      const { view, filter } = buildFilter(req.query);
      const [total, docs] = await Promise.all([
        col().countDocuments(filter),
        col().find(filter).sort({ createdAt: -1, _id: -1 }).skip(offset).limit(limit).toArray(),
      ]);
      return res.json({ ok: true, view, total, offset, hasMore: offset + docs.length < total, items: docs.map(toRow) });
    } catch (err) {
      console.error('[윈터뽑기] 관리 목록 오류:', err.message);
      return res.status(500).json({ ok: false, message: '명단을 불러오지 못했습니다.' });
    }
  });

  // ── 카페24 발급·사용 전체 불러오기 (쿠폰 8종을 차례로) ──
  app.post('/api/winter-draw/admin/cafe24/load', allowAdmin, (req, res) => {
    startAll(true).catch(() => {});
    return res.json({ ok: true });
  });

  // ── 카페24 발급 명단 (쿠폰 하나) ──
  function pickIssues(rows, q) {
    const text = String(q.q || '').trim().toLowerCase().slice(0, 60);
    const usedOnly = String(q.used || '') === '1';
    return (rows || []).filter(r => (!text || r.memberId.includes(text)) && (!usedOnly || r.used));
  }
  app.get('/api/winter-draw/admin/cafe24', allowAdmin, async (req, res) => {
    const key = String(req.query.key || SHIP_KEY);
    if (!isCoupon(key)) return res.status(400).json({ ok: false, message: '없는 쿠폰입니다.' });
    await Promise.race([startIssues(key, false), sleep(2500)]);
    const st = issues.get(key) || {};
    const state = issueState(key);
    const limit = Math.min(Math.max(Number(req.query.limit) || 50, 1), 200);
    const offset = Math.max(Number(req.query.offset) || 0, 0);
    const rows = pickIssues(st.rows, req.query);
    return res.json({ ok: true, key, label: key === SHIP_KEY ? SHIP.label : couponLabel(key), ...state,
      total: rows.length, offset, hasMore: offset + limit < rows.length, items: rows.slice(offset, offset + limit) });
  });

  // ── 엑셀 ── 지금 화면에서 고른 조건 그대로
  const kstText = v => {
    if (!v) return '';
    if (typeof v === 'string' && /[+]09:00$/.test(v)) return v.replace('T', ' ').slice(0, 19);
    const d = new Date(v);
    return Number.isNaN(d.getTime()) ? String(v) : new Date(d.getTime() + 9 * 3600 * 1000).toISOString().replace('T', ' ').slice(0, 19);
  };
  app.get('/api/winter-draw/admin/excel', allowAdmin, async (req, res) => {
    try {
      const wb = new ExcelJS.Workbook();
      const key = String(req.query.cafe24 || '');
      if (key) {
        if (!isCoupon(key)) return res.status(400).json({ ok: false, message: '없는 쿠폰입니다.' });
        const st = issues.get(key);
        if (!st || !st.rows) return res.status(409).json({ ok: false, message: '카페24 명단을 먼저 불러와 주세요.' });
        const ws = wb.addWorksheet('카페24 발급 명단');
        ws.columns = [
          { header: '아이디', key: 'memberId', width: 22 }, { header: '쿠폰', key: 'coupon', width: 26 },
          { header: '쿠폰번호', key: 'couponNo', width: 24 }, { header: '받은 시각', key: 'issuedAt', width: 20 },
          { header: '사용', key: 'used', width: 8 }, { header: '사용 시각', key: 'usedAt', width: 20 }, { header: '주문번호', key: 'orderId', width: 22 },
        ];
        pickIssues(st.rows, req.query).forEach(r => ws.addRow({ memberId: r.memberId, coupon: key === SHIP_KEY ? SHIP.label : couponLabel(key), couponNo: couponNoOf(key),
          issuedAt: kstText(r.issuedAt), used: r.used ? '사용' : '', usedAt: kstText(r.usedAt), orderId: r.orderId || '' }));
        ws.getRow(1).font = { bold: true }; ws.views = [{ state: 'frozen', ySplit: 1 }];
      } else {
        const { filter } = buildFilter(req.query);
        const docs = await col().find(filter).sort({ createdAt: -1, _id: -1 }).toArray();
        const ws = wb.addWorksheet('뽑기 명단');
        ws.columns = [
          { header: '아이디', key: 'memberId', width: 22 }, { header: '1회차 쿠폰', key: 'coupon', width: 26 },
          { header: '쿠폰번호', key: 'couponNo', width: 24 }, { header: '나온 이유', key: 'reason', width: 22 },
          { header: '기준', key: 'reasonDetail', width: 46 }, { header: '뽑은 시각', key: 'drawnAt', width: 20 },
          { header: '쿠폰 받은 시각', key: 'issuedAt', width: 20 }, { header: '못 받은 이유(카페24 답)', key: 'failMsg', width: 40 }, { header: '사용(카페24)', key: 'used', width: 12 }, { header: '주문번호', key: 'orderId', width: 22 },
          { header: '카카오톡 공유', key: 'sharedAt', width: 20 }, { header: '2회차 적립금', key: 'point', width: 14 }, { header: '적립금 시각', key: 'pointAt', width: 20 },
        ];
        docs.map(toRow).forEach(r => ws.addRow({
          memberId: r.memberId, coupon: r.coupon || '', couponNo: r.couponNo || '', reason: r.reason, reasonDetail: r.reasonDetail,
          drawnAt: kstText(r.drawnAt), issuedAt: kstText(r.issuedAt),
          used: !r.cafe24 ? '' : r.cafe24.missing ? '카페24에 없음' : r.cafe24.used ? '사용' : '안 씀', orderId: (r.cafe24 && r.cafe24.orderId) || '',
          sharedAt: kstText(r.sharedAt),
          point: r.point === 'done' ? won(r.pointAmount) : r.point === 'problem' ? '확인 필요' : r.point === 'working' ? '지급 중' : '',
          pointAt: r.point ? kstText(r.pointAt) : '',
        }));
        ws.getRow(1).font = { bold: true }; ws.views = [{ state: 'frozen', ySplit: 1 }];
      }
      const name = `윈터뽑기_${key ? '카페24발급_' : '명단_'}${kstDay(new Date())}.xlsx`;
      res.setHeader('Content-Type', 'application/vnd.openxmlformats-officedocument.spreadsheetml.sheet');
      res.setHeader('Content-Disposition', `attachment; filename*=UTF-8''${encodeURIComponent(name)}`);
      await wb.xlsx.write(res);
      return res.end();
    } catch (err) {
      console.error('[윈터뽑기] 관리 엑셀 오류:', err.message);
      if (!res.headersSent) return res.status(500).json({ ok: false, message: '엑셀을 만들지 못했습니다.' });
    }
  });

  console.log(`✅ [윈터뽑기] 관리 화면 /winter-admin.html · 관리 키 ${ADMIN_KEY ? '있음' : '없음(닫힘)'}`);
}

module.exports = { mountAdmin };
