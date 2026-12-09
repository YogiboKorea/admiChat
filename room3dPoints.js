// ================================================================
// 「3D 내 방 꾸미기」 AI 평면도 분석 — 적립금 차감 모듈  (2026-12-08)
//   부르는 곳: vmd3d 온라인몰 버전 서버(room3d, Vercel). 브라우저·쇼핑몰 페이지는 부르지 않는다.
//   언제: 요기보 회원이 한 달 무료 3회를 다 쓴 뒤 「적립금 500원으로 분석」을 고르면
//     ① balance  남은 적립금 (화면 안내용)
//     ② charge   500원 차감 — 차감 번호(chargeId)를 먼저 기록 → 카페24 호출 → 결과 기록
//     ③ confirm  분석이 끝남 → 그대로 둠  /  refund  분석이 안 됨 → 500원을 돌려줌
//
//   안전장치
//   · 서명: 두 서버만 아는 ROOM3D_POINTS_SECRET 로 요청마다 서명한다. 2분 지난 서명은 받지 않는다.
//     (비밀값이 없거나 32자보다 짧으면 이 기능만 꺼진다 — 503)
//   · 금액은 이 서버가 정한다: ROOM3D_POINTS_PRICE (기본 500원, 최대 5,000원). 요청에는 금액이 없다.
//   · 회원 아이디: vmd3d 서버가 카페24 회원 토큰(Service Key 서명, 5분 안)을 확인한 값이다.
//     브라우저가 보낸 아이디를 그대로 믿는 다른 이벤트와 다르다.
//   · 차감 번호마다 한 번만 차감 · 한 번만 환불. 회원당 하루 ROOM3D_POINTS_DAILY 번까지 (기본 10).
//   · 15분 안에 confirm 이 오지 않은 차감은 저절로 돌려준다 (분석 서버가 중간에 멈춘 경우 — 손님 편으로).
//   · 카페24 응답이 끊겨 결과를 모르면 '확인 중'으로 두고, 적립금 내역에서 이 이름의 줄 수를 우리 기록과 견주어 정리한다.
//   · 기록(회원 아이디·금액·시각·상태)은 1년 뒤 저절로 지워진다. 로그에는 아이디 앞 3글자만 찍는다.
//
//   카페24 적립금 내역에 보이는 이름: '3D 내 방 꾸미기 AI 분석' · 환불 '3D 내 방 꾸미기 AI 분석 환불' (번호 없이 한글만)
//   라우트는 server.js 에서 mount(app, deps) 로 붙인다. 경로는 POST /api/room3d/points/{balance|charge|confirm|refund}
// ================================================================
'use strict';

const crypto = require('crypto');

const COLLECTION = 'room3dPoints';
const MAX_PRICE = 5000;                          // 설정 오타(0 하나 더)로 큰돈이 빠지지 않게
const PRICE = Math.min(Math.max(parseInt(process.env.ROOM3D_POINTS_PRICE || '500', 10) || 0, 0), MAX_PRICE);
const DAILY = Math.max(1, parseInt(process.env.ROOM3D_POINTS_DAILY || '10', 10) || 10);
const REASON = '3D 내 방 꾸미기 AI 분석';
const SIGN_AGE = 120;                            // 초: 서명을 받아 주는 시간
const CONFIRM_MS = 15 * 60 * 1000;               // 이 안에 confirm 이 없으면 돌려준다
const KEEP_MS = 365 * 24 * 3600 * 1000;          // 기록 보관 1년
const SWEEP_MS = 5 * 60 * 1000;                  // 정리 주기
const OPS = ['balance', 'charge', 'confirm', 'refund'];

const secret = () => String(process.env.ROOM3D_POINTS_SECRET || '').trim();
const enabled = () => secret().length >= 32 && PRICE > 0;
const signOf = (key, op, t, chargeId, memberId) =>
  crypto.createHmac('sha256', key).update(['room3d-points', op, t, chargeId || '', memberId || ''].join('|')).digest('base64url');
const sameText = (a, b) => { const x = Buffer.from(String(a)), y = Buffer.from(String(b)); return x.length === y.length && crypto.timingSafeEqual(x, y); };
const validCharge = (v) => typeof v === 'string' && /^[0-9a-f]{32}$/.test(v);
const validMember = (v) => typeof v === 'string' && /^[A-Za-z0-9_.@-]{1,100}$/.test(v);
const mask = (id) => String(id || '').slice(0, 3) + '***';
const tagOf = (id) => '#' + String(id).slice(0, 8);
const CHARGE_TEXT = REASON;
const REFUND_TEXT = `${REASON} 환불`;
const DEDUCTED = ['charged', 'done', 'refunding', 'refund-unknown', 'refunded', 'refund-failed'];   // 카페24에서 실제로 빠진 것
const kstStart = (day) => new Date(`${day}T00:00:00+09:00`);
const docOf = (r) => (r && r.value !== undefined && r.ok !== undefined ? r.value : r);   // 드라이버 5·6 모두
function kstDay(d = new Date()) { return new Date(d.getTime() + 9 * 3600 * 1000).toISOString().slice(0, 10); }
function addDays(day, n) {
  const t = Date.UTC(+day.slice(0, 4), +day.slice(5, 7) - 1, +day.slice(8, 10)) + n * 86400000;
  return new Date(t).toISOString().slice(0, 10);
}

function mount(app, deps) {
  const { getDb, apiRequest, mallId } = deps;
  const col = () => getDb().collection(COLLECTION);
  const pointsUrl = () => `https://${mallId}.cafe24api.com/api/v2/admin/points`;
  const set = (id, fields) => col().updateOne({ _id: id }, { $set: { ...fields, updatedAt: new Date() } });

  // ── 카페24 ──
  async function balanceOf(memberId) {   // 쓸 수 있는 적립금 (원) · 회원이 없으면 null
    const d = await apiRequest('GET', `https://${mallId}.cafe24api.com/api/v2/admin/customersprivacy`, {},
      { shop_no: 1, member_id: memberId, fields: 'member_id,available_points' }, { timeout: 10000 });
    const c = ((d && d.customersprivacy) || [])[0];
    if (!c) return null;
    const v = parseFloat(c.available_points);
    return isFinite(v) ? Math.floor(v) : 0;
  }
  const points = (type, memberId, amount, reason) => apiRequest('POST', pointsUrl(),
    { shop_no: 1, request: { member_id: memberId, order_id: null, amount, type, reason } }, {}, { timeout: 15000 });
  // 내역에는 차감 번호가 없으므로 (이름은 한글만) 그 회원의 '전날부터 오늘까지' 이 이름의 줄 수를 우리 기록 수와 견준다.
  // 내역이 더 많으면 결과를 모르던 것이 실제로 처리된 것. 같은 회원의 것이 여럿이면 오래된 것부터 하나씩.
  async function historyCount(d, text) {
    const r = await apiRequest('GET', pointsUrl(), {},
      { shop_no: 1, member_id: d.memberId, start_date: addDays(d.day, -1), end_date: kstDay(), limit: 100 }, { timeout: 15000 });
    const rows = Object.values(r || {}).find(Array.isArray) || [];
    return rows.filter((o) => o && Object.values(o).some((v) => typeof v === 'string' && v.trim() === text)).length;
  }
  async function chargeSeen(d) {
    const from = addDays(d.day, -1);
    const known = await col().countDocuments({ memberId: d.memberId, day: { $gte: from }, status: { $in: DEDUCTED } });
    return (await historyCount(d, CHARGE_TEXT)) > known;
  }
  async function refundSeen(d) {
    const from = addDays(d.day, -1);
    const known = await col().countDocuments({ memberId: d.memberId, status: 'refunded', refundedAt: { $gte: kstStart(from) } });
    return (await historyCount(d, REFUND_TEXT)) > known;
  }
  // 그 회원의 차감·환불이 지금 진행 중이면 내역 줄 수가 흔들리므로 이번 정리에서는 건너뛴다
  const memberBusy = async (memberId) => !!(await col().findOne({ memberId, $or: [
    { status: { $in: ['reserved', 'calling'] } }, { status: 'refunding', updatedAt: { $gt: new Date(Date.now() - 3 * 60e3) } }] }));
  const statusOf = (e) => (e && e.response && e.response.status) || 0;

  // 회원마다 차례로 (같은 회원의 차감이 동시에 두 번 카페24로 가지 않게)
  const lanes = new Map();
  function inLane(memberId, fn) {
    const prev = lanes.get(memberId) || Promise.resolve();
    const run = prev.catch(() => {}).then(fn);
    const tail = run.catch(() => {});
    lanes.set(memberId, tail);
    tail.then(() => { if (lanes.get(memberId) === tail) lanes.delete(memberId); });
    return run;
  }

  // ── 차감 ──
  async function charge(chargeId, memberId) {
    const now = new Date(), day = kstDay(now);
    try {
      await col().insertOne({ _id: chargeId, memberId, amount: PRICE, day, status: 'reserved', createdAt: now, updatedAt: now, expireAt: new Date(now.getTime() + KEEP_MS) });
    } catch (e) {
      if (e && e.code === 11000) return replyOf(await col().findOne({ _id: chargeId }), memberId);   // 같은 번호로 다시 옴 → 처음 결과 그대로
      throw e;
    }
    const fail = async (reason, extra = {}) => { await set(chargeId, { status: 'failed', reason }); return { ok: false, reason, ...extra }; };
    const today = await col().countDocuments({ memberId, day, status: { $in: ['calling', 'charged', 'done', 'unknown'] } });
    if (today >= DAILY) return fail('daily');
    let balance;
    try { balance = await balanceOf(memberId); } catch (e) { return fail('busy'); }
    if (balance === null) return fail('nomember');
    if (balance < PRICE) return fail('short', { balance, price: PRICE });
    await set(chargeId, { status: 'calling', calledAt: new Date() });
    try {
      await points('decrease', memberId, PRICE, CHARGE_TEXT);
    } catch (e) {
      const st = statusOf(e);
      if (st >= 400 && st < 500) {   // 카페24가 분명히 거절(요청 한도 429 포함) — 차감 안 됨
        console.error('[3D 적립금] 차감 거절:', mask(memberId), st, JSON.stringify((e.response && e.response.data) || {}).slice(0, 300));
        return fail(st === 429 ? 'busy' : 'refused');
      }
      await set(chargeId, { status: 'unknown', lastError: String((e && e.message) || e).slice(0, 200) });   // 차감됐는지 모름 → 정리에서 내역으로 확인
      console.error('[3D 적립금] ★ 차감 결과 불명 — 내역으로 확인 예정:', tagOf(chargeId), mask(memberId));
      return { ok: false, reason: 'unknown' };
    }
    await set(chargeId, { status: 'charged', chargedAt: new Date() });
    console.log(`[3D 적립금] 차감 ${PRICE}원 ${tagOf(chargeId)} ${mask(memberId)}`);
    return { ok: true, amount: PRICE, balance: balance - PRICE };
  }
  function replyOf(d, memberId) {
    if (!d || d.memberId !== memberId) return { ok: false, reason: 'conflict' };
    if (d.status === 'charged' || d.status === 'done') return { ok: true, amount: d.amount, again: true };
    if (d.status === 'failed') return { ok: false, reason: d.reason || 'failed' };
    return { ok: false, reason: 'unknown' };   // reserved·calling·unknown·환불 중 — 이 번호로는 분석하지 않는다
  }

  // ── 환불 (차감된 것만, 한 번만) ──
  async function refund(chargeId, why) {
    const d = docOf(await col().findOneAndUpdate({ _id: chargeId, status: 'charged' },
      { $set: { status: 'refunding', refundWhy: why, updatedAt: new Date() }, $inc: { refundTries: 1 } }, { returnDocument: 'after' }));
    if (!d) { const x = await col().findOne({ _id: chargeId }); return (x && x.status) || 'none'; }
    try {
      await points('increase', d.memberId, d.amount, REFUND_TEXT);
    } catch (e) {
      const st = statusOf(e);
      if (st >= 400 && st < 500 && st !== 429) {
        await set(chargeId, { status: 'refund-failed', lastError: `${st} ${JSON.stringify((e.response && e.response.data) || {}).slice(0, 200)}` });
        console.error('[3D 적립금] ★ 환불 거절 — 직접 확인 필요:', tagOf(chargeId), mask(d.memberId), st);
        return 'refund-failed';
      }
      await set(chargeId, { status: 'refund-unknown', lastError: String((e && e.message) || e).slice(0, 200) });
      console.error('[3D 적립금] ★ 환불 결과 불명 — 내역으로 확인 예정:', tagOf(chargeId), mask(d.memberId));
      return 'refund-unknown';
    }
    await set(chargeId, { status: 'refunded', refundedAt: new Date() });
    console.log(`[3D 적립금] 환불 ${d.amount}원 ${tagOf(chargeId)} ${mask(d.memberId)} (${why})`);
    return 'refunded';
  }

  // ── 정리 (5분마다) ──
  let sweeping = false;
  async function sweep() {
    if (sweeping || !enabled()) return;
    sweeping = true;
    try {
      const ago = (ms) => new Date(Date.now() - ms);
      // 카페24를 부르기 전에 멈춘 것 → 차감 안 됨
      await col().updateMany({ status: 'reserved', updatedAt: { $lt: ago(2 * 60e3) } }, { $set: { status: 'failed', reason: 'stale', updatedAt: new Date() } });
      // 카페24를 부르다 서버가 멈춘 것 → 결과 모름
      await col().updateMany({ status: 'calling', updatedAt: { $lt: ago(3 * 60e3) } }, { $set: { status: 'unknown', updatedAt: new Date() } });
      // 차감했는데 분석이 끝났다는 연락이 15분 동안 없음 → 돌려줌
      const each = async (list, fn) => { for (const d of list) { try { await fn(d); } catch (e) { console.error('[3D 적립금] 정리 중 오류:', tagOf(d._id), e.message); } } };   // 하나가 막혀도 나머지는 계속
      await each(await col().find({ status: 'charged', chargedAt: { $lt: ago(CONFIRM_MS) } }).limit(20).toArray(), (d) => refund(d._id, 'no-confirm'));
      // 차감 결과를 모름 → 내역에 있으면 돌려주고, 10분이 지나도 없으면 차감 안 된 것으로
      await each(await col().find({ status: 'unknown', updatedAt: { $lt: ago(60e3) } }).sort({ createdAt: 1 }).limit(20).toArray(), async (d) => {
        if (await memberBusy(d.memberId)) return;
        if (await chargeSeen(d)) {
          const r = await col().updateOne({ _id: d._id, status: 'unknown' }, { $set: { status: 'charged', chargedAt: d.createdAt, updatedAt: new Date() } });
          if (r.modifiedCount) await refund(d._id, 'unknown');
        } else if (Date.now() - new Date(d.createdAt).getTime() > 10 * 60e3) {
          await col().updateOne({ _id: d._id, status: 'unknown' }, { $set: { status: 'failed', reason: 'not-found', updatedAt: new Date() } });
        }
      });
      // 환불 결과를 모름 → 내역에 환불이 있으면 끝, 없으면 다시 (다섯 번까지)
      await each(await col().find({ status: { $in: ['refunding', 'refund-unknown'] }, updatedAt: { $lt: ago(3 * 60e3) } }).sort({ createdAt: 1 }).limit(20).toArray(), async (d) => {
        if (await memberBusy(d.memberId)) return;
        if (await refundSeen(d)) await col().updateOne({ _id: d._id, status: d.status }, { $set: { status: 'refunded', refundedAt: new Date(), updatedAt: new Date() } });
        else if ((d.refundTries || 0) >= 5) {
          await col().updateOne({ _id: d._id, status: d.status }, { $set: { status: 'refund-failed', updatedAt: new Date() } });
          console.error('[3D 적립금] ★ 환불 다섯 번 실패 — 직접 확인 필요:', tagOf(d._id), mask(d.memberId));
        } else {
          const r = await col().updateOne({ _id: d._id, status: d.status }, { $set: { status: 'charged', updatedAt: new Date() } });
          if (r.modifiedCount) await refund(d._id, 'retry');
        }
      });
    } catch (e) {
      console.error('[3D 적립금] 정리 오류:', e.message);
    } finally {
      sweeping = false;
    }
  }

  // ── 라우트 ──
  const guard = (req, res, next) => {
    res.set('Cache-Control', 'no-store');
    if (!enabled()) return res.status(503).json({ ok: false, reason: 'off' });
    const op = req.params.op, b = req.body || {}, t = String(req.get('x-room3d-time') || '');
    if (!OPS.includes(op)) return res.status(404).json({ ok: false, reason: 'op' });
    const age = Math.abs(Date.now() / 1000 - Number(t));
    if (!/^\d{10}$/.test(t) || !(age <= SIGN_AGE)) return res.status(401).json({ ok: false, reason: 'time' });
    const chargeId = typeof b.chargeId === 'string' ? b.chargeId : '', memberId = typeof b.memberId === 'string' ? b.memberId : '';
    if (!sameText(req.get('x-room3d-sign') || '', signOf(secret(), op, t, chargeId, memberId))) return res.status(401).json({ ok: false, reason: 'sign' });
    next();
  };
  app.post('/api/room3d/points/:op', guard, async (req, res) => {
    const op = req.params.op, { chargeId, memberId } = req.body || {};
    try {
      if (op === 'balance') {
        if (!validMember(memberId)) return res.status(400).json({ ok: false, reason: 'input' });
        const balance = await balanceOf(memberId);
        return res.json(balance === null ? { ok: false, reason: 'nomember' } : { ok: true, balance, price: PRICE });
      }
      if (!validCharge(chargeId)) return res.status(400).json({ ok: false, reason: 'input' });
      if (op === 'charge') {
        if (!validMember(memberId)) return res.status(400).json({ ok: false, reason: 'input' });
        return res.json(await inLane(memberId, () => charge(chargeId, memberId)));
      }
      if (op === 'confirm') {
        const d = docOf(await col().findOneAndUpdate({ _id: chargeId, status: 'charged' }, { $set: { status: 'done', doneAt: new Date(), updatedAt: new Date() } }, { returnDocument: 'after' }));
        if (d) return res.json({ ok: true });
        const x = await col().findOne({ _id: chargeId });
        return res.json(x && x.status === 'done' ? { ok: true, again: true } : { ok: false, reason: (x && x.status) || 'none' });
      }
      const st = await refund(chargeId, 'analysis-failed');   // op === 'refund'
      return res.json({ ok: st === 'refunded' || st === 'refund-unknown', status: st });
    } catch (e) {
      console.error('[3D 적립금] 오류:', op, e.message);
      return res.status(500).json({ ok: false, reason: 'error' });
    }
  });

  try { col().createIndex({ memberId: 1, day: 1 }).catch(() => {}); col().createIndex({ status: 1, updatedAt: 1 }).catch(() => {}); col().createIndex({ expireAt: 1 }, { expireAfterSeconds: 0 }).catch(() => {}); } catch (e) { /* DB 준비 전 */ }
  if (!deps.noTimer) { setTimeout(sweep, 60 * 1000); setInterval(sweep, SWEEP_MS); }
  console.log(`✅ [3D 적립금] 라우트 등록 완료 · 1회 ${PRICE}원 · 하루 ${DAILY}번 · ${enabled() ? '켜짐' : '꺼짐 (ROOM3D_POINTS_SECRET 없음)'}`);
  return { sweep, charge, refund };
}

module.exports = { mount, COLLECTION };

// 테스트용 내부 진입점 (라우트에는 쓰지 않는다)
module.exports.__internals = { signOf, kstDay, addDays, tagOf, PRICE, DAILY, REASON };
