// 前端并发语义测试：无浏览器环境，用最小 DOM 桩加载页面内嵌脚本，
// 验证迟到结果不覆盖主视图、且可在迟到面板逐拍核对查询/报告/收包。
// 用法：先渲染首页抽出 <script> 写到 /tmp/page.js，再 node tests/test_frontend_logic.js
const fs = require('fs');
const vm = require('vm');

const failures = [];
function check(name, cond, detail) {
  console.log(`[${cond ? 'PASS' : 'FAIL'}] ${name}` + (!cond && detail ? `  -> ${detail}` : ''));
  if (!cond) failures.push(name);
}

// ---- 最小 DOM 桩：只实现页面脚本用到的接口 ----
const elements = {};
function makeEl(id) {
  return {
    id, innerHTML: '', textContent: '', style: {}, checked: false,
    querySelector() { return makeEl('q-' + id); },
    appendChild() {},
  };
}
const ids = ['epoch', 'beat', 'queued', 'decoders', 'queries-panel', 'query-table',
  'matrix', 'packets', 'log', 'late-panel', 'late-panel-card', 'show-all-pkts'];
for (const id of ids) elements[id] = makeEl(id);
global.document = {
  getElementById: (id) => elements[id] || makeEl(id),
  querySelector: () => makeEl('selector'),
  createElement: () => makeEl('dyn'),
};
global.alert = (m) => { throw new Error('unexpected alert: ' + m); };

// ---- 拦截 fetch：按预置队列返回响应，模拟两个标签页的乱序返回 ----
const fetchQueue = [];
global.fetch = async () => {
  const next = fetchQueue.shift();
  return { json: async () => next };
};

const rawSrc = fs.readFileSync('/tmp/page.js', 'utf8');
const bridge = `
globalThis.__page = {
  getSnap: () => snap, setSnap: (v) => { snap = v; },
  getLate: () => lateResults, act, dismissLate, clearLate,
};
`;
vm.runInThisContext(rawSrc + bridge);
const page = globalThis.__page;

// 初始为第 1 轮第 0 拍
check('初始主视图为第 1 轮第 0 拍',
  page.getSnap().epoch === 1 && page.getSnap().beat === 0);

function mkSnap(epoch, beat, extra) {
  const groups = [{ id: 'G1' }, { id: 'G2' }, { id: 'G3' }];
  const ports = [{ id: 'P1' }, { id: 'P2' }];
  const gids = groups.map(g => g.id);
  const matrix = {};
  const membership = {};
  for (const p of ports) {
    matrix[p.id] = {};
    membership[p.id] = {};
    for (const g of gids) {
      matrix[p.id][g] = { state: p.id === 'P1' && g === 'G1' ? 'pending' : 'on', deadline: null };
      membership[p.id][g] = g === 'G1' ? ['D2'] : [];
    }
  }
  return Object.assign({
    seq: mkSnap._seq++,
    epoch, beat,
    groups, ports,
    decoders: [{ id: 'D2', port: 'P1', subs: ['G1'] }],
    matrix, membership,
    packets: beat > 0 ? [{ beat, port: 'P1', group: 'G1', dst: '239.1.1.1' }] : [],
    events: [
      { beat, kind: 'query', port: 'P1', group: 'G1', actor: '交换机', text: `q@${epoch}-${beat}` },
      { beat, kind: 'report', port: 'P1', group: 'G1', actor: 'D2', text: `r@${epoch}-${beat}` },
    ],
    queries: beat > 0 ? [{ beat, port: 'P1', scope: 'G1', reason: 'leave', deadline: beat + 2 }] : [],
    queued_ops: [], window_beats: 3,
  }, extra || {});
}
mkSnap._seq = 1;

(async () => {
  // 1) 主视图先推进到第 3 拍（操作序号 1/2/3）
  for (const b of [1, 2, 3]) {
    fetchQueue.push({ ok: true, snap: mkSnap(1, b) });
    await page.act('tick');
  }
  check('三次推进后主视图在第 3 拍',
    page.getSnap().epoch === 1 && page.getSnap().beat === 3
    && page.getSnap().seq === 3);
  check('无迟到结果时面板隐藏', elements['late-panel-card'].style.display === 'none');

  // 2) 另一标签页较早的 tick 响应（序号 2、第 2 拍）迟到：主视图不被覆盖
  fetchQueue.push({ ok: true, snap: mkSnap(1, 2, { seq: 2 }) });
  await page.act('tick');
  check('迟到的第 2 拍响应不覆盖主视图（仍为第 3 拍）',
    page.getSnap().epoch === 1 && page.getSnap().beat === 3
    && page.getSnap().seq === 3);
  check('迟到结果进入独立面板，面板显示',
    page.getLate().length === 1 && elements['late-panel-card'].style.display !== 'none');
  const cardHtml = elements['late-panel'].innerHTML;
  check('迟到卡片可核对该拍查询', cardHtml.includes('组成员查询 G1'));
  check('迟到卡片可核对该拍成员报告（D2）', cardHtml.includes('D2'));
  check('迟到卡片可核对该拍 UDP 实收', cardHtml.includes('●') && cardHtml.includes('P1'));
  check('迟到卡片标明轮次与拍号', cardHtml.includes('第 1 轮 · 第 2 拍'));
  check('迟到卡片提示主视图当前位置', cardHtml.includes('第 1 轮 · 第 3 拍'));

  // 3) 迟到的复位响应（序号 3、第 2 轮第 0 拍，物理上仍早于主视图序号 4+）：
  //    轮次更新但序号更旧，只能进迟到面板，不能覆盖主视图
  fetchQueue.push({ ok: true, snap: mkSnap(2, 0, { seq: 2, packets: [] }) });
  await page.act('reset');
  check('迟到的旧轮次复位响应不覆盖主视图（轮次标签不是新旧依据）',
    page.getSnap().epoch === 1 && page.getSnap().beat === 3
    && page.getSnap().seq === 3);
  check('第二条迟到结果入队', page.getLate().length === 2);
  check('复位迟到卡片标明第 2 轮第 0 拍',
    elements['late-panel'].innerHTML.includes('第 2 轮 · 第 0 拍'));

  // 4) 真正更新的响应（序号 4、第 4 拍）正常采用为主视图
  fetchQueue.push({ ok: true, snap: mkSnap(1, 4, { seq: 4 }) });
  await page.act('tick');
  check('更新的第 4 拍响应采用为主视图',
    page.getSnap().epoch === 1 && page.getSnap().beat === 4
    && page.getSnap().seq === 4);
  check('采用新响应不清空迟到面板', page.getLate().length === 2);

  // 5) 同轮同拍响应（序号 5，仅排队了入组操作）采用，视图保持最新
  fetchQueue.push({ ok: true, snap: mkSnap(1, 4, { seq: 5, queued_ops: [{ op: 'join' }] }) });
  await page.act('join', { decoder: 'D3', group: 'G1' });
  check('更新的同拍排队响应被采用（可见排队数）',
    page.getSnap().beat === 4 && page.getSnap().seq === 5
    && page.getSnap().queued_ops.length === 1);

  // 6) 移除单条 / 清空迟到结果
  const seq = page.getLate()[0].seq;
  page.dismissLate(seq);
  check('可单独移除一条迟到结果', page.getLate().length === 1);
  page.clearLate();
  check('可清空全部迟到结果并重新隐藏面板',
    page.getLate().length === 0 && elements['late-panel-card'].style.display === 'none');

  // 7) 真正更新的复位响应（序号 6、第 3 轮第 0 拍）采用为主视图
  fetchQueue.push({ ok: true, snap: mkSnap(3, 0, { seq: 6, packets: [] }) });
  await page.act('reset');
  check('更新轮次的复位响应采用为主视图（第 3 轮第 0 拍）',
    page.getSnap().epoch === 3 && page.getSnap().beat === 0);
  check('页头轮次/拍号同步刷新',
    String(elements.epoch.textContent) === '3' && String(elements.beat.textContent) === '0');

  console.log();
  if (failures.length) {
    console.log(`${failures.length} 项失败：${failures.join('、')}`);
    process.exit(1);
  }
  console.log('前端并发逻辑测试全部通过 ✔');
})();
