// Popup chi tiết xe trên bản đồ + ghim xe (15/12). Mã này chạy trong dải chú giải màu (panel Business Charts ngay trên bản đồ).
// - Trỏ vào xe: bảng nổi của Grafana, thêm dòng nhắc ở cuối. Bấm vào xe: đọc mã xe từ bảng nổi (dòng "Xe"), đóng nó, mở popup.
//   Phụ thuộc cấu trúc bảng nổi của Grafana 13 (TIP bên dưới): nâng cấp Grafana thì thử lại hai thao tác này.
// - Số liệu popup chỉ lấy khi mở xe hoặc bấm "Cập nhật" (load), nên đang đọc không bị đổi. Tự gọi /api/ds/query thay vì dùng query của
//   panel, vì Grafana không chạy query của panel đang bị cuộn khuất. build_dashboards.py điền __DS__, __SQL_XE__, __SQL_LS__.
// - Xe ghim: biến ẩn "ghim" (mã xe cách nhau bằng dấu phẩy), nhớ trong trình duyệt (localStorage).
const { locationService: ls, replaceVariables } = context.grafana;
const TIP = '[data-testid="data-testid portal-container"]';
const STORE = 'busdelay-ghim';
const S = window.__bdXe || (window.__bdXe = { tab: 'xe', snap: null, pins: null });
const el = (tag, css, text) => {   // chữ luôn qua textContent, không chèn HTML từ dữ liệu
  const e = document.createElement(tag);
  if (css) e.style.cssText = css;
  if (text !== undefined && text !== null) e.textContent = text;
  return e;
};
const COLOR = { 'Sớm': '#5794F2', 'Đúng giờ': '#73BF69', 'Trễ nhẹ': '#FF9830', 'Trễ nghiêm trọng': '#F2495C',
  'Trễ bất thường': '#F2495C', 'Đứng yên': '#FADE2A', 'Mất kết nối': '#F2F2F2', 'Không rõ': '#8E8E8E' };
const PIN = '#FF66D9';
const colorOf = (s) => { const k = Object.keys(COLOR).find((x) => String(s || '').startsWith(x)); return k ? COLOR[k] : 'inherit'; };

// ---- chú giải màu
const root = context.panel.chart.getDom();
if (!root.querySelector('.bd-legend')) {
  const g = el('div', 'position:absolute;inset:0;z-index:5;display:flex;flex-wrap:wrap;align-items:center;justify-content:center;gap:4px 16px;font-size:15px;color:#ccccdc');
  g.className = 'bd-legend';
  for (const [mark, color, text] of [['●', COLOR['Sớm'], 'Sớm'], ['●', COLOR['Đúng giờ'], 'Đúng giờ'], ['●', COLOR['Trễ nhẹ'], 'Trễ nhẹ'],
    ['●', COLOR['Trễ nghiêm trọng'], 'Trễ nghiêm trọng'], ['●', COLOR['Mất kết nối'], 'Mất kết nối'], ['●', COLOR['Không rõ'], 'Không rõ'],
    ['!', COLOR['Trễ bất thường'], 'Trễ bất thường'], ['!', COLOR['Đứng yên'], 'Đứng yên'], ['📌', PIN, 'Đã ghim']]) {
    const i = el('span', 'white-space:nowrap');
    i.appendChild(el('b', 'color:' + color + (mark === '!' ? ';font-size:19px' : ''), mark));
    i.appendChild(document.createTextNode(' ' + text));
    g.appendChild(i);
  }
  root.appendChild(g);
}

// ---- xe đã ghim
const pinsNow = () => replaceVariables('${ghim}').split(',').filter(Boolean);
if (S.pins === null) {   // lần đầu mở trang: lấy lại các xe đã ghim từ trình duyệt
  S.pins = pinsNow();
  const saved = (localStorage.getItem(STORE) || '').split(',').filter(Boolean);
  if (!S.pins.length && saved.length) { S.pins = saved; setTimeout(() => ls.partial({ 'var-ghim': saved.join(',') }, true), 0); }
}
const togglePin = (xe) => {
  S.pins = S.pins.includes(xe) ? S.pins.filter((x) => x !== xe) : [...S.pins, xe];
  localStorage.setItem(STORE, S.pins.join(','));
  ls.partial({ 'var-ghim': S.pins.join(',') }, true);
  render();
};

// ---- popup, nằm trong khung bản đồ
const SQL = { xe: __SQL_XE__, ls: __SQL_LS__ };
const load = async (xe) => {
  const quoted = "'" + xe.replace(/'/g, "''") + "'";
  const queries = Object.entries(SQL).map(([refId, q]) => ({ refId, datasource: __DS__, format: 'table', rawQuery: true, editorMode: 'code',
    rawSql: replaceVariables(q).split('__XE__').join(quoted) }));
  const ticket = S.ticket = (S.ticket || 0) + 1;   // bấm nhanh nhiều xe: chỉ nhận kết quả của lần bấm cuối
  let snap;
  try {
    const res = await fetch('/api/ds/query', { method: 'POST', headers: { 'Content-Type': 'application/json' },
      body: JSON.stringify({ queries, from: 'now-1h', to: 'now' }) });
    const out = (await res.json()).results || {};
    const rows = (id) => {
      const r = out[id];
      if (!r || r.error) throw new Error((r && r.error) || 'HTTP ' + res.status);
      const f = r.frames && r.frames[0];
      if (!f || !f.data.values.length) return [];
      const names = f.schema.fields.map((x) => x.name);
      return f.data.values[0].map((_, i) => Object.fromEntries(names.map((n, c) => [n, f.data.values[c][i]])));
    };
    const a = rows('xe')[0] || {};
    snap = { xe, at: a.at, info: a['Xe'] ? a : null, trips: rows('ls') };
  } catch (e) {
    snap = { xe, error: String(e.message || e) };
  }
  if (ticket === S.ticket && S.snap && S.snap.xe === xe) { S.snap = snap; render(); }
};
const popup = () => {
  let p = document.querySelector('.bd-xe');
  if (p) return p;
  let host = document.querySelector('.ol-viewport');
  host = host && host.parentElement;
  while (host && getComputedStyle(host).position !== 'relative') host = host.parentElement;
  if (!host) return null;   // bản đồ chưa vẽ xong: lần chạy sau
  p = el('div', 'position:absolute;inset:9%;z-index:10;display:none;flex-direction:column;background:#181b1f;color:#ccccdc;color-scheme:dark;'
    + 'border:1px solid rgba(204,204,220,.25);border-radius:6px;box-shadow:0 8px 32px rgba(0,0,0,.6);font-size:13px;line-height:1.45;overflow:hidden');
  p.className = 'bd-xe';
  host.appendChild(p);
  return p;
};
const select = (v) => {
  S.snap = v ? { xe: v, loading: true } : null;
  render();
  if (v) load(v);
};
const btn = (text, title, on) => {
  const b = el('button', 'background:transparent;border:1px solid rgba(204,204,220,.25);border-radius:3px;color:inherit;cursor:pointer;padding:2px 8px;font-size:12px', text);
  b.title = title; b.type = 'button';
  b.onclick = on;
  return b;
};

const infoTab = (d) => {
  const w = el('div', 'height:100%;box-sizing:border-box;overflow:auto;padding:8px 16px');
  w.className = 'bd-scroll';
  const on = S.pins.includes(d.xe);
  const top = el('div', 'display:flex;align-items:center;gap:10px;padding:4px 0 8px');
  top.appendChild(el('span', 'font-size:15px;font-weight:600', 'Xe ' + d.xe));
  const pin = btn(on ? '📌 Bỏ ghim' : '📌 Ghim', on ? 'Bỏ đánh dấu xe này' : 'Đánh dấu xe này trên bản đồ; lọc lại bằng Trạng thái = Ghim', () => togglePin(d.xe));
  if (on) pin.style.borderColor = pin.style.color = PIN;
  top.appendChild(pin);
  w.appendChild(top);
  if (!d.info) {
    w.appendChild(el('div', 'padding:12px 0', 'Xe không chạy tại giờ đang xem. Hành trình trong ngày vẫn có ở thẻ bên cạnh.'));
    return w;
  }
  for (const k of ['Tuyến', 'Trạng thái', 'Cờ', 'Trễ (phút)', 'Trạm vừa qua', 'Qua lúc', 'Trạm kế tiếp (sắp tới)', 'Dự kiến đến trạm kế tiếp',
    'So với xe cùng tuyến', 'Thời điểm (Boston)']) {
    const v = d.info[k];
    if (v === null || v === undefined || v === '') continue;
    const r = el('div', 'display:flex;gap:10px;padding:5px 0;border-bottom:1px solid rgba(204,204,220,.08)');
    r.appendChild(el('div', 'flex:0 0 35%;color:rgba(204,204,220,.65)', k === 'Thời điểm (Boston)' ? 'Vị trí ghi lúc' : k));
    r.appendChild(el('div', 'flex:1;color:' + (k === 'Trạng thái' || k === 'Cờ' ? colorOf(v) : 'inherit'), v));
    w.appendChild(r);
  }
  return w;
};

const historyTab = (d) => {
  const all = el('div', 'height:100%;display:flex;flex-direction:column');
  all.appendChild(el('div', 'font-size:15px;font-weight:600;padding:12px 16px 6px', 'Xe ' + d.xe));
  const w = el('div', 'flex:1;overflow:auto;min-height:0;padding:0 16px 8px');
  w.className = 'bd-scroll';
  all.appendChild(w);
  if (!d.trips.length) {
    w.appendChild(el('div', '', 'Chưa có lượt qua trạm nào trong ngày, tới giờ đang xem.'));
    return all;
  }
  const t = el('table', 'width:100%;border-collapse:collapse');
  const head = el('tr');
  for (const c of ['Tuyến', 'Trạm đã qua', 'Lịch', 'Thực tế', 'Trạng thái']) {
    head.appendChild(el('th', 'position:sticky;top:0;background:#22252b;text-align:left;padding:4px 6px;font-weight:500', c));
  }
  t.appendChild(head);
  let trip = null;
  for (const r of d.trips) {
    if (r.trip_id !== trip) {
      trip = r.trip_id;
      const g = el('tr');
      const c = el('td', 'padding:6px 6px 2px;color:rgba(204,204,220,.65);border-top:1px solid rgba(204,204,220,.2)', r.trip_label);
      c.colSpan = 5; g.appendChild(c); t.appendChild(g);
    }
    const line = el('tr');
    const td = (x, css) => { const c = el('td', 'padding:3px 6px;vertical-align:top;' + (css || ''), x); line.appendChild(c); return c; };
    td(r.route_id);
    const stop = td(r.stop_name);
    if (r.note) stop.appendChild(el('div', 'color:#FADE2A;font-size:12px', r.note));
    td(r.lich); td(r.qua);
    td(r.status || '–', 'color:' + colorOf(r.status));
    t.appendChild(line);
  }
  w.appendChild(t);
  return all;
};

const render = () => {
  const box = popup();
  if (!box) return;
  const at = [...box.querySelectorAll('.bd-scroll')].map((e) => e.scrollTop);
  box.replaceChildren();
  const d = S.snap;
  box.style.display = d && d.xe ? 'flex' : 'none';
  if (!d || !d.xe) return;
  const bar = el('div', 'display:flex;align-items:center;gap:6px;padding:6px 10px;border-bottom:1px solid rgba(204,204,220,.15)');
  for (const [k, name] of [['xe', 'Xe buýt'], ['ls', 'Lịch sử hành trình xe']]) {
    const t = el('button', 'background:transparent;border:0;color:inherit;cursor:pointer;padding:4px 6px;font-size:14px;border-bottom:2px solid '
      + (S.tab === k ? '#FF9830;font-weight:600' : 'transparent'), name);
    t.type = 'button';
    t.onclick = () => { S.tab = k; render(); };
    bar.appendChild(t);
  }
  const x = btn('✕', 'Đóng', () => select(''));
  x.style.marginLeft = 'auto';
  bar.appendChild(x);
  box.appendChild(bar);
  if (d.loading || d.error) {
    box.appendChild(el('div', 'margin:auto;padding:16px', d.error ? 'Không lấy được số liệu xe ' + d.xe + ': ' + d.error : 'Đang tải xe ' + d.xe + '…'));
    return;
  }
  const sub = el('div', 'display:flex;align-items:center;gap:8px;padding:5px 16px 0;min-height:24px;font-size:12px;color:rgba(204,204,220,.65)');
  sub.appendChild(el('span', '', 'Số liệu lúc ' + d.at + ' (giờ Boston)'));
  const up = btn('Cập nhật', 'Lấy số liệu mới nhất', () => { up.textContent = 'Đang lấy…'; load(d.xe); });
  up.style.marginLeft = 'auto';
  sub.appendChild(up);
  box.appendChild(sub);
  const body = el('div', 'flex:1;min-height:0');
  body.appendChild(S.tab === 'xe' ? infoTab(d) : historyTab(d));
  box.appendChild(body);
  box.querySelectorAll('.bd-scroll').forEach((e, i) => { e.scrollTop = at[i] || 0; });
};

if (S.snap && !document.querySelector('.bd-xe')) render();   // Grafana vẽ lại khung bản đồ: dựng lại popup đang mở

// ---- bảng nổi của Grafana trên bản đồ
const mapTip = () => {
  for (const t of document.querySelectorAll(TIP + ' table')) {
    const th = [...t.querySelectorAll('th')].find((x) => x.textContent === 'Xe');
    if (!th || !th.nextElementSibling) continue;
    S.tipXe = th.nextElementSibling.textContent.trim() || S.tipXe;   // bản đồ làm mới thì Grafana xóa trắng bảng nổi đang mở: nhớ xe vừa hiện
    return { table: t, xe: S.tipXe || '' };
  }
  S.tipXe = '';
  return null;
};
const hint = () => {
  const m = mapTip();
  if (!m || m.table.parentElement.querySelector('.bd-hint')) return;
  const h = el('div', 'text-align:center;font-style:italic;padding:8px 4px 4px;color:rgba(204,204,220,.85)', 'Click vào xe để xem chi tiết');
  h.className = 'bd-hint';
  m.table.parentElement.appendChild(h);
};
// Bấm vào xe thì Grafana cũng ghim bảng nổi lại (hiện thêm nút Close, chậm hơn cú bấm một chút): đóng nó để không đè lên popup
const closeTip = () => {
  if (Date.now() > (S.closeUntil || 0)) return;
  const m = mapTip();
  const dialog = m && m.table.closest('[role="dialog"]');
  const close = dialog && dialog.querySelector('button[aria-label="Close"]');
  if (close) close.click();
};
const watch = new MutationObserver(() => { hint(); closeTip(); });
const portal = document.querySelector(TIP);
if (portal) watch.observe(portal, { childList: true, subtree: true, characterData: true });

let down = null;
const onDown = (e) => { down = [e.clientX, e.clientY]; };
const onClick = (e) => {
  if (!e.isTrusted || !e.target.closest || e.target.closest('.bd-xe, ' + TIP)) return;   // closeTip tự bấm nút Close: không tính
  const open = !!S.snap;
  if (!e.target.closest('.ol-viewport') || e.target.closest('.ol-control')) { if (open) select(''); return; }   // bấm ra ngoài: đóng
  if (!down || Math.hypot(e.clientX - down[0], e.clientY - down[1]) > 5) return;   // kéo bản đồ
  const pick = (m) => {
    S.closeUntil = Date.now() + 3000;
    for (const ms of [50, 200, 500, 1000, 2000]) setTimeout(closeTip, ms);
    select(m.xe);
  };
  const now = mapTip();   // đang trỏ vào xe thì bảng nổi đã có sẵn; màn hình cảm ứng thì phải chờ
  if (now) pick(now);
  else setTimeout(() => { const m = mapTip(); if (m) pick(m); else if (open) select(''); }, 250);
};
// Không dùng unsubscribe của plugin: khi panel này bị cuộn khuất, plugin gỡ ra mà không gắn lại, bấm vào xe sẽ không ăn.
// Mỗi lần chạy lại thì tự thay bộ cũ; ở trang khác không có bản đồ thì các hàm này không làm gì.
if (S.off) S.off();
document.addEventListener('pointerdown', onDown, true);
document.addEventListener('click', onClick, true);
S.off = () => {
  watch.disconnect();
  document.removeEventListener('pointerdown', onDown, true);
  document.removeEventListener('click', onClick, true);
};
return {};
