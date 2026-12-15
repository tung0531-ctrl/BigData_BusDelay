// Khung "Chi tiết xe" cạnh bản đồ (15/12). Chạy trong panel Business Charts: plugin cho chạy mã mỗi khi có số liệu mới (10 giây).
// Query: A = xe tại giờ đang xem (luôn 1 dòng, có cột xe, at), B = hành trình trong ngày, C = thay đổi trạng thái.
// Số liệu đang đọc được giữ nguyên (S.snap) tới khi người dùng bấm "Cập nhật" hoặc chọn xe khác; số mới nằm chờ ở S.latest.
const ls = context.grafana.locationService;
const root = context.panel.chart.getDom();
const rows = (ref) => {
  const f = context.panel.data.series.find((s) => s.refId === ref);
  if (!f || !f.fields.length) return [];
  const cols = f.fields.map((x) => [x.name, Array.from(x.values)]);
  return cols[0][1].map((_, i) => Object.fromEntries(cols.map(([n, v]) => [n, v[i]])));
};
const el = (tag, css, text) => {   // chữ luôn qua textContent, không chèn HTML từ dữ liệu
  const e = document.createElement(tag);
  if (css) e.style.cssText = css;
  if (text !== undefined && text !== null) e.textContent = text;
  return e;
};
const COLOR = { 'Sớm': '#5794F2', 'Đúng giờ': '#73BF69', 'Trễ nhẹ': '#FF9830', 'Trễ nghiêm trọng': '#F2495C',
  'Trễ bất thường': '#F2495C', 'Đứng yên': '#FADE2A', 'Mất kết nối': '#F2F2F2', 'Không rõ': '#8E8E8E' };
const colorOf = (s) => { const k = Object.keys(COLOR).find((x) => String(s || '').startsWith(x)); return k ? COLOR[k] : 'inherit'; };

let box = root.querySelector('.bd-xe');
if (!box) {
  box = el('div', 'position:absolute;inset:0;z-index:5;display:flex;flex-direction:column;background:#181b1f;color:#ccccdc;color-scheme:dark;font-size:13px;line-height:1.45');
  box.className = 'bd-xe';
  root.appendChild(box);
}
const S = box._s || (box._s = { tab: 'xe', snap: null, latest: null });
const a = rows('A')[0] || {};
S.latest = { xe: a.xe || '', at: a.at, info: a['Xe'] ? a : null, trips: rows('B'), events: rows('C') };
const changed = !S.snap || S.snap.xe !== S.latest.xe;
if (changed) S.snap = S.latest;

const select = (v) => ls.partial({ 'var-xe': v }, true);
const btn = (text, title, on) => {
  const b = el('button', 'background:transparent;border:1px solid rgba(204,204,220,.25);border-radius:3px;color:inherit;cursor:pointer;padding:2px 8px;font-size:12px', text);
  b.title = title; b.type = 'button';
  b.onclick = on;
  return b;
};

const infoTab = (d) => {
  const w = el('div', 'height:100%;box-sizing:border-box;overflow:auto;padding:8px 12px');
  w.className = 'bd-scroll';
  if (!d.info) {
    w.appendChild(el('div', 'padding:12px 0', 'Xe không chạy tại giờ đang xem. Hành trình trong ngày vẫn có ở thẻ bên cạnh.'));
    return w;
  }
  for (const k of ['Tuyến', 'Trạng thái', 'Cờ', 'Trễ (phút)', 'Trạm vừa qua', 'Qua lúc', 'Trạm kế tiếp (sắp tới)', 'Dự kiến đến trạm kế tiếp',
    'So với xe cùng tuyến', 'Thời điểm (Boston)']) {
    const v = d.info[k];
    if (v === null || v === undefined || v === '') continue;
    const r = el('div', 'display:flex;gap:10px;padding:5px 0;border-bottom:1px solid rgba(204,204,220,.08)');
    r.appendChild(el('div', 'flex:0 0 40%;color:rgba(204,204,220,.65)', k === 'Thời điểm (Boston)' ? 'Vị trí ghi lúc' : k));
    r.appendChild(el('div', 'flex:1;color:' + (k === 'Trạng thái' || k === 'Cờ' ? colorOf(v) : 'inherit'), v));
    w.appendChild(r);
  }
  return w;
};

// hai vùng cuộn riêng: hành trình có thể vài trăm dòng, phần thay đổi trạng thái vẫn luôn thấy ở đáy khung
const historyTab = (d) => {
  const all = el('div', 'height:100%;display:flex;flex-direction:column');
  all.appendChild(el('div', 'font-size:15px;font-weight:600;padding:8px 12px 6px', 'Xe ' + d.xe));
  let w = el('div', 'flex:1 1 62%;overflow:auto;min-height:0;padding:0 12px');
  w.className = 'bd-scroll';
  all.appendChild(w);
  if (!d.trips.length) w.appendChild(el('div', '', 'Chưa có lượt qua trạm nào trong ngày, tới giờ đang xem.'));
  else {
    const t = el('table', 'width:100%;border-collapse:collapse');
    const head = el('tr');
    for (const c of ['Tuyến', 'Trạm đã qua', 'Lịch', 'Thực tế', 'Trễ']) {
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
      td(r.delay_min === null ? '–' : r.delay_min, 'color:' + colorOf(r.status));
      t.appendChild(line);
    }
    w.appendChild(t);
  }
  all.appendChild(el('div', 'font-weight:600;padding:8px 12px 4px;border-top:1px solid rgba(204,204,220,.25)', 'Thay đổi trạng thái'));
  w = el('div', 'flex:1 1 38%;overflow:auto;min-height:0;padding:0 12px 8px');
  w.className = 'bd-scroll';
  all.appendChild(w);
  if (!d.events.length) w.appendChild(el('div', '', 'Chưa có.'));
  for (const e of d.events) {
    const r = el('div', 'display:flex;gap:10px;padding:4px 0;border-bottom:1px solid rgba(204,204,220,.08)');
    r.appendChild(el('div', 'flex:0 0 92px;color:rgba(204,204,220,.65)', e.luc));
    const m = el('div', 'flex:1');
    m.appendChild(el('div', 'color:' + colorOf(e.trang_thai), e.trang_thai));
    if (e.chi_tiet) m.appendChild(el('div', 'font-size:12px;color:rgba(204,204,220,.75)', e.chi_tiet));
    r.appendChild(m); w.appendChild(r);
  }
  return all;
};

const render = () => {
  box.replaceChildren();
  const d = S.snap;
  if (!d.xe) {
    box.appendChild(el('div', 'margin:auto;padding:20px;text-align:center;color:rgba(204,204,220,.65)',
      'Bấm vào một xe trên bản đồ để xem chi tiết và lịch sử hành trình.'));
    return;
  }
  const bar = el('div', 'display:flex;align-items:center;gap:6px;padding:6px 8px;border-bottom:1px solid rgba(204,204,220,.15)');
  for (const [k, name] of [['xe', 'Xe buýt'], ['ls', 'Lịch sử hành trình xe']]) {
    const t = el('button', 'background:transparent;border:0;color:inherit;cursor:pointer;padding:4px 6px;font-size:13px;border-bottom:2px solid '
      + (S.tab === k ? '#FF9830;font-weight:600' : 'transparent'), name);
    t.type = 'button';
    t.onclick = () => { S.tab = k; render(); };
    bar.appendChild(t);
  }
  const x = btn('✕', 'Đóng', () => select(''));
  x.style.marginLeft = 'auto';
  bar.appendChild(x);
  box.appendChild(bar);
  const sub = el('div', 'display:flex;align-items:center;gap:8px;padding:5px 12px;font-size:12px;color:rgba(204,204,220,.65)');
  sub.appendChild(el('span', '', 'Xe ' + d.xe + ' · số liệu lúc ' + d.at));
  const up = btn('Cập nhật', 'Lấy số liệu mới nhất', () => {
    const at = [...box.querySelectorAll('.bd-scroll')].map((e) => e.scrollTop);
    S.snap = S.latest; render();
    box.querySelectorAll('.bd-scroll').forEach((e, i) => { e.scrollTop = at[i] || 0; });
  });
  up.className = 'bd-up';
  up.style.marginLeft = 'auto';
  up.style.visibility = S.latest.at !== S.snap.at ? 'visible' : 'hidden';   // chỉ hiện khi có số mới
  sub.appendChild(up);
  box.appendChild(sub);
  const body = el('div', 'flex:1;min-height:0');
  body.appendChild(S.tab === 'xe' ? infoTab(d) : historyTab(d));
  box.appendChild(body);
};
if (changed || !box.firstChild) render();
const up = box.querySelector('.bd-up');
if (up) up.style.visibility = S.latest.at !== S.snap.at ? 'visible' : 'hidden';

// Bấm thẳng vào xe trên bản đồ là mở khung; bấm chỗ trống trên bản đồ là đóng. Đọc mã xe từ liên kết var-xe trong bảng nổi của
// Grafana; nếu Grafana đổi cách hiện bảng nổi thì vẫn mở được bằng cách bấm chính liên kết đó.
let down = null;
const onDown = (e) => { down = [e.clientX, e.clientY]; };
const onClick = (e) => {
  const map = e.target.closest && e.target.closest('.ol-viewport');
  if (!map || e.target.closest('.ol-control') || !down || Math.hypot(e.clientX - down[0], e.clientY - down[1]) > 5) return;
  setTimeout(() => {
    const link = document.querySelector('a[href*="var-xe="]');
    const v = link ? new URL(link.href, location.href).searchParams.getAll('var-xe').pop() : '';
    if (v !== (new URLSearchParams(location.search).get('var-xe') || '')) select(v);
  }, 300);
};
document.addEventListener('pointerdown', onDown, true);
document.addEventListener('click', onClick, true);
return { version: 2, option: {}, notMerge: true, unsubscribe: () => {
  document.removeEventListener('pointerdown', onDown, true);
  document.removeEventListener('click', onClick, true);
} };
