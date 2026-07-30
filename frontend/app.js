// Visualizer client. Connects to the C++ WebSocket server, keeps a short price
// history per symbol, and draws it on a plain canvas.
//
// No charting library on purpose: the whole page is served by the C++ binary
// itself, so it has to work with no CDN and no network beyond localhost.

(function () {
  'use strict';

  const MAX_POINTS = 300;          // ~30s of history at 100ms snapshots
  const history = new Map();       // symbol -> [{t, last}]
  let latest = {};                 // symbol -> most recent stats object
  let selected = null;
  let ws = null;
  let reconnectDelay = 500;

  const els = {
    dot: document.getElementById('dot'),
    status: document.getElementById('status'),
    ticks: document.getElementById('m-ticks'),
    dropped: document.getElementById('m-dropped'),
    symbols: document.getElementById('m-symbols'),
    rate: document.getElementById('m-rate'),
    select: document.getElementById('symbol-select'),
    chartLast: document.getElementById('chart-last'),
    canvas: document.getElementById('chart'),
    tbody: document.querySelector('#table tbody'),
  };

  // ---- snapshot rate ------------------------------------------------------
  let snapCount = 0;
  let lastRateAt = performance.now();
  setInterval(() => {
    const now = performance.now();
    const rate = (snapCount * 1000) / (now - lastRateAt);
    els.rate.textContent = rate.toFixed(1);
    snapCount = 0;
    lastRateAt = now;
  }, 1000);

  // ---- websocket ----------------------------------------------------------
  function connect() {
    const proto = location.protocol === 'https:' ? 'wss:' : 'ws:';
    ws = new WebSocket(`${proto}//${location.host}/ws`);

    ws.onopen = () => {
      setStatus(true, 'connected');
      reconnectDelay = 500;
    };

    ws.onclose = () => {
      setStatus(false, `disconnected — retrying in ${reconnectDelay}ms`);
      setTimeout(connect, reconnectDelay);
      reconnectDelay = Math.min(reconnectDelay * 2, 10000);
    };

    ws.onerror = () => ws.close();

    ws.onmessage = (ev) => {
      let msg;
      try {
        msg = JSON.parse(ev.data);
      } catch (e) {
        return;
      }
      if (msg.type !== 'snapshot') return;
      onSnapshot(msg);
    };
  }

  function setStatus(up, text) {
    els.dot.className = 'dot ' + (up ? 'up' : 'down');
    els.status.textContent = text;
  }

  // ---- snapshot handling --------------------------------------------------
  function onSnapshot(msg) {
    snapCount++;
    latest = msg.symbols || {};

    const tMs = msg.timestamp_ns / 1e6;
    for (const [sym, s] of Object.entries(latest)) {
      if (!history.has(sym)) history.set(sym, []);
      const h = history.get(sym);
      h.push({ t: tMs, last: s.last });
      if (h.length > MAX_POINTS) h.shift();
    }

    if (msg.metrics) {
      els.ticks.textContent = fmtInt(msg.metrics.ticks_ingested);
      els.dropped.textContent = fmtInt(msg.metrics.ticks_dropped);
    }
    els.symbols.textContent = Object.keys(latest).length;

    syncSymbolOptions();
    renderTable();
    drawChart();
  }

  function syncSymbolOptions() {
    const names = Object.keys(latest).sort();
    const current = Array.from(els.select.options).map((o) => o.value);
    if (names.join(',') === current.join(',')) return;

    els.select.innerHTML = '';
    for (const n of names) {
      const opt = document.createElement('option');
      opt.value = n;
      opt.textContent = n;
      els.select.appendChild(opt);
    }
    if (!selected || !names.includes(selected)) selected = names[0] || null;
    if (selected) els.select.value = selected;
  }

  els.select.addEventListener('change', () => {
    selected = els.select.value;
    drawChart();
  });

  // ---- table --------------------------------------------------------------
  const prevLast = new Map();

  function renderTable() {
    const names = Object.keys(latest).sort();
    const rows = names.map((sym) => {
      const s = latest[sym];
      const prev = prevLast.get(sym);
      const dir = prev === undefined || s.last === prev ? '' : (s.last > prev ? 'up' : 'down');
      prevLast.set(sym, s.last);
      return `<tr>
        <td>${sym}</td>
        <td class="${dir}">${fmt(s.last)}</td>
        <td>${fmt(s.open)}</td>
        <td>${fmt(s.high)}</td>
        <td>${fmt(s.low)}</td>
        <td>${fmt(s.vwap)}</td>
        <td>${fmt(s.volume, 4)}</td>
        <td>${fmt(s.stddev_window, 4)}</td>
        <td>${fmtInt(s.trade_count)}</td>
      </tr>`;
    });
    els.tbody.innerHTML = rows.join('');
  }

  // ---- chart --------------------------------------------------------------
  function drawChart() {
    const canvas = els.canvas;
    const ctx = canvas.getContext('2d');

    // Match the backing store to the CSS size so lines are crisp on HiDPI.
    const dpr = window.devicePixelRatio || 1;
    const cssW = canvas.clientWidth;
    const cssH = canvas.clientHeight;
    if (canvas.width !== cssW * dpr || canvas.height !== cssH * dpr) {
      canvas.width = cssW * dpr;
      canvas.height = cssH * dpr;
    }
    ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
    ctx.clearRect(0, 0, cssW, cssH);

    const data = selected ? history.get(selected) : null;
    if (!data || data.length < 2) {
      els.chartLast.textContent = '—';
      return;
    }

    els.chartLast.textContent = fmt(data[data.length - 1].last);

    const pad = { l: 62, r: 12, t: 12, b: 22 };
    const w = cssW - pad.l - pad.r;
    const h = cssH - pad.t - pad.b;

    let min = Infinity, max = -Infinity;
    for (const p of data) {
      if (p.last < min) min = p.last;
      if (p.last > max) max = p.last;
    }
    if (min === max) { min -= 1; max += 1; }   // flat series still needs a range
    const span = max - min;
    min -= span * 0.08;
    max += span * 0.08;

    const x = (i) => pad.l + (i / (data.length - 1)) * w;
    const y = (v) => pad.t + h - ((v - min) / (max - min)) * h;

    // grid + axis labels
    ctx.strokeStyle = '#262d36';
    ctx.fillStyle = '#7d8894';
    ctx.font = '11px ui-monospace, monospace';
    ctx.lineWidth = 1;
    ctx.textAlign = 'right';
    for (let i = 0; i <= 4; i++) {
      const v = min + ((max - min) * i) / 4;
      const yy = Math.round(y(v)) + 0.5;
      ctx.beginPath();
      ctx.moveTo(pad.l, yy);
      ctx.lineTo(pad.l + w, yy);
      ctx.stroke();
      ctx.fillText(fmt(v), pad.l - 8, yy + 4);
    }

    // price line
    ctx.strokeStyle = '#4fd1c5';
    ctx.lineWidth = 1.5;
    ctx.beginPath();
    data.forEach((p, i) => (i === 0 ? ctx.moveTo(x(i), y(p.last)) : ctx.lineTo(x(i), y(p.last))));
    ctx.stroke();

    // soft fill under the line
    ctx.lineTo(x(data.length - 1), pad.t + h);
    ctx.lineTo(x(0), pad.t + h);
    ctx.closePath();
    ctx.fillStyle = 'rgba(79, 209, 197, 0.08)';
    ctx.fill();
  }

  window.addEventListener('resize', drawChart);

  // ---- formatting ---------------------------------------------------------
  function fmt(v, digits = 2) {
    if (v === undefined || v === null || Number.isNaN(v)) return '—';
    return v.toLocaleString(undefined, {
      minimumFractionDigits: digits,
      maximumFractionDigits: digits,
    });
  }

  function fmtInt(v) {
    if (v === undefined || v === null) return '0';
    return Number(v).toLocaleString();
  }

  connect();
})();
