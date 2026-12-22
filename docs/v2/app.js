(async () => {
const $ = id => document.getElementById(id);
const fail = m => { $('msg').textContent = m; };
if (!window.deck || !window.STORM) return fail('The map could not load. Check your connection and reload.');
const { Deck, MapView, BitmapLayer, ScatterplotLayer, ColumnLayer, SimpleMeshLayer, LineLayer, IconLayer, FlyToInterpolator, COORDINATE_SYSTEM } = deck;
const D = window.STORM, DUR = (D.end - D.start) / 1000, MAX = D.maxDepth;
const CALM = matchMedia('(prefers-reduced-motion: reduce)').matches;
const RELIEF = 26;                              // times true height, the same at every zoom
const HOLD = 12 * 60, LIFE = 15 * 60;          // each complaint shows 15 min, fading over the last 3
const RATE = 600;                              // storm seconds per real second at 1x
const clamp = (x, a = 0, b = 1) => Math.min(b, Math.max(a, x));
const mix = (a, b, t) => a + (b - a) * t;

// ---- Data -------------------------------------------------------------
const loadImage = src => new Promise((ok, no) => { const i = new Image(); i.onload = () => ok(i); i.onerror = no; i.src = src; });
const unzip = async b64 => {
  const bytes = Uint8Array.from(atob(b64), c => c.charCodeAt(0));
  return new Uint8Array(await new Response(new Blob([bytes]).stream().pipeThrough(new DecompressionStream('gzip'))).arrayBuffer());
};
let vil, wide, city, steps, lowTex, bowlTex;
try { [vil, wide, city, steps, lowTex, bowlTex] = await Promise.all([unzip(D.vil.gz), loadImage(D.baseWide), loadImage(D.baseCity), unzip(D.mesh.gz), loadImage(D.low), loadImage(D.bowl)]); }
catch (e) { return fail('The map data could not be read. Try a current version of your browser.'); }

// ---- Terrain: one grid, fine over the city and coarse around it --------
const MX = D.mesh.x, MY = D.mesh.y, MW = MX.length, MH = MY.length, C0 = D.mesh.n0, C1 = D.mesh.n1;
const elev = new Float32Array(MW * MH);          // meters
{ const d = new Int16Array(steps.buffer); for (let y = 0; y < MH; y++) { let h = 0; for (let x = 0; x < MW; x++) { h += d[y * MW + x]; elev[y * MW + x] = h / 10; } } }
const worldX = lon => (lon + 180) / 360 * 512, worldY = lat => 256 + 256 / Math.PI * Math.asinh(Math.tan(lat * Math.PI / 180));
function groundAt(lon, lat) {
  const u = C0 + (worldX(lon) - MX[C0]) / (MX[C1] - MX[C0]) * (C1 - C0), v = C0 + (worldY(lat) - MY[C0]) / (MY[C1] - MY[C0]) * (C1 - C0);
  if (u < C0 || v < C0 || u >= C1 || v >= C1) return 0;
  const x = Math.floor(u), y = Math.floor(v), f = u - x, g = v - y, i = y * MW + x;
  return mix(mix(elev[i], elev[i + 1], f), mix(elev[i + MW], elev[i + MW + 1], f), g);
}
// The same vertices carry three drapes (surroundings, city, radar), each with its own texture coordinates
const verts = new Float32Array(MW * MH * 3), normals = new Float32Array(MW * MH * 3);
for (let y = 0, i = 0; y < MH; y++) for (let x = 0; x < MW; x++, i++) { verts[i * 3] = MX[x]; verts[i * 3 + 1] = MY[y]; verts[i * 3 + 2] = elev[i]; normals[i * 3 + 2] = 1; }
function drape(u, v, x0, x1, y0, y1, hole) {
  const uv = new Float32Array(MW * MH * 2), ix = new Uint32Array((x1 - x0) * (y1 - y0) * 6); let k = 0;
  for (let y = 0, i = 0; y < MH; y++) { const vv = v(MY[y]); for (let x = 0; x < MW; x++, i++) { uv[i * 2] = u(MX[x]); uv[i * 2 + 1] = vv; } }
  for (let y = y0; y < y1; y++) for (let x = x0; x < x1; x++) { if (hole && x >= hole[0] && x < hole[1] && y >= hole[0] && y < hole[1]) continue; const a = y * MW + x; ix[k++] = a; ix[k++] = a + MW; ix[k++] = a + 1; ix[k++] = a + 1; ix[k++] = a + MW; ix[k++] = a + MW + 1; }
  return { positions: { value: verts, size: 3 }, normals: { value: normals, size: 3 }, texCoords: { value: uv, size: 2 }, indices: { value: ix.slice(0, k), size: 1 } };
}
const span = (a, b) => x => (x - a) / (b - a), latOf = y => Math.atan(Math.sinh((y - 256) * Math.PI / 256)) * 180 / Math.PI;
const LX = MX.findLastIndex(x => x < worldX(-74.9)) + 1, RX = MX.findIndex(x => x > worldX(-73.1)) - 1, TY = MY.findIndex(y => y < worldY(41.4)), BY = MY.findLastIndex(y => y > worldY(39.9));
const meshWide = drape(span(MX[0], MX[MW - 1]), span(MY[0], MY[MH - 1]), 0, MW - 1, 0, MH - 1, [C0 + 32, C1 - 32]);   // skip what the opaque city drape covers
const meshCity = drape(span(MX[C0], MX[C1]), span(MY[C0], MY[C1]), C0, C1, C0, C1);
const meshRadar = drape(span(worldX(-74.9), worldX(-73.1)), y => (41.4 - latOf(y)) / 1.5, LX, RX, TY, BY);
const calls = D.calls.map(c => ({ p: [c[0], c[1]], g: groundAt(c[0], c[1]), k: D.kinds[c[2]], t: c[3] }));

// Last index whose time is <= t, or -1
const last = (a, t, f) => { let lo = -1, hi = a.length; while (lo + 1 < hi) { const m = (lo + hi) >> 1; f(a[m]) <= t ? lo = m : hi = m; } return lo; };
const first = x => x[0];

function depthAt(s, t) {
  const f = s.f, i = last(f, t, first);
  if (i < 0) return 0;
  if (i + 1 >= f.length) return t - f[i][0] > 90 ? 0 : f[i][1];
  return mix(f[i][1], f[i + 1][1], (t - f[i][0]) / (f[i + 1][0] - f[i][0]));
}
D.sensors.forEach((s, i) => { s.peak = s.f.reduce((m, p) => p[0] >= 0 && p[0] <= DUR && p[1] > m[1] ? p : m, [0, 0]); s.phase = (i * 0.618) % 1; s.g = groundAt(s.p[0], s.p[1]); s.d = 0; });

const clock = t => { const m = Math.floor(13 * 60 + 30 + t / 60 + 1e-6), h = Math.floor(m / 60); return `${(h + 11) % 12 + 1}:${String(m % 60).padStart(2, '0')} ${h < 12 || h > 23 ? 'AM' : 'PM'}`; };
const rainAt = t => { let s = 0, p = 0; for (const [e, v] of D.rain) { if (t >= e) s += v; else { s += v * clamp((t - p) / (e - p)); break; } p = e; } return s; };

// ---- Colors -----------------------------------------------------------
const WATER = [[92, 118, 134], [44, 152, 184], [69, 221, 245], [214, 250, 255]];
function waterColor(d) { const t = clamp(d / MAX) * 3, i = Math.min(2, Math.floor(t)); return WATER[i].map((c, k) => Math.round(mix(c, WATER[i + 1][k], t - i))); }
const RADAR = [[0, 66, 98, 150, 0], [.06, 70, 104, 158, 80], [.3, 91, 134, 196, 128], [.6, 147, 180, 230, 168], [1, 238, 243, 255, 205]];
const LUT = new Uint8Array(256 * 4);
for (let v = 0; v < 256; v++) {
  const n = (v / 16 - 4) / 11; if (n <= 0) continue;
  const x = Math.min(n, 1); let k = 0; while (k < RADAR.length - 2 && RADAR[k + 1][0] < x) k++;
  const a = RADAR[k], b = RADAR[k + 1], f = (x - a[0]) / (b[0] - a[0]);
  for (let c = 0; c < 4; c++) LUT[v * 4 + c] = mix(a[c + 1], b[c + 1], f);
}

// ---- Radar: blend neighbouring frames, then smooth up to 4x resolution -
const GW = D.vil.w, GH = D.vil.h, UP = 4, RW = GW * UP, RH = GH * UP;
const field = new Float32Array(GW * GH), tmp = new Float32Array(RW * GH), radarPx = new Uint8Array(RW * RH * 4);
const spline = []; for (let k = 0; k < UP; k++) { const f = ((k + .5) / UP + .5) % 1; spline.push([(1 - f) ** 3 / 6, (3 * f ** 3 - 6 * f * f + 4) / 6, (-3 * f ** 3 + 3 * f * f + 3 * f + 1) / 6, f ** 3 / 6]); }
function drawRadar(t) {
  const T = D.vil.t, i = Math.max(0, last(T, t, x => x)), j = Math.min(T.length - 1, i + 1), f = j > i ? clamp((t - T[i]) / (T[j] - T[i])) : 0, n = GW * GH, a = i * n, b = j * n;
  let any = 0;
  for (let k = 0; k < n; k++) { const v = vil[a + k] * (1 - f) + vil[b + k] * f; field[k] = v; if (v > 64) any = 1; }
  if (!any) { radarPx.fill(0); return; }
  for (let y = 0; y < GH; y++) for (let x = 0; x < RW; x++) {
    const w = spline[x & 3], c = Math.floor((x + .5) / UP - .5), r = y * GW;
    tmp[y * RW + x] = w[0] * field[r + Math.max(0, c - 1)] + w[1] * field[r + Math.max(0, c)] + w[2] * field[r + Math.min(GW - 1, c + 1)] + w[3] * field[r + Math.min(GW - 1, c + 2)];
  }
  for (let y = 0; y < RH; y++) {
    const w = spline[y & 3], c = Math.floor((y + .5) / UP - .5), r0 = Math.max(0, c - 1) * RW, r1 = Math.max(0, c) * RW, r2 = Math.min(GH - 1, c + 1) * RW, r3 = Math.min(GH - 1, c + 2) * RW;
    for (let x = 0; x < RW; x++) {
      const v = Math.min(255, w[0] * tmp[r0 + x] + w[1] * tmp[r1 + x] + w[2] * tmp[r2 + x] + w[3] * tmp[r3 + x]) | 0, o = (y * RW + x) * 4, q = v * 4;
      radarPx[o] = LUT[q]; radarPx[o + 1] = LUT[q + 1]; radarPx[o + 2] = LUT[q + 2]; radarPx[o + 3] = LUT[q + 3];
    }
  }
}
const vilAt = (lon, lat) => { const x = Math.floor((lon + 74.9) * 100), y = Math.floor((41.4 - lat) * 100); return x < 0 || y < 0 || x >= GW || y >= GH ? 0 : field[y * GW + x] / 16; };

// ---- Falling rain -----------------------------------------------------
const drops = Array.from({ length: 1500 }, () => ({ x: 0, y: 0, z: -1, v: 1, a: 0 }));
function rain(dt, view) {
  const tilted = view.pitch > 10, deg = 360 / 512 / 2 ** view.zoom, span = 260 / 2 ** view.zoom;
  const wide = tilted ? span * 2.6 : W() * deg, high = tilted ? span * 1.9 : H() * deg * .76, cx = view.longitude, cy = view.latitude, h = 5200 * lift();
  for (const d of drops) {
    d.z -= dt * h * 1.9 * d.v;
    if (d.z > 0) continue;
    d.a = 0; d.z = h * Math.random();
    for (let k = 0; k < 3; k++) {
      const x = cx + (Math.random() - .5) * wide, y = cy + (Math.random() - (tilted ? .42 : .5)) * high, v = vilAt(x, y);
      if (v > 4 && Math.random() < .25 + (v - 4) / 11) { d.x = x; d.y = y; d.z = h * (.75 + Math.random() * .25); d.v = .8 + Math.random() * .4; d.a = 60 + clamp((v - 4) / 11) * 130; break; }
    }
  }
  return drops.filter(d => d.a);
}

// ---- Camera -----------------------------------------------------------
const box = $('map'), W = () => box.clientWidth, H = () => box.clientHeight;
let view, flat = true, moved = false;
function home(is3d = !flat) {
  const w = W(), h = H(), foot = 70;
  const zoom = clamp(Math.min(Math.log2((w - 40) * 360 / 512 / (is3d ? .67 : .58)), Math.log2((h - foot - 50) * 360 / 512 / (is3d ? .42 : .60))), 8.4, 11.4);
  const per = 360 / 512 / 2 ** zoom;
  return { longitude: -73.965, latitude: 40.712 - (is3d ? 10 : 22) * per * .76, zoom, pitch: is3d ? 52 : 0, bearing: is3d ? -14 : 0, minZoom: 8, maxZoom: 13.2, maxPitch: 60 };
}
const lift = () => 2 ** ((10.3 - view.zoom) * .62);   // keeps columns and rain legible at every zoom
const relief = () => RELIEF * clamp(view.pitch / 30);   // vertical exaggeration of the ground
const fly = (to, ms = 1400) => { view = { ...view, ...to, transitionDuration: CALM ? 0 : ms, transitionInterpolator: new FlyToInterpolator(), transitionEasing: x => 1 - (1 - x) ** 3 }; };
view = home();
const settle = { ...view };
if (!CALM) view = { ...view, zoom: view.zoom - .55 };

// ---- State ------------------------------------------------------------
let now = 0, playing = false, drawn = -1, tex = null;
const on = { sensors: true, calls: true, radar: true, rain: !CALM, low: true, bowl: true };

const square = document.createElement('canvas'); square.width = square.height = 32;
{ const g = square.getContext('2d'); g.fillStyle = '#17201a'; g.fillRect(2, 2, 28, 28); g.fillStyle = '#ffe14a'; g.fillRect(6, 6, 20, 20); }
const ground = { depthTest: false };
const glow = { depthTest: false, blendFunc: [770, 1, 1, 1] };
let lie = 0;                                   // relief for the frame being drawn, shared by every layer in it
const Z = d => [d.p[0], d.p[1], d.g * lie];
const radius = d => d > 0 ? 5 + 20 * clamp(d / MAX) : 3.5;
const terrain = (id, mesh, texture, parameters) => new SimpleMeshLayer({ id, mesh, texture, data: [0], _instanced: false, coordinateSystem: COORDINATE_SYSTEM.CARTESIAN, getPosition: [0, 0, 0], getColor: [255, 255, 255], material: false, parameters,
  modelMatrix: [1, 0, 0, 0, 0, 1, 0, 0, 0, 0, lie || .001, 0, 0, 0, 0, 1] });

function layers(ms, dt) {
  const k = lift(), tall = clamp(view.pitch / 30), flatten = { depthMask: false };
  lie = relief();
  const L = [terrain('wide', meshWide, wide, {}), terrain('city', meshCity, city, flatten)];
  if (on.low) L.push(terrain('low', meshCity, lowTex, flatten));
  if (on.bowl) L.push(terrain('bowl', meshCity, bowlTex, flatten));
  if (on.radar && tex) L.push(terrain('radar', meshRadar, tex, flatten));
  const wet = D.sensors.filter(s => s.d > 0);
  if (on.sensors) {
    L.push(new ScatterplotLayer({ id: 'halo', data: wet, getPosition: Z, radiusUnits: 'pixels', getRadius: s => radius(s.d) * 1.75, getFillColor: s => [40, 190, 225, 20 + 34 * clamp(s.d / MAX)], parameters: glow }));
    const up = CALM ? [] : wet.filter(s => s.up);
    L.push(new ScatterplotLayer({ id: 'ripple', data: up, getPosition: Z, radiusUnits: 'pixels', stroked: true, filled: false, lineWidthUnits: 'pixels', getLineWidth: 1.5,
      getRadius: s => radius(s.d) + 24 * ((ms / 1700 + s.phase) % 1), getLineColor: s => [130, 235, 250, 190 * (1 - (ms / 1700 + s.phase) % 1) ** 1.5], updateTriggers: { getRadius: ms, getLineColor: ms, getPosition: lie }, parameters: glow }));
    L.push(new ScatterplotLayer({ id: 'sensors', data: D.sensors, getPosition: Z, radiusUnits: 'pixels', stroked: true, lineWidthUnits: 'pixels', pickable: true,
      getRadius: s => radius(s.d), getFillColor: s => s.d > 0 ? [...waterColor(s.d), Math.round(mix(225, 95, tall))] : [138, 158, 170, 150],
      getLineColor: s => s.d > 0 ? [225, 250, 255, 215] : [215, 228, 236, 120], getLineWidth: s => s.d > 0 ? 1.5 : .8,
      updateTriggers: { getRadius: drawn, getFillColor: [drawn, tall], getLineColor: drawn, getLineWidth: drawn, getPosition: lie }, parameters: ground }));
  }
  if (on.calls) {
    const e = last(calls, now, c => c.t) + 1, b = last(calls, now - LIFE, c => c.t) + 1, live = calls.slice(b, e);
    const fade = c => 255 * (1 - clamp((now - c.t - HOLD) / (LIFE - HOLD)));
    const fresh = live.filter(c => now - c.t < 300);
    L.push(new ScatterplotLayer({ id: 'pings', data: fresh, getPosition: Z, radiusUnits: 'pixels', stroked: true, filled: false, lineWidthUnits: 'pixels', getLineWidth: 1.5,
      getRadius: c => 4 + 17 * (now - c.t) / 300, getLineColor: c => [255, 225, 74, 210 * (1 - (now - c.t) / 300)], parameters: glow }));
    L.push(new IconLayer({ id: 'calls', data: live, getPosition: Z, iconAtlas: square, iconMapping: { s: { x: 0, y: 0, width: 32, height: 32, mask: false } }, getIcon: () => 's', getSize: 10, pickable: true,
      getColor: c => [255, 255, 255, fade(c)], updateTriggers: { getColor: drawn, getPosition: lie }, parameters: ground }));
  }
  if (on.sensors && tall > .05) {
    const scale = 390 * k * tall, r = 155 * k;
    L.push(new ColumnLayer({ id: 'columns', data: wet, getPosition: Z, diskResolution: 24, radius: r, extruded: true, pickable: true, getElevation: s => s.d, elevationScale: scale,
      getFillColor: s => [...waterColor(s.d * .8 + 5), 235], material: { ambient: .62, diffuse: .55, shininess: 60, specularColor: [190, 240, 250] }, updateTriggers: { getElevation: drawn, getFillColor: drawn, getPosition: lie } }));
    L.push(new ScatterplotLayer({ id: 'caps', data: wet, getPosition: s => [s.p[0], s.p[1], s.g * lie + s.d * scale + 15 * k], getRadius: r * 1.02, getFillColor: [228, 252, 255, 245], updateTriggers: { getPosition: [drawn, scale] } }));
  }
  if (on.radar && on.rain) {
    // Tilted, drops fall straight down. Flat, the same fall runs down the screen, so it still reads as rain.
    const len = 780 * k, b = view.bearing * Math.PI / 180, slide = (1 - tall) * .6 / 111320;
    const ex = (Math.sin(b) + .25 * Math.cos(b)) * slide / .76, ny = (Math.cos(b) - .25 * Math.sin(b)) * slide, at = (d, z) => [d.x + ex * z, d.y + ny * z, z * tall];
    L.push(new LineLayer({ id: 'rain', data: rain(dt, view), getSourcePosition: d => at(d, d.z), getTargetPosition: d => at(d, d.z + len), getColor: d => [200, 220, 250, d.a], getWidth: 1, widthUnits: 'pixels', parameters: { depthMask: false, depthTest: tall > .3 } }));
  }
  return L;
}

// ---- Deck -------------------------------------------------------------
const esc = s => String(s).replace(/[&<>"']/g, c => '&#' + c.charCodeAt(0) + ';');
function spark(s) {
  if (!s.f.length) return '';
  let p = ''; for (let i = 0; i <= 100; i++) p += `${i ? 'L' : 'M'}${i * 2} ${(34 - 32 * depthAt(s, DUR * i / 100) / MAX).toFixed(1)}`;
  return `<svg width="200" height="36" style="display:block;margin-top:7px"><path d="${p}L200 35L0 35Z" fill="rgba(69,221,245,.28)"/><path d="${p}" fill="none" stroke="#45ddf5" stroke-width="2"/><path d="M${200 * now / DUR} 0V36" stroke="#fff" stroke-width="2"/></svg>`;
}
const tipStyle = { background: '#0b0b0b', color: '#fff', font: "15px/1.4 'Helvetica Neue', Helvetica, Arial, sans-serif", padding: '0 14px 12px', maxWidth: '310px' };
const map = new Deck({
  parent: box, views: new MapView({ repeat: false }), viewState: view, controller: { dragRotate: true, touchRotate: true }, layers: [], pickingRadius: 5,
  onViewStateChange: ({ viewState, interactionState: s }) => { view = viewState; if (s && (s.isDragging || s.isZooming || s.isRotating || s.isPanning) && !s.inTransition) { moved = true; $('reset').hidden = false; if (flat === view.pitch > 3) setFlat(!flat); } },
  getCursor: ({ isDragging, isHovering }) => isDragging ? 'grabbing' : isHovering ? 'pointer' : 'grab',
  onWebGLInitialized: gl => { tex = new luma.Texture2D(gl, { width: RW, height: RH, data: radarPx, mipmaps: false, parameters: { 10240: 9729, 10241: 9729, 10242: 33071, 10243: 33071 } }); drawn = -1; },
  onError: e => console.error(e),
  getTooltip({ object: o, layer, x, y }) {
    if (!o || !layer) return null;
    const style = { ...tipStyle, marginTop: y > H() * .42 ? '-262px' : '14px', marginLeft: x > W() - 320 ? '-300px' : '14px' };
    if (o.k) return { html: `<div style="background:#fccc0a;color:#000;font-weight:700;font-size:17px;letter-spacing:-.01em;margin:0 -14px 9px;padding:8px 14px 7px">${esc(o.k)}</div>311 complaint, ${clock(o.t)}`, style: { ...style, marginTop: y > H() * .42 ? '-92px' : '14px' } };
    if (!o.n) return null;
    const i = last(D.rain, now, first), r = i < 0 ? 0 : o.r[i];
    return { html: `<div style="background:#fccc0a;color:#000;font-weight:700;font-size:17px;letter-spacing:-.01em;margin:0 -14px 9px;padding:8px 14px 7px">${esc(o.n)}</div>${esc(o.b)}<br>${o.d > 0 ? `<b style="font-size:25px;line-height:1.35;letter-spacing:-.02em">${o.d.toFixed(1)} in deep</b>` : 'No active flood'}${o.peak[1] ? `<br>Peak ${o.peak[1].toFixed(1)} in at ${clock(o.peak[0])}` : ''}<br>${r.toFixed(1)} in of rain here so far<br>Ground about ${Math.round(Math.max(0, o.g > 50 ? 2 * o.g - 50 : o.g) * 3.28)} ft above sea level${spark(o)}`, style };
  }
});

// ---- Panels -----------------------------------------------------------
const STEP = 600, bins = Array.from({ length: DUR / STEP }, (_, i) => calls.filter(c => c.t >= i * STEP && c.t < (i + 1) * STEP).length);
const wetAt = Array.from({ length: DUR / STEP + 1 }, (_, i) => D.sensors.reduce((n, s) => n + (depthAt(s, i * STEP) > 0), 0));
let full = false;
// Closed: a line of hours. Open: rain, flooded sensors and complaints on one time axis
function chart() {
  const w = $('track').clientWidth, X = t => t / DUR * w, every = w < 260 ? 4 : w < 560 ? 2 : 1, base = full ? 150 : 44; let o = '', body;
  for (let k = 0; k < 9; k += every) o += `<text x="${X(1800 + k * 3600).toFixed(1)}" y="${base}">${k + 2}${w < 420 ? '' : ' PM'}</text>`;
  if (full) {
    const max = a => Math.max(...a), rm = max(D.rain.map(r => r[1])), cm = max(bins), fm = max(wetAt);
    const bars = (a, y, h, color) => a.map(([x0, x1, v]) => v ? `<rect x="${(X(x0) + .75).toFixed(1)}" width="${Math.max(1, X(x1 - x0) - 1.5).toFixed(1)}" y="${(y - h * v).toFixed(1)}" height="${(h * v).toFixed(1)}" fill="${color}"/>` : '').join('');
    body = bars(D.rain.map(([e, v]) => [e - 900, e, v / rm]), 42, 34, 'var(--rain)') + `<path fill="var(--flood)" d="M0 86` + wetAt.map((n, i) => `L${X(i * STEP).toFixed(1)} ${(86 - 35 * n / fm).toFixed(1)}`).join('') + `L${w} 86Z"/>` + bars(bins.map((n, i) => [i * STEP, (i + 1) * STEP, n / cm]), 130, 36, 'var(--call)');
    o += `<path d="M0 42.5H${w}M0 86.5H${w}M0 130.5H${w}" stroke="#666"/>`;
  } else body = `<rect y="16" width="${w}" height="6" fill="#fff"/>`;
  $('chart').innerHTML = o + `<defs><clipPath id="past"><rect id="cut" height="160" width="0"/></clipPath></defs><g opacity=".28">${body}</g><g clip-path="url(#past)">${body}</g><rect id="needle" fill="#fff" ${full ? 'x="-1.5" y="2" width="3" height="132"' : 'x="-4" y="8" width="8" height="22"'}/>`;
  needle();
}
function needle() { const x = now / DUR * $('track').clientWidth; $('needle')?.setAttribute('transform', `translate(${x} 0)`); $('cut')?.setAttribute('width', x); }
new ResizeObserver(chart).observe($('track'));

function update() {
  drawn = now; drawRadar(now); tex?.setSubImageData({ data: radarPx, width: RW, height: RH });
  let n = 0; for (const s of D.sensors) { s.d = s.f.length ? Math.max(0, depthAt(s, now)) : 0; if (s.d > 0) { n++; s.up = s.d - depthAt(s, now - 300) > .3; } }
  $('clock').textContent = clock(now); $('s-rain').textContent = rainAt(now).toFixed(2); $('s-flood').textContent = n;
  const firstIn = last(calls, -1, c => c.t) + 1; $('s-calls').textContent = (last(calls, now, c => c.t) + 1 - firstIn).toLocaleString('en-US');
  $('scrub').value = now; $('scrub').setAttribute('aria-valuetext', clock(now)); needle();
}

// ---- Controls ---------------------------------------------------------
const ICON = { play: '<svg width="16" height="18" fill="currentColor"><path d="M3 1.5v15l12-7.5z"/></svg>', pause: '<svg width="16" height="18" fill="currentColor"><path d="M2 2h4v14H2zM10 2h4v14h-4z"/></svg>' };
function setPlay(p) { playing = p; if (p && now >= DUR) now = 0; $('play').innerHTML = p ? ICON.pause : ICON.play; $('play').setAttribute('aria-label', p ? 'Pause' : 'Play'); }
$('play').onclick = () => setPlay(!playing);
$('scrub').oninput = e => { now = +e.target.value; };
addEventListener('keydown', e => { if (e.code === 'Space' && !/BUTTON|SELECT|SUMMARY|INPUT/.test(e.target.tagName)) { e.preventDefault(); setPlay(!playing); } });
const setFlat = f => { flat = f; $('v-flat').setAttribute('aria-pressed', f); $('v-3d').setAttribute('aria-pressed', !f); };
const look = f => { setFlat(f); fly(moved ? { pitch: f ? 0 : 52, bearing: f ? 0 : -14 } : home(), 1100); };
$('v-flat').onclick = () => look(true); $('v-3d').onclick = () => look(false);
$('reset').onclick = () => { moved = false; $('reset').hidden = true; fly(home()); };
for (const k of ['sensors', 'calls', 'radar', 'low', 'bowl']) $('t-' + k).onchange = e => { on[k] = e.target.checked; e.target.closest('.layer').classList.toggle('off', !on[k]); };
$('t-rain').checked = on.rain; $('t-rain').onchange = e => { on.rain = e.target.checked; };
const menu = o => { document.body.classList.toggle('open', o); $('menu').setAttribute('aria-expanded', o); };
$('menu').onclick = () => menu(!document.body.classList.contains('open')); $('close').onclick = () => { menu(false); $('menu').focus(); }; $('veil').onclick = () => menu(false);
$('more').onclick = () => { full = !full; document.body.classList.toggle('full', full); $('more').setAttribute('aria-expanded', full); $('more').textContent = full ? 'Less' : 'More'; chart(); };
addEventListener('keydown', e => e.key === 'Escape' && menu(false));
addEventListener('resize', () => { if (!moved) view = home(); });

// ---- Loop -------------------------------------------------------------
let prev = 0;
function frame(ms) {
  const dt = Math.min((ms - prev) / 1000, .1); prev = ms;
  if (playing) { now = Math.min(DUR, now + dt * RATE * +$('speed').value); if (now >= DUR) setPlay(false); }
  if (now !== drawn) update();
  map.setProps({ viewState: view, layers: layers(ms, dt) });
  requestAnimationFrame(frame);
}
window.stormMap = { seek: t => { now = t; }, play: setPlay, look: v => { view = { ...view, ...v, transitionDuration: 0 }; }, home };
if (CALM) now = 9000;
setPlay(!CALM);
requestAnimationFrame(t => { prev = t; frame(t); document.body.classList.add('ready'); if (!CALM) fly(settle, 4200); });
})();
