/**
 * Weather proxy (Cloudflare Worker)
 * ----------------------------------
 * Holds the API keys and returns one small JSON for the app:
 *   GET /now?lat=48.85&lon=2.35     (any location; where Rainbow has no
 *                                    radar coverage, nowcast.available = false)
 *   GET /debug?lat=..&lon=..[&src=accu]   raw provider reply, for troubleshooting
 *   GET /radar?lat=..&lon=..        RainViewer radar read at the location (test)
 *   -> { nowcast: {...}|null, radar: {...}|null, errors: {...}, generatedAt }
 *
 * Secrets / settings (Cloudflare dashboard -> Worker -> Settings -> Variables):
 *   RAINBOW_KEY      (secret)  Rainbow.ai API key (Europe, N. America, ...)
 *   ACCU_KEY         (secret)  AccuWeather API key, used where Rainbow has no coverage
 *   ACCU_TTL         (text)    seconds to cache an AccuWeather answer, default 1200
 *   ALLOWED_ORIGIN   (text)    e.g. https://nirco.github.io   ("*" if not set)
 *   NOWCAST_TTL      (text)    seconds to cache a nowcast, default 600
 *   NOWCAST_DAILY_CAP(text)    max Rainbow calls per day, default 160 (needs KV binding QUOTA)
 * Optional KV binding:
 *   QUOTA            KV namespace used only for the daily Rainbow call counter
 */

const WORKER_VERSION = '2.4';   // shown at the bottom of the app
const RAINBOW_BASE = 'https://api.rainbow.ai/nowcast/v1/precip';
const ACCU_URL = 'https://dataservice.accuweather.com/forecasts/v1/minute';
const NO_COVERAGE_TTL = 24 * 3600; // coverage doesn't change; don't ask again for a day



export { nearestImsCity, parseImsObs, israelToEpoch, calibRun, calibSummary, dbzToRateIL, dbzToRate, imsRadarScore };
export default {
  // every 10 minutes (Cron Trigger): log radar vs IMS rain gauges, to calibrate the radar's rain intensity
  async scheduled(event, env, ctx) {
    ctx.waitUntil(calibRun(env, ctx).catch((e) => console.log('calib: ' + (e.message || e))));
  },

  async fetch(request, env, ctx) {
    const cors = corsHeaders(env, request.headers.get('Origin'));

    if (request.method === 'OPTIONS') return new Response(null, { status: 204, headers: cors });
    if (request.method !== 'GET') return json({ error: 'method not allowed' }, 405, cors);

    const url = new URL(request.url);
    if (url.pathname === '/calib') {                     // radar vs IMS gauges log (needs the CALIB KV binding)
      return json(await calibSummary(env, url.searchParams.get('day'), url.searchParams.get('raw') === '1'), 200, { ...cors, 'Cache-Control': 'no-store' });
    }
    if (!['/now', '/debug', '/radar', '/ims'].includes(url.pathname)) return json({ error: 'not found' }, 404, cors);

    const lat = Number(url.searchParams.get('lat'));
    const lon = Number(url.searchParams.get('lon'));
    if (!Number.isFinite(lat) || !Number.isFinite(lon)) {
      return json({ error: 'lat/lon required' }, 400, cors);
    }
    if (Math.abs(lat) > 90 || Math.abs(lon) > 180) {
      return json({ error: 'lat/lon out of range' }, 400, cors);
    }

    if (url.pathname === '/radar') {
      try {
        return json(await radarAt(lat, lon, ctx), 200, { ...cors, 'Cache-Control': 'no-store' });
      } catch (e) {
        return json({ error: String(e.message || e) }, 200, { ...cors, 'Cache-Control': 'no-store' });
      }
    }
    if (url.pathname === '/ims') {                       // which IMS stations are near, and what the API returns (never the key)
      return json(await debugIms(lat, lon, env, ctx), 200, { ...cors, 'Cache-Control': 'no-store' });
    }
    if (url.pathname === '/debug') {
      return url.searchParams.get('src') === 'accu' ? debugAccu(lat, lon, env, cors) : debugRainbow(lat, lon, env, cors);
    }

    const [ncRes, rdRes, imsRes] = await Promise.allSettled([
      getBestNowcast(lat, lon, env, ctx),
      radarSummary(lat, lon, ctx),
      imsSummary(lat, lon, ctx, env)
    ]);

    const errors = {};
    if (ncRes.status === 'rejected') errors.nowcast = String(ncRes.reason && ncRes.reason.message || ncRes.reason);
    if (rdRes.status === 'rejected') errors.radar = String(rdRes.reason && rdRes.reason.message || rdRes.reason);

    return json(
      {
        nowcast: ncRes.status === 'fulfilled' ? ncRes.value : null,
        radar: rdRes.status === 'fulfilled' ? rdRes.value : null,
        ims: imsRes.status === 'fulfilled' ? imsRes.value : null,
        errors,
        version: WORKER_VERSION,
        generatedAt: Math.floor(Date.now() / 1000)
      },
      200,
      { ...cors, 'Cache-Control': 'no-store' }
    );
  }
};

/* ---------------------------------------------------------------- helpers */

function corsHeaders(env, origin) {
  const allowed = (env.ALLOWED_ORIGIN || '*').trim();
  let allowOrigin = '*';
  if (allowed !== '*') {
    const list = allowed.split(',').map((s) => s.trim());
    allowOrigin = list.includes(origin) ? origin : list[0];
  }
  return {
    'Access-Control-Allow-Origin': allowOrigin,
    'Access-Control-Allow-Methods': 'GET, OPTIONS',
    'Access-Control-Allow-Headers': 'Content-Type',
    'Access-Control-Max-Age': '86400',
    Vary: 'Origin'
  };
}

function json(obj, status, headers) {
  return new Response(JSON.stringify(obj), {
    status,
    headers: { 'Content-Type': 'application/json; charset=utf-8', ...headers }
  });
}

/** Cache a JSON result in the Cloudflare edge cache under a synthetic key. */
async function cached(key, ttl, ctx, producer) {
  const cache = caches.default;
  const cacheKey = new Request('https://cache.internal/' + key);
  const hit = await cache.match(cacheKey);
  if (hit) return hit.json();

  const value = await producer();
  const life = value && value._ttl ? value._ttl : ttl;
  if (value && value._ttl) delete value._ttl;
  const resp = new Response(JSON.stringify(value), {
    headers: { 'Content-Type': 'application/json', 'Cache-Control': `max-age=${life}` }
  });
  ctx.waitUntil(cache.put(cacheKey, resp));
  return value;
}


/* ---------------------------------------------------------------- Rainbow nowcast */

async function underDailyCap(env) {
  if (!env.QUOTA) return true; // no KV bound -> rely on caching only
  const cap = Number(env.NOWCAST_DAILY_CAP || 160);
  const day = new Date().toISOString().slice(0, 10);
  const key = 'rainbow-' + day;
  const used = Number((await env.QUOTA.get(key)) || 0);
  if (used >= cap) return false;
  await env.QUOTA.put(key, String(used + 1), { expirationTtl: 2 * 86400 });
  return true;
}

function normType(t) {
  const s = String(t || '').toLowerCase();
  if (!s || s === 'none' || s.startsWith('no_') || s.startsWith('no ')) return null; // e.g. "no_precipitation"
  if (s.includes('hail')) return 'hail';
  if (s.includes('snow')) return 'snow';
  if (s.includes('sleet') || s.includes('mix') || s.includes('freezing')) return 'sleet';
  return 'rain';
}

/** Accepts unix seconds, unix milliseconds or an ISO date string. */
function toEpochSec(v) {
  if (typeof v === 'number' && Number.isFinite(v)) return v > 1e12 ? Math.floor(v / 1000) : v;
  if (typeof v === 'string' && v) {
    if (/^\d+$/.test(v)) return toEpochSec(Number(v));
    const ms = Date.parse(v);
    return Number.isFinite(ms) ? Math.floor(ms / 1000) : NaN;
  }
  return NaN;
}

/** GET /debug?lat=..&lon=..  -> Rainbow's raw status and reply (never the key). No cache. */
async function debugRainbow(lat, lon, env, cors) {
  if (!env.RAINBOW_KEY) return json({ error: 'RAINBOW_KEY not set' }, 200, cors);
  const rlat = Math.round(lat * 100) / 100;
  const rlon = Math.round(lon * 100) / 100;
  const res = await fetch(`${RAINBOW_BASE}/${rlon}/${rlat}`, {
    headers: { 'Ocp-Apim-Subscription-Key': env.RAINBOW_KEY, Accept: 'application/json' }
  });
  const text = await res.text();
  return json({ status: res.status, serverTime: Math.floor(Date.now() / 1000), body: text.slice(0, 2500) }, 200,
    { ...cors, 'Cache-Control': 'no-store' });
}

async function getNowcast(lat, lon, env, ctx) {
  // ~1 km grid so nearby requests share one cached answer
  const rlat = Math.round(lat * 100) / 100;
  const rlon = Math.round(lon * 100) / 100;
  const ttl = Number(env.NOWCAST_TTL || 600);

  return cached(`rainbow-v2-${rlat}-${rlon}`, ttl, ctx, async () => {
    if (!(await underDailyCap(env))) throw new Error('daily nowcast cap reached');

    const res = await fetch(`${RAINBOW_BASE}/${rlon}/${rlat}`, {
      headers: { 'Ocp-Apim-Subscription-Key': env.RAINBOW_KEY, Accept: 'application/json' }
    });
    if (res.status === 404) return { available: false, minutes: [], _ttl: NO_COVERAGE_TTL }; // no radar data here
    if (!res.ok) throw new Error(`Rainbow HTTP ${res.status}`);
    const data = await res.json();

    // Accept both documented shapes; keep the next ~70 minutes only.
    const rows = data.forecast || data.forecasts || data.data || [];
    const nowSec = Date.now() / 1000;
    const minutes = rows
      .map((r) => {
        const t = toEpochSec(r.timestampBegin ?? r.timestamp ?? r.time ?? r.begin);
        const rate = Number(r.precipRate ?? r.precipitation_intensity ?? r.precipitationRate ?? r.rate ?? 0);
        return { t, rate: Number.isFinite(rate) ? Math.round(rate * 100) / 100 : 0, type: normType(r.precipType ?? r.precipitation_type) };
      })
      .filter((m) => Number.isFinite(m.t) && m.t >= nowSec - 600 && m.t <= nowSec + 75 * 60)
      .sort((a, b) => a.t - b.t);

    return { available: minutes.length > 0, source: 'rainbow', issuedAt: Math.floor(nowSec), minutes };
  });
}

/* ---------------------------------------------------------------- provider order */

/** Rainbow where it has coverage, otherwise AccuWeather MinuteCast. */
async function getBestNowcast(lat, lon, env, ctx) {
  const problems = [];
  if (env.RAINBOW_KEY) {
    try {
      const r = await getNowcast(lat, lon, env, ctx);
      if (r && r.available) return r;
    } catch (e) { problems.push(String(e.message || e)); }
  }
  // AccuWeather missed real rain in Israel, where the RainViewer radar does better: use it abroad only.
  if (env.ACCU_KEY && !inIsrael(lat, lon)) {
    try {
      const a = await getAccu(lat, lon, env, ctx);
      if (a && a.available) return a;
    } catch (e) { problems.push(String(e.message || e)); }
  }
  if (!env.RAINBOW_KEY && !env.ACCU_KEY) throw new Error('no nowcast key set');
  if (problems.length) throw new Error(problems.join('; '));
  return { available: false, minutes: [] };
}

/* ---------------------------------------------------------------- AccuWeather MinuteCast */

/** Radar reflectivity (dBZ) -> rain rate (mm/h), Marshall-Palmer Z = 200 R^1.6 */
function dbzToRate(dbz) {
  if (!Number.isFinite(dbz) || dbz <= 0) return 0;
  return Math.pow(Math.pow(10, dbz / 10) / 200, 1 / 1.6);
}
// Israel: RainViewer's colours against 3,221 ten-minute IMS gauge readings (18–29 Dec 2026, /calib?day=fit):
// mean gauge rain (mm/h) for the strongest radar point within ~1 km, per 5 dBZ band (band centres).
// The standard formula above gave 2–5x less. Between points: log-linear; above: the last slope, capped.
const IL_RATE_TABLE = [[17.5, 2.15], [22.5, 3.19], [27.5, 4.52], [32.5, 7.8], [37.5, 13.03], [42.5, 22.73]];
function dbzToRateIL(dbz) {
  if (!Number.isFinite(dbz) || dbz < RAIN_DBZ) return 0;
  const T = IL_RATE_TABLE, lg = (x) => Math.log10(x);
  let i = 0;
  if (dbz >= T[T.length - 1][0]) i = T.length - 2;
  else while (i < T.length - 2 && dbz > T[i + 1][0]) i++;
  const [d0, r0] = T[i], [d1, r1] = T[i + 1];
  const v = Math.pow(10, lg(r0) + (lg(r1) - lg(r0)) * (dbz - d0) / (d1 - d0));
  return Math.min(120, v);
}

function accuType(t) {
  const s = String(t || '').toUpperCase();
  if (!s) return null;
  if (s.includes('SNOW')) return 'snow';
  if (s.includes('ICE') || s.includes('MIX')) return 'sleet';
  return 'rain';
}

function accuFetch(lat, lon, env) {
  const q = `${lat},${lon}`;
  return fetch(`${ACCU_URL}?q=${encodeURIComponent(q)}&apikey=${encodeURIComponent(env.ACCU_KEY)}`, {
    headers: { Authorization: `Bearer ${env.ACCU_KEY}`, Accept: 'application/json' }
  });
}

async function getAccu(lat, lon, env, ctx) {
  const rlat = Math.round(lat * 100) / 100;
  const rlon = Math.round(lon * 100) / 100;
  const ttl = Number(env.ACCU_TTL || 1200);

  return cached(`accu-v2-${rlat}-${rlon}`, ttl, ctx, async () => {
    const res = await accuFetch(rlat, rlon, env);
    if (res.status === 400) return { available: false, minutes: [], _ttl: NO_COVERAGE_TTL }; // region not supported
    if (!res.ok) throw new Error(`AccuWeather HTTP ${res.status}`);
    const data = await res.json();
    const nowSec = Date.now() / 1000;

    let source = data.Intervals || [];
    // Basic plans return only "Summaries" (minute ranges with a precip type), no per-minute list.
    if (!source.length && Array.isArray(data.Summaries)) {
      const base = Math.floor(nowSec / 60) * 60;
      source = [];
      for (const sm of data.Summaries) {
        const from = Number(sm.StartMinute), to = Number(sm.EndMinute);
        if (!Number.isFinite(from) || !Number.isFinite(to)) continue;
        for (let m = from; m <= to && m < 125; m++) {
          // no radar intensity in this format: treat any precipitation as light (1 mm/h)
          source.push({ StartEpochDateTime: base + m * 60, Type: sm.Type, Dbz: sm.Type ? 23 : 0 });
        }
      }
    }
    const minutes = source
      .map((iv) => {
        const t = toEpochSec(iv.StartEpochDateTime ?? iv.StartDateTime);
        const type = accuType(iv.PrecipitationType ?? iv.Type);
        const rate = type ? Math.max(dbzToRate(Number(iv.Dbz)), 0.2) : 0;
        return { t, rate: Math.round(rate * 100) / 100, type };
      })
      .filter((m) => Number.isFinite(m.t) && m.t >= nowSec - 600 && m.t <= nowSec + 125 * 60)
      .sort((a, b) => a.t - b.t);

    return {
      available: minutes.length > 0,
      source: 'accuweather',
      summary: data.Summary && data.Summary.Phrase ? data.Summary.Phrase : null,
      issuedAt: Math.floor(nowSec),
      minutes
    };
  });
}

/** GET /debug?src=accu&lat=..&lon=..  -> AccuWeather's raw status and reply. Uses 1 call. */
async function debugAccu(lat, lon, env, cors) {
  if (!env.ACCU_KEY) return json({ error: 'ACCU_KEY not set' }, 200, cors);
  const res = await accuFetch(Math.round(lat * 100) / 100, Math.round(lon * 100) / 100, env);
  const text = await res.text();
  return json({ status: res.status, serverTime: Math.floor(Date.now() / 1000), body: text.slice(0, 2500) }, 200,
    { ...cors, 'Cache-Control': 'no-store' });
}


/* ---------------------------------------------------------------- RainViewer radar (observed) */

const RV_MAPS = 'https://api.rainviewer.com/public/weather-maps.json';
const RV_ZOOM = 7;          // highest zoom on the free API (~1 km per pixel in Israel)
const RV_TILE = 256;
const RV_RADIUS_KM = 60;    // how far around the location to look for rain
const RAIN_DBZ = 15;        // >= 15 dBZ counts as rain (about 0.3 mm/h)
const RV_MAX_RADIUS_PX = 64; // window side <= 129 px -> at most 2x2 tiles of 256 px

// "Universal Blue" (scheme 2) rain colours from RainViewer's colour table, 15..64 dBZ
const RV_COLORS = [
  [15,'88ddee'],[16,'6cd1eb'],[17,'51c5e8'],[18,'36bae5'],[19,'1baee2'],[20,'00a3e0'],[21,'009ad5'],[22,'0091ca'],
  [23,'0088bf'],[24,'007fb4'],[25,'0077aa'],[26,'0070a3'],[27,'00699c'],[28,'006295'],[29,'005b8e'],[30,'005588'],
  [31,'005180'],[32,'004e78'],[33,'004a70'],[34,'004768'],[35,'ffee00'],[36,'ffe000'],[37,'ffd200'],[38,'ffc500'],
  [39,'ffb700'],[40,'ffaa00'],[41,'ff9f00'],[42,'ff9500'],[43,'ff8b00'],[44,'ff8100'],[45,'ff4400'],[46,'f23600'],
  [47,'e62800'],[48,'d91b00'],[49,'cd0d00'],[50,'c10000'],[51,'a80000'],[52,'8f0000'],[53,'760000'],[54,'5d0000'],
  [55,'ffaaff'],[56,'ff9fff'],[57,'ff95ff'],[58,'ff8bff'],[59,'ff81ff'],[60,'ff77ff'],[61,'ff6cff'],[62,'ff62ff'],
  [63,'ff58ff'],[64,'ff4eff']
].map(([d, h]) => [d, parseInt(h.slice(0, 2), 16), parseInt(h.slice(2, 4), 16), parseInt(h.slice(4, 6), 16)]);

/** RGBA pixel -> dBZ (0 when empty or below rain level). Tiles use few colours: remember each one. */
const DBZ_MEMO = new Map();
function pixelDbz(r, g, b, a) {
  if (a < 200) return 0; // faint pixels are drizzle/clutter below 15 dBZ
  const key = (r << 16) | (g << 8) | b;
  let v = DBZ_MEMO.get(key);
  if (v === undefined) { v = nearestDbz(r, g, b); if (DBZ_MEMO.size < 4096) DBZ_MEMO.set(key, v); }
  return v;
}
function nearestDbz(r, g, b) {
  let best = 0, bestD = Infinity;
  for (const [d, cr, cg, cb] of RV_COLORS) {
    const dist = (r - cr) ** 2 + (g - cg) ** 2 + (b - cb) ** 2;
    if (dist < bestD) { bestD = dist; best = d; }
  }
  return bestD < 1200 ? best : 0;
}

/** Minimal PNG decoder (8-bit RGBA, RGB, greyscale or palette) */
async function decodePng(buf, crop) {   // crop: {w, h} = only the top-left w x h pixels are needed
  const u8 = new Uint8Array(buf);
  const dv = new DataView(buf);
  if (dv.getUint32(0) !== 0x89504e47) throw new Error('tile is not a PNG');
  let pos = 8, width = 0, height = 0, depth = 0, ctype = 0, palette = null, trns = null;
  const idat = [];
  while (pos < u8.length) {
    const len = dv.getUint32(pos);
    const type = String.fromCharCode(u8[pos + 4], u8[pos + 5], u8[pos + 6], u8[pos + 7]);
    const data = u8.subarray(pos + 8, pos + 8 + len);
    if (type === 'IHDR') {
      width = dv.getUint32(pos + 8); height = dv.getUint32(pos + 12); depth = u8[pos + 16]; ctype = u8[pos + 17];
      if (u8[pos + 20] !== 0) throw new Error('interlaced PNG not supported');
    } else if (type === 'PLTE') palette = data;
    else if (type === 'tRNS') trns = data;
    else if (type === 'IDAT') idat.push(data);
    else if (type === 'IEND') break;
    pos += 12 + len;
  }
  if (depth !== 8) throw new Error('PNG bit depth ' + depth + ' not supported');
  const bpp = { 0: 1, 2: 3, 3: 1, 4: 2, 6: 4 }[ctype];
  if (!bpp) throw new Error('PNG colour type ' + ctype + ' not supported');

  const zipped = new Blob(idat);
  const raw = new Uint8Array(await new Response(zipped.stream().pipeThrough(new DecompressionStream('deflate'))).arrayBuffer());
  const stride = width * bpp;
  const px = new Uint8Array(width * height * bpp);
  // Unfilter row by row, one tight loop per filter type; with crop only the needed left part of the needed rows
  const W = crop ? Math.min(stride, crop.w * bpp) : stride, H = crop ? Math.min(height, crop.h) : height;
  for (let y = 0; y < H; y++) {
    const f = raw[y * (stride + 1)];
    const src = y * (stride + 1) + 1, dst = y * stride, up = dst - stride;
    if (f === 0) { for (let i = 0; i < W; i++) px[dst + i] = raw[src + i]; }
    else if (f === 1) {
      for (let i = 0; i < bpp && i < W; i++) px[dst + i] = raw[src + i];
      for (let i = bpp; i < W; i++) px[dst + i] = (raw[src + i] + px[dst + i - bpp]) & 255;
    } else if (f === 2) {
      if (y === 0) for (let i = 0; i < W; i++) px[dst + i] = raw[src + i];
      else for (let i = 0; i < W; i++) px[dst + i] = (raw[src + i] + px[up + i]) & 255;
    } else if (f === 3) {
      for (let i = 0; i < W; i++) {
        const a = i >= bpp ? px[dst + i - bpp] : 0, b = y > 0 ? px[up + i] : 0;
        px[dst + i] = (raw[src + i] + ((a + b) >> 1)) & 255;
      }
    } else {
      for (let i = 0; i < W; i++) {
        const a = i >= bpp ? px[dst + i - bpp] : 0, b = y > 0 ? px[up + i] : 0, c = y > 0 && i >= bpp ? px[up + i - bpp] : 0;
        const p = a + b - c, pa = p > a ? p - a : a - p, pb = p > b ? p - b : b - p, pc = p > c ? p - c : c - p;
        px[dst + i] = (raw[src + i] + (pa <= pb && pa <= pc ? a : pb <= pc ? b : c)) & 255;
      }
    }
  }
  return {
    width, height,
    rgba(x, y) {
      const i = (y * width + x) * bpp;
      if (ctype === 6) return [px[i], px[i + 1], px[i + 2], px[i + 3]];
      if (ctype === 2) return [px[i], px[i + 1], px[i + 2], 255];
      if (ctype === 0) return [px[i], px[i], px[i], 255];
      if (ctype === 4) return [px[i], px[i], px[i], px[i + 1]];
      const k = px[i];
      return [palette[k * 3], palette[k * 3 + 1], palette[k * 3 + 2], trns && k < trns.length ? trns[k] : 255];
    }
  };
}

function worldPixel(lat, lon, z) {
  const n = RV_TILE * 2 ** z;
  const r = (lat * Math.PI) / 180;
  return { x: ((lon + 180) / 360) * n, y: ((1 - Math.log(Math.tan(r) + 1 / Math.cos(r)) / Math.PI) / 2) * n };
}

const BEARINGS = ['north', 'north-east', 'east', 'south-east', 'south', 'south-west', 'west', 'north-west'];

async function radarFrame(host, path, lat, lon, ctx) {
  const z = RV_ZOOM;
  const kmPerPx = (40075.016686 * Math.cos((lat * Math.PI) / 180)) / (RV_TILE * 2 ** z);
  const c = worldPixel(lat, lon, z);
  // Pixels shrink toward the poles; cap the window so it never needs more than 2x2 tiles
  // (far north the search circle is then a little under 60 km: ~38 km at 60°N).
  const rPx = Math.min(Math.ceil(RV_RADIUS_KM / kmPerPx), RV_MAX_RADIUS_PX);

  const cx = Math.floor(c.x), cy = Math.floor(c.y);
  const side = 2 * rPx + 1;

  // A frame never changes, so its decoded area around this location is cached (2 h):
  // a refresh then decodes only the newest frame.
  const winKey = new Request(`https://cache.internal/rvwin-v1${path}/${cx}/${cy}/${rPx}`);
  let win = null;
  const hitWin = await caches.default.match(winKey);
  if (hitWin) win = new Uint8Array(await hitWin.arrayBuffer());
  if (!win || win.length !== side * side) {
    win = await decodeWindow(host, path, z, c, cx, cy, rPx, side, ctx);
    ctx.waitUntil(caches.default.put(winKey, new Response(win, { headers: { 'Cache-Control': 'max-age=7200' } })));
  }
  return frameStats(win, rPx, side, kmPerPx);
}

async function decodeWindow(host, path, z, c, cx, cy, rPx, side, ctx) {
  // fetch the (up to 4) tiles that cover the search circle
  const tiles = new Map();
  const tx0 = Math.floor((c.x - rPx) / RV_TILE), tx1 = Math.floor((c.x + rPx) / RV_TILE);
  const ty0 = Math.floor((c.y - rPx) / RV_TILE), ty1 = Math.floor((c.y + rPx) / RV_TILE);
  const jobs = [];
  for (let tx = tx0; tx <= tx1; tx++) for (let ty = ty0; ty <= ty1; ty++) {
    const url = `${host}${path}/${RV_TILE}/${z}/${tx}/${ty}/2/0_0.png`;
    jobs.push((async () => {
      // no per-tile cache: the decoded window is cached instead, which keeps each call
      // well under Cloudflare's 50-subrequest limit
      const res = await fetch(url);
      if (!res.ok) throw new Error(`radar tile HTTP ${res.status}`);
      tiles.set(`${tx}/${ty}`, await decodePng(await res.arrayBuffer()));
    })());
  }
  await Promise.all(jobs);

  const dbzAt = (gx, gy) => {
    const t = tiles.get(`${Math.floor(gx / RV_TILE)}/${Math.floor(gy / RV_TILE)}`);
    if (!t) return 0;
    const [r, g, b, a] = t.rgba(((gx % RV_TILE) + RV_TILE) % RV_TILE, ((gy % RV_TILE) + RV_TILE) % RV_TILE);
    return pixelDbz(r, g, b, a);
  };

  const win = new Uint8Array(side * side);          // dBZ around the location, for motion tracking
  for (let dy = -rPx; dy <= rPx; dy++) for (let dx = -rPx; dx <= rPx; dx++) {
    win[(dy + rPx) * side + (dx + rPx)] = dbzAt(cx + dx, cy + dy);
  }
  return win;
}

function frameStats(win, rPx, side, kmPerPx) {
  let here = 0, within5 = 0, within20 = 0, nearest = null, rainPixels = 0, totalPixels = 0;
  for (let dy = -rPx; dy <= rPx; dy++) for (let dx = -rPx; dx <= rPx; dx++) {
    const km = Math.hypot(dx, dy) * kmPerPx;
    if (km > RV_RADIUS_KM) continue;
    totalPixels++;
    const d = win[(dy + rPx) * side + (dx + rPx)];
    if (km <= 1.1) here = Math.max(here, d);    // strongest within ~1 km: allows for the radar's blur and position error
    if (km <= 5) within5 = Math.max(within5, d);
    if (km <= 20) within20 = Math.max(within20, d);
    if (d >= RAIN_DBZ) {
      rainPixels++;
      if (!nearest || km < nearest.km) {
        const deg = (Math.atan2(dx, -dy) * 180 / Math.PI + 360) % 360;
        nearest = { km: Math.round(km * 10) / 10, direction: BEARINGS[Math.round(deg / 45) % 8], dbz: d };
      }
    }
  }
  const out = {
    hereDbz: here, rainingHere: here >= RAIN_DBZ, rateHereMmH: Math.round(dbzToRate(here) * 10) / 10,
    max5kmDbz: within5, max20kmDbz: within20, nearestRain: nearest,
    rainCoveragePct: Math.round((rainPixels / totalPixels) * 1000) / 10,
    kmPerPixel: Math.round(kmPerPx * 100) / 100
  };
  // kept out of the JSON reply
  Object.defineProperty(out, '_grid', { value: { win, r: rPx, side, kmPerPx }, enumerable: false });
  return out;
}

/* ---- Motion: how far did the rain pattern shift between two frames? ---- */
const CELL = 2;            // coarse search on 2x2-pixel cells (~2 km), then refined on single pixels
const PAIR_SHIFT_CAP = 22;  // never search wider than ~44 km (window is 64 px each side)
const PAIR_MAX_SHIFT = 13; // cells per 10 min: 13 x ~2 km ≈ 27 km / 10 min ≈ 160 km/h (Japan's winter showers can top 100 km/h)

function cellMask(g) {
  const n = Math.floor(g.side / CELL);
  const m = new Uint8Array(n * n);
  for (let y = 0; y < n; y++) for (let x = 0; x < n; x++) {
    let v = 0;
    for (let yy = 0; yy < CELL; yy++) for (let xx = 0; xx < CELL; xx++) {
      v = Math.max(v, g.win[(y * CELL + yy) * g.side + (x * CELL + xx)]);
    }
    m[y * n + x] = v >= RAIN_DBZ ? v - RAIN_DBZ + 1 : 0;   // weight: stronger rain counts more
  }
  // summed-area table: rain weight inside any rectangle in O(1)
  const sat = new Float64Array((n + 1) * (n + 1));
  for (let y = 0; y < n; y++) for (let x = 0; x < n; x++) {
    sat[(y + 1) * (n + 1) + x + 1] = m[y * n + x] + sat[y * (n + 1) + x + 1] + sat[(y + 1) * (n + 1) + x] - sat[y * (n + 1) + x];
  }
  const rect = (x0, y0, x1, y1) => (x1 <= x0 || y1 <= y0 ? 0
    : sat[y1 * (n + 1) + x1] - sat[y0 * (n + 1) + x1] - sat[y1 * (n + 1) + x0] + sat[y0 * (n + 1) + x0]);
  return { m, n, rect };
}

/**
 * Shift (in pixels) that best lays the older rain pattern over the newer one:
 * a coarse search on 2 km cells, then a +-2 pixel refinement on 1 km pixels.
 * Returns velocity in km/min (vx east, vy south) or null when there is too little rain
 * or no shift fits well enough to trust.
 */
function estimateMotion(oldG, newG, minutes, maxShiftCells) {
  if (minutes <= 0) return null;
  // search range grows with the gap between frames, so a skipped frame doesn't halve the top speed
  if (maxShiftCells == null) maxShiftCells = Math.min(PAIR_SHIFT_CAP, Math.ceil(PAIR_MAX_SHIFT * minutes / 10));
  const A = cellMask(oldG), B = cellMask(newG), n = B.n;
  const rainCells = [];
  for (let i = 0; i < B.m.length; i++) if (B.m[i]) rainCells.push(i);
  if (rainCells.length < 8) return null;

  // Score = weighted overlap (Jaccard): sum of min(old, new) / sum of max(old, new), with stronger rain
  // weighing more. Rain that appears in only one frame lowers the score, so a big shield no longer fits
  // every shift equally, and the heavy cores steer the match.
  let best = { score: -1, hits: 0, sx: 0, sy: 0 };
  for (let sy = -maxShiftCells; sy <= maxShiftCells; sy++) for (let sx = -maxShiftCells; sx <= maxShiftCells; sx++) {
    let both = 0, hits = 0;
    for (const i of rainCells) {
      const x = (i % n) - sx, y = Math.floor(i / n) - sy;
      if (x >= 0 && y >= 0 && x < n && y < n) {
        const a = A.m[y * n + x];
        if (a) { hits++; both += Math.min(a, B.m[i]); }
      }
    }
    // only the area both frames cover counts, so big shifts aren't punished for rain sliding out of view
    const x0 = Math.max(0, sx), x1 = n + Math.min(0, sx), y0 = Math.max(0, sy), y1 = n + Math.min(0, sy);
    const union = B.rect(x0, y0, x1, y1) + A.rect(x0 - sx, y0 - sy, x1 - sx, y1 - sy) - both;
    const score = union > 0 ? both / union : 0;
    if (score > best.score || (score === best.score && sx * sx + sy * sy < best.sx ** 2 + best.sy ** 2)) best = { score, hits, sx, sy };
  }
  if (best.hits / rainCells.length < 0.3) return null;

  // refine on pixels, same weighted score
  const side = newG.side, W = (d) => (d >= RAIN_DBZ ? d - RAIN_DBZ + 1 : 0);
  let pts = [];
  for (let i = 0; i < newG.win.length; i++) if (newG.win[i] >= RAIN_DBZ) pts.push(i);
  const step = Math.max(1, Math.floor(pts.length / 3000));
  if (step > 1) pts = pts.filter((_, k) => k % step === 0);
  let sumNew = 0, sumOld = 0;
  for (const i of pts) sumNew += W(newG.win[i]);
  for (let i = 0; i < oldG.win.length; i += step) sumOld += W(oldG.win[i]);
  let fine = { score: -1, hits: 0, px: best.sx * CELL, py: best.sy * CELL };
  for (let py = best.sy * CELL - 2; py <= best.sy * CELL + 2; py++) for (let px = best.sx * CELL - 2; px <= best.sx * CELL + 2; px++) {
    let both = 0, hits = 0;
    for (const i of pts) {
      const x = (i % side) - px, y = Math.floor(i / side) - py;
      if (x >= 0 && y >= 0 && x < side && y < side) {
        const o = oldG.win[y * side + x];
        if (o >= RAIN_DBZ) { hits++; both += Math.min(W(o), W(newG.win[i])); }
      }
    }
    const score = both / (sumNew + sumOld - both);
    if (score > fine.score) fine = { score, hits, px, py };
  }
  const confidence = fine.hits / pts.length;
  if (confidence < 0.3) return null;
  return {
    vx: (fine.px * newG.kmPerPx) / minutes,
    vy: (fine.py * newG.kmPerPx) / minutes,
    confidence
  };
}

/** Average of the frame-pair motions, weighted by how well each fitted; spread = how unsteady it is. */
function combineMotion(list) {
  const ok = list.filter(Boolean);
  if (!ok.length) return null;
  const W = ok.reduce((a, m) => a + m.confidence, 0);
  const vx = ok.reduce((a, m) => a + m.vx * m.confidence, 0) / W;
  const vy = ok.reduce((a, m) => a + m.vy * m.confidence, 0) / W;
  const spread = ok.length > 1
    ? Math.sqrt(ok.reduce((a, m) => a + m.confidence * ((m.vx - vx) ** 2 + (m.vy - vy) ** 2), 0) / W)
    : 0.1; // one pair only: assume some unsteadiness
  const speed = Math.hypot(vx, vy);
  const heading = (Math.atan2(vx, -vy) * 180 / Math.PI + 360) % 360;   // direction it moves TOWARD
  return {
    vx, vy, spread,
    kmPerMin: Math.round(speed * 100) / 100,
    spreadKmPerMin: Math.round(spread * 100) / 100,
    toward: speed < 0.05 ? null : BEARINGS[Math.round(heading / 45) % 8],
    pairsUsed: ok.length,
    confidence: Math.round((W / ok.length) * 100) / 100
  };
}

/**
 * Slides the newest radar picture along the motion. For each minute ahead it reads a circle
 * around the projected point; the circle grows with lead time and with how unsteady the motion is.
 * prob = share of that circle with rain. rate = rain at the exact projected pixel (or the circle's
 * average when the circle is mostly wet).
 */
function extrapolate(newG, motion, frameTime, maxMin = 60, rateOf = dbzToRate) {
  const out = [];
  const { win, r, side, kmPerPx } = newG;
  for (let m = 0; m <= maxMin; m++) {
    const fx = (-motion.vx * m) / kmPerPx, fy = (-motion.vy * m) / kmPerPx;
    const ox = Math.round(fx), oy = Math.round(fy);
    if (Math.abs(ox) > r || Math.abs(oy) > r) break;            // left the area we have radar for
    const radiusKm = 0.75 + 0.1 * m + motion.spread * m;
    const rp = radiusKm / kmPerPx, rp2 = rp * rp, rc = Math.ceil(rp);
    let n = 0, wet = 0, sumRate = 0;
    for (let dy = -rc; dy <= rc; dy++) for (let dx = -rc; dx <= rc; dx++) {
      if (dx * dx + dy * dy > rp2) continue;
      const x = r + ox + dx, y = r + oy + dy;
      if (x < 0 || y < 0 || x >= side || y >= side) continue;
      n++;
      const d = win[y * side + x];
      if (d >= RAIN_DBZ) { wet++; sumRate += rateOf(d); }
    }
    let centre = 0;                                   // strongest pixel within ~1 km of the (moved) point
    for (let dy = -1; dy <= 1; dy++) for (let dx = -1; dx <= 1; dx++) {
      if (dx * dx + dy * dy > 1 || Math.hypot(dx, dy) * kmPerPx > 1.1) continue;
      const x = r + ox + dx, y = r + oy + dy;
      if (x >= 0 && y >= 0 && x < side && y < side) centre = Math.max(centre, win[y * side + x]);
    }
    const prob = n ? wet / n : 0;
    let rate = centre >= RAIN_DBZ ? rateOf(centre) : 0;
    if (!rate && prob >= 0.5) rate = sumRate / n;   // dry point inside rain: circle average, no jump to full strength
    out.push({ t: frameTime + m * 60, rate: Math.round(rate * 10) / 10, prob: Math.round(prob * 100) / 100 });
  }
  return out;
}

/**
 * Self-check: forecast the newest frame from older ones (motion from the two oldest frames only,
 * so the answer isn't known in advance) and score it against what the radar then showed,
 * within 30 km, on ~2 km cells. CSI = hits / (hits + misses + false alarms).
 */
function hindcast(baseG, obsG, motion, minutes) {
  if (!motion) return null;
  const { r, side, kmPerPx } = baseG;
  const ox = Math.round((motion.vx * minutes) / kmPerPx), oy = Math.round((motion.vy * minutes) / kmPerPx);
  const n = Math.floor(side / CELL), centre = n / 2, maxCells = 30 / (CELL * kmPerPx);
  const cellWet = (g, cx, cy, sx, sy) => {
    for (let yy = 0; yy < CELL; yy++) for (let xx = 0; xx < CELL; xx++) {
      const x = cx * CELL + xx - sx, y = cy * CELL + yy - sy;
      if (x >= 0 && y >= 0 && x < side && y < side && g.win[y * side + x] >= RAIN_DBZ) return true;
    }
    return false;
  };
  let h = 0, mi = 0, f = 0, ph = 0, pm = 0, pf = 0;
  for (let y = 0; y < n; y++) for (let x = 0; x < n; x++) {
    if (Math.hypot(x - centre, y - centre) > maxCells) continue;
    const obs = cellWet(obsG, x, y, 0, 0);
    const pred = cellWet(baseG, x, y, ox, oy);   // what was at (p - v*t) is at p now
    const pers = cellWet(baseG, x, y, 0, 0);     // "nothing moves"
    if (pred && obs) h++; else if (obs) mi++; else if (pred) f++;
    if (pers && obs) ph++; else if (obs) pm++; else if (pers) pf++;
  }
  if (h + mi + f < 10) return null;               // too little rain to judge
  const csi = h / (h + mi + f), pcsi = ph + pm + pf ? ph / (ph + pm + pf) : 0;
  return {
    leadMin: Math.round(minutes),
    csi: Math.round(csi * 100) / 100,
    persistenceCsi: Math.round(pcsi * 100) / 100,
    level: csi >= 0.6 ? 'high' : csi >= 0.35 ? 'medium' : 'low'
  };
}

function rvMaps(ctx) {
  return cached('rv-maps', 60, ctx, async () => {
    const r = await fetch(RV_MAPS);
    if (!r.ok) throw new Error(`RainViewer maps HTTP ${r.status}`);
    return r.json();
  });
}

async function radarAt(lat, lon, ctx, maps) {
  maps = maps || await rvMaps(ctx);
  const past = (maps.radar && maps.radar.past) || [];
  if (!past.length) throw new Error('RainViewer returned no radar frames');
  const frames = past.slice(-4);   // 30 minutes of radar
  const nowSec = Date.now() / 1000;
  const rateOf = inIsrael(lat, lon) ? dbzToRateIL : dbzToRate;   // Israel: calibrated against IMS gauges

  const decoded = await Promise.all(frames.map((f) => radarFrame(maps.host, f.path, lat, lon, ctx)));
  const results = frames.map((f, k) => {
    const fr = decoded[k];
    const rec = { time: f.time, ageMin: Math.round((nowSec - f.time) / 60), ...fr,
      rateHereMmH: Math.round(rateOf(fr.hereDbz) * 10) / 10 };
    Object.defineProperty(rec, '_grid', { value: fr._grid, enumerable: false });
    return rec;
  });

  // Is the nearest rain getting closer?
  let trend = null;
  const a = results[0], b = results[results.length - 1];
  if (a.nearestRain && b.nearestRain && b.time > a.time) {
    const kmPerMin = (a.nearestRain.km - b.nearestRain.km) / ((b.time - a.time) / 60);
    trend = {
      kmPerMin: Math.round(kmPerMin * 100) / 100,
      approaching: kmPerMin > 0.05,
      etaMin: kmPerMin > 0.05 && !b.rainingHere ? Math.round(b.nearestRain.km / kmPerMin) : null
    };
  }
  // Real movement of the rain pattern: each consecutive pair of frames, then averaged
  const pairs = [];
  for (let i = 0; i + 1 < results.length; i++) {
    const dt = (results[i + 1].time - results[i].time) / 60;
    pairs.push(dt > 0 ? estimateMotion(results[i]._grid, results[i + 1]._grid, dt) : null);
  }
  const motion = combineMotion(pairs);
  const minutes = motion ? extrapolate(b._grid, motion, b.time, 60, rateOf) : null;

  // Self-check: motion from the two oldest frames, forecast the newest, compare
  let skill = null;
  if (results.length >= 4 && pairs[0]) {
    skill = hindcast(results[1]._grid, b._grid, pairs[0], (b.time - results[1].time) / 60);
  }

  if (motion) {
    const firstWet = minutes.find((m) => m.prob >= 0.5 && m.t > b.time);
    trend = {
      kmPerMin: motion.kmPerMin,
      approaching: !b.rainingHere && !!firstWet,
      etaMin: !b.rainingHere && firstWet ? Math.round((firstWet.t - nowSec) / 60) : null,
      method: 'motion'
    };
  }
  const motionOut = motion ? { kmPerMin: motion.kmPerMin, spreadKmPerMin: motion.spreadKmPerMin, toward: motion.toward,
    pairsUsed: motion.pairsUsed, confidence: motion.confidence, vx: motion.vx, vy: motion.vy } : null;
  return { source: 'RainViewer', lat, lon, latest: b, trend, motion: motionOut, skill, minutes, frames: results };
}


/**
 * Compact radar answer for the app, reused per ~1 km until RainViewer publishes a newer frame.
 * trustDry: inside Israel the radar is the best source, so "no rain on radar" may overrule
 * a model. Elsewhere we can't be sure RainViewer has a radar there, so only rain counts.
 */
const ISRAEL_BOX = { latMin: 29.3, latMax: 33.5, lonMin: 34.1, lonMax: 35.95 };
function inIsrael(lat, lon) {
  return lat >= ISRAEL_BOX.latMin && lat <= ISRAEL_BOX.latMax && lon >= ISRAEL_BOX.lonMin && lon <= ISRAEL_BOX.lonMax;
}
async function radarSummary(lat, lon, ctx) {
  const rlat = Math.round(lat * 100) / 100;
  const rlon = Math.round(lon * 100) / 100;
  // Keyed by the newest radar frame: a new RainViewer image (every ~5 min) is used on the very next request
  const maps = await rvMaps(ctx);
  const past = (maps.radar && maps.radar.past) || [];
  const newest = past.length ? past[past.length - 1].time : 0;
  return cached(`radar-v8-${newest}-${rlat}-${rlon}`, 900, ctx, async () => {
    const r = await radarAt(rlat, rlon, ctx, maps);
    const L = r.latest;
    const near = L.nearestRain
      ? { ...L.nearestRain, rateMmH: Math.round((inIsrael(rlat, rlon) ? dbzToRateIL : dbzToRate)(L.nearestRain.dbz) * 10) / 10 }
      : null;
    return {
      source: 'rainviewer',
      time: L.time,
      rainingHere: L.rainingHere,
      rateHereMmH: L.rateHereMmH,
      hereDbz: L.hereDbz,
      max5kmDbz: L.max5kmDbz,
      max20kmDbz: L.max20kmDbz,
      nearestRain: near,
      trend: r.trend,
      motion: r.motion ? { kmPerMin: r.motion.kmPerMin, spreadKmPerMin: r.motion.spreadKmPerMin, toward: r.motion.toward } : null,
      skill: r.skill,
      minutes: r.minutes,
      trustDry: inIsrael(rlat, rlon)
    };
  });
}

/* ---------------------------------------------------------------- IMS (Israel Meteorological Service) public XML files */
// Public files from https://ims.gov.il/he/CurrentDataXML (no token). Israel only.
//  - 10-minute station observations, last hour (some stations every 5 min), ~25 min behind
//  - 6-hour city forecasts for 175 places, a week ahead; Rain = mm in the 6 hours ENDING at ForecastTime
//    (checked against the 6 Dec 2026 shower: 14:50 rain is in the 20:00 entry)
const IMS_BASE = 'https://ims.gov.il/sites/default/files/ims_data/xml_files/';
const IMS_OBS_URL = IMS_BASE + 'imslasthour.xml';
const IMS_CITY_URL = IMS_BASE + 'isr_cities_1week_6hr_forecast.xml';
const IMS_STATION_MAX_KM = 12;     // farther stations say little about rain at your spot
const IMS_CITY_MAX_KM = 15;
const IMS_STATION_MAX_AGE_MIN = 45;   // IMS runs ~25 min behind; some stations lag an hour (Hakfar Hayarok, 7 Dec 2026)
// Station number -> [name, lat, lon], from the IMS station metadata (metadata10minutesIMS_IDENVISTA080218.xlsx)
const IMS_STATIONS = {"2":["AVNE ETAN",32.8174,35.7622],"6":["BET ZAYDA",32.88,35.6504],"8":["ZEMAH",32.7024,35.5839],"11":["YAVNEEL",32.6978,35.5101],"13":["TAVOR KADOORIE",32.7053,35.4069],"16":["AFULA NIR HAEMEQ",32.596,35.2769],"20":["QARNE SHOMERON",32.1752,35.0959],"21":["ARIEL",32.1056,35.2114],"22":["JERUSALEM GIVAT RAM",31.7704,35.1973],"23":["JERUSALEM CENTRE",31.7806,35.2217],"24":["HAR HARASHA",31.9449,35.1499],"25":["NETIV HALAMED HE",31.6898,34.9744],"28":["SHANI",31.3568,35.0662],"29":["ARAD",31.25,35.1855],"30":["GILGAL",31.9973,35.4509],"33":["HAZEVA",30.7787,35.2389],"36":["YOTVATA",29.8851,35.0771],"41":["HAIFA REFINERIES",32.8034,35.0548],"42":["HAIFA UNIVERSITY",32.7611,35.0208],"43":["HAIFA TECHNION",32.7736,35.0223],"44":["EN KARMEL",32.6808,34.9594],"45":["ZIKHRON YAAQOV",32.5724,34.9546],"46":["HADERA PORT",32.4732,34.8815],"54":["BET DAGAN",32.0073,34.8138],"58":["BESOR FARM",31.2716,34.3894],"62":["ZEFAT HAR KENAAN",32.98,35.507],"64":["ELAT",29.5526,34.952],"65":["SEDOM",31.0306,35.3919],"67":["EN HASHOFET",32.6028,35.0964],"73":["ELON",33.0653,35.2173],"74":["QEVUZAT YAVNE",31.8166,34.7244],"75":["BEIT JIMAL",31.7248,34.9762],"77":["ROSH ZURIM",31.6644,35.1233],"78":["AFEQ",32.8466,35.1123],"79":["DOROT",31.5036,34.648],"82":["NEGBA",31.6585,34.6798],"98":["SEDE BOQER",30.8702,34.795],"99":["DEIR HANNA",32.8621,35.3741],"106":["ROSH HANIQRA",33.0806,35.1079],"107":["EN HAHORESH",32.3877,34.9376],"112":["ZOMET HANEGEV",31.0708,34.8513],"115":["LEV KINERET",32.8214,35.6053],"121":["HAFEZ HAYYIM",31.791,34.805],"123":["AMMIAD",32.915,35.5135],"124":["ASHDOD PORT",31.8342,34.6377],"178":["TEL AVIV COAST",32.058,34.7588],"186":["NEWE YAAR",32.7078,35.1784],"188":["ZOVA",31.7878,35.1258],"202":["KEFAR BLUM",33.1716,35.6133],"205":["ESHHAR",32.8844,35.3015],"206":["EDEN FARM",32.4679,35.4888],"207":["PARAN",30.3655,35.1479],"208":["ASHQELON PORT",31.6394,34.5215],"210":["METZOKE DRAGOT",31.5881,35.3916],"218":["MAALE ADUMMIM",31.774,35.2961],"224":["MAALE GILBOA",32.481,35.415],"227":["GAMLA",32.9052,35.7487],"228":["BET HAARAVA",31.8052,35.501],"232":["NEOT SMADAR",30.048,35.0233],"233":["KEFAR NAHUM",32.8835,35.5792],"236":["GAT",31.6303,34.7913],"241":["KEFAR GILADI",33.2404,35.5696],"259":["NAHSHON",31.8341,34.9616],"263":["GALED",32.5564,35.0725],"269":["HARASHIM",32.956,35.3287],"271":["AVDAT",30.7877,34.7712],"274":["NIZZAN",31.7319,34.6348],"275":["HAKFAR HAYAROK",32.13,34.8324],"338":["EZUZ",30.7911,34.4715],"343":["SHAVE ZIYYON",32.9836,35.0923],"349":["NEVATIM",31.205,34.9227],"350":["LAHAV",31.3812,34.8729],"353":["AYYELET HASHAHAR",33.0244,35.5735],"355":["MASSADA",32.6833,35.6008],"366":["SEDE ELIYYAHU",32.439,35.5106],"379":["MIZPE RAMON",30.6101,34.8046],"380":["TEL YOSEF",32.5462,35.3945]};

// Hebrew station names, same source
const IMS_STATIONS_HE = {"KEFAR GILADI": "כפר גלעדי", "KEFAR BLUM": "כפר בלום", "ROSH HANIQRA": "ראש הנקרה", "ELON": "אילון", "AYYELET HASHAHAR": "איילת השחר", "SHAVE ZIYYON": "שבי ציון", "ZEFAT HAR KENAAN": "צפת הר כנען", "HARASHIM": "חרשים", "AMMIAD": "עמיעד", "GAMLA": "גמלא", "ESHHAR": "אשחר", "KEFAR NAHUM": "כפר נחום", "BET ZAYDA": "בית ציידא", "DEIR HANNA": "דיר חנא", "AFEQ": "אפק", "LEV KINERET": "לב כנרת", "AVNE ETAN": "אבני איתן", "HAIFA REFINERIES": "חיפה בז\"ן", "HAIFA TECHNION": "חיפה טכניון", "HAIFA UNIVERSITY": "חיפה אוניברסיטה", "NEWE YAAR": "נווה יער", "TAVOR KADOORIE": "תבור כדורי", "ZEMAH": "צמח", "YAVNEEL": "יבנאל", "MASSADA": "מסדה", "EN KARMEL": "עין כרמל", "EN HASHOFET": "עין השופט", "AFULA NIR HAEMEQ": "עפולה ניר העמק", "ZIKHRON YAAQOV": "זכרון יעקב", "GALED": "גלעד", "TEL YOSEF": "תל יוסף", "MAALE GILBOA": "מעלה גלבוע", "HADERA PORT": "חדרה נמל", "EDEN FARM": "חוות עדן", "SEDE ELIYYAHU": "שדה אליהו", "EN HAHORESH": "עין החורש", "QARNE SHOMERON": "קרני שומרון", "HAKFAR HAYAROK": "הכפר הירוק", "ARIEL": "אריאל", "TEL AVIV COAST": "תל אביב חוף", "BET DAGAN": "בית דגן", "GILGAL": "גלגל", "HAR HARASHA": "הר חרשה", "ASHDOD PORT": "אשדוד נמל", "NAHSHON": "נחשון", "QEVUZAT YAVNE": "קבוצת יבנה", "BET HAARAVA": "בית הערבה", "HAFEZ HAYYIM": "חפץ חיים", "ZOVA": "צובה", "JERUSALEM CENTRE": "ירושלים מרכז", "MAALE ADUMMIM": "מעלה אדומים", "JERUSALEM GIVAT RAM": "ירושלים גבעת רם", "NIZZAN": "ניצן", "BEIT JIMAL": "בית ג'ימל", "NETIV HALAMED HE": "נתיב הל\"ה", "ROSH ZURIM": "ראש צורים", "NEGBA": "נגבה", "ASHQELON PORT": "אשקלון נמל", "GAT": "גת", "METZOKE DRAGOT": "מצוקי דרגות", "DOROT": "דורות", "LAHAV": "להב", "SHANI": "שני", "BESOR FARM": "בשור, חווה", "ARAD": "ערד", "NEVATIM": "נבטים", "ZOMET HANEGEV": "צומת הנגב", "SEDOM": "סדום", "SEDE BOQER": "שדה בוקר", "EZUZ": "עזוז", "AVDAT": "עבדת", "HAZEVA": "חצבה", "MIZPE RAMON": "מצפה רמון", "PARAN": "פארן", "NEOT SMADAR": "נאות סמדר", "YOTVATA": "יטבתה", "ELAT": "אילת"};

function kmBetween(lat1, lon1, lat2, lon2) {
  const dy = (lat2 - lat1) * 111.2, dx = (lon2 - lon1) * 111.2 * Math.cos(((lat1 + lat2) / 2) * Math.PI / 180);
  return Math.hypot(dx, dy);
}

/** Israel local wall-clock time (as written in IMS files) -> epoch seconds.
 *  Israel's rule since 2013: summer time (UTC+3) from the Friday before the last Sunday of March, 02:00,
 *  to the last Sunday of October, 02:00; otherwise UTC+2. Computed directly: no time-zone library. */
function lastSundayUTC(y, mo) {           // day of month
  const lastDay = new Date(Date.UTC(y, mo, 0)).getUTCDate();
  return lastDay - new Date(Date.UTC(y, mo - 1, lastDay)).getUTCDay();
}
function israelToEpoch(y, mo, d, h, mi) {
  const startDay = lastSundayUTC(y, 3) - 2, endDay = lastSundayUTC(y, 10);
  const k = mo * 10000 + d * 100 + h;     // local month/day/hour, comparable
  const summer = k >= 3 * 10000 + startDay * 100 + 2 && k < 10 * 10000 + endDay * 100 + 2;
  return Date.UTC(y, mo - 1, d, h, mi) / 1000 - (summer ? 3 : 2) * 3600;
}
const numOrNull = (v) => (v === '' || v == null || !Number.isFinite(Number(v)) ? null : Number(v));

async function imsText(url) {
  const r = await fetch(url, { headers: { 'User-Agent': 'weather-proxy (personal app)' } });
  if (!r.ok) throw new Error(`IMS HTTP ${r.status}`);
  return r.text();
}

/** All stations' rain over the last hour, compact; refreshed every 5 minutes */
function parseImsObs(xml) {
  const st = {};
  let pos = 0;
  for (;;) {
    const a = xml.indexOf('<Observation>', pos);
    if (a < 0) break;
    const b = xml.indexOf('</Observation>', a);
    if (b < 0) break;
    pos = b + 14;
    const num = scanTag(xml, 'stn_num', a, b), t = fastIsraelTime(scanTag(xml, 'time_obs', a, b));
    if (!IMS_STATIONS[num] || !t) continue;
    (st[num] = st[num] || []).push([t, numOrNull(scanTag(xml, 'Rain', a, b))]);
  }
  return { stations: st };
}
function imsObsTable(ctx) {
  return cached('ims-obs-v1', 300, ctx, async () => {
    try { return parseImsObs(await imsText(IMS_OBS_URL)); }
    catch (e) { return { failed: String(e.message || e), _ttl: 120 }; }   // don't retry IMS on every request
  });
}

/** The nearest IMS city's 6-hour forecast. The raw 4 MB file is kept in Cloudflare's cache for an hour;
 *  each lookup scans the 175 coordinates and reads only the nearest city (parsing all of it cost ~12-40 ms CPU,
 *  over the free plan's 10 ms). Results are cached per ~1 km for 30 minutes. */
function scanTag(xml, tag, from, limit) {
  const open = '<' + tag + '>', a = xml.indexOf(open, from);
  if (a < 0 || a > limit) return null;
  const b = xml.indexOf('</' + tag + '>', a);
  return b < 0 ? null : xml.slice(a + open.length, b).trim();
}
function fastIsraelTime(s) {          // "2026-12-07 08:00:00" or "2026-12-07T08:00:00"
  if (!s || s.length < 16) return null;
  return israelToEpoch(+s.slice(0, 4), +s.slice(5, 7), +s.slice(8, 10), +s.slice(11, 13), +s.slice(14, 16));
}
function nearestImsCity(xml, lat, lon, maxKm) {
  let best = null, pos = 0;
  for (;;) {
    const start = xml.indexOf('<Location>', pos);
    if (start < 0) break;
    const end = xml.indexOf('</Location>', start);
    if (end < 0) break;
    pos = end + 11;
    const meta = xml.indexOf('</LocationMetaData>', start);
    const clat = numOrNull(scanTag(xml, 'DisplayLat', start, meta)), clon = numOrNull(scanTag(xml, 'DisplayLon', start, meta));
    if (clat == null || clon == null) continue;
    const km = kmBetween(lat, lon, clat, clon);
    if (km <= maxKm && (!best || km < best.km)) best = { km, start, end, meta };
  }
  if (!best) return null;
  const fc = [];
  let p = best.meta;
  for (;;) {
    const f = xml.indexOf('<Forecast>', p);
    if (f < 0 || f > best.end) break;
    const fe = xml.indexOf('</Forecast>', f);
    p = fe + 11;
    const t = fastIsraelTime(scanTag(xml, 'ForecastTime', f, fe));
    if (t) fc.push([t, numOrNull(scanTag(xml, 'Rain', f, fe)), numOrNull(scanTag(xml, 'WeatherCode', f, fe)), numOrNull(scanTag(xml, 'Temperature', f, fe))]);
  }
  return { name: scanTag(xml, 'LocationNameEng', best.start, best.meta) || '', km: best.km,
    issued: scanTag(xml, 'IssueDateTime', 0, 2000) || '', fc };
}
function imsCityFor(lat, lon, ctx) {
  return cached(`ims-city-v2-${lat.toFixed(2)}-${lon.toFixed(2)}`, 1800, ctx, async () => {
    try {
      const r = await fetch(IMS_CITY_URL, { cf: { cacheTtl: 3600, cacheEverything: true }, headers: { 'User-Agent': 'weather-proxy (personal app)' } });
      if (!r.ok) throw new Error(`IMS HTTP ${r.status}`);
      const c = nearestImsCity(await r.text(), lat, lon, IMS_CITY_MAX_KM);
      return c || { none: true };
    } catch (e) { return { failed: String(e.message || e), _ttl: 120 }; }
  });
}

/** Nearest IMS station (rain now) and nearest IMS city forecast, or nulls. Never throws. */
async function imsSummary(lat, lon, ctx, env = {}) {
  if (!inIsrael(lat, lon)) return null;
  const now = Math.floor(Date.now() / 1000);
  const out = { station: null, city: null, errors: {} };
  // With the IMS API token: its full station network, fresher than the public file. Falls back to the file.
  let apiStation = null;
  if (env.IMS_KEY) {
    try { apiStation = await imsApiStationNear(lat, lon, env, ctx); }
    catch (e) { out.errors.api = String(e.message || e); }
  }
  const [obsR, cityR] = await Promise.allSettled([imsObsTable(ctx), imsCityFor(lat, lon, ctx)]);

  if (apiStation) out.station = apiStation;
  else if (obsR.status === 'fulfilled' && obsR.value.failed) out.errors.obs = obsR.value.failed;
  else if (obsR.status === 'fulfilled') {
    let best = null;
    for (const [num, rows] of Object.entries(obsR.value.stations)) {
      const [name, slat, slon] = IMS_STATIONS[num];
      const km = kmBetween(lat, lon, slat, slon);
      const valid = rows.filter((r) => r[1] != null);
      if (km > IMS_STATION_MAX_KM || !valid.length) continue;
      if (now - Math.max(...valid.map((r) => r[0])) > IMS_STATION_MAX_AGE_MIN * 60) continue;   // stale: says nothing about now
      if (!best || km < best.km) best = { name, km, rows: valid };
    }
    if (best) {
      const last = Math.max(...best.rows.map((r) => r[0]));
      const sum = (min) => best.rows.filter((r) => r[0] > last - min * 60).reduce((s, r) => s + r[1], 0);
      out.station = { name: best.name, nameHe: IMS_STATIONS_HE[best.name] || best.name, km: +best.km.toFixed(1), time: last, ageMin: Math.round((now - last) / 60),
        rain10: +sum(10).toFixed(1), rain30: +sum(30).toFixed(1), rain60: +sum(60).toFixed(1) };
    }
  } else out.errors.obs = String(obsR.reason && obsR.reason.message || obsR.reason);

  if (cityR.status === 'fulfilled') {
    const c = cityR.value;
    if (c && c.failed) out.errors.city = c.failed;
    else if (c && !c.none) out.city = { name: c.name, km: +c.km.toFixed(1), issued: c.issued,
      periods: c.fc.filter((f) => f[0] > now).map(([end, rain, code, temp]) => ({ end, rain, code, temp })) };
  } else out.errors.city = String(cityR.reason && cityR.reason.message || cityR.reason);

  if (!Object.keys(out.errors).length) delete out.errors;
  return out;
}


/* ---------------------------------------------------------------- IMS API (token in the IMS_KEY secret) */
// https://api.ims.gov.il/v1/envista/... with header "Authorization: ApiToken <key>". 10-minute data from every IMS
// station. Station list cached a day; a station's readings for today cached 2 minutes.
const IMS_API = 'https://api.ims.gov.il/v1/envista/';
async function imsApiGet(path, env) {
  const r = await fetch(IMS_API + path, { headers: { Authorization: `ApiToken ${env.IMS_KEY}`, Accept: 'application/json' } });
  if (r.status === 401 || r.status === 403) throw new Error(`IMS API: token refused (HTTP ${r.status})`);
  if (!r.ok) throw new Error(`IMS API HTTP ${r.status}`);
  const text = await r.text();
  return text.trim() ? JSON.parse(text) : { data: [] };   // a new day's data has no readings yet just after midnight
}
const isRainName = (n) => /^rain$/i.test(String(n || '').trim());
/** Active stations that measure rain: [{id, name, lat, lon}] */
function imsApiStations(env, ctx) {
  return cached('ims-api-stations-v2', 86400, ctx, async () => {
    const list = await imsApiGet('stations', env);
    const out = [];
    for (const st of Array.isArray(list) ? list : []) {
      const loc = st.location || {};
      const lat = numOrNull(loc.latitude), lon = numOrNull(loc.longitude);
      if (lat == null || lon == null || st.active === false) continue;
      const mons = Array.isArray(st.monitors) ? st.monitors : [];
      const rain = mons.find((m) => isRainName(m.name) && m.active !== false);
      if (!rain) continue;
      out.push({ id: st.stationId, name: String(st.name || '').trim(), lat, lon, rainCh: numOrNull(rain.channelId) });
    }
    if (!out.length) throw new Error('IMS API: no rain stations in the list');
    return { stations: out };
  });
}
/** Rain readings of one station for today: [[epochSec, mm]] */
function imsApiRain(id, env, ctx) {
  return cached(`ims-api-day-v1-${id}`, 120, ctx, async () => {
    const d = await imsApiGet(`stations/${id}/data/daily`, env);
    const rows = [];
    for (const rec of Array.isArray(d && d.data) ? d.data : []) {
      const t = Date.parse(rec.datetime);
      const ch = (rec.channels || []).find((c) => isRainName(c.name));
      if (!Number.isFinite(t) || !ch || ch.valid === false || ch.status === 2) continue;
      const v = numOrNull(ch.value);
      if (v != null && v >= 0) rows.push([Math.floor(t / 1000), v]);
    }
    return { rows };
  });
}
/** Nearest station within 12 km with a fresh reading (≤45 min), same shape as the public-file station */
async function imsApiStationNear(lat, lon, env, ctx) {
  const now = Math.floor(Date.now() / 1000);
  const { stations } = await imsApiStations(env, ctx);
  const near = stations.map((s) => ({ ...s, km: kmBetween(lat, lon, s.lat, s.lon) }))
    .filter((s) => s.km <= IMS_STATION_MAX_KM).sort((a, b) => a.km - b.km).slice(0, 3);
  for (const s of near) {                                   // nearest first; skip one that has gone quiet
    const { rows } = await imsApiRain(s.id, env, ctx);
    if (!rows.length) continue;
    const last = Math.max(...rows.map((r) => r[0]));
    if (now - last > IMS_STATION_MAX_AGE_MIN * 60) continue;
    const sum = (min) => rows.filter((r) => r[0] > last - min * 60).reduce((a, r) => a + r[1], 0);
    const nameKey = s.name.toUpperCase();
    return { name: s.name, nameHe: IMS_STATIONS_HE[nameKey] || s.name, km: +s.km.toFixed(1), time: last,
      ageMin: Math.round((now - last) / 60), rain10: +sum(10).toFixed(1), rain30: +sum(30).toFixed(1), rain60: +sum(60).toFixed(1), source: 'api' };
  }
  return null;
}
/** /ims?lat&lon: what the API sees around a point (for checking after setup) */
async function debugIms(lat, lon, env, ctx) {
  const out = { tokenSet: !!env.IMS_KEY };
  if (!env.IMS_KEY) return { ...out, note: 'add the IMS_KEY secret in Cloudflare' };
  try {
    const { stations } = await imsApiStations(env, ctx);
    out.rainStations = stations.length;
    out.nearest = stations.map((s) => ({ id: s.id, name: s.name, km: +kmBetween(lat, lon, s.lat, s.lon).toFixed(1) }))
      .sort((a, b) => a.km - b.km).slice(0, 6);
    out.used = await imsApiStationNear(lat, lon, env, ctx);
    if (out.nearest[0]) {
      const { rows } = await imsApiRain(out.nearest[0].id, env, ctx);
      out.nearestReadings = rows.slice(-6).map(([t, v]) => ({ t: new Date(t * 1000).toISOString(), rain: v }));
    }
  } catch (e) { out.error = String(e.message || e); }
  return out;
}

/* ---------------------------------------------------------------- Radar vs rain gauges log (calibration) */
// Every 10 minutes: for each IMS station, the gauge's 10-minute rain next to what the radar showed over the station
// at the start and end of those 10 minutes (the pixel itself, and the strongest pixel within ~1 and ~2 km).
// Only wet rows are kept, one KV value per Israel day: [time, station, gauge mm, dBZ start, dBZ end, max1km start,
// max1km end, max2km end]. Needs a KV namespace bound as CALIB; without it nothing is logged.
const CALIB_TTL_DAYS = 60;
async function calibFrame(host, path, ctx) {
  return cached(`calib-frame-v1${path}`, 10800, ctx, async () => {
    const z = RV_ZOOM, pts = {}, tiles = new Map();
    for (const [num, [, la, lo]] of Object.entries(IMS_STATIONS)) {
      const c = worldPixel(la, lo, z);
      pts[num] = [Math.floor(c.x), Math.floor(c.y)];
      for (const dx of [-2, 2]) for (const dy of [-2, 2]) tiles.set(`${Math.floor((c.x + dx) / RV_TILE)}/${Math.floor((c.y + dy) / RV_TILE)}`, null);
    }
    await Promise.all([...tiles.keys()].map(async (k) => {
      const res = await fetch(`${host}${path}/${RV_TILE}/${z}/${k}/2/0_0.png`);
      if (!res.ok) throw new Error(`radar tile HTTP ${res.status}`);
      tiles.set(k, await decodePng(await res.arrayBuffer()));
    }));
    const dbzAt = (gx, gy) => {
      const t = tiles.get(`${Math.floor(gx / RV_TILE)}/${Math.floor(gy / RV_TILE)}`);
      if (!t) return 0;
      const [r, g, b, a] = t.rgba(((gx % RV_TILE) + RV_TILE) % RV_TILE, ((gy % RV_TILE) + RV_TILE) % RV_TILE);
      return pixelDbz(r, g, b, a);
    };
    const out = {};
    for (const [num, [x, y]] of Object.entries(pts)) {
      let m1 = 0, m2 = 0;
      for (let dy = -2; dy <= 2; dy++) for (let dx = -2; dx <= 2; dx++) {
        const d = dbzAt(x + dx, y + dy);
        if (d > m2) m2 = d;
        if (Math.abs(dx) <= 1 && Math.abs(dy) <= 1 && d > m1) m1 = d;
      }
      out[num] = [dbzAt(x, y), m1, m2];
    }
    return out;
  });
}
// IMS's own radar (ims.gov.il website, not an official API): a 940x940 palette PNG every 5 minutes, named by
// Israel time. Its edges (from IMS's page code, via github.com/Amir-Yu/israeliWeather2day): south 29.4469,
// west 31.7663, north 34.5319, east 37.8648, stretched in Web Mercator. Colours run blue (weak) -> teal ->
// green -> yellow -> orange -> red (strong); the palette differs per image, so strength = 240 - hue
// (0 = blue … 240 = red; 0 also for empty). Logged next to RainViewer to see which matches the gauges.
const IMS_RADAR_BOUNDS = { s: 29.4468656950938161, w: 31.7662931774178858, n: 34.5318966003582659, e: 37.8648132475530090 };
const IMS_SITE = 'https://ims.gov.il';
const IMS_HEADERS = { 'User-Agent': 'Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36', 'Accept-Language': 'en-US,en;q=0.9', Referer: IMS_SITE + '/' };
function imsRadarScore(r, g, b, a) {
  if (!a || r + g + b < 40) return 0;
  const mx = Math.max(r, g, b), mn = Math.min(r, g, b);
  if (mx - mn < 30) return 0;                                       // grey/white map marks, not rain
  let h;
  if (mx === r) h = (60 * ((g - b) / (mx - mn)) + 360) % 360;
  else if (mx === g) h = 60 * ((b - r) / (mx - mn)) + 120;
  else h = 60 * ((r - g) / (mx - mn)) + 240;
  if (h > 300) h = 0;                                              // magenta/purple top end counts as strongest
  return Math.max(1, Math.round(240 - Math.min(h, 240)));
}
async function imsRadarFrames(ctx) {
  return cached('ims-radar-list-v1', 120, ctx, async () => {
    const r = await fetch(`${IMS_SITE}/en/radar_satellite/1`, { headers: { ...IMS_HEADERS, Accept: 'application/json' } });
    if (!r.ok) throw new Error(`IMS radar list HTTP ${r.status}`);
    const items = ((((await r.json()) || {}).data || {}).types || {}).IMSRadar || [];
    return items.filter((it) => typeof it.file_name === 'string' && it.file_name.startsWith('/') && /IMSRadar4GIS_\d{12}_/.test(it.file_name))
      .map((it) => {
        const m = it.file_name.match(/IMSRadar4GIS_(\d{4})(\d\d)(\d\d)(\d\d)(\d\d)_/);
        return { t: israelToEpoch(+m[1], +m[2], +m[3], +m[4], +m[5]), path: it.file_name };
      });
  });
}
async function imsCalibFrame(path, ctx) {
  return cached(`calib-ims-v1${path}`, 10800, ctx, async () => {
    const r = await fetch(IMS_SITE + path, { headers: { ...IMS_HEADERS, Accept: 'image/png,image/*' } });
    if (!r.ok) throw new Error(`IMS radar image HTTP ${r.status}`);
    const B = IMS_RADAR_BOUNDS, my = (la) => Math.log(Math.tan(Math.PI / 4 + la * Math.PI / 360));
    // only the part of the image up to the easternmost / southernmost station is decoded (CPU)
    const SIDE = 940, maxLon = Math.max(...Object.values(IMS_STATIONS).map((v) => v[2])), minLat = Math.min(...Object.values(IMS_STATIONS).map((v) => v[1]));
    const img = await decodePng(await r.arrayBuffer(), { w: Math.ceil((maxLon - B.w) / (B.e - B.w) * SIDE) + 8, h: Math.ceil((my(B.n) - my(minLat)) / (my(B.n) - my(B.s)) * SIDE) + 8 });
    const kmPx = ((B.e - B.w) / img.width) * 111.32 * Math.cos(31.5 * Math.PI / 180);   // ~0.6 km
    const r1 = Math.max(1, Math.round(1.1 / kmPx)), r2 = Math.round(2.2 / kmPx);
    const out = {};
    for (const [num, [, la, lo]] of Object.entries(IMS_STATIONS)) {
      const x = Math.floor((lo - B.w) / (B.e - B.w) * img.width), y = Math.floor((my(B.n) - my(la)) / (my(B.n) - my(B.s)) * img.height);
      let p = 0, m1 = 0, m2 = 0;
      for (let dy = -r2; dy <= r2; dy++) for (let dx = -r2; dx <= r2; dx++) {
        const xx = x + dx, yy = y + dy;
        if (xx < 0 || yy < 0 || xx >= img.width || yy >= img.height || dx * dx + dy * dy > r2 * r2) continue;
        const v = imsRadarScore(...img.rgba(xx, yy));
        if (!dx && !dy) p = v;
        if (dx * dx + dy * dy <= r1 * r1 && v > m1) m1 = v;
        if (v > m2) m2 = v;
      }
      out[num] = [p, m1, m2];
    }
    return out;
  });
}
/** IMS radar samples for the 10 minutes ending at t: [pixel at end, max ~1 km at start, max ~1 km at end, max ~2 km at end] */
async function imsCalibAt(t, ctx) {
  try {
    const frames = await imsRadarFrames(ctx);
    const f0 = frames.find((f) => f.t === t - 600), f1 = frames.find((f) => f.t === t);
    if (!f1) return null;
    const [a, b] = await Promise.all([f0 ? imsCalibFrame(f0.path, ctx) : null, imsCalibFrame(f1.path, ctx)]);
    return { a, b };
  } catch (e) { console.log('ims radar: ' + (e.message || e)); return null; }
}
const ilDay = (t) => new Date((t + 7200) * 1000).toISOString().slice(0, 10);   // Israel winter date (logging only)
async function calibRun(env, ctx) {
  if (!env.CALIB) return { skipped: 'no CALIB KV binding' };
  const [maps, obs] = await Promise.all([rvMaps(ctx), imsObsTable(ctx)]);
  if (obs.failed) throw new Error('IMS: ' + obs.failed);
  const frames = new Map(((maps.radar && maps.radar.past) || []).map((f) => [f.time, f.path]));
  // the newest gauge time that has radar frames at both ends of its 10 minutes
  const times = new Set();
  for (const rows of Object.values(obs.stations)) for (const [t] of rows) if (frames.has(t) && frames.has(t - 600)) times.add(t);
  const t = Math.max(0, ...times);
  if (!t) return { skipped: 'no matching radar frames' };
  const day = 'day-' + ilDay(t);
  const old = JSON.parse((await env.CALIB.get(day)) || '[]');
  if (old.some((r) => r[0] === t)) return { skipped: 'already logged', t };
  const [a, b, im] = await Promise.all([calibFrame(maps.host, frames.get(t - 600), ctx), calibFrame(maps.host, frames.get(t), ctx), imsCalibAt(t, ctx)]);
  const rows = [];
  for (const [num, list] of Object.entries(obs.stations)) {
    const g = (list.find((r) => r[0] === t) || [])[1];
    if (g == null || !a[num] || !b[num]) continue;
    const i0 = im && im.a ? im.a[num] : null, i1 = im ? im.b[num] : null;
    if (g <= 0 && a[num][2] < RAIN_DBZ && b[num][2] < RAIN_DBZ && !(i1 && i1[2] > 0)) continue;   // dry at the gauge and around it
    rows.push([t, +num, g, a[num][0], b[num][0], a[num][1], b[num][1], b[num][2],
      i1 ? i1[0] : null, i0 ? i0[1] : null, i1 ? i1[1] : null, i1 ? i1[2] : null]);
  }
  if (!rows.length) return { skipped: 'dry', t, ims: !!im };
  await env.CALIB.put(day, JSON.stringify(old.concat(rows)), { expirationTtl: CALIB_TTL_DAYS * 86400 });
  return { logged: rows.length, t, day, ims: !!im };
}
/** Totals per day: gauge rain vs the radar's rain (Marshall-Palmer) at the pixel and at the strongest pixel nearby */
async function calibSummary(env, day, raw) {
  if (!env.CALIB) return { error: 'no CALIB KV binding' };
  if (!day) {
    const list = await env.CALIB.list({ prefix: 'day-' });
    return { days: list.keys.map((k) => k.name.slice(4)) };
  }
  if (day === 'fit') return calibFit(env);
  const rows = JSON.parse((await env.CALIB.get('day-' + day)) || '[]');
  const mm10 = (d) => dbzToRate(d) / 6;                                   // mm in 10 minutes at that rate
  const bins = [[0, 1], [1, 5], [5, 15], [15, 999]].map(([lo, hi]) => ({ gaugeMmH: `${lo}-${hi}`, n: 0, gauge: 0, pixel: 0, max1km: 0, max2km: 0 }));
  const st = {};
  let gauge = 0, pixel = 0, max1 = 0, max2 = 0;
  for (const [, num, g, d0, d1, m0, m1, m2] of rows) {
    const p = (mm10(d0) + mm10(d1)) / 2, q = (mm10(m0) + mm10(m1)) / 2, w = mm10(m2);
    gauge += g; pixel += p; max1 += q; max2 += w;
    const bin = bins.find((x) => g * 6 >= +x.gaugeMmH.split('-')[0] && g * 6 < +x.gaugeMmH.split('-')[1]);
    bin.n++; bin.gauge += g; bin.pixel += p; bin.max1km += q; bin.max2km += w;
    const s = (st[IMS_STATIONS[num] ? IMS_STATIONS[num][0] : num] ||= { n: 0, gauge: 0, pixel: 0, max1km: 0 });
    s.n++; s.gauge += g; s.pixel += p; s.max1km += q;
  }
  const r1 = (x) => Math.round(x * 10) / 10;
  const fix = (o) => Object.fromEntries(Object.entries(o).map(([k, v]) => [k, typeof v === 'number' ? r1(v) : v]));
  return {
    day, rows: rows.length,
    totalsMm: { gauge: r1(gauge), radarPixel: r1(pixel), radarMax1km: r1(max1), radarMax2km: r1(max2) },
    gaugeOverRadar: { pixel: pixel ? r1(gauge / pixel) : null, max1km: max1 ? r1(gauge / max1) : null },
    byGaugeIntensity: bins.map(fix),
    wettestStations: Object.entries(st).sort((x, y) => y[1].gauge - x[1].gauge).slice(0, 12).map(([k, v]) => ({ station: k, ...fix(v) })),
    ...(raw ? { columns: ['t', 'station', 'gaugeMm10', 'dbzStart', 'dbzEnd', 'max1kmStart', 'max1kmEnd', 'max2kmEnd', 'imsPixelEnd', 'imsMax1kmStart', 'imsMax1kmEnd', 'imsMax2kmEnd'], data: rows } : {})
  };
}

/** All days together: for each radar strength (dBZ, 5 dB steps), what the gauges really measured (mm/h).
 *  Rows are grouped by the radar's strongest point within ~1 km (mean of the 10 minutes' start and end),
 *  and separately by the pixel itself. dry = gauge rain while the radar within ~2 km showed none. */
async function calibFit(env) {
  const list = await env.CALIB.list({ prefix: 'day-' });
  const groups = { max1km: {}, pixel: {}, imsMax1km: {} };
  let rows = 0, wetGauge = 0, radarBlind = 0, imsRows = 0, imsBlind = 0;
  const blind = {}, iblind = {};
  for (const k of list.keys) {
    for (const [, num, g, d0, d1, m0, m1, m2, ip, i0, i1, i2] of JSON.parse((await env.CALIB.get(k.name)) || '[]')) {
      rows++;
      const rate = g * 6;
      if (i1 != null) {
        imsRows++;
        if (g > 0 && !i2) { imsBlind++; const n = IMS_STATIONS[num] ? IMS_STATIONS[num][0] : num; iblind[n] = (iblind[n] || 0) + 1; }
        const sc = i0 != null ? Math.max(i0, i1) : i1, bin = sc ? String(Math.floor(sc / 20) * 20) : 'dry';
        const x = (groups.imsMax1km[bin] ||= { n: 0, sum: 0, rates: [], mp: 0 });
        x.n++; x.sum += rate; if (x.rates.length < 4000) x.rates.push(rate);
      }
      if (m2 == null) continue;
      if (g > 0) wetGauge++;
      if (g > 0 && m2 < RAIN_DBZ) { radarBlind++; const n = IMS_STATIONS[num] ? IMS_STATIONS[num][0] : num; blind[n] = (blind[n] || 0) + 1; }
      for (const [key, dbz] of [['max1km', (m0 + m1) / 2], ['pixel', (d0 + d1) / 2]]) {
        const b = dbz < RAIN_DBZ ? 'dry' : String(Math.floor(dbz / 5) * 5);
        const x = (groups[key][b] ||= { n: 0, sum: 0, rates: [], mp: 0 });
        x.n++; x.sum += rate; x.mp += dbzToRate(dbz); if (x.rates.length < 4000) x.rates.push(rate);
      }
    }
  }
  const out = {};
  for (const [key, bins] of Object.entries(groups)) {
    out[key] = Object.entries(bins).sort((a, b) => (a[0] === 'dry' ? -1 : b[0] === 'dry' ? 1 : a[0] - b[0])).map(([bin, x]) => {
      const r = x.rates.sort((a, b) => a - b), q = (p) => r[Math.min(r.length - 1, Math.floor(p * r.length))];
      return { dbz: bin, n: x.n, gaugeMeanMmH: +(x.sum / x.n).toFixed(2), gaugeMedian: +q(0.5).toFixed(2), gaugeP75: +q(0.75).toFixed(2),
        gaugeP90: +q(0.9).toFixed(2), formulaMmH: +(x.mp / x.n).toFixed(2), wetShare: +(r.filter((v) => v > 0).length / r.length).toFixed(2) };
    });
  }
  return { days: list.keys.length, rows, wetGauge, radarBlind, imsRows, imsBlind,
    blindStations: Object.entries(blind).sort((a, b) => b[1] - a[1]).slice(0, 15),
    imsBlindStations: Object.entries(iblind).sort((a, b) => b[1] - a[1]).slice(0, 15), ...out };
}
