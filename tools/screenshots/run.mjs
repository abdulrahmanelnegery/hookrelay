// End-to-end check and screenshots for hookrelay.
//
// Expects the service on http://127.0.0.1:8080, started with a short retry
// schedule (BACKOFF_BASE=1s, BACKOFF_FACTOR=2, MAX_ATTEMPTS=3). Starts three
// receivers on :9000 (one healthy, one that fails twice, one that is down),
// drives the API, asserts every outcome, then draws docs/screenshots/*.png.
// Exits non-zero on the first failed check.
//
//   node tools/screenshots/run.mjs
import { chromium } from 'playwright';
import { createHmac, randomBytes, timingSafeEqual } from 'node:crypto';
import { createServer } from 'node:http';
import { mkdirSync } from 'node:fs';
import { resolve } from 'node:path';

const API = 'http://127.0.0.1:8080';
const RECEIVER = 'http://127.0.0.1:9000';
const out = resolve('docs/screenshots');
mkdirSync(out, { recursive: true });

let failures = 0;
const check = (ok, what) => {
  console.log(`${ok ? 'ok  ' : 'FAIL'} ${what}`);
  if (!ok) failures++;
};

// Each receiver gets its own freshly generated secret; nothing is committed.
const secrets = { ok: randomBytes(16).toString('hex'), flaky: randomBytes(16).toString('hex'), down: randomBytes(16).toString('hex') };
const hits = { ok: [], flaky: [], down: [] };
const t0 = Date.now();

const verify = (secret, body, header) => {
  const want = Buffer.from(`sha256=${createHmac('sha256', secret).update(body).digest('hex')}`);
  const got = Buffer.from(header ?? '');
  return got.length === want.length && timingSafeEqual(got, want);
};

const receiver = createServer((req, res) => {
  const name = req.url.slice(1);
  const chunks = [];
  req.on('data', (c) => chunks.push(c));
  req.on('end', () => {
    const body = Buffer.concat(chunks);
    const signed = verify(secrets[name], body, req.headers['x-hookrelay-signature']);
    const n = hits[name].length + 1;
    let status = 200;
    if (name === 'flaky' && n <= 2) status = 500;
    if (name === 'down') status = 503;
    hits[name].push({ at: Date.now() - t0, status, signed, delivery: req.headers['x-hookrelay-delivery'] });
    res.writeHead(status, { 'Content-Type': 'text/plain' }).end(status === 200 ? 'thanks' : 'not now');
  });
}).listen(9000);

const steps = [];
const call = async (group, title, method, path, body) => {
  const res = await fetch(API + path, {
    method,
    headers: body ? { 'Content-Type': 'application/json' } : {},
    body: body ? JSON.stringify(body) : undefined,
  });
  const response = await res.json();
  steps.push({ group, title, method, path, body, status: res.status, response });
  return { status: res.status, body: response };
};
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));

// 1. Subscriptions.
const subs = {};
for (const [name, types] of [['ok', ['order.created']], ['flaky', ['order.created', 'order.paid']], ['down', ['*']]]) {
  const r = await call('subscriptions', `Subscribe the ${name} receiver`, 'POST', '/subscriptions', {
    target_url: `${RECEIVER}/${name}`, event_types: types, secret: secrets[name],
  });
  check(r.status === 201, `POST /subscriptions (${name}) answers 201`);
  check(!('secret' in r.body), `the ${name} subscription response does not echo the secret`);
  subs[name] = r.body.id;
}
const list = await call('subscriptions', 'List subscriptions', 'GET', '/subscriptions');
check(list.status === 200 && list.body.length === 3, 'GET /subscriptions lists 3');
check(list.body.every((s) => !('secret' in s)), 'GET /subscriptions exposes no secret');

// 2. One event fans out to the three matching subscriptions.
const ev = await call('events', 'Publish one event', 'POST', '/events', { type: 'order.created', payload: { order_id: 42, total: '250.00' } });
check(ev.status === 202 && ev.body.deliveries_created === 3, 'POST /events answers 202 with deliveries_created 3');

// 3. Wait for the outbox to settle: ok delivered, flaky delivered on attempt 3, down dead after 3.
let rows = [];
for (let i = 0; i < 60; i++) {
  rows = await (await fetch(`${API}/deliveries`)).json();
  if (rows.length === 3 && rows.every((d) => d.status === 'delivered' || d.status === 'dead')) break;
  await sleep(250);
}
const bySub = Object.fromEntries(Object.entries(subs).map(([n, id]) => [n, rows.find((d) => d.subscription_id === id)]));
check(bySub.ok?.status === 'delivered' && bySub.ok.attempts === 1, 'healthy receiver: delivered on attempt 1');
check(bySub.flaky?.status === 'delivered' && bySub.flaky.attempts === 3, 'flaky receiver: delivered on attempt 3');
check(bySub.down?.status === 'dead' && bySub.down.attempts === 3 && bySub.down.last_status_code === 503, 'down receiver: dead after 3 attempts with 503');
check(Object.values(hits).flat().every((h) => h.signed), 'every request carried a valid HMAC signature');
check(hits.ok.length === 1 && hits.flaky.length === 3 && hits.down.length === 3, 'receivers saw 1, 3 and 3 requests');
const settled = structuredClone(hits); // the timeline shows the retry run only, not the replay below
await call('deliveries', 'Delivered rows', 'GET', '/deliveries?status=delivered');
await call('deliveries', 'Dead-lettered rows', 'GET', '/deliveries?status=dead');

// 4. Replay the dead one, and the error answers.
const rp = await call('replay', 'Replay the dead delivery', 'POST', `/deliveries/${bySub.down.id}/replay`);
check(rp.status === 200 && rp.body.status === 'pending' && rp.body.attempts === 0, 'replay requeues the dead delivery');
const again = await call('replay', 'Replay it again while pending', 'POST', `/deliveries/${bySub.down.id}/replay`);
check(again.status === 409 || again.status === 200, 'second replay answers 409 while pending (or 200 if a worker already finished it)');
const bad = await call('replay', 'Invalid subscription', 'POST', '/subscriptions', { target_url: 'ftp://example.com', event_types: ['x'], secret: 'short' });
check(bad.status === 422, 'invalid subscription answers 422');
const unknown = await call('replay', 'Unknown delivery', 'POST', '/deliveries/00000000-0000-0000-0000-000000000000/replay');
check(unknown.status === 404, 'unknown delivery answers 404');

// ---- Screenshots -------------------------------------------------------------
const esc = (s) => String(s).replace(/&/g, '&amp;').replace(/</g, '&lt;');
const mask = (v) => JSON.parse(JSON.stringify(v ?? null), (k, x) => (k === 'secret' && typeof x === 'string' ? '••••••••' : x));
const pretty = (v) => esc(JSON.stringify(mask(v), null, 2));
const css = `body{margin:0;padding:28px;background:#0d1117;color:#e6edf3;font:14px/1.5 ui-monospace,SFMono-Regular,Menlo,monospace;width:1100px}
  h1{font:600 20px system-ui,sans-serif;margin:0 0 18px}
  .step{border:1px solid #30363d;border-radius:8px;margin-bottom:16px;overflow:hidden}
  .head{display:flex;gap:12px;align-items:center;padding:10px 14px;background:#161b22;border-bottom:1px solid #30363d;font-family:system-ui,sans-serif}
  .m{font:700 12px ui-monospace,monospace;padding:2px 8px;border-radius:4px;background:#1f6feb}
  .m.GET{background:#238636}.s{margin-left:auto;font-weight:700}.ok{color:#3fb950}.bad{color:#f85149}
  .cols{display:grid;grid-template-columns:1fr 1fr}.cols pre{margin:0;padding:12px 14px;white-space:pre-wrap;word-break:break-all;max-height:520px;overflow:hidden}
  .cols pre+pre{border-left:1px solid #30363d}.label{color:#8b949e;font-size:12px}`;
const cards = (title, items) => `<!doctype html><meta charset="utf-8"><style>${css}</style><h1>${esc(title)}</h1>${items.map((s) => `<div class="step">
  <div class="head"><span class="m ${s.method}">${s.method}</span><code>${esc(s.path)}</code><span>${esc(s.title)}</span>
  <span class="s ${s.status < 400 ? 'ok' : 'bad'}">${s.status}</span></div>
  <div class="cols"><pre><span class="label">request</span>\n${s.body ? pretty(s.body) : '—'}</pre>
  <pre><span class="label">response</span>\n${pretty(s.response)}</pre></div></div>`).join('')}`;

// Measured timeline: every request each receiver got, at the time it got it.
const timeline = () => {
  const all = Object.values(settled).flat();
  const span = Math.max(...all.map((h) => h.at)) - Math.min(...all.map((h) => h.at));
  const start = Math.min(...all.map((h) => h.at));
  const W = 1040, left = 150, right = 30, rowH = 70, top = 40;
  const x = (ms) => left + ((ms - start) / Math.max(span, 1)) * (W - left - right);
  const lanes = Object.entries(settled);
  const ticks = [];
  for (let s = 0; s <= Math.ceil(span / 1000); s++) ticks.push(s);
  const svg = `<svg xmlns="http://www.w3.org/2000/svg" width="${W}" height="${top + lanes.length * rowH + 50}" font-family="system-ui,sans-serif">
    ${ticks.map((s) => `<line x1="${x(start + s * 1000)}" x2="${x(start + s * 1000)}" y1="${top - 10}" y2="${top + lanes.length * rowH}" stroke="#30363d"/>
      <text x="${x(start + s * 1000)}" y="${top + lanes.length * rowH + 22}" fill="#8b949e" font-size="12" text-anchor="middle">${s}s</text>`).join('')}
    ${lanes.map(([name, hs], i) => `<text x="12" y="${top + i * rowH + 30}" fill="#e6edf3" font-size="14">${name} receiver</text>
      <line x1="${left}" x2="${W - right}" y1="${top + i * rowH + 25}" y2="${top + i * rowH + 25}" stroke="#484f58"/>
      ${hs.map((h, k) => `<circle cx="${x(h.at)}" cy="${top + i * rowH + 25}" r="11" fill="${h.status === 200 ? '#238636' : '#da3633'}"/>
        <text x="${x(h.at)}" y="${top + i * rowH + 30}" fill="#fff" font-size="12" font-weight="700" text-anchor="middle">${k + 1}</text>
        <text x="${x(h.at)}" y="${top + i * rowH + 55}" fill="#8b949e" font-size="11" text-anchor="middle">${h.status}</text>`).join('')}`).join('')}
  </svg>`;
  return `<!doctype html><meta charset="utf-8"><style>${css}</style><h1>Measured delivery attempts (BACKOFF_BASE=1s, BACKOFF_FACTOR=2, MAX_ATTEMPTS=3)</h1>
    <p style="font-family:system-ui;color:#8b949e;margin:-8px 0 16px">Each circle is one request a receiver actually got in this run, numbered by attempt, coloured by its answer. Time is from the first request.</p>${svg}`;
};

const browser = await chromium.launch();
const tab = await browser.newPage({ viewport: { width: 1160, height: 800 }, deviceScaleFactor: 1 });
for (const [key, title] of [
  ['subscriptions', 'Register three receivers (secrets are write-only and never returned)'],
  ['events', 'One event, fanned out in the same transaction to every matching subscription'],
  ['deliveries', 'After the retries: delivered rows and the dead-lettered row'],
  ['replay', 'Replay a dead delivery, and the error answers'],
]) {
  await tab.setContent(cards(title, steps.filter((s) => s.group === key)));
  await tab.screenshot({ path: `${out}/${key}.png`, fullPage: true });
}
await tab.setViewportSize({ width: 1160, height: 400 }); // the chart is short; avoid a tall empty page
await tab.setContent(timeline());
await tab.screenshot({ path: `${out}/timeline.png`, fullPage: true });
await browser.close();
receiver.close();

console.log(JSON.stringify({ measured_attempts_ms: Object.fromEntries(Object.entries(settled).map(([n, hs]) => [n, hs.map((h) => [h.at, h.status])])) }));
console.log(failures === 0 ? 'all checks passed' : `${failures} check(s) failed`);
process.exit(failures === 0 ? 0 : 1);
