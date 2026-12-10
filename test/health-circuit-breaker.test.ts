import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { ProviderHealthMonitor } from '../lib/health.ts';
import { PROVIDERS_SCHEMA } from '../lib/providers.ts';

test('ProviderHealthMonitor: circuit opens after threshold, probes in half-open, and recovers', () => {
  const mon = new ProviderHealthMonitor({ failureThreshold: 3, cooldownTicks: 4, maxCooldownTicks: 16 });

  for (let i = 0; i < 3; i++) {
    mon.beginRequest();
    assert.equal(mon.canCall('p1'), true);
    mon.recordFailure('p1');
  }
  assert.equal(mon.getState('p1'), 'open');

  // Next 3 ticks (tick 4, 5, 6): cooldownTicks=4 from openedAtTick=3 -> still open
  for (let i = 0; i < 3; i++) {
    mon.beginRequest();
    assert.equal(mon.canCall('p1'), false);
  }

  // Tick 7 (7 - 3 >= 4): transitions to half-open and allows exactly one probe
  mon.beginRequest();
  assert.equal(mon.canCall('p1'), true);
  assert.equal(mon.getState('p1'), 'half-open');
  assert.equal(mon.canCall('p1'), false, 'second concurrent call blocked while probe in flight');

  // Probe fails -> re-opens with doubled cooldown (8 ticks)
  mon.recordFailure('p1');
  assert.equal(mon.getState('p1'), 'open');
  assert.equal(mon.getSnapshot().providers[0].currentCooldownTicks, 8);

  // Advance 8 ticks -> half-open again -> probe succeeds -> closed and cooldown reset
  for (let i = 0; i < 8; i++) mon.beginRequest();
  assert.equal(mon.canCall('p1'), true);
  mon.recordSuccess('p1');
  assert.equal(mon.getState('p1'), 'closed');
  assert.equal(mon.getSnapshot().providers[0].currentCooldownTicks, 4);
});

test('ProviderHealthMonitor: NaN config falls back safely and releaseProbe prevents half-open deadlock', () => {
  const mon = new ProviderHealthMonitor({ failureThreshold: Number.NaN, cooldownTicks: Number.NaN });
  for (let i = 0; i < 3; i++) {
    mon.beginRequest();
    mon.recordFailure('p1');
  }
  assert.equal(mon.getState('p1'), 'open');
  for (let i = 0; i < 5; i++) mon.beginRequest();
  assert.equal(mon.canCall('p1'), true);
  assert.equal(mon.getState('p1'), 'half-open');
  // Simulated abort / 4xx releases probe cleanly instead of deadlocking forever
  mon.releaseProbe('p1');
  assert.equal(mon.canCall('p1'), true);
  mon.recordSuccess('p1');
  assert.equal(mon.getState('p1'), 'closed');
});

test('ProviderHealthMonitor: retry budget bounds retry amplification during cascading outages', () => {
  const mon = new ProviderHealthMonitor({
    failureThreshold: 100,
    maxAttemptsPerRequest: 4,
    retryBucketCapacity: 5,
    retryRefillPerRequest: 0.25,
  });

  let totalAttempts = 0;
  for (let req = 0; req < 20; req++) {
    mon.beginRequest();
    for (let attempt = 0; attempt < 5; attempt++) {
      if (!mon.allowAttempt(attempt)) break;
      totalAttempts += 1;
    }
  }
  // Without budget: 20 * 5 = 100 attempts. With bucket=5, refill=0.25/req: 20 primary + <= 10 retries = <= 30.
  assert.ok(totalAttempts <= 30, `expected bounded attempts <= 30, got ${totalAttempts}`);
  assert.ok(mon.getSnapshot().retriesSuppressed > 0);
});

test('deterministic offline simulation: circuit breaker reduces wasted calls to downed primary by >75%', () => {
  // 50 requests: primary 'p1' is down for requests 1..35, recovers on 36..50; fallback 'p2' is healthy.
  const isUp = (provider: string, reqIdx: number) => provider === 'p2' || reqIdx >= 36;

  // Baseline (no circuit breaker): tries p1 then p2 on every request.
  let baselineWasted = 0;
  for (let r = 1; r <= 50; r++) {
    if (!isUp('p1', r)) baselineWasted += 1;
  }

  // With ProviderHealthMonitor:
  const mon = new ProviderHealthMonitor({ failureThreshold: 2, cooldownTicks: 5, maxCooldownTicks: 10 });
  let cbWasted = 0;
  let recoveredOnP1 = 0;
  for (let r = 1; r <= 50; r++) {
    mon.beginRequest();
    for (const p of ['p1', 'p2']) {
      if (!mon.canCall(p)) continue;
      if (isUp(p, r)) {
        mon.recordSuccess(p);
        if (p === 'p1') recoveredOnP1 += 1;
        break;
      } else {
        mon.recordFailure(p);
        cbWasted += 1;
      }
    }
  }

  assert.equal(baselineWasted, 35);
  assert.ok(cbWasted <= 8, `expected <= 8 wasted calls with circuit breaker, got ${cbWasted} vs baseline ${baselineWasted}`);
  assert.ok(recoveredOnP1 >= 10, `expected automatic recovery onto p1 after tick 36, got ${recoveredOnP1} served`);
  assert.ok(mon.getSnapshot().circuitsSkipped >= 25);
});

test('E2E HTTP: repeated 500s open provider circuit and expose state on GET /health', { timeout: 10000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-cb-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: ['a', 'b'].map((id) => ({ id, wire: 'openai', auth: 'none', path: `/p/${id}` })),
  }));
  const requests: string[] = [];
  const answer = { choices: [{ message: { role: 'assistant', content: 'ok-from-b' } }] };
  let register: (port: number) => void;
  const registration = new Promise<number>((resolve) => { register = resolve; });
  let done = false;
  const fixture = createServer(async (req, res) => {
    const path = req.url ?? '';
    res.setHeader('content-type', 'application/json');
    if (path === '/register') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      register(JSON.parse(Buffer.concat(chunks).toString()).port);
      res.end('{}');
    } else if (path === '/work') {
      res.end(JSON.stringify({ done }));
    } else if (path.endsWith('/v1/models')) {
      res.end(JSON.stringify({ data: [{ id: path.split('/')[2], free: true }] }));
    } else if (path.endsWith('/v1/chat/completions')) {
      const provider = path.split('/')[2];
      requests.push(provider);
      if (provider === 'a') {
        res.writeHead(500).end(JSON.stringify({ error: { message: 'upstream crash' } }));
      } else {
        res.end(JSON.stringify(answer));
      }
    } else {
      res.writeHead(404).end();
    }
  });
  fixture.listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  t.after(() => { fixture.closeAllConnections(); fixture.close(); });
  const address = fixture.address();
  assert.ok(address && typeof address !== 'string');
  const entry = fileURLToPath(new URL('../main.ts', import.meta.url));
  const child = spawn(process.execPath, [entry], {
    env: {
      ...process.env,
      MAKEFUN_ENV_URL: `http://127.0.0.1:${address.port}`,
      MAKEFUN_PROMPT_FILE: brief,
      AGGREGATOR_CB_THRESHOLD: '2',
      AGGREGATOR_CB_COOLDOWN: '5',
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
  const exited = once(child, 'exit');
  t.after(async () => { child.kill(); await exited; });
  const port = await Promise.race([registration, exited.then(() => { throw new Error(`Aggregator exited: ${stderr}`); })]);

  for (let i = 0; i < 4; i++) {
    const r = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: `req-${i}` }] }),
      signal: AbortSignal.timeout(3000),
    });
    assert.equal(r.status, 200);
  }
  // Requests 1 & 2 hit 'a' (500) then 'b' (200). After 2 failures, 'a' circuit opens!
  // Requests 3 & 4 go directly to 'b' without calling 'a'!
  assert.deepEqual(requests, ['a', 'b', 'a', 'b', 'b', 'b']);

  const healthRes = await fetch(`http://127.0.0.1:${port}/health`, { signal: AbortSignal.timeout(3000) });
  assert.equal(healthRes.status, 200);
  const body = await healthRes.json() as { ok: boolean; health: { circuitsSkipped: number; providers: { provider: string; state: string }[] } };
  assert.equal(body.ok, true);
  assert.equal(body.health.circuitsSkipped, 2);
  assert.equal(body.health.providers.find((p) => p.provider === 'a')?.state, 'open');

  done = true;
  assert.deepEqual(await exited, [0, null]);
});
