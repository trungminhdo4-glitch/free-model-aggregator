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
import {
  AdaptiveRouter,
  createRequestDeadline,
  formatHealthResponse,
  HEALTH_RESPONSE_HEADERS,
} from '../lib/routing.ts';
import { DEFAULT_SEEDS, runFullBenchmark, runSimulation } from '../benchmarks/routing-sim.ts';

test('Hybrid wall-clock + logical-tick recovery: idle provider recovers after cooldownMs without needing ticks', () => {
  let nowMs = 1_000;
  const mon = new ProviderHealthMonitor({
    failureThreshold: 2,
    cooldownTicks: 20,
    maxCooldownTicks: 80,
    cooldownMs: 5_000,
    maxCooldownMs: 20_000,
    now: () => nowMs,
  });

  // Open circuit on p1 at t=1000ms (tick 2)
  for (let i = 0; i < 2; i++) {
    mon.beginRequest();
    const lease = mon.tryAcquire('p1');
    assert.ok(lease);
    lease.completeFailure(50);
  }
  assert.equal(mon.getState('p1'), 'open');

  // 1s later (tick 3): neither cooldownTicks (20) nor cooldownMs (5000) elapsed -> blocked
  nowMs = 2_000;
  mon.beginRequest();
  assert.equal(mon.tryAcquire('p1'), null);

  // Idle period: 0 requests for 6 seconds (nowMs = 7_000ms >= 1_000 + 5_000)
  nowMs = 7_000;
  mon.beginRequest(); // tick 4 (only 2 ticks elapsed, far below 20)
  const probe = mon.tryAcquire('p1');
  assert.ok(probe, 'idle provider must transition to half-open once wall-clock cooldownMs elapses');
  assert.equal(probe.isProbe, true);
  assert.equal(mon.getState('p1'), 'half-open');

  // Concurrent second call while probe in flight is blocked
  assert.equal(mon.tryAcquire('p1'), null);

  // Probe fails -> doubles both cooldownTicks (40) and cooldownMs (10_000)
  probe.completeFailure(60);
  assert.equal(mon.getState('p1'), 'open');
  const snap = mon.getSnapshot().providers[0];
  assert.equal(snap.currentCooldownTicks, 40);
  assert.equal(snap.currentCooldownMs, 10_000);

  // Advance 10_000ms -> probe succeeds -> closes and resets both cooldowns
  nowMs += 10_000;
  mon.beginRequest();
  const recoveryProbe = mon.tryAcquire('p1');
  assert.ok(recoveryProbe);
  recoveryProbe.completeSuccess(40);
  assert.equal(mon.getState('p1'), 'closed');
  const recoveredSnap = mon.getSnapshot().providers[0];
  assert.equal(recoveredSnap.currentCooldownTicks, 20);
  assert.equal(recoveredSnap.currentCooldownMs, 5_000);
});

test('Concurrent failure storm does not extend openedAtTick/Ms, and leases enforce concurrency cap + safe release', () => {
  let nowMs = 500;
  const mon = new ProviderHealthMonitor({
    failureThreshold: 2,
    cooldownTicks: 5,
    cooldownMs: 10_000,
    maxConcurrentPerProvider: 2,
    now: () => nowMs,
  });

  mon.beginRequest();
  const l1 = mon.tryAcquire('p1');
  const l2 = mon.tryAcquire('p1');
  const l3 = mon.tryAcquire('p1'); // exceeds maxConcurrentPerProvider=2
  assert.ok(l1);
  assert.ok(l2);
  assert.equal(l3, null, 'third concurrent acquire must be rejected by backpressure');
  assert.equal(mon.getSnapshot().concurrencyRejected, 1);
  assert.equal(mon.getSnapshot().providers[0].inFlight, 2);

  // Abort / release l2 without recording failure -> inFlight drops to 1 and no failure recorded
  l2.release();
  l2.release(); // idempotent
  assert.equal(mon.getSnapshot().providers[0].inFlight, 1);
  assert.equal(mon.getSnapshot().providers[0].totalFailures, 0);

  // Re-acquire two leases and fail both to open circuit at tick 1, t=500ms
  const l4 = mon.tryAcquire('p1');
  assert.ok(l4);
  l1.completeFailure(30);
  l1.release(); // idempotent after completeFailure
  l4.completeFailure(30);
  assert.equal(mon.getState('p1'), 'open');
  const openedAtTick = mon.getSnapshot().providers[0].openedAtTick;
  const openedAtMs = mon.getSnapshot().providers[0].openedAtMs;
  assert.equal(openedAtTick, 1);
  assert.equal(openedAtMs, 500);

  // Late concurrent failure arriving at tick 3, t=2000ms must NOT push out openedAtTick/Ms
  nowMs = 2_000;
  mon.beginRequest();
  mon.beginRequest();
  mon.recordFailure('p1', 100);
  assert.equal(mon.getSnapshot().providers[0].openedAtTick, 1);
  assert.equal(mon.getSnapshot().providers[0].openedAtMs, 500);
  assert.equal(mon.getSnapshot().providers[0].inFlight, 0);
});

test('Per-provider retry-budget isolation prevents noisy provider from starving healthy providers', () => {
  const mon = new ProviderHealthMonitor({
    maxAttemptsPerRequest: 4,
    retryBucketCapacity: 20,
    providerRetryBucketCapacity: 2,
    providerRetryRefillPerRequest: 0,
  });

  mon.beginRequest();
  assert.equal(mon.allowAttempt(1, 'p1'), true);
  assert.equal(mon.allowAttempt(2, 'p1'), true);
  assert.equal(mon.allowAttempt(3, 'p1'), false, 'p1 retry budget exhausted after 2 retries');

  // p2 still has its own isolated retry budget intact!
  assert.equal(mon.allowAttempt(1, 'p2'), true, 'p2 retry budget must not be starved by p1');
  assert.equal(mon.allowAttempt(2, 'p2'), true);
  assert.equal(mon.allowAttempt(3, 'p2'), false);
});

test('Request deadline propagation clamps per-attempt timeouts and expires cleanly', () => {
  let nowMs = 10_000;
  const deadline = createRequestDeadline(1_000, 600, () => nowMs);
  assert.equal(deadline.isExpired(), false);
  assert.equal(deadline.nextAttemptTimeoutMs(), 600);

  nowMs = 10_700;
  assert.equal(deadline.remainingMs(), 300);
  assert.equal(deadline.nextAttemptTimeoutMs(), 300);
  assert.equal(deadline.isExpired(), false);

  nowMs = 11_000;
  assert.equal(deadline.remainingMs(), 0);
  assert.equal(deadline.nextAttemptTimeoutMs(), 0);
  assert.equal(deadline.isExpired(), true);
});

test('formatHealthResponse strictly allowlists telemetry and sanitizes provider identifiers', () => {
  const mon = new ProviderHealthMonitor({ now: () => 1_000 });
  mon.beginRequest();
  mon.recordSuccess('https://secret:token@internal.local/v1', 42);
  const formatted = formatHealthResponse(['p1', 'bad/id?key=secret'], mon.getSnapshot());
  const serialized = JSON.stringify(formatted);

  assert.equal(formatted.ok, true);
  assert.equal(HEALTH_RESPONSE_HEADERS['cache-control'], 'no-store');
  assert.equal(HEALTH_RESPONSE_HEADERS['x-content-type-options'], 'nosniff');
  assert.ok(!serialized.includes('https://'), 'sanitized telemetry must not contain raw URLs');
  assert.ok(!serialized.includes('?key='), 'sanitized telemetry must not contain query strings');
  assert.equal(formatted.health.providers[0].ewmaLatencyMs, 42);
  assert.equal(formatted.health.providers[0].inFlight, 0);
});

test('AdaptiveRouter shifts traffic from slow primary to fast secondary after warm-up', () => {
  let nowMs = 0;
  const mon = new ProviderHealthMonitor({ defaultLatencyMs: 100, ewmaAlpha: 0.5, now: () => nowMs });
  const router = new AdaptiveRouter(mon, { minSamplesForAdaptive: 2 });
  const candidates = [{ providerId: 'p1' }, { providerId: 'p2' }];

  // Seed 2 observations on each: p1 is slow (800ms), p2 is fast (50ms)
  for (let i = 0; i < 2; i++) {
    nowMs += 100;
    mon.recordSuccess('p1', 800);
    mon.recordSuccess('p2', 50);
  }
  const ranked = router.rank(candidates, 'adaptive');
  assert.equal(ranked[0].providerId, 'p2', 'fast secondary must be ranked ahead of 800ms primary');
});

test('E2E HTTP: GET /health emits hardened headers, rich telemetry, and zero secrets while adaptive routing avoids slow primary', { timeout: 10000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-adaptive-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  const secretKey = 'sk-super-secret-do-not-leak-99999';
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: [
      { id: 'slow-a', wire: 'openai', auth: 'bearer', path: '/p/slow-a', key_env: 'SECRET_A_KEY', key: secretKey },
      { id: 'fast-b', wire: 'openai', auth: 'bearer', path: '/p/fast-b', key_env: 'SECRET_B_KEY', key: secretKey },
    ],
  }));

  const calls: string[] = [];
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
      calls.push(provider);
      if (provider === 'slow-a') {
        await new Promise((r) => setTimeout(r, 220));
      }
      res.end(JSON.stringify({ choices: [{ message: { role: 'assistant', content: `ok-${provider}` } }] }));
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
    },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
  const exited = once(child, 'exit');
  t.after(async () => { child.kill(); await exited; });
  const port = await Promise.race([registration, exited.then(() => { throw new Error(`Aggregator exited: ${stderr}`); })]);

  // Send 5 requests: fast-b is lex-first ('fast-b' < 'slow-a'), so also test explicit slow-a warm-up
  for (let i = 0; i < 2; i++) {
    const r = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'slow-a', messages: [{ role: 'user', content: `warm-${i}` }] }),
      signal: AbortSignal.timeout(3000),
    });
    assert.equal(r.status, 200);
  }
  for (let i = 0; i < 3; i++) {
    const r = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: `auto-${i}` }] }),
      signal: AbortSignal.timeout(3000),
    });
    assert.equal(r.status, 200);
  }
  assert.deepEqual(calls, ['slow-a', 'slow-a', 'fast-b', 'fast-b', 'fast-b']);

  const healthRes = await fetch(`http://127.0.0.1:${port}/health`, { signal: AbortSignal.timeout(3000) });
  assert.equal(healthRes.status, 200);
  assert.equal(healthRes.headers.get('cache-control'), 'no-store');
  assert.equal(healthRes.headers.get('x-content-type-options'), 'nosniff');
  const rawBody = await healthRes.text();
  assert.ok(!rawBody.includes(secretKey), '/health must never leak provider API keys');
  assert.ok(!rawBody.includes('SECRET_A_KEY'), '/health must never leak key_env names');
  assert.ok(!rawBody.includes('127.0.0.1'), '/health must never leak internal upstream URLs');

  const parsed = JSON.parse(rawBody) as {
    ok: boolean;
    health: {
      concurrencyRejected: number;
      providers: { provider: string; ewmaLatencyMs: number | null; errorRate: number; inFlight: number; maxConcurrent: number; retryTokens: number }[];
    };
  };
  assert.equal(parsed.ok, true);
  assert.equal(parsed.health.concurrencyRejected, 0);
  const slowSnap = parsed.health.providers.find((p) => p.provider === 'slow-a');
  assert.ok(slowSnap && slowSnap.ewmaLatencyMs !== null && slowSnap.ewmaLatencyMs >= 150);
  assert.equal(slowSnap.inFlight, 0);
  assert.ok(slowSnap.maxConcurrent >= 1);
  assert.ok(slowSnap.retryTokens >= 0);

  done = true;
  assert.deepEqual(await exited, [0, null]);
});

test('Deterministic offline simulation harness: reproducible across seeds and adaptive dominates baseline & Phase 3 CB', () => {
  // Determinism check: identical seed produces identical routing metrics (excluding heapUsedBytes)
  const runA = runSimulation('concurrent_burst_recovery', 'adaptive', 101);
  const runB = runSimulation('concurrent_burst_recovery', 'adaptive', 101);
  assert.deepEqual(
    { ...runA, heapUsedBytes: 0 },
    { ...runB, heapUsedBytes: 0 },
    'simulation must be 100% deterministic for a fixed seed',
  );

  const report = runFullBenchmark(DEFAULT_SEEDS);
  const byScenario = new Map(report.scenarios.map((s) => [s.scenario, new Map(s.summaries.map((x) => [x.strategy, x]))]));

  // 1. Sustained outage + recovery
  const outage = byScenario.get('sustained_outage_recovery')!;
  assert.ok(outage.get('adaptive')!.wastedCalls < outage.get('static')!.wastedCalls * 0.1);
  assert.ok(outage.get('adaptive')!.wastedCalls <= outage.get('circuit-breaker')!.wastedCalls);

  // 2. Latency degradation
  const lat = byScenario.get('latency_degradation')!;
  assert.ok(lat.get('adaptive')!.p95LatencyMs < lat.get('circuit-breaker')!.p95LatencyMs * 0.2);

  // 3. Flaky intermittent 40% 5xx
  const flaky = byScenario.get('flaky_intermittent')!;
  assert.ok(flaky.get('adaptive')!.wastedCalls < flaky.get('circuit-breaker')!.wastedCalls * 0.15);
  assert.ok(flaky.get('adaptive')!.p95LatencyMs < flaky.get('circuit-breaker')!.p95LatencyMs * 0.5);

  // 4. Concurrent burst + simultaneous recovery
  const burst = byScenario.get('concurrent_burst_recovery')!;
  assert.equal(burst.get('adaptive')!.successRate, 1);
  assert.ok(burst.get('adaptive')!.p95LatencyMs < burst.get('circuit-breaker')!.p95LatencyMs * 0.25);
  assert.ok(burst.get('adaptive')!.wastedCalls < burst.get('circuit-breaker')!.wastedCalls * 0.15);
  assert.ok(burst.get('adaptive')!.jainsFairnessIndex > burst.get('static')!.jainsFairnessIndex);
});

test('per-provider retry bucket exhaustion skips only that provider and preserves attempt-cap distinction', () => {
  const health = new ProviderHealthMonitor({
    maxAttemptsPerRequest: 4,
    providerRetryBucketCapacity: 1,
    providerRetryRefillPerRequest: 0,
    retryBucketCapacity: 10,
    retryRefillPerRequest: 0,
  });
  health.beginRequest();
  // Exhaust p2's per-provider retry bucket
  assert.equal(health.allowAttempt(1, 'p2'), true);
  assert.equal(health.allowAttempt(1, 'p2'), false);
  assert.equal(health.hasReachedAttemptCap(1), false);
  // Healthy p3 still has its isolated retry token available
  assert.equal(health.allowAttempt(1, 'p3'), true);
  // Reaching the global per-request attempt cap triggers hasReachedAttemptCap
  assert.equal(health.hasReachedAttemptCap(4), true);
  assert.equal(health.allowAttempt(4, 'p3'), false);
});
