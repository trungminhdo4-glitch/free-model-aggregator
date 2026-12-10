// Deterministic offline discrete-event simulation harness comparing 4 routing strategies
// across 4 failure scenarios and 5 fixed seeds.
//
// Usage:
//   node benchmarks/routing-sim.ts [--out <path>]

import { mkdirSync, writeFileSync } from 'node:fs';
import { dirname, resolve } from 'node:path';
import { pathToFileURL } from 'node:url';
import { ProviderHealthMonitor, type ProviderLease } from '../lib/health.ts';
import { AdaptiveRouter, createRequestDeadline, mulberry32, type RoutingStrategy } from '../lib/routing.ts';

export const DEFAULT_SEEDS = [101, 202, 303, 404, 505] as const;
export const STRATEGIES: readonly RoutingStrategy[] = ['static', 'circuit-breaker', 'adaptive', 'p2c'] as const;
export const SCENARIOS = [
  'sustained_outage_recovery',
  'latency_degradation',
  'flaky_intermittent',
  'concurrent_burst_recovery',
] as const;

export type ScenarioName = (typeof SCENARIOS)[number];

interface SimRequest {
  id: number;
  arrivalMs: number;
}

interface ProviderOutcome {
  ok: boolean;
  latencyMs: number;
  status: number;
}

export interface RunMetrics {
  seed: number;
  scenario: ScenarioName;
  strategy: RoutingStrategy;
  totalRequests: number;
  succeededRequests: number;
  successRate: number;
  p50LatencyMs: number;
  p95LatencyMs: number;
  p99LatencyMs: number;
  meanLatencyMs: number;
  wastedCalls: number;
  retryCount: number;
  totalProviderCalls: number;
  recoveryTimeMs: number | null;
  jainsFairnessIndex: number;
  providerUtilization: Record<string, { calls: number; successes: number; share: number }>;
  heapUsedBytes: number;
}

export interface StrategySummary {
  strategy: RoutingStrategy;
  seeds: number;
  successRate: number;
  p50LatencyMs: number;
  p95LatencyMs: number;
  p99LatencyMs: number;
  meanLatencyMs: number;
  wastedCalls: number;
  retryCount: number;
  recoveryTimeMs: number | null;
  jainsFairnessIndex: number;
  heapUsedBytes: number;
}

export interface ScenarioReport {
  scenario: ScenarioName;
  summaries: StrategySummary[];
}

export interface BenchmarkReport {
  generatedAt: string;
  nodeVersion: string;
  seeds: readonly number[];
  scenarios: ScenarioReport[];
  rawRuns: RunMetrics[];
  reproduction: {
    command: string;
    notes: string;
  };
}

const PROVIDERS = ['p1', 'p2', 'p3', 'p4'] as const;

function round3(n: number): number {
  return Math.round(n * 1000) / 1000;
}

function percentile(sorted: readonly number[], p: number): number {
  if (sorted.length === 0) return 0;
  const idx = Math.min(sorted.length - 1, Math.max(0, Math.ceil((p / 100) * sorted.length) - 1));
  return round3(sorted[idx]);
}

function jainsFairness(values: readonly number[]): number {
  const n = values.length;
  if (n === 0) return 1;
  const sum = values.reduce((a, b) => a + b, 0);
  const sumSq = values.reduce((a, b) => a + b * b, 0);
  if (sumSq === 0) return 1;
  return round3((sum * sum) / (n * sumSq));
}

function generateWorkload(scenario: ScenarioName, seed: number): { requests: SimRequest[]; recoveryStartMs: number | null } {
  const rng = mulberry32(seed ^ 0x9e3779b9);
  const requests: SimRequest[] = [];

  if (scenario === 'sustained_outage_recovery') {
    // 200 requests over 60s, including an idle gap from 25s..46s to test idle wall-clock recovery.
    let t = 0;
    for (let i = 0; i < 200; i++) {
      if (i === 90) {
        // 21-second idle period during which p1 recovers at t=45_000ms
        t = 46_000;
      } else {
        t += 150 + Math.floor(rng() * 150);
      }
      requests.push({ id: i, arrivalMs: t });
    }
    return { requests, recoveryStartMs: 45_000 };
  }

  if (scenario === 'latency_degradation') {
    // 250 requests arriving every ~200ms over 50s; p1 degrades to 800ms during [5s, 35s].
    let t = 0;
    for (let i = 0; i < 250; i++) {
      t += 120 + Math.floor(rng() * 140);
      requests.push({ id: i, arrivalMs: t });
    }
    return { requests, recoveryStartMs: 35_000 };
  }

  if (scenario === 'flaky_intermittent') {
    // 250 requests over ~50s; p1 has 40% 5xx, p2 has 15% 5xx, p3 & p4 are healthy.
    let t = 0;
    for (let i = 0; i < 250; i++) {
      t += 100 + Math.floor(rng() * 160);
      requests.push({ id: i, arrivalMs: t });
    }
    return { requests, recoveryStartMs: null };
  }

  // concurrent_burst_recovery:
  // Wave 1 (0..4s): warm-up (20 reqs)
  // Wave 2 (5s..18s): outage on p1 & p2 (40 reqs)
  // Wave 3 (20s..36s): simultaneous recovery of p1 & p2 into concurrent bursts of 16 reqs every 600ms (160 reqs)
  let id = 0;
  for (let i = 0; i < 20; i++) {
    requests.push({ id: id++, arrivalMs: i * 180 + Math.floor(rng() * 40) });
  }
  for (let i = 0; i < 40; i++) {
    requests.push({ id: id++, arrivalMs: 5_000 + i * 300 + Math.floor(rng() * 50) });
  }
  for (let wave = 0; wave < 10; wave++) {
    const waveStart = 20_000 + wave * 800;
    for (let j = 0; j < 16; j++) {
      requests.push({ id: id++, arrivalMs: waveStart + Math.floor(rng() * 35) });
    }
  }
  requests.sort((a, b) => a.arrivalMs - b.arrivalMs || a.id - b.id);
  return { requests, recoveryStartMs: 20_000 };
}

function evaluateProvider(
  scenario: ScenarioName,
  provider: string,
  nowMs: number,
  backendInFlight: number,
  rng: () => number,
): ProviderOutcome {
  const jitter = Math.floor(rng() * 20);

  if (scenario === 'sustained_outage_recovery') {
    if (provider === 'p1' && nowMs >= 5_000 && nowMs < 45_000) {
      return { ok: false, latencyMs: 40 + jitter, status: 503 };
    }
    const base = provider === 'p1' ? 45 : provider === 'p2' ? 60 : provider === 'p3' ? 75 : 90;
    return { ok: true, latencyMs: base + jitter, status: 200 };
  }

  if (scenario === 'latency_degradation') {
    if (provider === 'p1' && nowMs >= 5_000 && nowMs < 35_000) {
      return { ok: true, latencyMs: 780 + Math.floor(rng() * 60), status: 200 };
    }
    const base = provider === 'p1' ? 45 : provider === 'p2' ? 50 : provider === 'p3' ? 60 : 70;
    return { ok: true, latencyMs: base + jitter, status: 200 };
  }

  if (scenario === 'flaky_intermittent') {
    if (provider === 'p1' && nowMs >= 2_000) {
      if (rng() < 0.4) return { ok: false, latencyMs: 120 + Math.floor(rng() * 80), status: 502 };
      return { ok: true, latencyMs: 110 + Math.floor(rng() * 60), status: 200 };
    }
    if (provider === 'p2' && nowMs >= 2_000) {
      if (rng() < 0.15) return { ok: false, latencyMs: 90 + Math.floor(rng() * 50), status: 500 };
      return { ok: true, latencyMs: 70 + jitter, status: 200 };
    }
    const base = provider === 'p3' ? 55 : 65;
    return { ok: true, latencyMs: base + jitter, status: 200 };
  }

  // concurrent_burst_recovery
  if ((provider === 'p1' || provider === 'p2') && nowMs >= 5_000 && nowMs < 20_000) {
    return { ok: false, latencyMs: 35 + jitter, status: 503 };
  }
  const capacity = 4;
  const base = provider === 'p1' ? 50 : provider === 'p2' ? 55 : provider === 'p3' ? 60 : 65;
  if (backendInFlight > capacity * 2) {
    return { ok: false, latencyMs: 180 + jitter, status: 503 };
  }
  const queuePenalty = backendInFlight > capacity ? (backendInFlight - capacity) * 140 : 0;
  return { ok: true, latencyMs: base + queuePenalty + jitter, status: 200 };
}

interface SimEvent {
  timeMs: number;
  seq: number;
  kind: 'arrive' | 'complete';
  reqId: number;
  provider?: string;
  outcome?: ProviderOutcome;
  attemptIndex?: number;
  lease?: ProviderLease | null;
  startedAtMs?: number;
  attemptTimeoutMs?: number;
}

class MinEventHeap {
  private readonly items: SimEvent[] = [];

  get size(): number {
    return this.items.length;
  }

  push(ev: SimEvent): void {
    this.items.push(ev);
    let idx = this.items.length - 1;
    while (idx > 0) {
      const parent = (idx - 1) >> 1;
      if (this.less(this.items[idx], this.items[parent])) {
        [this.items[idx], this.items[parent]] = [this.items[parent], this.items[idx]];
        idx = parent;
      } else {
        break;
      }
    }
  }

  pop(): SimEvent | undefined {
    if (this.items.length === 0) return undefined;
    const top = this.items[0];
    const last = this.items.pop()!;
    if (this.items.length > 0) {
      this.items[0] = last;
      let idx = 0;
      const len = this.items.length;
      for (;;) {
        const left = idx * 2 + 1;
        const right = left + 1;
        let smallest = idx;
        if (left < len && this.less(this.items[left], this.items[smallest])) smallest = left;
        if (right < len && this.less(this.items[right], this.items[smallest])) smallest = right;
        if (smallest === idx) break;
        [this.items[idx], this.items[smallest]] = [this.items[smallest], this.items[idx]];
        idx = smallest;
      }
    }
    return top;
  }

  private less(a: SimEvent, b: SimEvent): boolean {
    return a.timeMs !== b.timeMs ? a.timeMs < b.timeMs : a.seq < b.seq;
  }
}

export function runSimulation(scenario: ScenarioName, strategy: RoutingStrategy, seed: number): RunMetrics {
  const { requests, recoveryStartMs } = generateWorkload(scenario, seed);
  let nowMs = 0;
  const rng = mulberry32(seed);
  const p2cRng = mulberry32(seed ^ 0x517cc1b7);

  // Configure health monitor per strategy so Phase 3 vs Phase 4 differences are faithful.
  const monitor = new ProviderHealthMonitor(
    strategy === 'circuit-breaker'
      ? {
          failureThreshold: 3,
          cooldownTicks: 10,
          maxCooldownTicks: 40,
          cooldownMs: Number.POSITIVE_INFINITY, // Phase 3 had tick-only recovery (no wall-clock)
          maxCooldownMs: Number.POSITIVE_INFINITY,
          maxAttemptsPerRequest: 4,
          retryBucketCapacity: 25,
          retryRefillPerRequest: 0.5,
          maxConcurrentPerProvider: 10_000, // Phase 3 had no concurrency limiting
          now: () => nowMs,
        }
      : {
          failureThreshold: 3,
          cooldownTicks: 10,
          maxCooldownTicks: 40,
          cooldownMs: 8_000, // Hybrid wall-clock recovery for idle periods
          maxCooldownMs: 32_000,
          maxAttemptsPerRequest: 4,
          retryBucketCapacity: 40,
          retryRefillPerRequest: 0.5,
          providerRetryBucketCapacity: 12,
          providerRetryRefillPerRequest: 0.5,
          maxConcurrentPerProvider: 4, // Per-provider concurrency limit & backpressure
          ewmaAlpha: 0.3,
          errorEwmaAlpha: 0.25,
          defaultLatencyMs: 60,
          staleDecayHalfLifeMs: 12_000,
          now: () => nowMs,
        },
  );

  const router = new AdaptiveRouter(monitor, {
    minSamplesForAdaptive: 2,
    latencyScaleMs: 100,
    loadWeight: 2.0,
    prioritizeRecoveryProbe: true,
  });

  const heap = new MinEventHeap();
  let seq = 0;

  interface ActiveReq {
    id: number;
    arrivalMs: number;
    deadline: ReturnType<typeof createRequestDeadline>;
    tried: Set<string>;
    attemptsMade: number;
    done: boolean;
  }

  const active = new Map<number, ActiveReq>();
  const backendInFlight: Record<string, number> = { p1: 0, p2: 0, p3: 0, p4: 0 };
  const callsPerProvider: Record<string, number> = { p1: 0, p2: 0, p3: 0, p4: 0 };
  const successesPerProvider: Record<string, number> = { p1: 0, p2: 0, p3: 0, p4: 0 };

  const latencies: number[] = [];
  let succeededRequests = 0;
  let wastedCalls = 0;
  let retryCount = 0;
  let firstP1RecoveryMs: number | null = null;

  for (const r of requests) {
    heap.push({ timeMs: r.arrivalMs, seq: seq++, kind: 'arrive', reqId: r.id });
  }

  const dispatchAttempt = (req: ActiveReq): void => {
    if (req.done) return;
    if (strategy !== 'static' && req.deadline.isExpired()) {
      req.done = true;
      return;
    }

    const remaining = PROVIDERS.filter((p) => !req.tried.has(p)).map((providerId) => ({ providerId }));
    if (remaining.length === 0) {
      req.done = true;
      return;
    }

    const ranked = router.rank(remaining, strategy, p2cRng);

    for (const candidate of ranked) {
      const p = candidate.providerId;
      if (req.tried.has(p)) continue;

      if (strategy === 'static') {
        req.tried.add(p);
        if (req.attemptsMade > 0) retryCount += 1;
        req.attemptsMade += 1;
        callsPerProvider[p] += 1;
        backendInFlight[p] += 1;
        const outcome = evaluateProvider(scenario, p, nowMs, backendInFlight[p], rng);
        const attemptTimeoutMs = 1500;
        const elapsed = Math.min(outcome.latencyMs, attemptTimeoutMs);
        heap.push({
          timeMs: nowMs + elapsed,
          seq: seq++,
          kind: 'complete',
          reqId: req.id,
          provider: p,
          outcome: outcome.latencyMs > attemptTimeoutMs ? { ok: false, latencyMs: elapsed, status: 504 } : outcome,
          attemptIndex: req.attemptsMade - 1,
          lease: null,
          startedAtMs: nowMs,
          attemptTimeoutMs,
        });
        return;
      }

      if (strategy === 'circuit-breaker') {
        if (!monitor.canCall(p)) {
          req.tried.add(p);
          continue;
        }
        if (!monitor.allowAttempt(req.attemptsMade)) {
          req.done = true;
          return;
        }
        req.tried.add(p);
        if (req.attemptsMade > 0) retryCount += 1;
        req.attemptsMade += 1;
        callsPerProvider[p] += 1;
        backendInFlight[p] += 1;
        const outcome = evaluateProvider(scenario, p, nowMs, backendInFlight[p], rng);
        const attemptTimeoutMs = 1500;
        const elapsed = Math.min(outcome.latencyMs, attemptTimeoutMs);
        heap.push({
          timeMs: nowMs + elapsed,
          seq: seq++,
          kind: 'complete',
          reqId: req.id,
          provider: p,
          outcome: outcome.latencyMs > attemptTimeoutMs ? { ok: false, latencyMs: elapsed, status: 504 } : outcome,
          attemptIndex: req.attemptsMade - 1,
          lease: null,
          startedAtMs: nowMs,
          attemptTimeoutMs,
        });
        return;
      }

      // Adaptive or P2C (Phase 4)
      const lease = monitor.tryAcquire(p);
      if (!lease) {
        req.tried.add(p);
        continue;
      }
      if (!monitor.allowAttempt(req.attemptsMade, p)) {
        lease.release();
        req.done = true;
        return;
      }
      const attemptTimeoutMs = req.deadline.nextAttemptTimeoutMs();
      if (attemptTimeoutMs <= 0) {
        lease.release();
        req.done = true;
        return;
      }
      req.tried.add(p);
      if (req.attemptsMade > 0) retryCount += 1;
      req.attemptsMade += 1;
      callsPerProvider[p] += 1;
      backendInFlight[p] += 1;
      const outcome = evaluateProvider(scenario, p, nowMs, backendInFlight[p], rng);
      const elapsed = Math.min(outcome.latencyMs, attemptTimeoutMs);
      heap.push({
        timeMs: nowMs + elapsed,
        seq: seq++,
        kind: 'complete',
        reqId: req.id,
        provider: p,
        outcome: outcome.latencyMs > attemptTimeoutMs ? { ok: false, latencyMs: elapsed, status: 504 } : outcome,
        attemptIndex: req.attemptsMade - 1,
        lease,
        startedAtMs: nowMs,
        attemptTimeoutMs,
      });
      return;
    }

    req.done = true;
  };

  while (heap.size > 0) {
    const ev = heap.pop()!;
    nowMs = ev.timeMs;

    if (ev.kind === 'arrive') {
      if (strategy !== 'static') monitor.beginRequest();
      const req: ActiveReq = {
        id: ev.reqId,
        arrivalMs: ev.timeMs,
        deadline: createRequestDeadline(3_000, 1_500, () => nowMs),
        tried: new Set<string>(),
        attemptsMade: 0,
        done: false,
      };
      active.set(req.id, req);
      dispatchAttempt(req);
      continue;
    }

    const req = active.get(ev.reqId);
    const p = ev.provider!;
    const outcome = ev.outcome!;
    backendInFlight[p] = Math.max(0, backendInFlight[p] - 1);
    const callLatency = nowMs - (ev.startedAtMs ?? nowMs);

    if (outcome.ok) {
      if (ev.lease) ev.lease.completeSuccess(callLatency);
      else if (strategy === 'circuit-breaker') monitor.recordSuccess(p, callLatency);
      successesPerProvider[p] += 1;
      if (p === 'p1' && recoveryStartMs !== null && nowMs >= recoveryStartMs && firstP1RecoveryMs === null) {
        firstP1RecoveryMs = nowMs - recoveryStartMs;
      }
      if (req && !req.done) {
        req.done = true;
        succeededRequests += 1;
        latencies.push(nowMs - req.arrivalMs);
      }
    } else {
      wastedCalls += 1;
      if (ev.lease) ev.lease.completeFailure(callLatency);
      else if (strategy === 'circuit-breaker') monitor.recordFailure(p, callLatency);
      if (req && !req.done) {
        dispatchAttempt(req);
      }
    }
  }

  latencies.sort((a, b) => a - b);
  const totalProviderCalls = Object.values(callsPerProvider).reduce((a, b) => a + b, 0);
  const providerUtilization: Record<string, { calls: number; successes: number; share: number }> = {};
  for (const p of PROVIDERS) {
    providerUtilization[p] = {
      calls: callsPerProvider[p],
      successes: successesPerProvider[p],
      share: totalProviderCalls > 0 ? round3(callsPerProvider[p] / totalProviderCalls) : 0,
    };
  }

  return {
    seed,
    scenario,
    strategy,
    totalRequests: requests.length,
    succeededRequests,
    successRate: round3(succeededRequests / Math.max(1, requests.length)),
    p50LatencyMs: percentile(latencies, 50),
    p95LatencyMs: percentile(latencies, 95),
    p99LatencyMs: percentile(latencies, 99),
    meanLatencyMs: latencies.length > 0 ? round3(latencies.reduce((a, b) => a + b, 0) / latencies.length) : 0,
    wastedCalls,
    retryCount,
    totalProviderCalls,
    recoveryTimeMs: firstP1RecoveryMs !== null ? round3(firstP1RecoveryMs) : null,
    jainsFairnessIndex: jainsFairness(PROVIDERS.map((p) => successesPerProvider[p])),
    providerUtilization,
    heapUsedBytes: process.memoryUsage().heapUsed,
  };
}

export function runFullBenchmark(seeds: readonly number[] = DEFAULT_SEEDS): BenchmarkReport {
  const rawRuns: RunMetrics[] = [];
  const scenarios: ScenarioReport[] = [];

  for (const scenario of SCENARIOS) {
    const summaries: StrategySummary[] = [];
    for (const strategy of STRATEGIES) {
      const runs = seeds.map((seed) => runSimulation(scenario, strategy, seed));
      rawRuns.push(...runs);
      const avg = (fn: (r: RunMetrics) => number) =>
        round3(runs.reduce((acc, r) => acc + fn(r), 0) / runs.length);
      const recoveryValues = runs.map((r) => r.recoveryTimeMs).filter((v): v is number => v !== null);
      summaries.push({
        strategy,
        seeds: runs.length,
        successRate: avg((r) => r.successRate),
        p50LatencyMs: avg((r) => r.p50LatencyMs),
        p95LatencyMs: avg((r) => r.p95LatencyMs),
        p99LatencyMs: avg((r) => r.p99LatencyMs),
        meanLatencyMs: avg((r) => r.meanLatencyMs),
        wastedCalls: avg((r) => r.wastedCalls),
        retryCount: avg((r) => r.retryCount),
        recoveryTimeMs:
          recoveryValues.length > 0
            ? round3(recoveryValues.reduce((a, b) => a + b, 0) / recoveryValues.length)
            : null,
        jainsFairnessIndex: avg((r) => r.jainsFairnessIndex),
        heapUsedBytes: Math.round(avg((r) => r.heapUsedBytes)),
      });
    }
    scenarios.push({ scenario, summaries });
  }

  return {
    generatedAt: new Date().toISOString(),
    nodeVersion: process.version,
    seeds: [...seeds],
    scenarios,
    rawRuns,
    reproduction: {
      command: 'node benchmarks/routing-sim.ts --out C:\\Users\\trung\\Dev\\setup-notes\\phase4-benchmarks\\aggregator-routing-bench.json',
      notes: '100% deterministic offline discrete-event simulation using Mulberry32 PRNG and virtual clock across 5 fixed seeds (101, 202, 303, 404, 505). Zero external network calls.',
    },
  };
}

function printTable(report: BenchmarkReport): void {
  for (const sc of report.scenarios) {
    console.log(`\n=== Scenario: ${sc.scenario} ===`);
    console.log(
      'Strategy          | Succ%  | P50ms  | P95ms  | P99ms  | Wasted | Retries | RecovMs | Fairness | HeapMB',
    );
    console.log(
      '------------------|--------|--------|--------|--------|--------|---------|---------|----------|-------',
    );
    for (const s of sc.summaries) {
      const rec = s.recoveryTimeMs === null ? 'N/A' : String(s.recoveryTimeMs);
      console.log(
        `${s.strategy.padEnd(17)} | ${(s.successRate * 100).toFixed(1).padStart(5)}% | ${String(s.p50LatencyMs).padStart(6)} | ${String(s.p95LatencyMs).padStart(6)} | ${String(s.p99LatencyMs).padStart(6)} | ${String(s.wastedCalls).padStart(6)} | ${String(s.retryCount).padStart(7)} | ${rec.padStart(7)} | ${s.jainsFairnessIndex.toFixed(3).padStart(8)} | ${(s.heapUsedBytes / 1024 / 1024).toFixed(1).padStart(6)}`,
      );
    }
  }
}

const isMain = process.argv[1] !== undefined && import.meta.url === pathToFileURL(resolve(process.argv[1])).href;
if (isMain) {
  const report = runFullBenchmark(DEFAULT_SEEDS);
  printTable(report);
  const outIdx = process.argv.indexOf('--out');
  if (outIdx !== -1 && process.argv[outIdx + 1]) {
    const outPath = resolve(process.argv[outIdx + 1]);
    mkdirSync(dirname(outPath), { recursive: true });
    writeFileSync(outPath, JSON.stringify(report, null, 2) + '\n', 'utf8');
    console.log(`\nSaved raw benchmark JSON to ${outPath}`);
  }
}
