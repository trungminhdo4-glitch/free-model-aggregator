// Adaptive Routing Engine: EWMA latency + error-rate + concurrency-aware scoring,
// Power-of-Two-Choices (P2C) load balancing, request deadline propagation, and
// hardened allowlisted /health serialization.

import type { HealthSnapshot, ProviderHealthMonitor, ProviderHealthSnapshot } from './health.ts';

export type RoutingStrategy = 'static' | 'circuit-breaker' | 'adaptive' | 'p2c';

export interface RoutableCandidate {
  providerId: string;
  rating?: number;
  baseCost?: number;
}

export interface AdaptiveRoutingConfig {
  /** Minimum completed observations on a provider before adaptive score overrides static priority. */
  minSamplesForAdaptive?: number;
  /** Normalization scale for EWMA latency (ms). Default 100ms. */
  latencyScaleMs?: number;
  /** Multiplier for in-flight load ratio (inFlight / maxConcurrent). Default 2.0. */
  loadWeight?: number;
  /** Weight applied to caller-supplied baseCost (e.g. refusalRisk + quality loss). Default 1.0. */
  baseCostWeight?: number;
  /** Allow cooldown-elapsed open circuits to be prioritized for a single half-open probe. Default true. */
  prioritizeRecoveryProbe?: boolean;
}

export interface RequestDeadline {
  readonly startedAtMs: number;
  readonly deadlineAtMs: number;
  remainingMs(): number;
  nextAttemptTimeoutMs(): number;
  isExpired(): boolean;
}

/**
 * Create a deterministic request deadline tracker that propagates remaining time
 * across upstream retry attempts so retries never exceed the total request budget.
 */
export function createRequestDeadline(
  totalTimeoutMs: number,
  perAttemptTimeoutMs: number,
  now: () => number = () => Date.now(),
): RequestDeadline {
  const safeTotal = Number.isFinite(totalTimeoutMs) && totalTimeoutMs > 0 ? totalTimeoutMs : 15_000;
  const safeAttempt = Number.isFinite(perAttemptTimeoutMs) && perAttemptTimeoutMs > 0 ? perAttemptTimeoutMs : 10_000;
  const startedAtMs = now();
  const deadlineAtMs = startedAtMs + safeTotal;

  return {
    startedAtMs,
    deadlineAtMs,
    remainingMs(): number {
      return Math.max(0, deadlineAtMs - now());
    },
    nextAttemptTimeoutMs(): number {
      return Math.min(safeAttempt, Math.max(0, deadlineAtMs - now()));
    },
    isExpired(): boolean {
      return now() >= deadlineAtMs;
    },
  };
}

/** Deterministic 32-bit PRNG (Mulberry32) for reproducible P2C sampling and offline simulations. */
export function mulberry32(seed: number): () => number {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

export class AdaptiveRouter {
  private readonly monitor: ProviderHealthMonitor;
  private readonly minSamplesForAdaptive: number;
  private readonly latencyScaleMs: number;
  private readonly loadWeight: number;
  private readonly baseCostWeight: number;
  private readonly prioritizeRecoveryProbe: boolean;

  constructor(monitor: ProviderHealthMonitor, config: AdaptiveRoutingConfig = {}) {
    this.monitor = monitor;
    this.minSamplesForAdaptive =
      config.minSamplesForAdaptive !== undefined && Number.isFinite(config.minSamplesForAdaptive)
        ? Math.max(0, Math.floor(config.minSamplesForAdaptive))
        : 2;
    this.latencyScaleMs =
      config.latencyScaleMs !== undefined && Number.isFinite(config.latencyScaleMs) && config.latencyScaleMs > 0
        ? config.latencyScaleMs
        : 100;
    this.loadWeight =
      config.loadWeight !== undefined && Number.isFinite(config.loadWeight) && config.loadWeight >= 0
        ? config.loadWeight
        : 2.0;
    this.baseCostWeight =
      config.baseCostWeight !== undefined && Number.isFinite(config.baseCostWeight) && config.baseCostWeight >= 0
        ? config.baseCostWeight
        : 1.0;
    this.prioritizeRecoveryProbe = config.prioritizeRecoveryProbe ?? true;
  }

  /** Compute lower-is-better adaptive routing score combining latency, error rate, load, and base cost. */
  scoreCandidate(candidate: RoutableCandidate): number {
    const m = this.monitor.getMetrics(candidate.providerId);
    const base = (candidate.baseCost ?? 0) * this.baseCostWeight;
    const loadRatio = m.inFlight / Math.max(1, m.maxConcurrent);
    const loadMultiplier = 1 + this.loadWeight * loadRatio;

    if (m.samples < this.minSamplesForAdaptive && m.inFlight === 0) {
      // During initial warm-up, keep neutral adaptive cost so static/quality priority applies
      // and circuits can accumulate initial samples cleanly.
      return base + (this.monitor.getDefaultLatencyMs() / this.latencyScaleMs);
    }

    const latencyTerm = m.effectiveLatencyMs / this.latencyScaleMs;
    const healthyShare = Math.max(0.05, 1 - m.effectiveErrorRate);
    const errorMultiplier = 1 / (healthyShare * healthyShare);
    return base + latencyTerm * loadMultiplier * errorMultiplier;
  }

  /** Compute Power-of-Two-Choices (P2C) load-weighted latency & error cost (lower is better). */
  scoreP2C(candidate: RoutableCandidate): number {
    const m = this.monitor.getMetrics(candidate.providerId);
    const healthyShare = Math.max(0.05, 1 - m.effectiveErrorRate);
    const errorMultiplier = 1 / (healthyShare * healthyShare);
    return m.effectiveLatencyMs * (m.inFlight + 1) * errorMultiplier;
  }

  /**
   * Order candidate routes according to the selected strategy.
   * Preserves original candidate objects and never mutates the input array.
   */
  rank<T extends RoutableCandidate>(
    candidates: readonly T[],
    strategy: RoutingStrategy = 'adaptive',
    rng?: () => number,
  ): T[] {
    if (candidates.length <= 1 || strategy === 'static' || strategy === 'circuit-breaker') {
      return [...candidates];
    }

    if (strategy === 'p2c') {
      return this.rankP2C(candidates, rng ?? mulberry32(1));
    }

    return this.rankAdaptive(candidates);
  }

  private rankAdaptive<T extends RoutableCandidate>(candidates: readonly T[]): T[] {
    let hasAvailable = false;
    const decorated = candidates.map((candidate, originalIndex) => {
      const m = this.monitor.getMetrics(candidate.providerId);
      const readyForProbe = this.prioritizeRecoveryProbe && m.state === 'open' && !m.isCoolingDown && m.inFlight === 0;
      const unavailable = m.isCoolingDown || m.inFlight >= m.maxConcurrent;
      if (!unavailable) hasAvailable = true;
      const score = this.scoreCandidate(candidate);
      return { candidate, originalIndex, readyForProbe, unavailable, isCoolingDown: m.isCoolingDown, score };
    });

    if (hasAvailable) {
      for (const d of decorated) {
        if (d.isCoolingDown) this.monitor.recordCircuitSkip();
      }
    }

    decorated.sort((a, b) => {
      if (a.unavailable !== b.unavailable) return a.unavailable ? 1 : -1;
      if (a.readyForProbe !== b.readyForProbe) return a.readyForProbe ? -1 : 1;
      if (a.score !== b.score) return a.score - b.score;
      const ratingDiff = (b.candidate.rating ?? 0) - (a.candidate.rating ?? 0);
      if (ratingDiff !== 0) return ratingDiff;
      return a.originalIndex - b.originalIndex;
    });

    return decorated.map((d) => d.candidate);
  }

  private rankP2C<T extends RoutableCandidate>(candidates: readonly T[], rng: () => number): T[] {
    const available: { candidate: T; score: number; readyForProbe: boolean }[] = [];
    const unavailable: T[] = [];

    for (const candidate of candidates) {
      const m = this.monitor.getMetrics(candidate.providerId);
      if (m.isCoolingDown || m.inFlight >= m.maxConcurrent) {
        unavailable.push(candidate);
      } else {
        const readyForProbe = this.prioritizeRecoveryProbe && m.state === 'open' && !m.isCoolingDown && m.inFlight === 0;
        available.push({ candidate, score: this.scoreP2C(candidate), readyForProbe });
      }
    }

    if (available.length <= 2) {
      available.sort((a, b) => {
        if (a.readyForProbe !== b.readyForProbe) return a.readyForProbe ? -1 : 1;
        return a.score - b.score;
      });
      return [...available.map((x) => x.candidate), ...unavailable];
    }

    // If a provider is due for a half-open recovery probe, put it first so recovery isn't delayed.
    const probeIdx = available.findIndex((x) => x.readyForProbe);
    const probes: T[] = [];
    if (probeIdx !== -1) {
      probes.push(available[probeIdx].candidate);
      available.splice(probeIdx, 1);
    }

    if (available.length <= 2) {
      available.sort((a, b) => a.score - b.score);
      return [...probes, ...available.map((x) => x.candidate), ...unavailable];
    }

    // Pick 2 distinct candidates uniformly at random (seeded) and choose the better one.
    const idxA = Math.floor(rng() * available.length);
    let idxB = Math.floor(rng() * (available.length - 1));
    if (idxB >= idxA) idxB += 1;

    const a = available[idxA];
    const b = available[idxB];
    const [first, second] = a.score <= b.score ? [a, b] : [b, a];
    const rest = available
      .filter((_, idx) => idx !== idxA && idx !== idxB)
      .sort((x, y) => x.score - y.score)
      .map((x) => x.candidate);

    return [...probes, first.candidate, second.candidate, ...rest, ...unavailable];
  }
}

/** Security headers for GET /health to prevent caching or MIME sniffing of operational telemetry. */
export const HEALTH_RESPONSE_HEADERS: Record<string, string> = {
  'cache-control': 'no-store',
  'x-content-type-options': 'nosniff',
};

/** Sanitize a provider identifier for external telemetry (alphanumeric, '-', '_', '.'; max 64 chars). */
function sanitizeProviderId(id: string): string {
  return id.replace(/[^a-zA-Z0-9._-]/g, '_').slice(0, 64);
}

export interface SafeProviderHealthTelemetry {
  provider: string;
  state: ProviderHealthSnapshot['state'];
  consecutiveFailures: number;
  totalSuccesses: number;
  totalFailures: number;
  openedAtTick: number | null;
  currentCooldownTicks: number;
  currentCooldownMs: number;
  successRate: number;
  errorRate: number;
  ewmaLatencyMs: number | null;
  inFlight: number;
  maxConcurrent: number;
  retryTokens: number;
}

export interface SafeHealthResponse {
  ok: true;
  exhausted: string[];
  health: {
    tick: number;
    retryTokens: number;
    retriesSuppressed: number;
    circuitsSkipped: number;
    concurrencyRejected: number;
    providers: SafeProviderHealthTelemetry[];
  };
}

/**
 * Strict allowlist projection for GET /health.
 * Guarantees no URLs, credentials, env var names, request headers, or stack traces leak.
 */
export function formatHealthResponse(exhaustedIds: Iterable<string>, snapshot: HealthSnapshot): SafeHealthResponse {
  const exhausted = [...exhaustedIds].map(sanitizeProviderId).sort((a, b) => a.localeCompare(b, 'en'));
  const providers: SafeProviderHealthTelemetry[] = snapshot.providers.map((p) => ({
    provider: sanitizeProviderId(p.provider),
    state: p.state,
    consecutiveFailures: p.consecutiveFailures,
    totalSuccesses: p.totalSuccesses,
    totalFailures: p.totalFailures,
    openedAtTick: p.openedAtTick,
    currentCooldownTicks: p.currentCooldownTicks,
    currentCooldownMs: p.currentCooldownMs,
    successRate: p.successRate,
    errorRate: p.errorRate,
    ewmaLatencyMs: p.ewmaLatencyMs,
    inFlight: p.inFlight,
    maxConcurrent: p.maxConcurrent,
    retryTokens: p.retryTokens,
  }));

  return {
    ok: true,
    exhausted,
    health: {
      tick: snapshot.tick,
      retryTokens: snapshot.retryTokens,
      retriesSuppressed: snapshot.retriesSuppressed,
      circuitsSkipped: snapshot.circuitsSkipped,
      concurrencyRejected: snapshot.concurrencyRejected,
      providers,
    },
  };
}
