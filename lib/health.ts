// Deterministic provider health monitor, hybrid circuit breaker, EWMA telemetry,
// per-provider concurrency limiting, and isolated retry budgets.
//
// Supports an injectable deterministic clock `now: () => number` alongside logical
// request ticks so that replay runs & simulations are 100% deterministic AND idle
// providers recover automatically after wall-clock cooldown elapses.

export type CircuitState = 'closed' | 'open' | 'half-open';

export interface HealthConfig {
  /** Consecutive transient/5xx/network/malformed failures before opening circuit. */
  failureThreshold?: number;
  /** Logical ticks a circuit stays open before allowing a single half-open probe. */
  cooldownTicks?: number;
  /** Maximum cooldown ticks under repeated half-open probe failures (exponential backoff). */
  maxCooldownTicks?: number;
  /** Wall-clock milliseconds a circuit stays open before allowing a half-open probe (enables idle recovery). */
  cooldownMs?: number;
  /** Maximum wall-clock cooldown ms under repeated half-open probe failures. */
  maxCooldownMs?: number;
  /** Maximum upstream attempts allowed per single client request (1 = no retries). */
  maxAttemptsPerRequest?: number;
  /** Token-bucket capacity for global retry budget (prevents retry storms). */
  retryBucketCapacity?: number;
  /** Global retry tokens replenished per incoming client request. */
  retryRefillPerRequest?: number;
  /** Token-bucket capacity for per-provider isolated retry budget. */
  providerRetryBucketCapacity?: number;
  /** Per-provider retry tokens replenished per incoming client request. */
  providerRetryRefillPerRequest?: number;
  /** Maximum concurrent in-flight requests allowed per provider (backpressure). */
  maxConcurrentPerProvider?: number;
  /** EWMA smoothing factor for latency in (0, 1]. Higher reacts faster to spikes. */
  ewmaAlpha?: number;
  /** EWMA smoothing factor for error rate in (0, 1]. */
  errorEwmaAlpha?: number;
  /** Prior latency (ms) used before a provider has any latency samples. */
  defaultLatencyMs?: number;
  /** Half-life (ms) for decaying stale latency/error observations when a provider is idle. */
  staleDecayHalfLifeMs?: number;
  /** Injectable deterministic clock returning epoch/monotonic milliseconds. */
  now?: () => number;
}

export interface ProviderHealthSnapshot {
  provider: string;
  state: CircuitState;
  consecutiveFailures: number;
  totalSuccesses: number;
  totalFailures: number;
  openedAtTick: number | null;
  openedAtMs: number | null;
  currentCooldownTicks: number;
  currentCooldownMs: number;
  successRate: number;
  errorRate: number;
  ewmaLatencyMs: number | null;
  inFlight: number;
  maxConcurrent: number;
  retryTokens: number;
}

export interface HealthSnapshot {
  tick: number;
  retryTokens: number;
  retriesSuppressed: number;
  circuitsSkipped: number;
  concurrencyRejected: number;
  providers: ProviderHealthSnapshot[];
}

export interface ProviderLease {
  readonly provider: string;
  readonly startedAtMs: number;
  readonly isProbe: boolean;
  /** Record successful completion and release in-flight + probe locks. Idempotent. */
  completeSuccess(latencyMs?: number): void;
  /** Record failure completion and release in-flight + probe locks. Idempotent. */
  completeFailure(latencyMs?: number): void;
  /** Release in-flight + probe locks without recording success/failure (e.g. client abort or 4xx). Idempotent. */
  release(): void;
}

interface ProviderRecord {
  state: CircuitState;
  consecutiveFailures: number;
  totalSuccesses: number;
  totalFailures: number;
  openedAtTick: number | null;
  openedAtMs: number | null;
  currentCooldownTicks: number;
  currentCooldownMs: number;
  probeInFlight: boolean;
  inFlight: number;
  ewmaLatencyMs: number | null;
  ewmaErrorRate: number;
  lastUpdatedMs: number | null;
  retryTokens: number;
}

function posInt(v: number | undefined, fallback: number): number {
  return v !== undefined && Number.isFinite(v) ? Math.max(1, Math.floor(v)) : fallback;
}

function nonNegNum(v: number | undefined, fallback: number): number {
  return v !== undefined && Number.isFinite(v) ? Math.max(0, v) : fallback;
}

function unitInterval(v: number | undefined, fallback: number): number {
  return v !== undefined && Number.isFinite(v) && v > 0 && v <= 1 ? v : fallback;
}

function posNumOrInf(v: number | undefined, fallback: number): number {
  if (v === undefined) return fallback;
  if (v === Number.POSITIVE_INFINITY) return Number.POSITIVE_INFINITY;
  return Number.isFinite(v) && v > 0 ? v : fallback;
}

function round3(n: number): number {
  return Math.round(n * 1000) / 1000;
}

export class ProviderHealthMonitor {
  private readonly failureThreshold: number;
  private readonly baseCooldownTicks: number;
  private readonly maxCooldownTicks: number;
  private readonly baseCooldownMs: number;
  private readonly maxCooldownMs: number;
  private readonly maxAttemptsPerRequest: number;
  private readonly retryBucketCapacity: number;
  private readonly retryRefillPerRequest: number;
  private readonly providerRetryBucketCapacity: number;
  private readonly providerRetryRefillPerRequest: number;
  private readonly maxConcurrentPerProvider: number;
  private readonly ewmaAlpha: number;
  private readonly errorEwmaAlpha: number;
  private readonly defaultLatencyMs: number;
  private readonly staleDecayHalfLifeMs: number;
  private readonly nowFn: () => number;

  private readonly providers = new Map<string, ProviderRecord>();
  private tick = 0;
  private retryTokens: number;
  private retriesSuppressed = 0;
  private circuitsSkipped = 0;
  private concurrencyRejected = 0;

  constructor(config: HealthConfig = {}) {
    this.failureThreshold = posInt(config.failureThreshold, 3);
    this.baseCooldownTicks = posInt(config.cooldownTicks, 5);
    this.maxCooldownTicks = Math.max(this.baseCooldownTicks, posInt(config.maxCooldownTicks, 40));
    this.baseCooldownMs = posNumOrInf(config.cooldownMs, 30_000);
    this.maxCooldownMs = Math.max(this.baseCooldownMs, posNumOrInf(config.maxCooldownMs, 300_000));
    this.maxAttemptsPerRequest = posInt(config.maxAttemptsPerRequest, 6);
    this.retryBucketCapacity = posInt(config.retryBucketCapacity, 20);
    this.retryRefillPerRequest = nonNegNum(config.retryRefillPerRequest, 0.5);
    this.providerRetryBucketCapacity = posInt(config.providerRetryBucketCapacity, 10);
    this.providerRetryRefillPerRequest = nonNegNum(config.providerRetryRefillPerRequest, 0.5);
    this.maxConcurrentPerProvider = posInt(config.maxConcurrentPerProvider, 8);
    this.ewmaAlpha = unitInterval(config.ewmaAlpha, 0.3);
    this.errorEwmaAlpha = unitInterval(config.errorEwmaAlpha, 0.25);
    this.defaultLatencyMs = posInt(config.defaultLatencyMs, 150);
    this.staleDecayHalfLifeMs = posNumOrInf(config.staleDecayHalfLifeMs, 15_000);
    this.nowFn = typeof config.now === 'function' ? config.now : () => Date.now();
    this.retryTokens = this.retryBucketCapacity;
  }

  now(): number {
    return this.nowFn();
  }

  getMaxConcurrent(): number {
    return this.maxConcurrentPerProvider;
  }

  getDefaultLatencyMs(): number {
    return this.defaultLatencyMs;
  }

  private getOrCreate(provider: string): ProviderRecord {
    let rec = this.providers.get(provider);
    if (!rec) {
      rec = {
        state: 'closed',
        consecutiveFailures: 0,
        totalSuccesses: 0,
        totalFailures: 0,
        openedAtTick: null,
        openedAtMs: null,
        currentCooldownTicks: this.baseCooldownTicks,
        currentCooldownMs: this.baseCooldownMs,
        probeInFlight: false,
        inFlight: 0,
        ewmaLatencyMs: null,
        ewmaErrorRate: 0,
        lastUpdatedMs: null,
        retryTokens: this.providerRetryBucketCapacity,
      };
      this.providers.set(provider, rec);
    }
    return rec;
  }

  /** Advance logical clock by 1 request tick and replenish global & per-provider retry budgets. */
  beginRequest(): number {
    this.tick += 1;
    this.retryTokens = Math.min(this.retryBucketCapacity, this.retryTokens + this.retryRefillPerRequest);
    for (const rec of this.providers.values()) {
      rec.retryTokens = Math.min(
        this.providerRetryBucketCapacity,
        rec.retryTokens + this.providerRetryRefillPerRequest,
      );
    }
    return this.tick;
  }

  private isCooldownElapsed(rec: ProviderRecord, nowMs: number): boolean {
    const tickElapsed = rec.openedAtTick !== null && this.tick - rec.openedAtTick >= rec.currentCooldownTicks;
    const wallElapsed = rec.openedAtMs !== null && nowMs - rec.openedAtMs >= rec.currentCooldownMs;
    return tickElapsed || wallElapsed;
  }

  /** Pure read-only check whether a provider can currently accept a call (does not mutate state). */
  isAvailable(provider: string): boolean {
    const rec = this.providers.get(provider);
    if (!rec) return true;
    if (rec.inFlight >= this.maxConcurrentPerProvider) return false;
    if (rec.state === 'closed') return true;
    if (rec.state === 'open') return this.isCooldownElapsed(rec, this.nowFn());
    return !rec.probeInFlight;
  }

  /**
   * Atomically check circuit state and concurrency limit, acquiring an in-flight lease.
   * Always pair with `try { ... } finally { lease.release(); }` so aborts/errors/stream
   * cancellations can never leak in-flight counts or deadlock half-open probes.
   */
  tryAcquire(provider: string): ProviderLease | null {
    const rec = this.getOrCreate(provider);
    const nowMs = this.nowFn();
    let isProbe = false;

    if (rec.state === 'open') {
      if (!this.isCooldownElapsed(rec, nowMs)) {
        this.circuitsSkipped += 1;
        return null;
      }
      if (rec.inFlight >= this.maxConcurrentPerProvider) {
        this.concurrencyRejected += 1;
        return null;
      }
      rec.state = 'half-open';
      rec.probeInFlight = true;
      isProbe = true;
    } else if (rec.state === 'half-open') {
      if (rec.probeInFlight) {
        this.circuitsSkipped += 1;
        return null;
      }
      if (rec.inFlight >= this.maxConcurrentPerProvider) {
        this.concurrencyRejected += 1;
        return null;
      }
      rec.probeInFlight = true;
      isProbe = true;
    } else if (rec.inFlight >= this.maxConcurrentPerProvider) {
      this.concurrencyRejected += 1;
      return null;
    }

    rec.inFlight += 1;
    let settled = false;
    const startedAtMs = nowMs;

    const releaseCounters = () => {
      if (rec.inFlight > 0) rec.inFlight -= 1;
      if (isProbe && rec.state === 'half-open' && rec.probeInFlight) {
        rec.probeInFlight = false;
      }
    };

    return {
      provider,
      startedAtMs,
      isProbe,
      completeSuccess: (latencyMs?: number) => {
        if (settled) return;
        settled = true;
        if (rec.inFlight > 0) rec.inFlight -= 1;
        const observedLatency = latencyMs !== undefined ? latencyMs : Math.max(0, this.nowFn() - startedAtMs);
        this.recordSuccess(provider, observedLatency);
      },
      completeFailure: (latencyMs?: number) => {
        if (settled) return;
        settled = true;
        if (rec.inFlight > 0) rec.inFlight -= 1;
        const observedLatency = latencyMs !== undefined ? latencyMs : Math.max(0, this.nowFn() - startedAtMs);
        this.recordFailure(provider, observedLatency);
      },
      release: () => {
        if (settled) return;
        settled = true;
        releaseCounters();
      },
    };
  }

  /**
   * Legacy compatibility check: transitions open -> half-open when cooldown elapses
   * and reserves the half-open probe slot (without incrementing inFlight).
   */
  canCall(provider: string): boolean {
    const rec = this.providers.get(provider);
    if (!rec) return true;
    if (rec.inFlight >= this.maxConcurrentPerProvider) {
      this.concurrencyRejected += 1;
      return false;
    }
    if (rec.state === 'closed') return true;
    if (rec.state === 'open') {
      if (this.isCooldownElapsed(rec, this.nowFn())) {
        rec.state = 'half-open';
        rec.probeInFlight = true;
        return true;
      }
      this.circuitsSkipped += 1;
      return false;
    }
    if (!rec.probeInFlight) {
      rec.probeInFlight = true;
      return true;
    }
    this.circuitsSkipped += 1;
    return false;
  }

  /** Return true when attemptIndex has reached the per-request attempt cap. */
  hasReachedAttemptCap(attemptIndex: number): boolean {
    return attemptIndex >= this.maxAttemptsPerRequest;
  }

  /**
   * Consume retry budget for attemptIndex (0 = primary attempt, >= 1 = retry).
   * When `provider` is given, enforces per-provider isolated retry budget so one
   * failing provider cannot starve retries for healthy providers.
   */
  allowAttempt(attemptIndex: number, provider?: string): boolean {
    if (attemptIndex === 0) return true;
    if (attemptIndex >= this.maxAttemptsPerRequest) {
      this.retriesSuppressed += 1;
      return false;
    }
    if (provider !== undefined) {
      const rec = this.getOrCreate(provider);
      if (rec.retryTokens < 1) {
        this.retriesSuppressed += 1;
        return false;
      }
      rec.retryTokens -= 1;
      this.retryTokens = Math.max(0, this.retryTokens - 1);
      return true;
    }
    if (this.retryTokens < 1) {
      this.retriesSuppressed += 1;
      return false;
    }
    this.retryTokens -= 1;
    return true;
  }

  /** Record that the router proactively skipped a provider whose circuit is open and cooling down. */
  recordCircuitSkip(): void {
    this.circuitsSkipped += 1;
  }

  /** Release an in-flight half-open probe when the call was aborted or returned a non-health 4xx. */
  releaseProbe(provider: string): void {
    const rec = this.providers.get(provider);
    if (rec && rec.state === 'half-open' && rec.probeInFlight) {
      rec.probeInFlight = false;
    }
  }

  private updateLatency(rec: ProviderRecord, latencyMs: number | undefined, nowMs: number): void {
    if (latencyMs === undefined || !Number.isFinite(latencyMs) || latencyMs < 0) return;
    if (rec.ewmaLatencyMs === null) {
      rec.ewmaLatencyMs = latencyMs;
    } else {
      rec.ewmaLatencyMs = this.ewmaAlpha * latencyMs + (1 - this.ewmaAlpha) * rec.ewmaLatencyMs;
    }
    rec.lastUpdatedMs = nowMs;
  }

  recordSuccess(provider: string, latencyMs?: number): void {
    const rec = this.getOrCreate(provider);
    const nowMs = this.nowFn();
    rec.totalSuccesses += 1;
    rec.consecutiveFailures = 0;
    rec.state = 'closed';
    rec.openedAtTick = null;
    rec.openedAtMs = null;
    rec.currentCooldownTicks = this.baseCooldownTicks;
    rec.currentCooldownMs = this.baseCooldownMs;
    rec.probeInFlight = false;
    rec.ewmaErrorRate = (1 - this.errorEwmaAlpha) * rec.ewmaErrorRate;
    this.updateLatency(rec, latencyMs, nowMs);
    rec.lastUpdatedMs = nowMs;
  }

  /** Record a transient/5xx/network/malformed failure. */
  recordFailure(provider: string, latencyMs?: number): void {
    const rec = this.getOrCreate(provider);
    const nowMs = this.nowFn();
    rec.totalFailures += 1;
    rec.consecutiveFailures += 1;
    rec.ewmaErrorRate = this.errorEwmaAlpha + (1 - this.errorEwmaAlpha) * rec.ewmaErrorRate;
    this.updateLatency(rec, latencyMs, nowMs);
    rec.lastUpdatedMs = nowMs;

    if (rec.state === 'half-open') {
      // Probe failed: re-open with exponential backoff capped at maxCooldownTicks / maxCooldownMs.
      rec.state = 'open';
      rec.openedAtTick = this.tick;
      rec.openedAtMs = nowMs;
      rec.currentCooldownTicks = Math.min(this.maxCooldownTicks, rec.currentCooldownTicks * 2);
      rec.currentCooldownMs = Math.min(this.maxCooldownMs, rec.currentCooldownMs * 2);
      rec.probeInFlight = false;
      return;
    }

    if (rec.state === 'open') {
      // Already open (late concurrent failure from an in-flight call): do not push out openedAtTick/Ms.
      rec.probeInFlight = false;
      return;
    }

    if (rec.consecutiveFailures >= this.failureThreshold) {
      rec.state = 'open';
      rec.openedAtTick = this.tick;
      rec.openedAtMs = nowMs;
      rec.probeInFlight = false;
    }
  }

  getState(provider: string): CircuitState {
    return this.providers.get(provider)?.state ?? 'closed';
  }

  /** Returns decayed EWMA latency, EWMA error rate, sample count, and in-flight load for routing decisions. */
  getMetrics(provider: string): {
    state: CircuitState;
    effectiveLatencyMs: number;
    effectiveErrorRate: number;
    inFlight: number;
    maxConcurrent: number;
    samples: number;
    isCoolingDown: boolean;
    retryTokens: number;
  } {
    const rec = this.providers.get(provider);
    if (!rec) {
      return {
        state: 'closed',
        effectiveLatencyMs: this.defaultLatencyMs,
        effectiveErrorRate: 0,
        inFlight: 0,
        maxConcurrent: this.maxConcurrentPerProvider,
        samples: 0,
        isCoolingDown: false,
        retryTokens: this.providerRetryBucketCapacity,
      };
    }
    const nowMs = this.nowFn();
    let decay = 1;
    if (rec.lastUpdatedMs !== null && Number.isFinite(this.staleDecayHalfLifeMs) && this.staleDecayHalfLifeMs > 0) {
      const ageMs = Math.max(0, nowMs - rec.lastUpdatedMs);
      if (ageMs > 0) {
        decay = Math.pow(0.5, ageMs / this.staleDecayHalfLifeMs);
      }
    }
    let decayTargetLatency = this.defaultLatencyMs;
    for (const other of this.providers.values()) {
      if (other.state === 'closed' && other.ewmaLatencyMs !== null && other.ewmaLatencyMs < decayTargetLatency) {
        decayTargetLatency = other.ewmaLatencyMs;
      }
    }
    const rawLatency = rec.ewmaLatencyMs ?? this.defaultLatencyMs;
    const effectiveLatencyMs = decayTargetLatency * 0.95 + (rawLatency - decayTargetLatency * 0.95) * decay;
    const effectiveErrorRate = rec.ewmaErrorRate * decay;
    const isCoolingDown = rec.state === 'open' && !this.isCooldownElapsed(rec, nowMs);

    return {
      state: rec.state,
      effectiveLatencyMs,
      effectiveErrorRate,
      inFlight: rec.inFlight,
      maxConcurrent: this.maxConcurrentPerProvider,
      samples: rec.totalSuccesses + rec.totalFailures,
      isCoolingDown,
      retryTokens: rec.retryTokens,
    };
  }

  getSnapshot(): HealthSnapshot {
    const providers: ProviderHealthSnapshot[] = [...this.providers.entries()]
      .sort(([a], [b]) => a.localeCompare(b, 'en'))
      .map(([provider, rec]) => {
        const total = rec.totalSuccesses + rec.totalFailures;
        return {
          provider,
          state: rec.state,
          consecutiveFailures: rec.consecutiveFailures,
          totalSuccesses: rec.totalSuccesses,
          totalFailures: rec.totalFailures,
          openedAtTick: rec.openedAtTick,
          openedAtMs: rec.openedAtMs,
          currentCooldownTicks: rec.currentCooldownTicks,
          currentCooldownMs: Number.isFinite(rec.currentCooldownMs) ? rec.currentCooldownMs : -1,
          successRate: total > 0 ? round3(rec.totalSuccesses / total) : 1,
          errorRate: round3(rec.ewmaErrorRate),
          ewmaLatencyMs: rec.ewmaLatencyMs !== null ? round3(rec.ewmaLatencyMs) : null,
          inFlight: rec.inFlight,
          maxConcurrent: this.maxConcurrentPerProvider,
          retryTokens: round3(rec.retryTokens),
        };
      });
    return {
      tick: this.tick,
      retryTokens: round3(this.retryTokens),
      retriesSuppressed: this.retriesSuppressed,
      circuitsSkipped: this.circuitsSkipped,
      concurrencyRejected: this.concurrencyRejected,
      providers,
    };
  }
}
