// Deterministic provider health monitor, circuit breaker, and retry budget.
//
// Uses logical request ticks (no wall-clock Date.now() or randomness) so that
// replay runs reproduce identical routing and circuit-breaker transitions.

export type CircuitState = 'closed' | 'open' | 'half-open';

export interface HealthConfig {
  /** Consecutive transient/5xx/network/malformed failures before opening circuit. */
  failureThreshold?: number;
  /** Logical ticks a circuit stays open before allowing a single half-open probe. */
  cooldownTicks?: number;
  /** Maximum cooldown ticks under repeated half-open probe failures (exponential backoff). */
  maxCooldownTicks?: number;
  /** Maximum upstream attempts allowed per single client request (1 = no retries). */
  maxAttemptsPerRequest?: number;
  /** Token-bucket capacity for global retry budget (prevents retry storms). */
  retryBucketCapacity?: number;
  /** Tokens replenished per completed client request (e.g. 0.25 => 25% retry ratio cap). */
  retryRefillPerRequest?: number;
}

export interface ProviderHealthSnapshot {
  provider: string;
  state: CircuitState;
  consecutiveFailures: number;
  totalSuccesses: number;
  totalFailures: number;
  openedAtTick: number | null;
  currentCooldownTicks: number;
  successRate: number;
}

interface ProviderRecord {
  state: CircuitState;
  consecutiveFailures: number;
  totalSuccesses: number;
  totalFailures: number;
  openedAtTick: number | null;
  currentCooldownTicks: number;
  probeInFlight: boolean;
}

export class ProviderHealthMonitor {
  private readonly failureThreshold: number;
  private readonly baseCooldownTicks: number;
  private readonly maxCooldownTicks: number;
  private readonly maxAttemptsPerRequest: number;
  private readonly retryBucketCapacity: number;
  private readonly retryRefillPerRequest: number;

  private readonly providers = new Map<string, ProviderRecord>();
  private tick = 0;
  private retryTokens: number;
  private retriesSuppressed = 0;
  private circuitsSkipped = 0;

  constructor(config: HealthConfig = {}) {
    const posInt = (v: number | undefined, fallback: number): number =>
      v !== undefined && Number.isFinite(v) ? Math.max(1, Math.floor(v)) : fallback;
    const nonNegNum = (v: number | undefined, fallback: number): number =>
      v !== undefined && Number.isFinite(v) ? Math.max(0, v) : fallback;
    this.failureThreshold = posInt(config.failureThreshold, 3);
    this.baseCooldownTicks = posInt(config.cooldownTicks, 5);
    this.maxCooldownTicks = Math.max(this.baseCooldownTicks, posInt(config.maxCooldownTicks, 40));
    this.maxAttemptsPerRequest = posInt(config.maxAttemptsPerRequest, 6);
    this.retryBucketCapacity = posInt(config.retryBucketCapacity, 20);
    this.retryRefillPerRequest = nonNegNum(config.retryRefillPerRequest, 0.5);
    this.retryTokens = this.retryBucketCapacity;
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
        currentCooldownTicks: this.baseCooldownTicks,
        probeInFlight: false,
      };
      this.providers.set(provider, rec);
    }
    return rec;
  }

  /** Advance logical clock by 1 request tick and replenish retry budget. */
  beginRequest(): number {
    this.tick += 1;
    this.retryTokens = Math.min(this.retryBucketCapacity, this.retryTokens + this.retryRefillPerRequest);
    return this.tick;
  }

  /** Returns whether a provider is currently allowed to receive a call. */
  canCall(provider: string): boolean {
    const rec = this.providers.get(provider);
    if (!rec || rec.state === 'closed') return true;
    if (rec.state === 'open') {
      if (rec.openedAtTick !== null && this.tick - rec.openedAtTick >= rec.currentCooldownTicks) {
        rec.state = 'half-open';
        rec.probeInFlight = true;
        return true;
      }
      this.circuitsSkipped += 1;
      return false;
    }
    // half-open: allow only one probe at a time
    if (!rec.probeInFlight) {
      rec.probeInFlight = true;
      return true;
    }
    this.circuitsSkipped += 1;
    return false;
  }

  /**
   * Consume retry budget for attemptIndex (0 = primary attempt, >= 1 = retry).
   * Primary attempt (attemptIndex === 0) is always allowed.
   */
  allowAttempt(attemptIndex: number): boolean {
    if (attemptIndex === 0) return true;
    if (attemptIndex >= this.maxAttemptsPerRequest) {
      this.retriesSuppressed += 1;
      return false;
    }
    if (this.retryTokens < 1) {
      this.retriesSuppressed += 1;
      return false;
    }
    this.retryTokens -= 1;
    return true;
  }

  /** Release an in-flight half-open probe when the call was aborted or returned a non-health 4xx. */
  releaseProbe(provider: string): void {
    const rec = this.providers.get(provider);
    if (rec && rec.state === 'half-open' && rec.probeInFlight) {
      rec.probeInFlight = false;
    }
  }

  recordSuccess(provider: string): void {
    const rec = this.getOrCreate(provider);
    rec.totalSuccesses += 1;
    rec.consecutiveFailures = 0;
    rec.state = 'closed';
    rec.openedAtTick = null;
    rec.currentCooldownTicks = this.baseCooldownTicks;
    rec.probeInFlight = false;
  }

  /** Record a transient/5xx/network/malformed failure. */
  recordFailure(provider: string): void {
    const rec = this.getOrCreate(provider);
    rec.totalFailures += 1;
    rec.consecutiveFailures += 1;
    if (rec.state === 'half-open') {
      // Probe failed: re-open with exponential backoff capped at maxCooldownTicks.
      rec.state = 'open';
      rec.openedAtTick = this.tick;
      rec.currentCooldownTicks = Math.min(this.maxCooldownTicks, rec.currentCooldownTicks * 2);
      rec.probeInFlight = false;
      return;
    }
    if (rec.consecutiveFailures >= this.failureThreshold) {
      rec.state = 'open';
      rec.openedAtTick = this.tick;
      rec.probeInFlight = false;
    }
  }

  getState(provider: string): CircuitState {
    return this.providers.get(provider)?.state ?? 'closed';
  }

  getSnapshot(): {
    tick: number;
    retryTokens: number;
    retriesSuppressed: number;
    circuitsSkipped: number;
    providers: ProviderHealthSnapshot[];
  } {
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
          currentCooldownTicks: rec.currentCooldownTicks,
          successRate: total > 0 ? Math.round((rec.totalSuccesses / total) * 1000) / 1000 : 1,
        };
      });
    return {
      tick: this.tick,
      retryTokens: Math.round(this.retryTokens * 1000) / 1000,
      retriesSuppressed: this.retriesSuppressed,
      circuitsSkipped: this.circuitsSkipped,
      providers,
    };
  }
}
