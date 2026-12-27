// Per-provider Circuit Breaker + Retry-After / 429 cooldown state machine.
// Zero external dependencies; deterministic via an injectable clock.

export type CircuitState = 'CLOSED' | 'OPEN' | 'HALF_OPEN';

export interface CircuitBreakerOptions {
  /** Consecutive non-429 failures required to trip CLOSED -> OPEN. Default: 3. */
  failureThreshold?: number;
  /** Default cooldown duration in ms when OPEN without Retry-After. Default: 30_000. */
  cooldownMs?: number;
  /** Upper bound in ms for Retry-After header durations. Default: 300_000. */
  maxCooldownMs?: number;
  /** Max concurrent probe requests allowed while HALF_OPEN. Default: 1. */
  halfOpenMaxProbes?: number;
  /** Injectable monotonic/epoch clock in milliseconds. Default: Date.now. */
  now?: () => number;
}

export interface FailureContext {
  status?: number;
  retryAfterHeader?: string | null;
  reason?: string;
}

export interface CircuitSnapshot {
  state: CircuitState;
  consecutiveFailures: number;
  openedUntilMs: number;
  cooldownRemainingMs: number;
  lastReason: string | null;
}

interface ProviderCircuit {
  state: CircuitState;
  consecutiveFailures: number;
  openedUntilMs: number;
  halfOpenInFlight: number;
  lastReason: string | null;
}

const DEFAULT_FAILURE_THRESHOLD = 3;
const DEFAULT_COOLDOWN_MS = 30_000;
const DEFAULT_MAX_COOLDOWN_MS = 300_000;
const DEFAULT_HALF_OPEN_MAX_PROBES = 1;

/**
 * Parse an HTTP Retry-After header (RFC 9110 delta-seconds or HTTP-date) into milliseconds.
 * Returns null if the header is missing or malformed; clamps to [0, maxCooldownMs].
 */
export function parseRetryAfterMs(
  headerValue: string | null | undefined,
  nowMs: number,
  maxCooldownMs = DEFAULT_MAX_COOLDOWN_MS,
): number | null {
  if (typeof headerValue !== 'string') return null;
  const trimmed = headerValue.trim();
  if (trimmed === '') return null;

  // Delta-seconds (non-negative finite number, e.g. "60" or "1.5")
  if (/^\d+(?:\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (!Number.isFinite(seconds) || seconds < 0) return null;
    return Math.min(Math.ceil(seconds * 1000), maxCooldownMs);
  }

  // Reject signed numbers (e.g. "-5") before Date.parse, which in V8 can parse numeric strings as dates.
  if (/^[+-]?\d+(?:\.\d+)?$/.test(trimmed)) return null;

  // HTTP-date (RFC 9110 IMF-fixdate / obsolete formats always include weekday/month letters)
  if (!/[a-zA-Z]/.test(trimmed)) return null;
  const parsed = Date.parse(trimmed);
  if (!Number.isFinite(parsed)) return null;
  const delta = Math.max(0, parsed - nowMs);
  return Math.min(delta, maxCooldownMs);
}

/** Redact any known secret values from diagnostic strings before logging or returning. */
export function redactSecrets(text: string, secrets: Iterable<string>): string {
  let out = text;
  for (const secret of secrets) {
    if (secret && secret.length >= 4 && out.includes(secret)) {
      out = out.split(secret).join('[REDACTED]');
    }
  }
  return out;
}

export class CircuitBreaker {
  private readonly failureThreshold: number;
  private readonly cooldownMs: number;
  private readonly maxCooldownMs: number;
  private readonly halfOpenMaxProbes: number;
  private readonly now: () => number;
  private readonly circuits = new Map<string, ProviderCircuit>();

  constructor(options: CircuitBreakerOptions = {}) {
    this.failureThreshold = Math.max(1, Math.floor(options.failureThreshold ?? DEFAULT_FAILURE_THRESHOLD));
    this.cooldownMs = Math.max(0, Math.floor(options.cooldownMs ?? DEFAULT_COOLDOWN_MS));
    this.maxCooldownMs = Math.max(this.cooldownMs, Math.floor(options.maxCooldownMs ?? DEFAULT_MAX_COOLDOWN_MS));
    this.halfOpenMaxProbes = Math.max(1, Math.floor(options.halfOpenMaxProbes ?? DEFAULT_HALF_OPEN_MAX_PROBES));
    this.now = options.now ?? Date.now;
  }

  private getOrCreate(providerId: string): ProviderCircuit {
    let entry = this.circuits.get(providerId);
    if (!entry) {
      entry = { state: 'CLOSED', consecutiveFailures: 0, openedUntilMs: 0, halfOpenInFlight: 0, lastReason: null };
      this.circuits.set(providerId, entry);
    }
    return entry;
  }

  private refreshState(entry: ProviderCircuit, nowMs: number): void {
    if (entry.state === 'OPEN' && nowMs >= entry.openedUntilMs) {
      entry.state = 'HALF_OPEN';
      entry.halfOpenInFlight = 0;
    }
  }

  getState(providerId: string): CircuitState {
    const entry = this.circuits.get(providerId);
    if (!entry) return 'CLOSED';
    this.refreshState(entry, this.now());
    return entry.state;
  }

  canAttempt(providerId: string): boolean {
    const entry = this.circuits.get(providerId);
    if (!entry) return true;
    this.refreshState(entry, this.now());
    if (entry.state === 'CLOSED') return true;
    if (entry.state === 'HALF_OPEN') return entry.halfOpenInFlight < this.halfOpenMaxProbes;
    return false;
  }

  beginAttempt(providerId: string): boolean {
    const entry = this.getOrCreate(providerId);
    this.refreshState(entry, this.now());
    if (entry.state === 'OPEN') return false;
    if (entry.state === 'HALF_OPEN') {
      if (entry.halfOpenInFlight >= this.halfOpenMaxProbes) return false;
      entry.halfOpenInFlight += 1;
    }
    return true;
  }

  recordSuccess(providerId: string): void {
    const entry = this.getOrCreate(providerId);
    entry.state = 'CLOSED';
    entry.consecutiveFailures = 0;
    entry.openedUntilMs = 0;
    entry.halfOpenInFlight = 0;
    entry.lastReason = null;
  }

  recordFailure(providerId: string, context: FailureContext = {}): void {
    const entry = this.getOrCreate(providerId);
    const nowMs = this.now();
    this.refreshState(entry, nowMs);

    const parsedRetryAfter = parseRetryAfterMs(context.retryAfterHeader, nowMs, this.maxCooldownMs);
    const effectiveCooldown = parsedRetryAfter !== null ? parsedRetryAfter : this.cooldownMs;
    const isRateLimit = context.status === 429 || parsedRetryAfter !== null;

    entry.consecutiveFailures += 1;
    entry.lastReason = context.reason ?? (context.status !== undefined ? `http_${context.status}` : 'failure');

    if (entry.state === 'HALF_OPEN' || isRateLimit || entry.consecutiveFailures >= this.failureThreshold) {
      entry.state = 'OPEN';
      entry.openedUntilMs = nowMs + effectiveCooldown;
      entry.halfOpenInFlight = 0;
    }
  }

  snapshot(providerId: string): CircuitSnapshot {
    const nowMs = this.now();
    const entry = this.circuits.get(providerId);
    if (!entry) {
      return { state: 'CLOSED', consecutiveFailures: 0, openedUntilMs: 0, cooldownRemainingMs: 0, lastReason: null };
    }
    this.refreshState(entry, nowMs);
    return {
      state: entry.state,
      consecutiveFailures: entry.consecutiveFailures,
      openedUntilMs: entry.openedUntilMs,
      cooldownRemainingMs: entry.state === 'OPEN' ? Math.max(0, entry.openedUntilMs - nowMs) : 0,
      lastReason: entry.lastReason,
    };
  }

  reset(providerId?: string): void {
    if (providerId === undefined) this.circuits.clear();
    else this.circuits.delete(providerId);
  }
}
