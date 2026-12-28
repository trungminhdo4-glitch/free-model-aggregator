import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import { CircuitBreaker, parseRetryAfterMs, redactSecrets } from '../lib/circuit-breaker.ts';

describe('parseRetryAfterMs', () => {
  const baseNow = Date.UTC(2026, 11, 27, 12, 0, 0);

  it('parses integer and fractional delta-seconds', () => {
    assert.equal(parseRetryAfterMs('60', baseNow), 60_000);
    assert.equal(parseRetryAfterMs('0', baseNow), 0);
    assert.equal(parseRetryAfterMs('1.25', baseNow), 1250);
    assert.equal(parseRetryAfterMs('  12  ', baseNow), 12_000);
  });

  it('parses RFC 9110 HTTP-date values relative to now', () => {
    const future = new Date(baseNow + 45_000).toUTCString();
    assert.equal(parseRetryAfterMs(future, baseNow), 45_000);

    const past = new Date(baseNow - 10_000).toUTCString();
    assert.equal(parseRetryAfterMs(past, baseNow), 0);
  });

  it('clamps adversarial Retry-After values to maxCooldownMs', () => {
    assert.equal(parseRetryAfterMs('999999', baseNow, 60_000), 60_000);
    const farFuture = new Date(baseNow + 86_400_000).toUTCString();
    assert.equal(parseRetryAfterMs(farFuture, baseNow, 30_000), 30_000);
  });

  it('returns null for missing, negative, or malformed headers', () => {
    assert.equal(parseRetryAfterMs(null, baseNow), null);
    assert.equal(parseRetryAfterMs(undefined, baseNow), null);
    assert.equal(parseRetryAfterMs('', baseNow), null);
    assert.equal(parseRetryAfterMs('-5', baseNow), null);
    assert.equal(parseRetryAfterMs('not-a-date', baseNow), null);
  });
});

describe('CircuitBreaker state machine', () => {
  it('transitions CLOSED -> OPEN -> HALF_OPEN -> CLOSED with injectable clock', () => {
    let nowMs = 1_000_000;
    const cb = new CircuitBreaker({
      failureThreshold: 3,
      cooldownMs: 10_000,
      now: () => nowMs,
    });

    assert.equal(cb.getState('groq'), 'CLOSED');
    assert.equal(cb.canAttempt('groq'), true);

    // 2 consecutive 500s keep circuit CLOSED
    cb.recordFailure('groq', { status: 500 });
    cb.recordFailure('groq', { status: 502 });
    assert.equal(cb.getState('groq'), 'CLOSED');
    assert.equal(cb.canAttempt('groq'), true);

    // 3rd consecutive failure trips CLOSED -> OPEN
    cb.recordFailure('groq', { status: 503 });
    assert.equal(cb.getState('groq'), 'OPEN');
    assert.equal(cb.canAttempt('groq'), false);
    assert.equal(cb.beginAttempt('groq'), false);
    assert.equal(cb.snapshot('groq').cooldownRemainingMs, 10_000);

    // Still OPEN 1ms before cooldown expiry
    nowMs += 9_999;
    assert.equal(cb.getState('groq'), 'OPEN');
    assert.equal(cb.canAttempt('groq'), false);

    // At cooldown expiry -> HALF_OPEN, allows single probe
    nowMs += 1;
    assert.equal(cb.getState('groq'), 'HALF_OPEN');
    assert.equal(cb.canAttempt('groq'), true);
    assert.equal(cb.beginAttempt('groq'), true);
    // Second concurrent probe blocked while first is in flight
    assert.equal(cb.canAttempt('groq'), false);
    assert.equal(cb.beginAttempt('groq'), false);

    // Probe succeeds -> HALF_OPEN -> CLOSED
    cb.recordSuccess('groq');
    assert.equal(cb.getState('groq'), 'CLOSED');
    assert.equal(cb.snapshot('groq').consecutiveFailures, 0);
    assert.equal(cb.canAttempt('groq'), true);
  });

  it('re-opens immediately if a HALF_OPEN probe fails', () => {
    let nowMs = 5_000;
    const cb = new CircuitBreaker({ failureThreshold: 2, cooldownMs: 4_000, now: () => nowMs });

    cb.recordFailure('cerebras', { status: 500 });
    cb.recordFailure('cerebras', { status: 500 });
    assert.equal(cb.getState('cerebras'), 'OPEN');

    nowMs += 4_000;
    assert.equal(cb.getState('cerebras'), 'HALF_OPEN');
    assert.equal(cb.beginAttempt('cerebras'), true);

    // Probe fails -> immediately OPEN again for another cooldown window
    cb.recordFailure('cerebras', { status: 503 });
    assert.equal(cb.getState('cerebras'), 'OPEN');
    assert.equal(cb.canAttempt('cerebras'), false);
    assert.equal(cb.snapshot('cerebras').cooldownRemainingMs, 4_000);
  });

  it('immediately opens on HTTP 429 and respects Retry-After seconds and HTTP-date', () => {
    let nowMs = Date.UTC(2026, 11, 27, 15, 0, 0);
    const cb = new CircuitBreaker({ failureThreshold: 3, cooldownMs: 30_000, now: () => nowMs });

    // Single 429 with Retry-After seconds opens immediately
    cb.recordFailure('gemini', { status: 429, retryAfterHeader: '15' });
    assert.equal(cb.getState('gemini'), 'OPEN');
    assert.equal(cb.snapshot('gemini').cooldownRemainingMs, 15_000);
    assert.equal(cb.canAttempt('gemini'), false);

    nowMs += 15_000;
    assert.equal(cb.getState('gemini'), 'HALF_OPEN');

    // 429 with HTTP-date Retry-After
    const retryDate = new Date(nowMs + 25_000).toUTCString();
    cb.recordFailure('gemini', { status: 429, retryAfterHeader: retryDate });
    assert.equal(cb.getState('gemini'), 'OPEN');
    assert.equal(cb.snapshot('gemini').cooldownRemainingMs, 25_000);
  });

  it('isolates state per provider and resets consecutive failures on success', () => {
    let nowMs = 1_000;
    const cb = new CircuitBreaker({ failureThreshold: 2, cooldownMs: 5_000, now: () => nowMs });

    cb.recordFailure('p1', { status: 500 });
    cb.recordSuccess('p1');
    cb.recordFailure('p1', { status: 500 });
    assert.equal(cb.getState('p1'), 'CLOSED');

    cb.recordFailure('p1', { status: 429, retryAfterHeader: '10' });
    assert.equal(cb.getState('p1'), 'OPEN');
    assert.equal(cb.getState('p2'), 'CLOSED');
    assert.equal(cb.canAttempt('p2'), true);
  });
});

describe('redactSecrets', () => {
  it('masks provider keys without touching short tokens', () => {
    const out = redactSecrets('Failed with Bearer sk-secret-12345 and key sk-other-9999', [
      'sk-secret-12345',
      'sk-other-9999',
      'ab',
    ]);
    assert.equal(out, 'Failed with Bearer [REDACTED] and key [REDACTED]');
    assert.ok(!out.includes('sk-secret-12345'));
    assert.ok(!out.includes('sk-other-9999'));
  });
});
