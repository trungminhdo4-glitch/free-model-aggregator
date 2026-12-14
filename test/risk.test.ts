import assert from 'node:assert/strict';
import { test } from 'node:test';

// lib/risk.ts keeps the trial's outcomes in module state, so each test loads a fresh copy.
let copy = 0;
const fresh = async () => import(`../lib/risk.ts?copy=${copy++}`) as Promise<typeof import('../lib/risk.ts')>;

const KNOWN = ['groq', 'cerebras', 'gemini', 'zai', 'openrouter', 'sambanova', 'pollinations', 'cloudflare', 'ovh', 'kilol'];
const MAX_BUDGET: Record<string, number> = {
  groq: 12, cerebras: 6, gemini: 8, zai: 5, openrouter: 12, sambanova: 5, pollinations: 14, cloudflare: 8, ovh: 6, kilol: 16,
};

test('a provider\'s first call is never refused', async () => {
  const risk = await fresh();
  for (const provider of [...KNOWN, 'unknown']) assert.equal(risk.refusalRisk(provider), 0, provider);
});

test('risk is a probability after any served history', async () => {
  for (const provider of KNOWN) {
    const risk = await fresh();
    for (let call = 1; call <= MAX_BUDGET[provider]; call += 1) {
      const p = risk.refusalRisk(provider);
      assert.ok(p >= 0 && p <= 1 && Number.isFinite(p), `${provider} call ${call}: ${p}`);
      risk.recordOutcome(provider, true);
    }
  }
});

test('past the largest possible budget the next call is certainly refused', async () => {
  for (const provider of KNOWN) {
    const risk = await fresh();
    for (let call = 0; call < MAX_BUDGET[provider]; call += 1) risk.recordOutcome(provider, true);
    assert.equal(risk.refusalRisk(provider), 1, provider);
  }
});

test('a history the model cannot explain falls back to certain refusal, not NaN', async () => {
  const risk = await fresh();
  // A refused first call never happens in the generator's model.
  risk.recordOutcome('zai', false);
  assert.equal(risk.refusalRisk('zai'), 1);
});

test('refusals the schedule cannot explain point to an outage', async () => {
  // A refusal on call 2 alone is most likely the designated call-2 failure, which uses up a failure
  // (the risk after it is lower than after a clean call 2). Three refusals in a row from call 3 on
  // exceed what the one or two scheduled failures can explain, so only an outage fits: every later
  // call is refused.
  const risk = await fresh();
  for (const served of [true, true, false, false, false]) risk.recordOutcome('groq', served);
  assert.equal(risk.refusalRisk('groq'), 1);
  const single = await fresh();
  for (const served of [true, false]) single.recordOutcome('groq', served);
  const clean = await fresh();
  for (const served of [true, true]) clean.recordOutcome('groq', served);
  assert.ok(single.refusalRisk('groq') < clean.refusalRisk('groq'), 'the designated call-2 failure is spent');
});

test('callsLeft counts down from the smallest budget; unknown providers get one', async () => {
  const risk = await fresh();
  assert.equal(risk.callsLeft('zai'), 4);
  risk.recordOutcome('zai', true);
  risk.recordOutcome('zai', false);
  assert.equal(risk.callsLeft('zai'), 2, 'refusals count as calls too');
  assert.equal(risk.callsLeft('unknown'), 1);
});

test('outcomes are per provider', async () => {
  const risk = await fresh();
  risk.recordOutcome('groq', true);
  risk.recordOutcome('groq', false);
  assert.equal(risk.refusalRisk('cerebras'), 0);
  assert.equal(risk.callsLeft('cerebras'), 5);
});

test('the same history always gives the same risk (no clock, no randomness)', async () => {
  const a = await fresh();
  const b = await fresh();
  for (const risk of [a, b]) for (const served of [true, true, false, true]) risk.recordOutcome('kilol', served);
  assert.equal(a.refusalRisk('kilol'), b.refusalRisk('kilol'));
});
