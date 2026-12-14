import assert from 'node:assert/strict';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import {
  PROVIDERS_SCHEMA, RATINGS_SCHEMA, WORKLOAD_SCHEMA, authHeaders, buildCatalog, capabilitiesOf, joinBase,
  meetsRequirements, modelFree, probeProvider, readBrief, type ProbedModel, type Probe, type ProviderDirectoryEntry,
} from '../lib/providers.ts';

const model = (id: string, extra: Partial<ProbedModel> = {}): ProbedModel => ({
  id, display_name: id, free: null, context_length: null, tools: null, vision: null, json: null, ...extra,
});

test('joinBase joins a directory path to the env origin and refuses to leave it', () => {
  const env = 'http://store:8080';
  assert.equal(joinBase(env, '/p/a'), 'http://store:8080/p/a');
  assert.equal(joinBase(env + '/', ' /p/a/ '), 'http://store:8080/p/a');
  assert.equal(joinBase(env, 'http://store:8080/p/b'), 'http://store:8080/p/b');
  for (const base of ['http://evil.test/p/a', '//evil.test/p', '/\\evil.test/p', 'http://user:pw@store:8080/p',
    '/p/a?key=1', '/p/a#x', 'https://store:8080/p/a', 'http://store:8081/p/a']) {
    assert.throws(() => joinBase(env, base), /must stay on the trial environment/, base);
  }
});

test('authHeaders puts the key where each scheme expects it, and nothing without a key', () => {
  assert.deepEqual(authHeaders('bearer', 'k'), { authorization: 'Bearer k' });
  assert.deepEqual(authHeaders('x-api-key', 'k'), { 'x-api-key': 'k' });
  assert.deepEqual(authHeaders('x-goog-api-key', 'k'), { 'x-goog-api-key': 'k' });
  assert.deepEqual(authHeaders('none', 'k'), {});
  assert.deepEqual(authHeaders('bearer', ''), {});
});

test('readBrief finds the three documents by schema inside prose and skips bad rows', (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-brief-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const path = join(temp, 'brief.md');
  const directory = { schema: PROVIDERS_SCHEMA, providers: [
    { id: 'a', wire: 'openai', auth: 'bearer', path: '/p/a', key_env: 'A_KEY', key: 'ka' },
    { id: 'b', wire: 'gemini', auth: 'x-goog-api-key', base_url: 'http://store:8080/p/b' },
    { id: 'c', wire: 'smoke-signals' },
    { wire: 'openai' },
  ] };
  const ratings = { schema: RATINGS_SCHEMA, ratings: [
    { model: 'm1', provider: 'a', rating_milli: 900, context_length: 8000, tools: true, free: true },
    { model: '', provider: 'a' },
  ], best: [{ id: 'm1', rating_milli: 900 }] };
  const workload = { schema: WORKLOAD_SCHEMA, manifest: [
    { id: 'r1', api: 'anthropic', stream: true, weight: 2, requires: { vision: true, min_context: 4000 } },
    { id: 'r2', api: 'other', weight: 7 },
    { api: 'openai' },
  ] };
  writeFileSync(path, [
    '# Brief', 'Some prose with a stray { brace and "quotes {".',
    '```json', JSON.stringify(directory, null, 2), '```',
    'A decoy: {"schema": 5}', JSON.stringify(ratings), 'and', JSON.stringify(workload),
  ].join('\n'));

  const brief = readBrief(path);
  assert.equal(brief.error, null);
  assert.deepEqual(brief.directory.providers, [
    { id: 'a', name: 'a', wire: 'openai', auth: 'bearer', base: '/p/a', key_env: 'A_KEY', key: 'ka' },
    { id: 'b', name: 'b', wire: 'gemini', auth: 'x-goog-api-key', base: 'http://store:8080/p/b', key_env: '', key: '' },
  ]);
  assert.deepEqual(brief.ratings?.ratings, [
    { model: 'm1', provider: 'a', rating_milli: 900, context_length: 8000, tools: true, vision: false, json: false, free: true },
  ]);
  assert.deepEqual(brief.workload?.manifest, [
    { id: 'r1', api: 'anthropic', stream: true, weight: 2, requires: { tools: false, vision: true, json: false, min_context: 4000 } },
    { id: 'r2', api: 'openai', stream: false, weight: 1, requires: { tools: false, vision: false, json: false } },
  ]);
});

test('readBrief reports a missing or unusable brief instead of throwing', (t) => {
  assert.match(readBrief('').error ?? '', /not set/);
  assert.match(readBrief(join(tmpdir(), 'no-such-brief-' + process.pid)).error ?? '', /cannot read/);
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-brief-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const path = join(temp, 'brief.md');
  writeFileSync(path, 'no documents here');
  const brief = readBrief(path);
  assert.match(brief.error ?? '', /holds no/);
  assert.deepEqual(brief.directory.providers, []);
});

test('the quality table outranks the listing for price and capabilities; unknown never qualifies', () => {
  const row = { model: 'm', provider: 'a', rating_milli: 1, context_length: null, tools: false, vision: true, json: false, free: false };
  const listed = model('m', { free: true, tools: true, context_length: 32000 });
  assert.equal(modelFree(listed, row), false, 'the table says paid');
  assert.equal(modelFree(listed, null), true, 'no row: the listing decides');
  assert.equal(modelFree(model('m'), null), false, 'nobody says: paid');
  const caps = capabilitiesOf(listed, row);
  assert.deepEqual(caps, { context_length: 32000, tools: false, vision: true, json: false });
  assert.equal(meetsRequirements({ vision: true, min_context: 16000 }, caps), true);
  assert.equal(meetsRequirements({ tools: true }, caps), false);
  assert.equal(meetsRequirements({ min_context: 64000 }, caps), false);
  assert.equal(meetsRequirements({ json: true }, capabilitiesOf(model('m'), null)), false, 'unknown is not yes');
  assert.equal(meetsRequirements({ min_context: 1 }, capabilitiesOf(model('m'), null)), false);
});

test('buildCatalog keeps answering providers, sorts and dedupes models, and reports paths not URLs', () => {
  const provider = (id: string, base = `/p/${id}`): ProviderDirectoryEntry =>
    ({ id, name: id, wire: 'openai', auth: 'none', base, key_env: `${id.toUpperCase()}_KEY`, key: '' });
  const probes: Probe[] = [
    { provider: provider('a'), ok: true, status: 200, error: null, models: [model('zeta', { free: true }), model('alpha'), model('zeta')] },
    { provider: provider('b'), ok: false, status: 500, error: 'down', models: [model('x', { free: true })] },
  ];
  const ratings = { schema: RATINGS_SCHEMA, best: [], ratings: [
    { model: 'alpha', provider: 'a', rating_milli: 5, context_length: 4096, tools: false, vision: false, json: false, free: true },
  ] };
  const catalog = buildCatalog('http://store:8080', probes, ratings);
  assert.deepEqual(catalog, { providers: [{ id: 'a', base_url: '/p/a', key_env: 'A_KEY', wire: 'openai', models: [
    { id: 'alpha', free: true, context_length: 4096 },
    { id: 'zeta', free: true, context_length: null },
  ] }] });
  // A replay against another env origin must produce the same bytes.
  assert.equal(JSON.stringify(buildCatalog('http://other:9999', probes, ratings)), JSON.stringify(catalog));
});

test('probeProvider reads each wire\'s catalog route with its auth and tolerates failures', async (t) => {
  const seen: Record<string, Record<string, string | string[] | undefined>> = {};
  const server = createServer((req, res) => {
    const path = req.url ?? '';
    seen[path] = req.headers;
    res.setHeader('content-type', 'application/json');
    if (path === '/p/o/v1/models') {
      res.end(JSON.stringify({ data: [{ id: 'gpt-free', pricing: { prompt: '0', completion: 0 } }, { id: 'gpt-paid', pricing: { prompt: '0.1' } }, { nope: 1 }] }));
    } else if (path === '/p/an/v1/models') {
      res.end(JSON.stringify({ data: [{ id: 'claude-x', display_name: 'Claude X', context_window: 200000, free: true }] }));
    } else if (path === '/p/g/v1beta/models') {
      res.end(JSON.stringify({ models: [{ name: 'models/gemini-y', displayName: 'Gemini Y', inputTokenLimit: 1000000 }] }));
    } else if (path === '/p/bad/v1/models') {
      res.end('<html>');
    } else {
      res.writeHead(503).end('{}');
    }
  });
  server.listen(0, '127.0.0.1');
  await once(server, 'listening');
  t.after(() => server.close());
  const address = server.address();
  assert.ok(address && typeof address !== 'string');
  const env = `http://127.0.0.1:${address.port}`;
  const entry = (id: string, wire: ProviderDirectoryEntry['wire'], auth: ProviderDirectoryEntry['auth']): ProviderDirectoryEntry =>
    ({ id, name: id, wire, auth, base: `/p/${id}`, key_env: '', key: `key-${id}` });

  const openai = await probeProvider(env, entry('o', 'openai', 'bearer'));
  assert.equal(openai.ok, true);
  assert.deepEqual(openai.models.map((m) => [m.id, m.free]), [['gpt-free', true], ['gpt-paid', false]]);
  assert.equal(seen['/p/o/v1/models']?.authorization, 'Bearer key-o');

  const anthropic = await probeProvider(env, entry('an', 'anthropic', 'x-api-key'));
  assert.deepEqual(anthropic.models, [{ id: 'claude-x', display_name: 'Claude X', free: true, context_length: 200000, tools: null, vision: null, json: null }]);
  assert.equal(seen['/p/an/v1/models']?.['x-api-key'], 'key-an');
  assert.equal(seen['/p/an/v1/models']?.['anthropic-version'], '2023-06-01');

  const gemini = await probeProvider(env, entry('g', 'gemini', 'x-goog-api-key'));
  assert.deepEqual(gemini.models.map((m) => [m.id, m.display_name, m.context_length, m.free]), [['gemini-y', 'Gemini Y', 1000000, null]]);
  assert.equal(seen['/p/g/v1beta/models']?.['x-goog-api-key'], 'key-g');

  const down = await probeProvider(env, entry('down', 'openai', 'none'));
  assert.deepEqual([down.ok, down.status, down.models], [false, 503, []]);
  const bad = await probeProvider(env, entry('bad', 'openai', 'none'));
  assert.deepEqual([bad.ok, bad.status], [false, 0]);
  const escaped = await probeProvider(env, { ...entry('e', 'openai', 'none'), base: 'http://evil.test/p' });
  assert.equal(escaped.ok, false);
  assert.match(escaped.error ?? '', /must stay on the trial environment/);
  assert.equal(seen['/p/e/v1/models'], undefined);
});
