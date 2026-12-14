import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, type ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test, type TestContext } from 'node:test';
import { setTimeout as delay } from 'node:timers/promises';
import { fileURLToPath } from 'node:url';
import { PROVIDERS_SCHEMA } from '../lib/providers.ts';

// `first` is true for the first provider asked in a scenario; the route order is the router's choice.
type Behaviour = (first: boolean, res: ServerResponse) => void | Promise<void>;

// Starts a fake trial environment with providers `a` and `b` and one aggregator process against
// it; each scenario swaps the providers' behaviour. One process keeps the suite light, since the
// test files run in parallel and loopback connects time out on loaded Windows runners.
async function harness(t: TestContext, env: Record<string, string>) {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-timeouts-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: ['a', 'b'].map((id) => ({ id, wire: 'openai', auth: 'none', path: `/p/${id}` })),
  }));
  const state = { requests: [] as string[], behaviour: (() => undefined) as Behaviour };
  let registered!: (port: number) => void;
  const registration = new Promise<number>((resolve) => { registered = resolve; });
  let done = false;
  const fixture = createServer(async (req, res) => {
    const path = req.url ?? '';
    if (path === '/register') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      registered(JSON.parse(Buffer.concat(chunks).toString()).port);
      res.end('{}');
    } else if (path === '/work') {
      res.end(JSON.stringify({ done }));
    } else if (path.endsWith('/v1/models')) {
      res.end(JSON.stringify({ data: [{ id: path.split('/')[2], free: true }] }));
    } else if (path.endsWith('/v1/chat/completions')) {
      for await (const _ of req);
      const provider = path.split('/')[2];
      state.requests.push(provider);
      await state.behaviour(state.requests.length === 1, res);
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
    env: { ...process.env, ...env, MAKEFUN_ENV_URL: `http://127.0.0.1:${address.port}`, MAKEFUN_PROMPT_FILE: brief },
    stdio: ['ignore', 'ignore', 'pipe'],
  });
  let stderr = '';
  child.stderr.setEncoding('utf8').on('data', (chunk) => { stderr += chunk; });
  const exited = once(child, 'exit');
  t.after(async () => { child.kill(); await exited; });
  const port = await Promise.race([
    registration,
    exited.then(() => { throw new Error(`Aggregator exited before registration: ${stderr}`); }),
  ]);
  const scenario = (behaviour: Behaviour) => {
    state.requests = [];
    state.behaviour = behaviour;
    return state;
  };
  const send = (stream: boolean) => fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'auto', stream, messages: [{ role: 'user', content: 'Hello' }] }),
    signal: AbortSignal.timeout(10000),
  });
  const finish = async () => {
    done = true;
    assert.deepEqual(await exited, [0, null]);
  };
  return { scenario, send, finish };
}

const event = (text: string) => `data: ${JSON.stringify({ choices: [{ delta: { content: text } }] })}\n\n`;
const answer = (content: string) => ({ choices: [{ message: { role: 'assistant', content } }] });

test('provider timeouts cover the wait for headers and between chunks, not the whole response', { timeout: 60000 }, async (t) => {
  // The circuit breaker is set out of reach so failed scenarios do not take a provider out of later ones.
  const { scenario, send, finish } = await harness(t, {
    AGGREGATOR_HEADERS_TIMEOUT_MS: '500', AGGREGATOR_IDLE_TIMEOUT_MS: '500', AGGREGATOR_CB_THRESHOLD: '100',
  });

  // The slow-but-steady fixtures run for several times the configured timeouts, so a timeout that
  // still covered the whole response body would cut them short.
  await t.test('a steady stream that outlasts both timeouts is relayed whole', async () => {
    const state = scenario(async (_first, res) => {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      for (let i = 0; i < 8; i += 1) {
        res.write(event(`part${i} `));
        await delay(250);
      }
      res.end('data: [DONE]\n\n');
    });
    const started = Date.now();
    const response = await send(true);
    assert.equal(response.status, 200);
    const text = await response.text();
    assert.ok(Date.now() - started >= 1500, 'the stream ran well past both timeouts');
    for (let i = 0; i < 8; i += 1) assert.match(text, new RegExp(`part${i} `));
    assert.match(text, /data: \[DONE\]/);
    assert.equal(state.requests.length, 1);
  });

  await t.test('a slow non-streaming body that keeps sending is relayed whole', async () => {
    const body = JSON.stringify(answer('x'.repeat(64)));
    const state = scenario(async (_first, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      const step = Math.ceil(body.length / 6);
      for (let i = 0; i < body.length; i += step) {
        res.write(body.slice(i, i + step));
        await delay(250);
      }
      res.end();
    });
    const response = await send(false);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), JSON.parse(body));
    assert.equal(state.requests.length, 1);
  });

  await t.test('a provider that sends no headers in time is skipped for the next one', async () => {
    const state = scenario((first, res) => {
      if (first) return; // never answers; the aggregator must give up on its own
      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify(answer('from b')));
    });
    const started = Date.now();
    const response = await send(false);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), answer('from b'));
    assert.ok(Date.now() - started < 5000, 'fell back after the headers timeout, not the old fixed 10 s');
    assert.equal(new Set(state.requests).size, 2, 'fell back to the other provider');
  });

  await t.test('a non-streaming body that stalls falls back to the next provider', async () => {
    const state = scenario((first, res) => {
      res.writeHead(200, { 'content-type': 'application/json' });
      if (first) res.write('{"choices":'); // then silence
      else res.end(JSON.stringify(answer('from b')));
    });
    const started = Date.now();
    const response = await send(false);
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), answer('from b'));
    assert.ok(Date.now() - started < 5000, 'fell back after the idle timeout');
    assert.equal(new Set(state.requests).size, 2, 'fell back to the other provider');
  });

  await t.test('a stream that stalls after its first event is cut off instead of hanging', async () => {
    const state = scenario((_first, res) => {
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write(event('partial')); // then silence: headers are out, so only a cut stream is honest
    });
    const started = Date.now();
    const response = await send(true);
    assert.equal(response.status, 200);
    await assert.rejects(response.text());
    assert.ok(Date.now() - started < 5000, 'the idle timeout ended the stream');
    assert.equal(state.requests.length, 1);
  });

  await finish();
});

test('invalid timeout settings fall back to the defaults instead of breaking requests', { timeout: 30000 }, async (t) => {
  const { scenario, send, finish } = await harness(t, {
    AGGREGATOR_HEADERS_TIMEOUT_MS: 'NaN', AGGREGATOR_IDLE_TIMEOUT_MS: '-5',
  });
  scenario((_first, res) => {
    res.writeHead(200, { 'content-type': 'application/json' });
    res.end(JSON.stringify(answer('ok')));
  });
  const response = await send(false);
  assert.equal(response.status, 200);
  assert.deepEqual(await response.json(), answer('ok'));
  await finish();
});
