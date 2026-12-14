import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, request } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { PROVIDERS_SCHEMA } from '../lib/providers.ts';

// Requests run one at a time, and reading the request body happens inside that queue. One client
// that sends headers and then stalls its upload must not hold every later request hostage.
test('a stalled or oversized request body is refused without blocking the queue', { timeout: 30000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-body-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: [{ id: 'a', wire: 'openai', auth: 'none', path: '/p/a' }],
  }));
  const answer = { choices: [{ message: { role: 'assistant', content: 'served' } }] };
  let registered!: (port: number) => void;
  const registration = new Promise<number>((resolve) => { registered = resolve; });
  let done = false;
  const fixture = createServer(async (req, res) => {
    const path = req.url ?? '';
    res.setHeader('content-type', 'application/json');
    if (path === '/register') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      registered(JSON.parse(Buffer.concat(chunks).toString()).port);
      res.end('{}');
    } else if (path === '/work') {
      res.end(JSON.stringify({ done }));
    } else if (path.endsWith('/v1/models')) {
      res.end(JSON.stringify({ data: [{ id: 'a', free: true }] }));
    } else if (path.endsWith('/v1/chat/completions')) {
      for await (const _ of req);
      res.end(JSON.stringify(answer));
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
      AGGREGATOR_BODY_TIMEOUT_MS: '500',
      AGGREGATOR_MAX_BODY_BYTES: '4096',
    },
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
  const url = `http://127.0.0.1:${port}/v1/chat/completions`;
  const body = JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: 'Hello' }] });
  const send = () => fetch(url, {
    method: 'POST', headers: { 'content-type': 'application/json' }, body, signal: AbortSignal.timeout(10000),
  });

  // A raw request that promises a body, sends part of it and then goes silent.
  const stalled = request(url, { method: 'POST', headers: { 'content-type': 'application/json', 'content-length': '1000' } });
  stalled.on('error', () => {}); // the server may close the connection after answering
  const stalledResponse = new Promise<number>((resolve) => {
    stalled.on('response', (res) => { res.resume(); resolve(res.statusCode ?? 0); });
    stalled.on('close', () => resolve(0));
  });
  stalled.write('{"model":"auto","messages":[');
  await new Promise((resolve) => setTimeout(resolve, 100));

  await t.test('a request queued behind the stalled upload is served promptly', async () => {
    const started = Date.now();
    const response = await send();
    assert.equal(response.status, 200);
    assert.deepEqual(await response.json(), answer);
    assert.ok(Date.now() - started < 5000, 'the stalled upload released the queue after its idle timeout');
  });

  await t.test('the stalled upload gets 408 Request Timeout', async () => {
    assert.equal(await stalledResponse, 408);
    stalled.destroy();
  });

  await t.test('a body over the size limit gets 413 and the next request still works', async () => {
    const oversized = await fetch(url, {
      method: 'POST', headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: 'x'.repeat(8192) }] }),
      signal: AbortSignal.timeout(10000),
    }).catch((error: Error) => error);
    // The server may close the socket before the client has finished uploading; either way the
    // request must not be relayed. When a response arrives it must say why.
    if (oversized instanceof Response) assert.equal(oversized.status, 413);
    const next = await send();
    assert.equal(next.status, 200);
    assert.deepEqual(await next.json(), answer);
  });

  await t.test('a chunked body without content-length is cut off at the size limit', async () => {
    const chunked = request(url, { method: 'POST', headers: { 'content-type': 'application/json' } });
    chunked.on('error', () => {});
    const status = new Promise<number>((resolve) => {
      chunked.on('response', (res) => { res.resume(); resolve(res.statusCode ?? 0); });
      chunked.on('close', () => resolve(0));
    });
    for (let i = 0; i < 3; i += 1) chunked.write('x'.repeat(2048)); // 6 KiB against a 4 KiB limit
    assert.equal(await status, 413);
    chunked.destroy();
    const next = await send();
    assert.equal(next.status, 200);
  });

  await t.test('malformed JSON still gets 400', async () => {
    const response = await fetch(url, {
      method: 'POST', headers: { 'content-type': 'application/json' }, body: '{not json', signal: AbortSignal.timeout(10000),
    });
    assert.equal(response.status, 400);
  });

  done = true;
  assert.deepEqual(await exited, [0, null]);
});
