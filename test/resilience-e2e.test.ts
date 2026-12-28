import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { PROVIDERS_SCHEMA } from '../lib/providers.ts';

test('429 Retry-After opens circuit cooldown, skips hammered provider, streams Anthropic SSE, and never leaks keys', { timeout: 10000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-resilience-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  const secretA = 'sk-super-secret-provider-a-9999';
  const secretB = 'sk-super-secret-provider-b-8888';

  writeFileSync(
    brief,
    JSON.stringify({
      schema: PROVIDERS_SCHEMA,
      providers: [
        { id: 'alpha', wire: 'openai', auth: 'bearer', path: '/p/alpha', key_env: 'KEY_ALPHA', key: secretA },
        { id: 'beta', wire: 'openai', auth: 'bearer', path: '/p/beta', key_env: 'KEY_BETA', key: secretB },
      ],
    }),
  );

  const hits: string[] = [];
  let register!: (port: number) => void;
  const registration = new Promise<number>((resolve) => { register = resolve; });
  let done = false;

  const fixture = createServer(async (req, res) => {
    const url = req.url ?? '';
    if (url === '/register') {
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
      register(JSON.parse(Buffer.concat(chunks).toString()).port);
      res.setHeader('content-type', 'application/json');
      res.end('{}');
      return;
    }
    if (url === '/work') {
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ done }));
      return;
    }
    if (url.endsWith('/v1/models')) {
      const provider = url.split('/')[2];
      res.setHeader('content-type', 'application/json');
      res.end(JSON.stringify({ data: [{ id: `${provider}-free`, free: true }] }));
      return;
    }
    if (url.endsWith('/v1/chat/completions')) {
      const provider = url.split('/')[2];
      hits.push(provider);
      const chunks: Buffer[] = [];
      for await (const c of req) chunks.push(Buffer.isBuffer(c) ? c : Buffer.from(c));
      const body = JSON.parse(Buffer.concat(chunks).toString());

      if (provider === 'alpha') {
        res.writeHead(429, { 'content-type': 'application/json', 'retry-after': '60' });
        res.end(JSON.stringify({ error: { message: `Rate limited for key ${secretA}`, code: 'rate_limit' } }));
        return;
      }

      if (body.stream === true) {
        res.writeHead(200, { 'content-type': 'text/event-stream' });
        res.write('data: {"choices":[{"delta":{"content":"streamed ok"}}]}\n\n');
        res.write('data: {"choices":[{"delta":{},"finish_reason":"stop"}]}\n\n');
        res.write('data: {"choices":[],"usage":{"prompt_tokens":4,"completion_tokens":2}}\n\n');
        res.write('data: [DONE]\n\n');
        res.end();
        return;
      }

      res.writeHead(200, { 'content-type': 'application/json' });
      res.end(JSON.stringify({
        id: 'chatcmpl_beta',
        choices: [{ index: 0, message: { role: 'assistant', content: 'served-by-beta' }, finish_reason: 'stop' }],
        usage: { prompt_tokens: 3, completion_tokens: 2 },
      }));
      return;
    }
    res.writeHead(404).end();
  });

  fixture.listen(0, '127.0.0.1');
  await once(fixture, 'listening');
  t.after(() => { fixture.closeAllConnections(); fixture.close(); });
  const address = fixture.address();
  assert.ok(address && typeof address !== 'string');

  const entry = fileURLToPath(new URL('../main.ts', import.meta.url));
  const child = spawn(process.execPath, [entry], {
    env: { ...process.env, MAKEFUN_ENV_URL: `http://127.0.0.1:${address.port}`, MAKEFUN_PROMPT_FILE: brief },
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

  // Request 1: tries alpha (429 Retry-After: 60 -> opens circuit), falls back to beta (200)
  const res1 = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'auto', messages: [{ role: 'user', content: 'first' }] }),
    signal: AbortSignal.timeout(3000),
  });
  assert.equal(res1.status, 200);
  const text1 = await res1.text();
  assert.ok(text1.includes('served-by-beta'));
  assert.ok(!text1.includes(secretA));
  assert.ok(!text1.includes(secretB));
  assert.deepEqual(hits, ['alpha', 'beta']);

  // Request 2: alpha is in OPEN cooldown -> skipped completely without hitting alpha again!
  const res2 = await fetch(`http://127.0.0.1:${port}/v1/messages`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'anthropic-version': '2023-06-01' },
    body: JSON.stringify({
      model: 'auto',
      stream: true,
      max_tokens: 64,
      messages: [{ role: 'user', content: 'second' }],
    }),
    signal: AbortSignal.timeout(3000),
  });
  assert.equal(res2.status, 200);
  const sseBody = await res2.text();
  assert.ok(sseBody.includes('event: message_start'));
  assert.ok(sseBody.includes('streamed ok'));
  assert.ok(sseBody.includes('event: message_stop'));
  assert.ok(!sseBody.includes(secretA));
  assert.ok(!sseBody.includes(secretB));
  assert.deepEqual(hits, ['alpha', 'beta', 'beta']);

  // Request 3: explicitly asking for alpha while OPEN fails fast with 503 and does NOT leak secrets
  const res3 = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
    method: 'POST',
    headers: { 'content-type': 'application/json' },
    body: JSON.stringify({ model: 'alpha-free', messages: [{ role: 'user', content: 'third' }] }),
    signal: AbortSignal.timeout(3000),
  });
  assert.equal(res3.status, 503);
  const errBody = await res3.text();
  assert.ok(!errBody.includes(secretA));
  assert.ok(!errBody.includes(secretB));
  assert.deepEqual(hits, ['alpha', 'beta', 'beta']);

  done = true;
  assert.deepEqual(await exited, [0, null]);
  assert.ok(!stderr.includes(secretA));
  assert.ok(!stderr.includes(secretB));
});
