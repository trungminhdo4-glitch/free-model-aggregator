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

// A request that no provider can serve because it is malformed is the client's error. Sending it
// to every provider in turn spends a counted call on each (each answers 400) and ends in a 503
// that tells the client to retry. It gets 400 at once, before any provider call.
test('a malformed request gets 400 without any provider call', { timeout: 20000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-invalid-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: ['a', 'b'].map((id) => ({ id, wire: 'openai', auth: 'none', path: `/p/${id}` })),
  }));
  const calls: string[] = [];
  const answer = { choices: [{ message: { role: 'assistant', content: 'served' }, finish_reason: 'stop' }] };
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
      res.end(JSON.stringify({ data: [{ id: path.split('/')[2], free: true }] }));
    } else if (path.endsWith('/v1/chat/completions')) {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      const body = JSON.parse(Buffer.concat(chunks).toString());
      calls.push(path.split('/')[2]);
      // Like a real provider: a request without usable messages is refused as invalid.
      if (!Array.isArray(body.messages) || body.messages.length === 0) {
        res.writeHead(400).end(JSON.stringify({ error: { message: 'messages is required', type: 'invalid_request_error' } }));
      } else {
        res.end(JSON.stringify(answer));
      }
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
  const post = (path: string, body: unknown) => fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'anthropic-version': '2023-06-01' },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(8000),
  });

  const malformed: [string, unknown][] = [
    ['no messages', { model: 'auto' }],
    ['messages not a list', { model: 'auto', messages: 'Hello' }],
    ['empty messages', { model: 'auto', messages: [] }],
    ['message not an object', { model: 'auto', messages: ['Hello'] }],
    ['message without role', { model: 'auto', messages: [{ content: 'Hello' }] }],
  ];
  for (const [name, body] of malformed) {
    const openai = await post('/v1/chat/completions', body);
    assert.equal(openai.status, 400, `openai: ${name}`);
    const openaiError = (await openai.json()).error;
    assert.equal(openaiError.type, 'invalid_request_error', name);
    assert.match(openaiError.message, /messages/, name);

    const anthropic = await post('/v1/messages', { max_tokens: 16, ...(body as object) });
    assert.equal(anthropic.status, 400, `anthropic: ${name}`);
    assert.equal((await anthropic.json()).error.type, 'invalid_request_error', name);
  }
  assert.deepEqual(calls, [], 'no provider was called for a malformed request');

  const valid = await post('/v1/chat/completions', { model: 'auto', messages: [{ role: 'user', content: 'Hello' }] });
  assert.equal(valid.status, 200);
  assert.equal(calls.length, 1);

  done = true;
  assert.deepEqual(await exited, [0, null]);
});
