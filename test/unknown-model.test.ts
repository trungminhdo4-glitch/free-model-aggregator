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

// A model the aggregator does not serve is a permanent client error (404, as OpenAI and Anthropic
// answer it), not a temporary 503 that invites the client to retry the same request.
test('a request for a model the aggregator does not serve gets 404 without a provider call', { timeout: 20000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-model-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: [{ id: 'a', wire: 'openai', auth: 'none', path: '/p/a' }],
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
    } else if (path === '/p/a/v1/models') {
      res.end(JSON.stringify({ data: [{ id: 'free-model', free: true }, { id: 'paid-model', free: false }] }));
    } else if (path === '/p/a/v1/chat/completions') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      calls.push(JSON.parse(Buffer.concat(chunks).toString()).model);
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
  const post = (path: string, model: string) => fetch(`http://127.0.0.1:${port}${path}`, {
    method: 'POST',
    headers: { 'content-type': 'application/json', 'anthropic-version': '2023-06-01' },
    body: JSON.stringify({ model, max_tokens: 16, messages: [{ role: 'user', content: 'Hello' }] }),
    signal: AbortSignal.timeout(8000),
  });

  for (const model of ['no-such-model', 'paid-model']) {
    const openai = await post('/v1/chat/completions', model);
    assert.equal(openai.status, 404, `openai ${model}`);
    const openaiError = (await openai.json()).error;
    assert.equal(openaiError.code, 'model_not_found');
    assert.equal(openaiError.type, 'invalid_request_error');
    assert.match(openaiError.message, new RegExp(model));

    const anthropic = await post('/v1/messages', model);
    assert.equal(anthropic.status, 404, `anthropic ${model}`);
    const anthropicBody = await anthropic.json();
    assert.equal(anthropicBody.type, 'error');
    assert.equal(anthropicBody.error.type, 'not_found_error');
  }
  assert.deepEqual(calls, [], 'no provider was called for a model the aggregator does not serve');

  const served = await post('/v1/chat/completions', 'free-model');
  assert.equal(served.status, 200);
  const auto = await post('/v1/chat/completions', 'auto');
  assert.equal(auto.status, 200);
  assert.deepEqual(calls, ['free-model', 'free-model']);

  done = true;
  assert.deepEqual(await exited, [0, null]);
});
