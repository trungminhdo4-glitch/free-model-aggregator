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

// GET /v1/models answers in the wire of the client that asks. Anthropic's SDK always sends
// anthropic-version, but sends x-api-key only with an API key: with a bearer token (authToken) it
// sends Authorization instead. OpenAI's SDK never sends anthropic-version.
test('GET /v1/models answers Anthropic clients in Anthropic\'s list shape, whatever their auth', { timeout: 20000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-models-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: [{ id: 'a', wire: 'openai', auth: 'none', path: '/p/a' }],
  }));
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
      res.end(JSON.stringify({ data: [{ id: 'free-model', free: true }] }));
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
  const list = async (headers: Record<string, string>) => {
    const response = await fetch(`http://127.0.0.1:${port}/v1/models`, { headers, signal: AbortSignal.timeout(8000) });
    assert.equal(response.status, 200);
    return response.json();
  };
  const anthropicShape = (body: any) => body.has_more === false && body.data?.[0]?.type === 'model' && !('object' in body);
  const openaiShape = (body: any) => body.object === 'list' && body.data?.[0]?.object === 'model';

  assert.ok(anthropicShape(await list({ 'x-api-key': 'k', 'anthropic-version': '2023-06-01' })), 'Anthropic SDK with an API key');
  assert.ok(anthropicShape(await list({ authorization: 'Bearer t', 'anthropic-version': '2023-06-01' })), 'Anthropic SDK with a bearer token');
  assert.ok(anthropicShape(await list({ 'x-api-key': 'k' })), 'x-api-key alone');
  assert.ok(openaiShape(await list({ authorization: 'Bearer k' })), 'OpenAI SDK');
  assert.ok(openaiShape(await list({})), 'no headers: OpenAI shape, as before');

  done = true;
  assert.deepEqual(await exited, [0, null]);
});
