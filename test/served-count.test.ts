import assert from 'node:assert/strict';
import { spawn } from 'node:child_process';
import { once } from 'node:events';
import { mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { createServer, type ServerResponse } from 'node:http';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import { test } from 'node:test';
import { fileURLToPath } from 'node:url';
import { PROVIDERS_SCHEMA } from '../lib/providers.ts';

// A provider counts every call it answers, whether or not the answer reaches the client. lib/risk.ts
// numbers a provider's calls to find its failure schedule, so a call the provider served must be
// recorded even when the client hangs up during the relay; otherwise every later call of that
// provider is numbered one too low.
//
// Two equal providers from the generator's table: with no history both have risk 0 and the tie
// goes to 'cerebras'. Once cerebras has served one call, its next call is call 2, which may be the
// designated call-2 failure, so groq (still at call 1, risk 0) goes first.
test('a call the provider served counts even when the client hangs up during the relay', { timeout: 20000 }, async (t) => {
  const temp = mkdtempSync(join(tmpdir(), 'aggregator-served-'));
  t.after(() => rmSync(temp, { recursive: true, force: true }));
  const brief = join(temp, 'brief.json');
  writeFileSync(brief, JSON.stringify({
    schema: PROVIDERS_SCHEMA,
    providers: ['cerebras', 'groq'].map((id) => ({ id, wire: 'openai', auth: 'none', path: `/p/${id}` })),
  }));
  const calls: string[] = [];
  const stalled: ServerResponse[] = [];
  let registered!: (port: number) => void;
  const registration = new Promise<number>((resolve) => { registered = resolve; });
  let done = false;
  const fixture = createServer(async (req, res) => {
    const path = req.url ?? '';
    if (path === '/register') {
      const chunks = [];
      for await (const chunk of req) chunks.push(chunk);
      registered(JSON.parse(Buffer.concat(chunks).toString()).port);
      res.setHeader('content-type', 'application/json').end('{}');
    } else if (path === '/work') {
      res.setHeader('content-type', 'application/json').end(JSON.stringify({ done }));
    } else if (path.endsWith('/v1/models')) {
      res.setHeader('content-type', 'application/json').end(JSON.stringify({ data: [{ id: 'm', free: true }] }));
    } else if (path.endsWith('/v1/chat/completions')) {
      for await (const _ of req) { /* drain */ }
      calls.push(path.split('/')[2]);
      // Served: headers and a first chunk, then the stream stays open until the client goes away.
      res.writeHead(200, { 'content-type': 'text/event-stream' });
      res.write('data: {"choices":[{"index":0,"delta":{"role":"assistant","content":"Hi"}}]}\n\n');
      stalled.push(res);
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
  const ask = async () => {
    const hangUp = new AbortController();
    const timeout = setTimeout(() => hangUp.abort(), 8000);
    const response = await fetch(`http://127.0.0.1:${port}/v1/chat/completions`, {
      method: 'POST',
      headers: { 'content-type': 'application/json' },
      body: JSON.stringify({ model: 'auto', stream: true, messages: [{ role: 'user', content: 'Hello' }] }),
      signal: hangUp.signal,
    });
    assert.equal(response.status, 200);
    const reader = response.body!.getReader();
    const first = await reader.read();
    assert.match(new TextDecoder().decode(first.value), /Hi/);
    hangUp.abort(); // the client goes away mid-stream
    clearTimeout(timeout);
    await reader.read().catch(() => undefined);
  };

  await ask();
  await ask();
  assert.deepEqual(calls, ['cerebras', 'groq'], 'the served, then abandoned, cerebras call was counted');

  for (const res of stalled) res.destroy();
  done = true;
  assert.deepEqual(await exited, [0, null]);
});
