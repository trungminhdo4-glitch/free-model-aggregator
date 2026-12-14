import assert from 'node:assert/strict';
import { test } from 'node:test';
import { anthropicEventsFromOpenAI, anthropicToOpenAI, openAIToAnthropic, stopReasonOf } from '../lib/wire.ts';

type Event = { event: string; data: Record<string, any> };

const encoder = new TextEncoder();

/** A byte stream that delivers `text` in pieces of `size` bytes (cutting through UTF-8 sequences). */
function bytes(text: string, size = Infinity): ReadableStream<Uint8Array> {
  const all = encoder.encode(text);
  return new ReadableStream({
    start(controller) {
      for (let at = 0; at < all.length; at += Math.min(size, all.length)) controller.enqueue(all.slice(at, at + size));
      controller.close();
    },
  });
}

async function translate(text: string, size?: number): Promise<Event[]> {
  const out: Event[] = [];
  for await (const raw of anthropicEventsFromOpenAI(bytes(text, size), 'client-model')) {
    const name = /^event: (.+)$/m.exec(raw)?.[1] ?? '';
    const data = JSON.parse(/^data: (.+)$/m.exec(raw)?.[1] ?? 'null');
    out.push({ event: name, data });
  }
  return out;
}

const sse = (...chunks: unknown[]) => chunks.map((chunk) => `data: ${typeof chunk === 'string' ? chunk : JSON.stringify(chunk)}\n\n`).join('');
const chunk = (delta: Record<string, unknown>, finish: string | null = null) => ({ choices: [{ index: 0, delta, finish_reason: finish }] });

/** The Anthropic stream grammar: one message, blocks opened and closed one at a time, then delta and stop. */
function assertWellFormed(events: Event[]): void {
  assert.equal(events[0]?.event, 'message_start');
  assert.equal(events.at(-1)?.event, 'message_stop');
  assert.equal(events.at(-2)?.event, 'message_delta');
  let open: number | null = null;
  const seen = new Set<number>();
  for (const { event, data } of events.slice(1, -2)) {
    if (event === 'content_block_start') {
      assert.equal(open, null, `block ${data.index} started while block ${open} is still open`);
      assert.ok(!seen.has(data.index), `block index ${data.index} reused`);
      seen.add(data.index);
      open = data.index;
    } else if (event === 'content_block_delta') {
      assert.equal(data.index, open, 'delta for a block that is not the open one');
    } else if (event === 'content_block_stop') {
      assert.equal(data.index, open, 'stop for a block that is not the open one');
      open = null;
    } else {
      assert.fail(`unexpected ${event} inside the message`);
    }
  }
  assert.equal(open, null, 'a block was left open');
}

const textOf = (events: Event[]) => events.filter((e) => e.data.delta?.type === 'text_delta').map((e) => e.data.delta.text).join('');

test('stopReasonOf maps every OpenAI finish reason', () => {
  assert.equal(stopReasonOf('stop'), 'end_turn');
  assert.equal(stopReasonOf('length'), 'max_tokens');
  assert.equal(stopReasonOf('tool_calls'), 'tool_use');
  assert.equal(stopReasonOf('function_call'), 'tool_use');
  assert.equal(stopReasonOf('content_filter'), 'refusal');
  assert.equal(stopReasonOf(undefined), 'end_turn');
});

test('anthropicToOpenAI rewrites system, images, tool use and tool results in order', () => {
  const out = anthropicToOpenAI({
    system: [{ type: 'text', text: 'Be brief.' }],
    max_tokens: 64, temperature: 0.2, top_p: 0.9, stop_sequences: ['END'], stream: true,
    tools: [{ name: 'weather', description: 'Look up weather', input_schema: { type: 'object', properties: { city: { type: 'string' } } } }],
    tool_choice: { type: 'tool', name: 'weather' },
    messages: [
      { role: 'user', content: [
        { type: 'text', text: 'What is this?' },
        { type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: 'AAAA' } },
      ] },
      { role: 'assistant', content: [
        { type: 'text', text: 'Checking.' },
        { type: 'tool_use', id: 'toolu_1', name: 'weather', input: { city: 'Berlin' } },
      ] },
      { role: 'user', content: [
        { type: 'tool_result', tool_use_id: 'toolu_1', content: [{ type: 'text', text: 'sunny' }] },
        { type: 'text', text: 'And tomorrow?' },
      ] },
    ],
  }, 'm');
  assert.deepEqual(out, {
    model: 'm',
    messages: [
      { role: 'system', content: 'Be brief.' },
      { role: 'user', content: [
        { type: 'text', text: 'What is this?' },
        { type: 'image_url', image_url: { url: 'data:image/jpeg;base64,AAAA' } },
      ] },
      { role: 'assistant', content: 'Checking.', tool_calls: [
        { id: 'toolu_1', type: 'function', function: { name: 'weather', arguments: '{"city":"Berlin"}' } },
      ] },
      { role: 'tool', tool_call_id: 'toolu_1', content: 'sunny' },
      { role: 'user', content: [{ type: 'text', text: 'And tomorrow?' }] },
    ],
    max_tokens: 64, temperature: 0.2, top_p: 0.9, stop: ['END'],
    tools: [{ type: 'function', function: { name: 'weather', description: 'Look up weather',
      parameters: { type: 'object', properties: { city: { type: 'string' } } } } }],
    tool_choice: { type: 'function', function: { name: 'weather' } },
    stream: true, stream_options: { include_usage: true },
  });
});

test('anthropicToOpenAI maps tool_choice auto and any', () => {
  const base = { messages: [{ role: 'user', content: 'hi' }] };
  assert.equal(anthropicToOpenAI({ ...base, tool_choice: { type: 'auto' } }, 'm').tool_choice, 'auto');
  assert.equal(anthropicToOpenAI({ ...base, tool_choice: { type: 'any' } }, 'm').tool_choice, 'required');
});

test('openAIToAnthropic turns text and tool calls into blocks and keeps usage', () => {
  const out = openAIToAnthropic({
    id: 'chatcmpl-1',
    choices: [{ message: { role: 'assistant', content: 'Let me look.', tool_calls: [
      { id: 'call_1', type: 'function', function: { name: 'weather', arguments: '{"city":"Paris"}' } },
      { id: 'call_2', type: 'function', function: { name: 'clock', arguments: 'not json' } },
    ] }, finish_reason: 'tool_calls' }],
    usage: { prompt_tokens: 11, completion_tokens: 7 },
  }, 'client-model');
  assert.deepEqual(out, {
    id: 'msg_chatcmpl-1', type: 'message', role: 'assistant', model: 'client-model',
    content: [
      { type: 'text', text: 'Let me look.' },
      { type: 'tool_use', id: 'call_1', name: 'weather', input: { city: 'Paris' } },
      { type: 'tool_use', id: 'call_2', name: 'clock', input: {} },
    ],
    stop_reason: 'tool_use', stop_sequence: null,
    usage: { input_tokens: 11, output_tokens: 7 },
  });
});

test('openAIToAnthropic never returns an empty content array', () => {
  const out = openAIToAnthropic({ choices: [{ message: { content: null }, finish_reason: 'stop' }] }, 'm');
  assert.deepEqual(out.content, [{ type: 'text', text: '' }]);
});

const textStream = sse(
  chunk({ role: 'assistant', content: '' }),
  chunk({ content: 'Grüße, ' }),
  chunk({ content: 'Welt 🌍' }),
  chunk({}, 'stop'),
  { choices: [], usage: { prompt_tokens: 5, completion_tokens: 4 } },
  '[DONE]',
);

test('a text stream becomes one text block with stop reason and usage', async () => {
  const events = await translate(textStream);
  assertWellFormed(events);
  assert.equal(textOf(events), 'Grüße, Welt 🌍');
  const delta = events.at(-2)!.data;
  assert.equal(delta.delta.stop_reason, 'end_turn');
  assert.equal(delta.usage.output_tokens, 4);
});

test('the translation does not depend on how the bytes are split', async () => {
  const whole = await translate(textStream);
  for (const size of [1, 2, 3, 5, 7, 13]) {
    assert.deepEqual(await translate(textStream, size), whole, `split every ${size} bytes`);
  }
  const crlf = textStream.replace(/\n/g, '\r\n');
  for (const size of [1, 3, 64]) assert.deepEqual(await translate(crlf, size), whole, `CRLF split every ${size} bytes`);
});

test('text then tool calls become separate, sequential blocks', async () => {
  const events = await translate(sse(
    chunk({ content: 'Checking two cities.' }),
    chunk({ tool_calls: [{ index: 0, id: 'call_a', type: 'function', function: { name: 'weather', arguments: '' } }] }),
    chunk({ tool_calls: [{ index: 0, function: { arguments: '{"city":' } }] }),
    chunk({ tool_calls: [{ index: 0, function: { arguments: '"Rome"}' } }] }),
    chunk({ tool_calls: [{ index: 1, id: 'call_b', type: 'function', function: { name: 'weather', arguments: '{"city":"Oslo"}' } }] }),
    chunk({}, 'tool_calls'),
    '[DONE]',
  ));
  assertWellFormed(events);
  const starts = events.filter((e) => e.event === 'content_block_start').map((e) => e.data.content_block);
  assert.deepEqual(starts.map((b) => [b.type, b.id ?? null]), [['text', null], ['tool_use', 'call_a'], ['tool_use', 'call_b']]);
  const json = (index: number) => events.filter((e) => e.data.index === index && e.data.delta?.type === 'input_json_delta')
    .map((e) => e.data.delta.partial_json).join('');
  assert.deepEqual(JSON.parse(json(1)), { city: 'Rome' });
  assert.deepEqual(JSON.parse(json(2)), { city: 'Oslo' });
  assert.equal(events.at(-2)!.data.delta.stop_reason, 'tool_use');
});

test('tool call chunks without an index continue the current call', async () => {
  // Some OpenAI-compatible servers omit `index` on argument chunks; only an id marks a new call.
  const events = await translate(sse(
    chunk({ tool_calls: [{ id: 'call_a', type: 'function', function: { name: 'weather', arguments: '{"city":' } }] }),
    chunk({ tool_calls: [{ function: { arguments: '"Rome"}' } }] }),
    chunk({ tool_calls: [{ id: 'call_b', type: 'function', function: { name: 'clock', arguments: '{}' } }] }),
    chunk({}, 'tool_calls'),
    '[DONE]',
  ));
  assertWellFormed(events);
  const starts = events.filter((e) => e.event === 'content_block_start').map((e) => e.data.content_block.id);
  assert.deepEqual(starts, ['call_a', 'call_b']);
  const json = events.filter((e) => e.data.index === 0 && e.data.delta?.type === 'input_json_delta')
    .map((e) => e.data.delta.partial_json).join('');
  assert.deepEqual(JSON.parse(json), { city: 'Rome' });
});

test('text after a tool call opens a new block only after the tool block is closed', async () => {
  const events = await translate(sse(
    chunk({ tool_calls: [{ index: 0, id: 'call_a', type: 'function', function: { name: 'weather', arguments: '{}' } }] }),
    chunk({ content: 'Done.' }),
    chunk({}, 'stop'),
    '[DONE]',
  ));
  assertWellFormed(events);
  assert.equal(textOf(events), 'Done.');
});

test('a stream that ends without [DONE] or a finish reason is still closed', async () => {
  const events = await translate(sse(chunk({ content: 'cut' })));
  assertWellFormed(events);
  assert.equal(textOf(events), 'cut');
  assert.equal(events.at(-2)!.data.delta.stop_reason, 'end_turn');
});

test('an empty stream still yields a complete, empty message', async () => {
  const events = await translate('');
  assertWellFormed(events);
  assert.equal(events.length, 3);
});
