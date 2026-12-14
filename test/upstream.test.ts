import assert from 'node:assert/strict';
import { test } from 'node:test';
import { chatEventStream, chatToMessages, messagesToGemini, toChatAnswer } from '../lib/upstream.ts';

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

/** The Chat Completions chunks `chatEventStream` produces, plus whether it ended with [DONE]. */
async function chunks(text: string, wire: 'anthropic' | 'gemini', size?: number) {
  const out = await new Response(chatEventStream(bytes(text, size), wire, 'client-model')).text();
  const frames = out.split('\n\n').filter((frame) => frame !== '');
  const done = frames.at(-1) === 'data: [DONE]';
  const parsed = frames.filter((frame) => frame !== 'data: [DONE]').map((frame) => JSON.parse(frame.replace(/^data: /, '')));
  return { done, chunks: parsed };
}

const contentOf = (list: any[]) => list.flatMap((c) => c.choices).map((c) => c.delta?.content ?? '').join('');
const finishOf = (list: any[]) => list.flatMap((c) => c.choices).map((c) => c.finish_reason).filter(Boolean);
const usageOf = (list: any[]) => list.find((c) => c.usage)?.usage;
const argumentsOf = (list: any[], index: number) => list.flatMap((c) => c.choices).flatMap((c) => c.delta?.tool_calls ?? [])
  .filter((call: any) => call.index === index).map((call: any) => call.function?.arguments ?? '').join('');

const named = (event: string, data: unknown) => `event: ${event}\ndata: ${JSON.stringify(data)}\n\n`;

test('chatToMessages rewrites system, images, tool calls and tool results', () => {
  const out = chatToMessages({
    messages: [
      { role: 'system', content: 'Be brief.' },
      { role: 'developer', content: [{ type: 'text', text: 'No emojis.' }] },
      { role: 'user', content: [
        { type: 'text', text: 'Look:' },
        { type: 'image_url', image_url: { url: 'data:image/png;base64,iVBO' } },
        { type: 'image_url', image_url: { url: 'https://example.test/cat.jpg' } },
      ] },
      { role: 'assistant', content: null, tool_calls: [
        { id: 'call_1', type: 'function', function: { name: 'weather', arguments: '{"city":"Lyon"}' } },
        { id: 'call_2', type: 'function', function: { name: 'clock', arguments: 'garbage' } },
      ] },
      { role: 'tool', tool_call_id: 'call_1', content: 'rain' },
      { role: 'tool', tool_call_id: 'call_2', content: '12:00' },
    ],
    tools: [{ type: 'function', function: { name: 'weather', description: 'Weather', parameters: { type: 'object' } } }],
    tool_choice: { type: 'function', function: { name: 'weather' } },
    max_completion_tokens: 50, temperature: 0.5, top_p: 0.8, stop: 'END', stream: true,
  }, 'm');
  assert.deepEqual(JSON.parse(JSON.stringify(out)), {
    model: 'm', stream: true, max_tokens: 50,
    system: [{ type: 'text', text: 'Be brief.' }, { type: 'text', text: 'No emojis.' }],
    messages: [
      { role: 'user', content: [
        { type: 'text', text: 'Look:' },
        { type: 'image', source: { type: 'base64', media_type: 'image/png', data: 'iVBO' } },
        { type: 'image', source: { type: 'url', url: 'https://example.test/cat.jpg' } },
      ] },
      { role: 'assistant', content: [
        { type: 'tool_use', id: 'call_1', name: 'weather', input: { city: 'Lyon' } },
        { type: 'tool_use', id: 'call_2', name: 'clock', input: {} },
      ] },
      { role: 'user', content: [
        { type: 'tool_result', tool_use_id: 'call_1', content: 'rain' },
        { type: 'tool_result', tool_use_id: 'call_2', content: '12:00' },
      ] },
    ],
    tools: [{ name: 'weather', description: 'Weather', input_schema: { type: 'object' } }],
    stop_sequences: ['END'], temperature: 0.5, top_p: 0.8,
    tool_choice: { type: 'tool', name: 'weather' },
  });
});

test('chatToMessages maps tool_choice required and none', () => {
  const base = { messages: [{ role: 'user', content: 'hi' }] };
  assert.deepEqual(chatToMessages({ ...base, tool_choice: 'required' }, 'm').tool_choice, { type: 'any' });
  assert.deepEqual(chatToMessages({ ...base, tool_choice: 'none' }, 'm').tool_choice, { type: 'none' });
  assert.equal(chatToMessages({ ...base, tool_choice: 'auto' }, 'm').tool_choice, undefined);
});

test('explicit nulls from OpenAI clients are not forwarded to Anthropic or Gemini', () => {
  // OpenAI accepts null for these optional fields and several clients send them; Anthropic and
  // Gemini reject null where they expect a list or a number, which would refuse the request.
  const body = {
    messages: [{ role: 'user', content: 'hi' }],
    stop: null, temperature: null, top_p: null, max_tokens: null, tools: null, tool_choice: null,
  };
  const messages = JSON.parse(JSON.stringify(chatToMessages(body, 'm')));
  for (const key of Object.keys(messages)) assert.notEqual(messages[key], null, `${key} is null`);
  assert.equal(messages.max_tokens, 1024);
  const gemini = JSON.parse(JSON.stringify(messagesToGemini(chatToMessages(body, 'm'), null)));
  for (const [key, value] of Object.entries(gemini.generationConfig)) assert.notEqual(value, null, `generationConfig.${key} is null`);
});

test('messagesToGemini names function responses after their calls and sets JSON mode', () => {
  const out = messagesToGemini({
    system: [{ type: 'text', text: 'Be brief.' }],
    max_tokens: 20, stop_sequences: ['END'],
    messages: [
      { role: 'user', content: 'weather?' },
      { role: 'assistant', content: [{ type: 'tool_use', id: 'call_1', name: 'weather', input: { city: 'Lyon' } }] },
      { role: 'user', content: [{ type: 'tool_result', tool_use_id: 'call_1', content: 'rain' }] },
    ],
    tools: [{ name: 'weather', description: 'Weather', input_schema: { type: 'object' } }],
    tool_choice: { type: 'tool', name: 'weather' },
  }, { type: 'json_schema', json_schema: { schema: { type: 'object' } } });
  assert.deepEqual(JSON.parse(JSON.stringify(out)), {
    contents: [
      { role: 'user', parts: [{ text: 'weather?' }] },
      { role: 'model', parts: [{ functionCall: { name: 'weather', args: { city: 'Lyon' } } }] },
      { role: 'user', parts: [{ functionResponse: { name: 'weather', response: { result: 'rain' } } }] },
    ],
    systemInstruction: { parts: [{ text: 'Be brief.' }] },
    tools: [{ functionDeclarations: [{ name: 'weather', description: 'Weather', parametersJsonSchema: { type: 'object' } }] }],
    toolConfig: { functionCallingConfig: { mode: 'ANY', allowedFunctionNames: ['weather'] } },
    generationConfig: { maxOutputTokens: 20, stopSequences: ['END'], responseMimeType: 'application/json', responseJsonSchema: { type: 'object' } },
  });
});

test('toChatAnswer translates Anthropic and Gemini answers with usage and finish reason', () => {
  const anthropic = toChatAnswer({
    id: 'msg_1',
    content: [{ type: 'text', text: 'Calling.' }, { type: 'tool_use', id: 'toolu_1', name: 'weather', input: { city: 'Lyon' } }],
    stop_reason: 'tool_use', usage: { input_tokens: 9, output_tokens: 3 },
  }, 'anthropic', 'm');
  assert.deepEqual(JSON.parse(JSON.stringify(anthropic.choices)), [{ index: 0, message: { role: 'assistant', content: 'Calling.',
    tool_calls: [{ id: 'toolu_1', type: 'function', function: { name: 'weather', arguments: '{"city":"Lyon"}' } }] },
  finish_reason: 'tool_calls' }]);
  assert.deepEqual(anthropic.usage, { prompt_tokens: 9, completion_tokens: 3, total_tokens: 12 });

  const gemini = toChatAnswer({
    candidates: [{ content: { parts: [{ text: 'Hal' }, { text: 'lo' }] }, finishReason: 'MAX_TOKENS' }],
    usageMetadata: { promptTokenCount: 4, candidatesTokenCount: 2 },
  }, 'gemini', 'm');
  assert.equal(gemini.choices[0].message.content, 'Hallo');
  assert.equal(gemini.choices[0].finish_reason, 'length');
  assert.deepEqual(gemini.usage, { prompt_tokens: 4, completion_tokens: 2, total_tokens: 6 });

  const filtered = toChatAnswer({ candidates: [{ content: { parts: [] }, finishReason: 'SAFETY' }] }, 'gemini', 'm');
  assert.equal(filtered.choices[0].finish_reason, 'content_filter');
  assert.equal(filtered.choices[0].message.content, '');
});

const anthropicStream = [
  named('message_start', { type: 'message_start', message: { usage: { input_tokens: 12, output_tokens: 1 } } }),
  named('content_block_start', { type: 'content_block_start', index: 0, content_block: { type: 'text', text: '' } }),
  named('ping', { type: 'ping' }),
  named('content_block_delta', { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: 'Grüße ' } }),
  named('content_block_delta', { type: 'content_block_delta', index: 0, delta: { type: 'text_delta', text: '🌍' } }),
  named('content_block_stop', { type: 'content_block_stop', index: 0 }),
  named('content_block_start', { type: 'content_block_start', index: 1, content_block: { type: 'tool_use', id: 'toolu_1', name: 'weather', input: {} } }),
  named('content_block_delta', { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '{"city":' } }),
  named('content_block_delta', { type: 'content_block_delta', index: 1, delta: { type: 'input_json_delta', partial_json: '"Lyon"}' } }),
  named('content_block_stop', { type: 'content_block_stop', index: 1 }),
  named('message_delta', { type: 'message_delta', delta: { stop_reason: 'tool_use' }, usage: { output_tokens: 7 } }),
  named('message_stop', { type: 'message_stop' }),
].join('');

test('an Anthropic stream becomes Chat Completions chunks with tool calls, finish and usage', async () => {
  const { done, chunks: list } = await chunks(anthropicStream, 'anthropic');
  assert.ok(done);
  assert.equal(contentOf(list), 'Grüße 🌍');
  assert.deepEqual(JSON.parse(argumentsOf(list, 0)), { city: 'Lyon' });
  assert.deepEqual(finishOf(list), ['tool_calls']);
  assert.deepEqual(usageOf(list), { prompt_tokens: 12, completion_tokens: 7, total_tokens: 19 });
  assert.ok(list.every((c) => c.model === 'client-model' && c.object === 'chat.completion.chunk'));
});

test('stream translation does not depend on how the bytes are split', async () => {
  const whole = await chunks(anthropicStream, 'anthropic');
  for (const size of [1, 2, 3, 7, 13]) assert.deepEqual(await chunks(anthropicStream, 'anthropic', size), whole, `split every ${size}`);
  const crlf = anthropicStream.replace(/\n/g, '\r\n');
  for (const size of [1, 5, 64]) assert.deepEqual(await chunks(crlf, 'anthropic', size), whole, `CRLF split every ${size}`);
});

test('a Gemini stream becomes Chat Completions chunks', async () => {
  const gemini = [
    { candidates: [{ content: { parts: [{ text: 'Hal' }] } }] },
    { candidates: [{ content: { parts: [{ text: 'lo' }, { functionCall: { name: 'weather', args: { city: 'Lyon' } } }] } }] },
    { candidates: [{ content: { parts: [] }, finishReason: 'STOP' }], usageMetadata: { promptTokenCount: 3, candidatesTokenCount: 5 } },
  ].map((event) => `data: ${JSON.stringify(event)}\r\n\r\n`).join('');
  const { done, chunks: list } = await chunks(gemini, 'gemini', 4);
  assert.ok(done);
  assert.equal(contentOf(list), 'Hallo');
  assert.deepEqual(JSON.parse(argumentsOf(list, 0)), { city: 'Lyon' });
  assert.deepEqual(finishOf(list), ['tool_calls']);
  assert.deepEqual(usageOf(list), { prompt_tokens: 3, completion_tokens: 5, total_tokens: 8 });
});

test('a provider error event or a stream without a finish fails instead of ending quietly', async () => {
  const error = named('error', { type: 'error', error: { type: 'overloaded_error', message: 'busy' } });
  await assert.rejects(chunks(anthropicStream.slice(0, anthropicStream.indexOf('event: message_delta')) + error, 'anthropic'));
  await assert.rejects(chunks(anthropicStream.slice(0, anthropicStream.indexOf('event: message_delta')), 'anthropic'));
});
