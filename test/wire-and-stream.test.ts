import assert from 'node:assert/strict';
import { describe, it } from 'node:test';
import {
  anthropicEventsFromOpenAI,
  anthropicToOpenAI,
  openAIToAnthropic,
  stopReasonOf,
} from '../lib/wire.ts';
import { chatEventStream, chatToMessages, messagesToGemini, toChatAnswer } from '../lib/upstream.ts';

function streamFromChunks(chunks: string[]): ReadableStream<Uint8Array> {
  const encoder = new TextEncoder();
  let i = 0;
  return new ReadableStream<Uint8Array>({
    pull(controller) {
      if (i >= chunks.length) {
        controller.close();
      } else {
        controller.enqueue(encoder.encode(chunks[i++]));
      }
    },
  });
}

function parseSseEvents(raw: string): Array<{ event: string | null; data: unknown }> {
  const out: Array<{ event: string | null; data: unknown }> = [];
  for (const frame of raw.split('\n\n')) {
    if (!frame.trim()) continue;
    let event: string | null = null;
    const dataLines: string[] = [];
    for (const line of frame.split('\n')) {
      if (line.startsWith('event:')) event = line.slice(6).trim();
      else if (line.startsWith('data:')) dataLines.push(line.slice(5).trim());
    }
    const payload = dataLines.join('\n');
    out.push({ event, data: payload === '[DONE]' ? '[DONE]' : JSON.parse(payload) });
  }
  return out;
}

describe('OpenAI <-> Anthropic wire translation', () => {
  it('translates Anthropic request with system, image, tools, tool_use and tool_result to OpenAI', () => {
    const translated = anthropicToOpenAI(
      {
        system: [{ type: 'text', text: 'Be concise.' }],
        max_tokens: 256,
        temperature: 0.2,
        stop_sequences: ['END'],
        stream: true,
        tools: [
          {
            name: 'get_weather',
            description: 'Fetch weather',
            input_schema: { type: 'object', properties: { city: { type: 'string' } } },
          },
        ],
        tool_choice: { type: 'tool', name: 'get_weather' },
        messages: [
          {
            role: 'user',
            content: [
              { type: 'text', text: 'Check Berlin' },
              { type: 'image', source: { type: 'base64', media_type: 'image/jpeg', data: 'AQID' } },
            ],
          },
          {
            role: 'assistant',
            content: [{ type: 'tool_use', id: 'toolu_1', name: 'get_weather', input: { city: 'Berlin' } }],
          },
          {
            role: 'user',
            content: [{ type: 'tool_result', tool_use_id: 'toolu_1', content: '20C sunny' }],
          },
        ],
      },
      'llama-free',
    );

    assert.equal(translated.model, 'llama-free');
    assert.equal(translated.max_tokens, 256);
    assert.deepEqual(translated.stop, ['END']);
    assert.deepEqual(translated.stream_options, { include_usage: true });
    assert.deepEqual(translated.tool_choice, { type: 'function', function: { name: 'get_weather' } });

    const msgs = translated.messages as Array<Record<string, unknown>>;
    assert.equal(msgs[0].role, 'system');
    assert.equal(msgs[0].content, 'Be concise.');
    assert.equal(msgs[1].role, 'user');
    assert.deepEqual((msgs[1].content as Array<Record<string, unknown>>)[1], {
      type: 'image_url',
      image_url: { url: 'data:image/jpeg;base64,AQID' },
    });
    assert.equal(msgs[2].role, 'assistant');
    assert.equal(msgs[3].role, 'tool');
    assert.equal(msgs[3].tool_call_id, 'toolu_1');
    assert.equal(msgs[3].content, '20C sunny');
  });

  it('translates OpenAI response with text and tool_calls to Anthropic Messages format', () => {
    const out = openAIToAnthropic(
      {
        id: 'cmpl_42',
        choices: [
          {
            finish_reason: 'tool_calls',
            message: {
              role: 'assistant',
              content: 'Calling tool',
              tool_calls: [
                { id: 'call_1', type: 'function', function: { name: 'lookup', arguments: '{"q":"test"}' } },
              ],
            },
          },
        ],
        usage: { prompt_tokens: 11, completion_tokens: 7 },
      },
      'claude-proxy',
    );

    assert.equal(out.id, 'msg_cmpl_42');
    assert.equal(out.model, 'claude-proxy');
    assert.equal(out.stop_reason, 'tool_use');
    assert.deepEqual(out.usage, { input_tokens: 11, output_tokens: 7 });
    assert.deepEqual(out.content, [
      { type: 'text', text: 'Calling tool' },
      { type: 'tool_use', id: 'call_1', name: 'lookup', input: { q: 'test' } },
    ]);
    assert.equal(stopReasonOf('length'), 'max_tokens');
    assert.equal(stopReasonOf('content_filter'), 'refusal');
    assert.equal(stopReasonOf('stop'), 'end_turn');
  });

  it('translates OpenAI -> Anthropic/Gemini upstream payloads and answers', () => {
    const anthropicReq = chatToMessages(
      {
        messages: [
          { role: 'system', content: 'System rule' },
          { role: 'user', content: 'Hi' },
        ],
        max_tokens: 128,
      },
      'm1',
    );
    const geminiReq = messagesToGemini(anthropicReq, { type: 'json_object' });
    assert.equal((geminiReq.generationConfig as Record<string, unknown>).responseMimeType, 'application/json');

    const chatAnswer = toChatAnswer(
      {
        candidates: [{ content: { parts: [{ text: '{"ok":true}' }] }, finishReason: 'STOP' }],
        usageMetadata: { promptTokenCount: 5, candidatesTokenCount: 3 },
      },
      'gemini',
      'gemini-free',
    );
    assert.equal((chatAnswer.choices as Array<Record<string, unknown>>)[0].finish_reason, 'stop');
    assert.deepEqual(chatAnswer.usage, { prompt_tokens: 5, completion_tokens: 3, total_tokens: 8 });
  });
});

describe('SSE streaming translation and truncation/abort handling', () => {
  it('translates OpenAI SSE text + tool_calls + usage into valid Anthropic SSE sequence', async () => {
    const upstream = streamFromChunks([
      'data: {"choices":[{"delta":{"content":"Hello "}}]}\n\n',
      'data: {"choices":[{"delta":{"content":"world"}}]}\n\n',
      'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"id":"call_9","function":{"name":"ping","arguments":"{\\"x\\":"}}]}}]}\n\n',
      'data: {"choices":[{"delta":{"tool_calls":[{"index":0,"function":{"arguments":"1}"}}]},"finish_reason":"tool_calls"}]}\n\n',
      'data: {"choices":[],"usage":{"prompt_tokens":10,"completion_tokens":4}}\n\n',
      'data: [DONE]\n\n',
    ]);

    let combined = '';
    for await (const chunk of anthropicEventsFromOpenAI(upstream, 'test-model')) {
      combined += chunk;
    }

    const events = parseSseEvents(combined);
    const names = events.map((e) => e.event);
    assert.deepEqual(names, [
      'message_start',
      'content_block_start',
      'content_block_delta',
      'content_block_delta',
      'content_block_stop',
      'content_block_start',
      'content_block_delta',
      'content_block_delta',
      'content_block_stop',
      'message_delta',
      'message_stop',
    ]);

    const msgDelta = events[events.length - 2].data as Record<string, unknown>;
    assert.deepEqual(msgDelta.delta, { stop_reason: 'tool_use', stop_sequence: null });
    assert.deepEqual(msgDelta.usage, { output_tokens: 4 });
  });

  it('closes cleanly on mid-stream truncation without [DONE] marker', async () => {
    const truncated = streamFromChunks([
      'data: {"choices":[{"delta":{"content":"partial"}}]}\n\n',
      // Stream ends abruptly without finish_reason or [DONE]
    ]);

    let combined = '';
    for await (const chunk of anthropicEventsFromOpenAI(truncated, 'test-model')) {
      combined += chunk;
    }
    const events = parseSseEvents(combined);
    assert.equal(events[0].event, 'message_start');
    assert.equal(events[events.length - 1].event, 'message_stop');
  });

  it('propagates mid-stream abort errors cleanly without hanging', async () => {
    const encoder = new TextEncoder();
    let step = 0;
    const aborting = new ReadableStream<Uint8Array>({
      pull(controller) {
        if (step === 0) {
          step++;
          controller.enqueue(encoder.encode('data: {"choices":[{"delta":{"content":"hi"}}]}\n\n'));
        } else {
          controller.error(new Error('upstream connection reset'));
        }
      },
    });

    const received: string[] = [];
    await assert.rejects(
      async () => {
        for await (const chunk of anthropicEventsFromOpenAI(aborting, 'test-model')) {
          received.push(chunk);
        }
      },
      /upstream connection reset/,
    );
    assert.ok(received.length >= 2);
  });

  it('rejects truncated Anthropic upstream stream missing finish event in chatEventStream', async () => {
    const truncatedAnthropic = streamFromChunks([
      'event: message_start\ndata: {"type":"message_start","message":{"usage":{"input_tokens":3,"output_tokens":0}}}\n\n',
      'event: content_block_delta\ndata: {"type":"content_block_delta","index":0,"delta":{"type":"text_delta","text":"cut off"}}\n\n',
    ]);

    const outStream = chatEventStream(truncatedAnthropic, 'anthropic', 'claude-free');
    const reader = outStream.getReader();
    await assert.rejects(async () => {
      for (;;) {
        const { done } = await reader.read();
        if (done) break;
      }
    }, /Provider stream ended before the finish event/);
  });
});
