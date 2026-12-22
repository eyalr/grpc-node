/*
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

import * as assert from 'assert';
import { StreamDecoder } from '../src/stream-decoder';

describe('StreamDecoder complete frames', () => {
  const empty = Buffer.from([0, 0, 0, 0, 0]);
  const compressed = Buffer.from([1, 0, 0, 0, 2, 1, 2]);

  it('keeps output independent from input storage', () => {
    const input = Buffer.concat([empty, compressed]);
    const messages = new StreamDecoder(2).write(input);
    input.fill(255);
    assert.deepStrictEqual(messages, [empty, compressed]);
  });

  it('handles transitions between split and complete frames', () => {
    const input = Buffer.concat([compressed, empty, compressed, empty]);
    for (let i = 0; i <= input.length; i++) {
      const decoder = new StreamDecoder(-1);
      const messages = [
        ...decoder.write(input.subarray(0, i)),
        ...decoder.write(input.subarray(i)),
      ];
      assert.deepStrictEqual(messages, [compressed, empty, compressed, empty]);
    }
  });

  it('rejects an oversized frame after a complete frame', () => {
    const decoder = new StreamDecoder(1);
    assert.throws(
      () => decoder.write(Buffer.concat([empty, compressed])),
      /Received message larger than max \(2 vs 1\)/
    );
  });

  it('copies fragmented input and resumes at the next header', () => {
    const decoder = new StreamDecoder(65536);
    const frame = Buffer.alloc(65541, 42);
    frame[0] = 0;
    frame.writeUInt32BE(65536, 1);
    for (const [start, end] of [
      [0, 2],
      [2, 5],
      [5, 512],
      [512, 32768],
    ]) {
      const chunk = Buffer.from(frame.subarray(start, end));
      assert.deepStrictEqual(decoder.write(chunk), []);
      chunk.fill(0);
    }
    const tail = Buffer.concat([frame.subarray(32768), empty, compressed]);
    const messages = decoder.write(tail);
    tail.fill(0);
    assert.deepStrictEqual(messages, [frame, empty, compressed]);
  });

  it('bounds partial storage by received bytes with unlimited message size', () => {
    const decoder = new StreamDecoder(-1);
    const header = Buffer.from([0, 255, 255, 255, 255]);
    assert.deepStrictEqual(decoder.write(header), []);
    assert.ok(decoder['partial']!.length <= 1024);
    assert.deepStrictEqual(decoder.write(Buffer.alloc(4096)), []);
    assert.ok((decoder['partial']?.length ?? 0) <= 4096);
  });

  it('rejects oversize input as soon as a split header completes', () => {
    const decoder = new StreamDecoder(1);
    assert.deepStrictEqual(decoder.write(compressed.subarray(0, 4)), []);
    assert.throws(
      () => decoder.write(compressed.subarray(4, 5)),
      /Received message larger than max \(2 vs 1\)/
    );
  });

  it('joins deferred chunks before the next frame and releases them', () => {
    const decoder = new StreamDecoder(-1);
    const frame = Buffer.alloc(262149);
    frame.writeUInt32BE(262144, 1);
    const parts = [];
    for (let i = 0; i < frame.length; i += 8192) {
      const part = Buffer.alloc(Math.min(frame.length - i, 8192), i / 8192);
      if (i === 0) frame.copy(part, 0, 0, 5);
      part.copy(frame, i);
      parts.push(part);
    }
    for (const part of parts.slice(0, -1)) {
      assert.deepStrictEqual(decoder.write(part), []);
    }
    const messages = decoder.write(
      Buffer.concat([parts[parts.length - 1], empty])
    );
    for (const part of parts) part.fill(0);
    assert.deepStrictEqual(messages, [frame, empty]);
    assert.strictEqual(decoder['pending'], undefined);
  });
});
