/*
 * Copyright 2026 gRPC authors.
 *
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
 *
 */

import * as assert from 'assert';
import { StreamDecoder } from '../src/stream-decoder';

describe('StreamDecoder', () => {
  it('releases received fragments before the next frame starts', () => {
    const decoder = new StreamDecoder(-1);
    const first = Buffer.alloc(16384, 1);
    first.writeUInt32BE(16384, 1);
    const last = Buffer.alloc(5, 2);
    assert.deepStrictEqual(decoder.write(first), []);
    assert.deepStrictEqual(decoder.write(last), [Buffer.concat([first, last])]);

    // Check the references directly so the test does not depend on GC timing.
    assert.strictEqual(decoder['readPartialMessage'].length, 0);
    assert.notStrictEqual(decoder['readCompressFlag'].buffer, first.buffer);
  });

  it('keeps consecutive frames independent across split headers', () => {
    const decoder = new StreamDecoder(-1);
    const empty = Buffer.from([0, 0, 0, 0, 0]);
    const frame = Buffer.from([1, 0, 0, 0, 1, 3]);
    const input = Buffer.concat([empty, frame, empty]);
    for (let i = 0; i <= input.length; i++) {
      const out = decoder.write(input.subarray(0, i));
      out.push(...decoder.write(input.subarray(i)));
      assert.deepStrictEqual(out, [empty, frame, empty]);
    }
  });
});
