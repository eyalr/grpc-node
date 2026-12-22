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
});
