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
import { gzipSync } from 'zlib';
import { CompressionFilter } from '../src/compression-filter';
import { Metadata } from '../src/metadata';

describe('CompressionFilter receiveMessage', () => {
  it('decodes direct and promised frames asynchronously', async () => {
    const filter = new CompressionFilter({}, {});
    const frame = Buffer.from([0, 0, 0, 0, 2, 65, 66]);
    const result = filter.receiveMessage(frame);
    assert.ok(result instanceof Promise);
    assert.strictEqual((await result).toString(), 'AB');
    const promised = await filter.receiveMessage(Promise.resolve(frame));
    assert.strictEqual(promised.toString(), 'AB');
    await assert.rejects(
      filter.receiveMessage(Promise.reject(new Error('upstream'))),
      /upstream/
    );
  });

  it('honors the frame flag when gzip is negotiated', async () => {
    const filter = new CompressionFilter({}, {});
    const metadata = new Metadata();
    metadata.set('grpc-encoding', 'gzip');
    filter.receiveMetadata(metadata);
    const plain = Buffer.from([0, 0, 0, 0, 1, 65]);
    assert.strictEqual((await filter.receiveMessage(plain)).toString(), 'A');
    const data = gzipSync('B');
    const header = Buffer.alloc(5);
    header[0] = 1;
    header.writeUInt32BE(data.length, 1);
    const compressed = Buffer.concat([header, data]);
    assert.strictEqual(
      (await filter.receiveMessage(compressed)).toString(),
      'B'
    );
  });
});
