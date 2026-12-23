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
import {
  loadFileDescriptorSetFromObject,
  loadSync,
  MessageTypeDefinition,
} from '../src/index';

describe('Field presence', () => {
  function load(oneofs: boolean) {
    return loadSync(__dirname + '/../../test_protos/presence.proto', {
      oneofs,
    }).Presence as MessageTypeDefinition<object, object>;
  }

  it('distinguishes omitted and explicitly set defaults on the wire', () => {
    const type = load(true);
    const wire = Buffer.from('080012001a003000', 'hex');
    const values = { flag: false, label: '', data: Buffer.alloc(0), number: 0 };
    assert.deepStrictEqual(type.serialize(values), wire);
    assert.deepStrictEqual(type.deserialize(wire), {
      ...values,
      choice: 'number',
    });
    assert.deepStrictEqual(type.deserialize(Buffer.alloc(0)), {});
    assert.strictEqual(type.serialize({}).length, 0);
  });

  it('respects oneofs for nested optional fields alongside packed values', () => {
    const wire = Buffer.from('2204080010002a08000000000000803f', 'hex');
    const child = { count: 0, value: 0 };
    const values = { children: [child], vector: [0, 1] };
    assert.deepStrictEqual(load(false).serialize(values), wire);
    assert.deepStrictEqual(load(false).deserialize(wire), values);
    assert.deepStrictEqual(load(true).deserialize(wire), {
      ...values,
      children: [{ ...child, _value: 'value' }],
    });
  });
});

describe('Descriptor objects from another protobufjs installation', () => {
  it('ignores inherited oneof indices', () => {
    const field = Object.assign(Object.create({ oneofIndex: 0 }), {
      name: 'count',
      number: 1,
      type: 5,
      label: 1,
    });
    const set = Object.assign(
      Object.create({
        $type: { fullName: '.google.protobuf.FileDescriptorSet' },
      }),
      {
        file: [
          {
            name: 'foreign.proto',
            syntax: 'proto3',
            messageType: [
              {
                name: 'Foreign',
                oneofDecl: [{ name: 'pick' }],
                field: [
                  field,
                  {
                    name: 'other',
                    number: 2,
                    type: 5,
                    label: 1,
                    oneofIndex: 0,
                  },
                ],
              },
            ],
          },
        ],
      }
    );
    const type = loadFileDescriptorSetFromObject(set, { oneofs: true })
      .Foreign as MessageTypeDefinition<object, object>;
    assert.deepStrictEqual(type.deserialize(Buffer.from('08011002', 'hex')), {
      count: 1,
      other: 2,
      pick: 'other',
    });
  });
});
