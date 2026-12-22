/*
 * Copyright 2019 gRPC authors.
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

const HEADER_SIZE = 5;

export class StreamDecoder {
  private partial?: Buffer;
  private received = 0;
  private pending?: Buffer[];
  private queued = 0;
  // Includes the header. Zero until the full header has arrived.
  private frameSize = 0;

  constructor(private maxReadMessageLength: number) {}

  write(data: Buffer): Buffer[] {
    const result: Buffer[] = [];
    let offset = 0;
    while (offset < data.length) {
      if (this.frameSize === 0) {
        let size: number;
        if (this.received === 0 && data.length - offset >= HEADER_SIZE) {
          size = data.readUInt32BE(offset + 1);
        } else {
          const header = (this.partial ??= Buffer.allocUnsafe(HEADER_SIZE));
          const copied = data.copy(header, this.received, offset);
          this.received += copied;
          offset += copied;
          if (this.received < HEADER_SIZE) {
            break;
          }
          size = header.readUInt32BE(1);
        }
        if (
          this.maxReadMessageLength !== -1 &&
          size > this.maxReadMessageLength
        ) {
          throw new Error(
            `Received message larger than max (${size} vs ${this.maxReadMessageLength})`
          );
        }
        const length = HEADER_SIZE + size;
        if (this.received === 0 && length <= data.length - offset) {
          const frame = Buffer.allocUnsafe(length);
          data.copy(frame, 0, offset, offset + length);
          result.push(frame);
          offset += length;
          continue;
        }
        this.frameSize = length;
      }

      const end = Math.min(
        this.frameSize,
        this.received + data.length - offset
      );
      // Delay the final allocation until a fifth of the frame has arrived.
      // A declared size alone must not reserve a large buffer.
      if (this.frameSize > Math.min(end * 5, end * 2 + 65536)) {
        this.defer(data, offset, end);
        this.received = end;
        break;
      }
      if (this.partial?.length !== this.frameSize) {
        const frame = Buffer.allocUnsafe(this.frameSize);
        let position = 0;
        if (this.pending) {
          for (const chunk of this.pending) {
            position += chunk.copy(frame, position);
          }
          this.pending = undefined;
          this.queued = 0;
        }
        this.partial?.copy(frame, position, 0, this.received - position);
        this.partial = frame;
      }
      const count = end - this.received;
      data.copy(this.partial, this.received, offset, offset + count);
      offset += count;
      this.received = end;
      if (end === this.frameSize) {
        result.push(this.partial);
        this.partial = undefined;
        this.received = 0;
        this.frameSize = 0;
      }
    }
    return result;
  }

  // Keep large transport chunks until the destination can be allocated.
  // Coalesce small writes and avoid pinning oversized backing stores.
  private defer(data: Buffer, offset: number, end: number) {
    const used = this.received - this.queued;
    if (this.partial && end - this.queued <= this.partial.length) {
      data.copy(this.partial, used, offset);
      return;
    }
    const pending = (this.pending ??= []);
    if (this.partial) {
      pending.push(this.partial.subarray(0, used));
      this.partial = undefined;
      this.queued = this.received;
    }
    const length = data.length - offset;
    if (length >= 4096 && data.buffer.byteLength <= length * 2) {
      pending.push(offset === 0 ? data : data.subarray(offset));
      this.queued = end;
    } else if (length > 0) {
      const capacity = Math.max(length, Math.min(4096, 2 * end));
      this.partial = Buffer.allocUnsafe(capacity);
      data.copy(this.partial, 0, offset);
    }
  }
}
