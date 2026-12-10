// A server that refuses every call with `feature_not_in_variant`, in the shape
// each protocol gives a refusal:
//
// - Connect unary: a 501 with the error as a JSON body;
// - Connect server stream: a 200 whose end-of-stream frame carries the error;
// - gRPC-Web: a 200 whose trailer frame carries `grpc-status: 12` and the
//   `google.rpc.Status` with the `ErrorInfo` detail.
//
// The three are different on the wire and have to come out of the SDK as the
// same typed error, which is what the suites that start this server assert.

import { create, toBinary } from '@bufbuild/protobuf';
import { BinaryWriter, WireType } from '@bufbuild/protobuf/wire';
import { ErrorInfoSchema } from '@loams/proto/errors';
import { createServer, type Server } from 'node:http';
import type { AddressInfo } from 'node:net';

/** A running refusal server, and how to stop it. */
export interface RefusalServer {
  readonly endpoint: string;
  /** The paths it was asked for, in order. */
  readonly seen: string[];
  stop(): Promise<void>;
}

const INFO = toBinary(
  ErrorInfoSchema,
  create(ErrorInfoSchema, {
    reason: 'feature_not_in_variant',
    metadata: { variant: 'standard' },
  }),
);

/** Base64 without padding, which is what Connect and gRPC-Web send. */
function base64(bytes: Uint8Array): string {
  return Buffer.from(bytes).toString('base64').replace(/=+$/, '');
}

/** One length-prefixed frame with the given flags. */
function frame(flags: number, payload: Uint8Array): Buffer {
  const head = Buffer.alloc(5);
  head.writeUInt8(flags, 0);
  head.writeUInt32BE(payload.length, 1);
  return Buffer.concat([head, Buffer.from(payload)]);
}

/** The Connect error object, as both the unary body and the end-stream frame
 * carry it. */
function connectError(message: string) {
  return {
    code: 'unimplemented',
    message,
    details: [{ type: ErrorInfoSchema.typeName, value: base64(INFO) }],
  };
}

/** `google.rpc.Status { code: 12, message, details: [Any(ErrorInfo)] }`. */
function grpcStatus(message: string): Uint8Array {
  const any = new BinaryWriter()
    .tag(1, WireType.LengthDelimited)
    .string(`type.googleapis.com/${ErrorInfoSchema.typeName}`)
    .tag(2, WireType.LengthDelimited)
    .bytes(INFO)
    .finish();
  return new BinaryWriter()
    .tag(1, WireType.Varint)
    .int32(12)
    .tag(2, WireType.LengthDelimited)
    .string(message)
    .tag(3, WireType.LengthDelimited)
    .bytes(any)
    .finish();
}

export async function startRefusalServer(): Promise<RefusalServer> {
  const seen: string[] = [];
  const server: Server = createServer((request, response) => {
    const path = request.url ?? '';
    seen.push(path);
    request.resume();
    request.on('end', () => {
      const contentType = String(request.headers['content-type'] ?? '');
      const message = `${path.slice(1)} is not in the standard variant`;
      if (contentType.startsWith('application/grpc-web')) {
        const trailers =
          'grpc-status: 12\r\n' +
          `grpc-message: ${encodeURIComponent(message)}\r\n` +
          `grpc-status-details-bin: ${base64(grpcStatus(message))}\r\n`;
        response.writeHead(200, { 'content-type': contentType });
        response.end(frame(0x80, Buffer.from(trailers, 'ascii')));
        return;
      }
      if (contentType.startsWith('application/connect+')) {
        const end = JSON.stringify({ error: connectError(message) });
        response.writeHead(200, { 'content-type': contentType });
        response.end(frame(0x02, Buffer.from(end, 'utf8')));
        return;
      }
      response.writeHead(501, { 'content-type': 'application/json' });
      response.end(JSON.stringify(connectError(message)));
    });
  });
  await new Promise<void>((resolve) => server.listen(0, '127.0.0.1', resolve));
  const { port } = server.address() as AddressInfo;
  return {
    endpoint: `http://127.0.0.1:${port}`,
    seen,
    stop: () =>
      new Promise((resolve) => {
        server.close(() => resolve());
        server.closeAllConnections();
      }),
  };
}
