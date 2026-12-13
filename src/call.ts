/**
 * A graph's call to another relay: where it goes, and the outcome that
 * comes back on the caller's Response channel.
 */

import { channelDecoder, channelEncoder } from './codec.js';
import { FlezhaError, flezhaError } from './errors.js';
import { loadNative } from './native.js';
import type { ChannelCodec } from './types.js';

/**
 * The relay a `call` reaches: an instance (or a partition group, whose
 * member the request's key chooses) by its id, or an instance of a factory —
 * after a `keyBy`, the one whose id is the request's key, started with the
 * request unless `create` is false; without one, a new steps instance per
 * call. `channel` names the callee's entry channel; its first when absent.
 * `{ only }` is a routed end: each value is a `Routed` naming its own relay
 * and entry channel, an instance of one of the factories listed (at most 32).
 * A routed call starts no instance.
 */
export type CallTarget =
  | string
  | { target: string; channel?: string }
  | { factory: string; create?: boolean; channel?: string }
  | { only: string[] };

/**
 * One request of a routed end: the relay and entry channel it goes to, the
 * key that chooses a partition group's member, and the value, which is all
 * the call sends. A Response's request holds only that value.
 */
export interface Routed {
  relay: string;
  channel: string;
  key?: string;
  value: unknown;
}

/**
 * One channel a routed end may reach, in the shape `tools/list` on the
 * controller's MCP endpoint gives it, with its factory, its channel and the
 * argument holding the request value (`null`: the value's properties sit
 * beside `relay` and `key`).
 */
export interface Callable {
  name: string;
  description: string;
  inputSchema: Record<string, unknown>;
  factory: string;
  channel: string;
  argument: string | null;
}

/**
 * The request a model's tool call names: the entry of `callable` called
 * `name`, its `args` split into relay, key and value as the MCP endpoint
 * splits them. A name `callable` does not hold throws `relay.not_allowed`.
 */
export function routedFromTool(
  callable: Callable[],
  name: string,
  args: Record<string, unknown>,
): Routed {
  const entry = callable.find((c) => c.name === name);
  if (entry === undefined) {
    const only = [...new Set(callable.map((c) => c.factory))].join(', ');
    throw flezhaError('relay.not_allowed', { target: name, only });
  }
  const { relay, key, ...rest } = args;
  return {
    relay: typeof relay === 'string' ? relay : '',
    channel: entry.channel,
    ...(typeof key === 'string' ? { key } : {}),
    value: entry.argument === null ? rest : (rest[entry.argument] ?? null),
  };
}

export interface CallOptions {
  /** How long the caller waits at most, in milliseconds; `call.timeout` after it. */
  deadlineMs: number;
  /** The callee's channel whose output answers; its first output for the request when absent. */
  answerChannel?: string;
  /**
   * One codec for both directions: the request is written with it as `output`
   * writes, the answer read with it as `input` reads. JSON when absent.
   */
  codec?: ChannelCodec;
}

/**
 * The outcome of one call: the request as the call end wrote it, decoded
 * back, then either the callee's answer or the error that ended the call
 * (`call.timeout` among them), the callee's instance id and whether this call
 * started it.
 */
export type Response<Req, Ans> = {
  request: Req;
  target: string;
  created: boolean;
} & ({ ok: true; value: Ans } | { ok: false; error: FlezhaError });

/** The `call` link the core reads, closing the chain it ends. */
export interface CallLink {
  link: 'call';
  target?: string;
  factory?: string;
  only?: string[];
  deadline_ms: number;
  create: boolean;
  channel?: string;
  answer_channel?: string;
  response: string;
}

/** The link a `call` records, its Response channel named `response`. */
export function callLink(target: CallTarget, options: CallOptions, response: string): CallLink {
  const to = typeof target === 'string' ? { target } : target;
  return {
    link: 'call',
    ...('target' in to
      ? { target: to.target }
      : 'only' in to
        ? { only: to.only }
        : { factory: to.factory }),
    deadline_ms: options.deadlineMs,
    create: 'create' in to ? to.create !== false : !('only' in to),
    ...('channel' in to && to.channel !== undefined ? { channel: to.channel } : {}),
    ...(options.answerChannel === undefined ? {} : { answer_channel: options.answerChannel }),
    response,
  };
}

/** The last decoded Response's `[target, request, result]` lengths, `created` and `answered`. */
const parts = new Uint32Array(5);

/** The request encoder and the Response channel's decoder for one call's codec. */
export function callCodec(
  codec: ChannelCodec | undefined,
  channel: { name: string },
  routed = false,
): [(value: unknown) => Uint8Array, (bytes: Uint8Array) => Response<unknown, unknown>] {
  const decode = channelDecoder(codec ?? 'json', channel);
  const decodeResponse = (bytes: Uint8Array): Response<unknown, unknown> => {
    const data = Buffer.allocUnsafe(bytes.length);
    loadNative().responseDecode(bytes, data, parts);
    const [targetEnd, requestEnd] = [parts[0], parts[0] + parts[1]];
    const [end, created] = [requestEnd + parts[2], parts[3] === 1];
    const target = data.toString('utf8', 0, targetEnd);
    const sent = decode(data.subarray(targetEnd, requestEnd));
    const request = routed ? { relay: '', channel: '', value: sent } : sent;
    const head = { request, target, created };
    if (parts[4] === 0) {
      const error = FlezhaError.fromDocument(data.toString('utf8', requestEnd, end));
      return { ...head, ok: false, error: error as FlezhaError };
    }
    return { ...head, ok: true, value: decode(data.subarray(requestEnd, end)) };
  };
  return [channelEncoder(codec ?? 'json', channel), decodeResponse];
}
