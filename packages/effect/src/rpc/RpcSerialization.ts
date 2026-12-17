/**
 * Serializes RPC protocol messages for transports.
 *
 * `RpcSerialization` is the boundary between `RpcMessage` envelopes and the
 * bytes or strings carried by a transport. This module provides built-in
 * serializers for JSON, newline-delimited JSON, JSON-RPC 2.0, and SchemaBinary,
 * including framed formats that can decode multiple messages
 * from streaming chunks.
 *
 * @stability unstable
 * @since 4.0.0
 */
import * as Context from "../Context.ts"
import * as Data from "../Data.ts"
import * as SchemaBinary from "../encoding/SchemaBinary.ts"
import * as Layer from "../Layer.ts"
import * as Predicate from "../Predicate.ts"
import { hasProperty } from "../Predicate.ts"
import * as Schema from "../Schema.ts"
import * as RpcMessage from "./RpcMessage.ts"

/**
 * Builds the codec used to fill the `unknown` holes of RPC protocol messages,
 * such as request payloads, stream chunks, exits, and defects.
 *
 * **Details**
 *
 * The envelope around the hole is framed by {@link Parser}, which never sees the
 * schema. JSON based serializations return `Schema.toCodecJson`, so the encoded
 * hole is JSON. Other serializations may encode the hole as bytes; both fit the
 * `unknown` hole, so `RpcSerialization` has no type parameter.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export type CodecFor = <S extends Schema.Top>(
  schema: S
) => Schema.Codec<S["Type"], unknown, S["DecodingServices"], S["EncodingServices"]>

const codecForJson = Schema.toCodecJson as CodecFor

// shared by every parser that decodes whole frames, so creating a parser does
// not pay for a native TextDecoder
let sharedTextDecoder: TextDecoder | undefined
const decodeText = (bytes: Uint8Array): string => (sharedTextDecoder ??= new TextDecoder()).decode(bytes)

/**
 * Service that describes how RPC protocol messages are encoded and decoded,
 * including the content type and whether the serialization format provides
 * message framing.
 *
 * **When to use**
 *
 * Use to provide the serialization boundary shared by RPC clients and servers
 * for a chosen wire format.
 *
 * @stability unstable
 * @category services
 * @since 4.0.0
 */
export class RpcSerialization extends Context.Service<RpcSerialization, {
  makeUnsafe(options?: {
    /**
     * Receives errors for malformed NDJSON frames and invalid JSON-RPC messages
     * while allowing valid frames and batch entries to decode. Other decoding
     * failures still throw.
     */
    readonly onDecodeError?: ((error: unknown) => void) | undefined
  }): Parser
  readonly contentType: string
  readonly includesFraming: boolean
  readonly codecFor: CodecFor
  /**
   * Whether the peer understands Effect RPC control messages such as pings,
   * acknowledgements and interrupts. Defaults to `true`. When `false`,
   * socket clients skip pings and complete discarded calls after writing.
   * HTTP clients complete discarded calls on a 2xx response status without
   * waiting for the response body.
   *
   * @since 4.2.1
   */
  readonly supportsControlMessages?: boolean | undefined
  /**
   * Builds the response for a request that the server rejects before it
   * reaches a handler, such as an unknown tag or a payload that fails to
   * decode. `requestId` is `undefined` when the request has no usable id. When
   * omitted, the server answers with the rejection message as a defect.
   *
   * @since 4.2.2
   */
  readonly invalidRequestResponse?:
    | ((invalid: {
      readonly reason: InvalidRequestReason
      readonly message: string
      readonly requestId: string | number | undefined
    }) => RpcMessage.FromServerEncoded)
    | undefined
}>()("effect/rpc/RpcSerialization") {}

/**
 * A stateful parser for an RPC serialization format, able to decode input
 * chunks into protocol messages and encode messages for transport.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export interface Parser {
  readonly decode: (data: Uint8Array | string) => ReadonlyArray<unknown>
  readonly encode: (response: unknown) => Uint8Array | string | undefined
}

/**
 * Why a server rejects a request before it reaches a handler.
 *
 * @stability unstable
 * @category models
 * @since 4.2.2
 */
export type InvalidRequestReason = "UnknownTag" | "InvalidPayload" | "InvalidHeaders" | "InvalidId"

/**
 * Error raised when a streaming parser retains more data than its configured
 * buffer limit, or when SchemaBinary encodes a frame over its limit.
 *
 * @stability unstable
 * @category errors
 * @since 4.0.0
 */
export class MaxBufferSizeExceeded extends Data.TaggedError("MaxBufferSizeExceeded")<{
  readonly maxBufferSize: number
}> {
  override get message() {
    return `RPC serialization buffer exceeded the maximum size of ${this.maxBufferSize}`
  }
}

/**
 * Error raised when a non-empty NDJSON frame is not valid JSON.
 * The `cause` field preserves the original JSON parsing error.
 *
 * @stability unstable
 * @category errors
 * @since 4.0.0
 */
export class NdjsonDecodeError extends Data.TaggedError("NdjsonDecodeError")<{
  readonly cause: unknown
}> {}

/**
 * Error reported to `onDecodeError` when valid JSON is not a JSON-RPC message
 * or batch, such as `42`, `{}` or `[]`, or is refused by the `batches` or
 * `strictIds` options of the JSON-RPC serializations.
 *
 * @stability unstable
 * @category errors
 * @since 4.2.0
 */
export class JsonRpcDecodeError extends Data.TaggedError("JsonRpcDecodeError")<{}> {}

/**
 * Options shared by streaming RPC serialization formats.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export interface StreamOptions {
  /**
   * Maximum number of bytes or string code units retained for an incomplete frame.
   * The default is 16 MiB. Use `"unbounded"` to disable the limit.
   */
  readonly maxBufferSize?: number | "unbounded" | undefined
}

const defaultMaxBufferSize = 16 * 1024 * 1024

const isBufferSizeExceeded = (
  bufferSize: number,
  maxBufferSize: number | "unbounded"
): maxBufferSize is number => maxBufferSize !== "unbounded" && bufferSize > maxBufferSize

/**
 * JSON RPC serialization for whole message payloads. It does not include
 * message framing, so it is intended for transports that frame responses
 * themselves.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export const json: RpcSerialization["Service"] = RpcSerialization.of({
  contentType: "application/json",
  includesFraming: false,
  codecFor: codecForJson,
  makeUnsafe: () => ({
    decode: (bytes) => {
      const decoded = JSON.parse(typeof bytes === "string" ? bytes : decodeText(bytes))
      return Array.isArray(decoded) ? decoded : [decoded]
    },
    encode: (response) => JSON.stringify(response)
  })
})

/**
 * Serializes RPC protocol messages as newline-delimited JSON, framing each message
 * with a trailing newline.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export const makeNdjson = (options?: StreamOptions): RpcSerialization["Service"] => {
  const maxBufferSize = options?.maxBufferSize ?? defaultMaxBufferSize
  return RpcSerialization.of({
    contentType: "application/x-ndjson",
    includesFraming: true,
    codecFor: codecForJson,
    makeUnsafe: (options) => {
      const onDecodeError = options?.onDecodeError
      // lazily created: string transports never need byte decoding
      let decoder: TextDecoder | undefined
      let buffer = ""
      const failMaxBufferSize = (maxBufferSize: number): never => {
        buffer = ""
        decoder = undefined
        throw new MaxBufferSizeExceeded({ maxBufferSize })
      }
      return ({
        decode: (bytes) => {
          buffer += typeof bytes === "string" ? bytes : (decoder ??= new TextDecoder()).decode(bytes, { stream: true })
          let position = 0
          let nlIndex = buffer.indexOf("\n", position)
          const items: Array<unknown> = []
          while (nlIndex !== -1) {
            if (isBufferSizeExceeded(nlIndex - position, maxBufferSize)) {
              failMaxBufferSize(maxBufferSize)
            }
            const line = buffer.slice(position, buffer[nlIndex - 1] === "\r" ? nlIndex - 1 : nlIndex)
            position = nlIndex + 1
            if (line.length > 0) {
              try {
                items.push(JSON.parse(line))
              } catch (cause) {
                if (/^[ \t]*$/.test(line)) continue
                const error = new NdjsonDecodeError({ cause })
                if (onDecodeError === undefined) {
                  buffer = ""
                  decoder = undefined
                  throw error
                }
                onDecodeError(error)
              }
            }
            nlIndex = buffer.indexOf("\n", position)
          }
          buffer = buffer.slice(position)
          if (isBufferSizeExceeded(buffer.length, maxBufferSize)) {
            failMaxBufferSize(maxBufferSize)
          }
          return items
        },
        encode: (response) => {
          if (Array.isArray(response)) {
            if (response.length === 0) return undefined
            let data = ""
            for (let i = 0; i < response.length; i++) {
              data += JSON.stringify(response[i]) + "\n"
            }
            return data
          }
          return JSON.stringify(response) + "\n"
        }
      })
    }
  })
}

/**
 * Default newline-delimited JSON RPC serialization.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export const ndjson: RpcSerialization["Service"] = makeNdjson()

/**
 * Maps request cancellation to a notification of a protocol built on JSON-RPC
 * 2.0, for the JSON-RPC serializations.
 *
 * **Details**
 *
 * Interrupting a client call writes the `method` notification. Receiving it
 * interrupts the handler of the request it names. That request is then
 * answered with `error` when it ends interrupted, and as usual when it ends
 * another way. Without `error`, nothing is written for it.
 *
 * `params` builds the notification params and `requestId` reads them back.
 * They default to `{ requestId }`.
 *
 * **Gotchas**
 *
 * A cancellation only reaches a request received on the same connection, so
 * it does not cross HTTP requests.
 *
 * **Example** (Cancelling requests like the Agent Client Protocol)
 *
 * ```ts
 * import { RpcSerialization } from "effect/rpc"
 *
 * const SerializationLive = RpcSerialization.layerNdJsonRpc({
 *   strict: true,
 *   cancellation: {
 *     method: "$/cancel_request",
 *     error: { code: -32800, message: "Request cancelled" }
 *   }
 * })
 * ```
 *
 * @stability unstable
 * @category serialization
 * @since 4.2.2
 */
export interface JsonRpcCancellation {
  readonly method: string
  readonly params?: ((requestId: string | number) => unknown) | undefined
  readonly requestId?: ((params: unknown) => string | number | undefined) | undefined
  readonly error?:
    | { readonly code: number; readonly message: string; readonly data?: unknown }
    | undefined
}

/**
 * Creates a JSON-RPC 2.0 serialization for RPC protocol messages without
 * additional message framing.
 *
 * **Details**
 *
 * Set `controlMessages` to `false` so `@effect/rpc/*` methods are not
 * decoded as RPC control messages.
 *
 * Set `strict` to `true` for plain JSON-RPC 2.0 peers. See {@link ndJsonRpc}
 * for what it changes, and for the `batches`, `strictIds` and `cancellation`
 * options.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export const jsonRpc = (options?: {
  readonly contentType?: string | undefined
  readonly controlMessages?: boolean | undefined
  readonly strict?: boolean | undefined
  readonly batches?: boolean | undefined
  readonly strictIds?: boolean | undefined
  readonly cancellation?: JsonRpcCancellation | undefined
}): RpcSerialization["Service"] =>
  RpcSerialization.of({
    contentType: options?.contentType ?? "application/json",
    includesFraming: false,
    codecFor: codecForJson,
    supportsControlMessages: options?.strict !== true,
    invalidRequestResponse: options?.strict === true ? jsonRpcInvalidRequestResponse : undefined,
    makeUnsafe: (parserOptions) => {
      const strict = options?.strict === true
      const parserState: JsonRpcParserState = {
        controlMessages: !strict && (options?.controlMessages ?? true),
        strict,
        batches: options?.batches !== false,
        strictIds: options?.strictIds === true,
        onDecodeError: parserOptions?.onDecodeError,
        cancellation: options?.cancellation,
        inFlight: new Map()
      }
      const batches: JsonRpcBatches = new Map()
      return {
        decode: (bytes) => {
          const decoded: unknown = JSON.parse(
            typeof bytes === "string" ? bytes : decodeText(bytes)
          )
          return decodeJsonRpcRaw(decoded, batches, parserState)
        },
        encode: (response) => {
          const frames = encodeJsonRpcFrames(response as any, batches, parserState)
          if (frames.length === 0) return undefined
          return JSON.stringify(frames.length === 1 ? frames[0] : frames.flat())
        }
      }
    }
  })

/**
 * Creates a newline-delimited JSON-RPC 2.0 serialization for RPC protocol
 * messages.
 *
 * **Details**
 *
 * Set `controlMessages` to `false` so `@effect/rpc/*` methods are not
 * decoded as RPC control messages.
 *
 * Set `strict` to `true` for plain JSON-RPC 2.0 peers, such as MCP clients
 * and servers:
 *
 * - Requests contain `jsonrpc`, `id`, `method` and `params`. Discarded calls
 *   become notifications without an `id`.
 * - Payloads must encode to an object or array, as JSON-RPC requires for
 *   `params`. A void payload omits `params`; a void success sends `result: null`.
 * - Failures use the first typed error with an integer `code` and string
 *   `message`, plus optional `data`. Other failures send code `-32603` with
 *   message `Internal error`.
 * - A request the server rejects before dispatch is answered with code
 *   `-32601` for an unknown method, `-32602` for params that fail to decode,
 *   and `-32600` with a `null` id for an id that is not a string or number.
 *   The reason is not sent.
 * - A handler defect is answered with code `-32603` under the id of its
 *   request, as if the server had set `disableFatalDefects`.
 * - Control messages and stream chunks are not written. Stream RPCs are
 *   unsupported.
 * - Decoding ignores Effect-only extensions, including headers, trace fields,
 *   discard flags, stream chunks and encoded causes.
 *
 * Protocols built on JSON-RPC often narrow it. Set `batches` to `false` to
 * refuse a JSON array, and `strictIds` to `true` to refuse a request whose
 * `id` is not a string or a safe integer, such as `null`, `1.5` or an integer
 * above 2^53, which JSON parsing cannot return exactly. A refused
 * message is not dispatched and does not affect the messages sent with it. It
 * is reported to `onDecodeError` as a {@link JsonRpcDecodeError}, and servers
 * answer it with code `-32600` and a `null` id. `batches` only refuses what is
 * received: a client that batches its HTTP requests still sends arrays.
 *
 * Set `cancellation` to send and receive request cancellation as a
 * notification. See {@link JsonRpcCancellation}.
 *
 * @stability unstable
 * @category serialization
 * @since 4.0.0
 */
export const ndJsonRpc = (options?: {
  readonly contentType?: string | undefined
  readonly maxBufferSize?: number | "unbounded" | undefined
  readonly controlMessages?: boolean | undefined
  readonly strict?: boolean | undefined
  readonly batches?: boolean | undefined
  readonly strictIds?: boolean | undefined
  readonly cancellation?: JsonRpcCancellation | undefined
}): RpcSerialization["Service"] =>
  RpcSerialization.of({
    contentType: options?.contentType ?? "application/json-rpc",
    includesFraming: true,
    codecFor: codecForJson,
    supportsControlMessages: options?.strict !== true,
    invalidRequestResponse: options?.strict === true ? jsonRpcInvalidRequestResponse : undefined,
    makeUnsafe: (parserOptions) => {
      const parser = makeNdjson({ maxBufferSize: options?.maxBufferSize }).makeUnsafe(parserOptions)
      const strict = options?.strict === true
      const parserState: JsonRpcParserState = {
        controlMessages: !strict && (options?.controlMessages ?? true),
        strict,
        batches: options?.batches !== false,
        strictIds: options?.strictIds === true,
        onDecodeError: parserOptions?.onDecodeError,
        cancellation: options?.cancellation,
        inFlight: new Map()
      }
      const batches: JsonRpcBatches = new Map()
      return ({
        decode: (bytes) => {
          const frames = parser.decode(bytes)
          if (frames.length === 0) return []
          const messages: Array<RpcMessage.FromClientEncoded | RpcMessage.FromServerEncoded> = []
          for (let i = 0; i < frames.length; i++) {
            messages.push(...decodeJsonRpcRaw(frames[i], batches, parserState))
          }
          return messages
        },
        encode: (response) => {
          const frames = encodeJsonRpcFrames(response as any, batches, parserState)
          // Keep each batch response on one line.
          return frames.length === 0 ? undefined : parser.encode(frames)
        }
      })
    }
  })

interface JsonRpcParserState {
  readonly controlMessages: boolean
  readonly strict: boolean
  readonly batches: boolean
  readonly strictIds: boolean
  readonly onDecodeError: ((error: unknown) => void) | undefined
  readonly cancellation: JsonRpcCancellation | undefined
  // The requests received and not yet answered, and whether the peer cancelled them.
  readonly inFlight: Map<string | number, boolean>
}

// The responses of a batch, already encoded. `undefined` marks one that is not written.
type JsonRpcBatches = Map<string | number, {
  readonly size: number
  readonly responses: Map<string | number, JsonRpcMessage | undefined>
}>

const cancelledRequestId = (params: unknown): string | number | undefined => {
  const requestId = hasProperty(params, "requestId") ? params.requestId : undefined
  return typeof requestId === "string" || typeof requestId === "number" ? requestId : undefined
}

// A message refused by `batches` or `strictIds` is dropped, with or without a handler.
const refuseJsonRpcMessage = (options: JsonRpcParserState): void => {
  options.onDecodeError?.(new JsonRpcDecodeError())
}

function decodeJsonRpcRaw(
  decoded: unknown,
  batches: JsonRpcBatches,
  options: JsonRpcParserState
) {
  const onDecodeError = options.onDecodeError
  // Without a handler, keep decoding every object as before.
  const isMessage = onDecodeError === undefined ? Predicate.isObject : isJsonRpcMessage
  if (Array.isArray(decoded)) {
    if (!options.batches) {
      refuseJsonRpcMessage(options)
      return []
    }
    if (decoded.length === 0) {
      onDecodeError?.(new JsonRpcDecodeError())
      return []
    }
    const batch = {
      size: 0,
      responses: new Map<string | number, JsonRpcMessage | undefined>()
    }
    const messages: Array<RpcMessage.FromClientEncoded | RpcMessage.FromServerEncoded> = []
    for (let i = 0; i < decoded.length; i++) {
      const item = decoded[i]
      if (!isMessage(item)) {
        onDecodeError?.(new JsonRpcDecodeError())
        continue
      }
      const message = decodeJsonRpcMessage(item as unknown as JsonRpcMessage, options)
      if (message === undefined) continue
      messages.push(message)
      if (message._tag === "Request" && !message.isNotification) {
        batch.size++
        batches.set(message.id, batch)
      }
    }
    return messages
  }
  if (isMessage(decoded)) {
    const message = decodeJsonRpcMessage(decoded as unknown as JsonRpcMessage, options)
    return message === undefined ? [] : [message]
  }
  onDecodeError?.(new JsonRpcDecodeError())
  return []
}

// Accept null results, but do not let inherited properties identify a message.
const isJsonRpcMessage = (u: unknown): u is { [x: PropertyKey]: unknown } =>
  Predicate.isObject(u) && (Object.hasOwn(u, "method") || Object.hasOwn(u, "result") || Object.hasOwn(u, "error"))

const isStrictJsonRpcId = (id: unknown): boolean => typeof id === "string" || Number.isSafeInteger(id)

// Returns `undefined` when the message is not dispatched.
function decodeJsonRpcMessage(
  decoded: JsonRpcMessage,
  options: JsonRpcParserState
): RpcMessage.FromClientEncoded | RpcMessage.FromServerEncoded | undefined {
  const { controlMessages, strict } = options
  if (Object.hasOwn(decoded, "method")) {
    const request = decoded as JsonRpcRequest
    if (
      controlMessages && Predicate.isNullish(request.id) && Predicate.isString(request.method) &&
      request.method.startsWith("@effect/rpc/")
    ) {
      const tag = request.method.slice("@effect/rpc/".length) as
        | RpcMessage.FromServerEncoded["_tag"]
        | Exclude<RpcMessage.FromClientEncoded["_tag"], "Request">
      const requestId = (request as any).params?.requestId
      return requestId !== undefined ?
        {
          _tag: tag,
          requestId
        } as any :
        { _tag: tag } as any
    }
    if (options.strictIds && Object.hasOwn(request, "id") && !isStrictJsonRpcId(request.id)) {
      refuseJsonRpcMessage(options)
      return undefined
    }
    const cancellation = options.cancellation
    if (cancellation !== undefined) {
      if (Object.hasOwn(request, "id")) {
        const id = request.id ?? ""
        if (typeof id === "string" || typeof id === "number") options.inFlight.set(id, false)
      } else if (request.method === cancellation.method) {
        const requestId = (cancellation.requestId ?? cancelledRequestId)(request.params)
        // Only a request that is still running can be cancelled.
        if (requestId === undefined || options.inFlight.get(requestId) !== false) return undefined
        options.inFlight.set(requestId, true)
        return { _tag: "Interrupt", requestId }
      }
    }
    return {
      _tag: "Request",
      id: request.id ?? "",
      tag: request.method,
      payload: request.params ?? null,
      headers: (!strict && request.headers) || [],
      ...(Predicate.hasProperty(request, "id") ? {} : { isNotification: true as const }),
      ...(!strict && request.discard === true ? { discard: true as const } : {}),
      ...(!strict && request.spanId ?
        {
          traceId: request.traceId,
          spanId: request.spanId!,
          sampled: request.sampled!
        } :
        {})
    }
  }
  const response = decoded as JsonRpcResponse
  const error = Object.hasOwn(response, "error") ? response.error : undefined
  if (!strict) {
    if (error?._tag === "Defect") {
      return { _tag: "Defect", defect: error.data }
    } else if (Object.hasOwn(response, "chunk") && response.chunk === true) {
      return {
        _tag: "Chunk",
        requestId: response.id ?? "",
        values: response.result as any
      }
    }
  }
  return {
    _tag: "Exit",
    requestId: response.id ?? "",
    exit: error != null ?
      {
        _tag: "Failure",
        cause: !strict && error._tag === "Cause" ?
          error.data as any :
          [{
            _tag: "Fail",
            error
          }]
      } :
      {
        _tag: "Success",
        value: response.result
      }
  }
}

function encodeJsonRpcRaw(
  response: RpcMessage.FromServerEncoded | RpcMessage.FromClientEncoded,
  batches: JsonRpcBatches,
  state: JsonRpcParserState
): JsonRpcMessage | Array<JsonRpcMessage> | undefined {
  const message = encodeJsonRpcMessage(response, state)
  if (response._tag !== "Exit") {
    return message
  }
  const batch = batches.get(response.requestId)
  if (batch) {
    batches.delete(response.requestId)
    batch.responses.set(response.requestId, message)
    if (batch.size === batch.responses.size) {
      const messages = Array.from(batch.responses.values()).filter((message) => message !== undefined)
      return messages.length === 0 ? undefined : messages
    }
    return undefined
  }
  return message
}

// Each frame is a single message or a completed batch.
function encodeJsonRpcFrames(
  response:
    | RpcMessage.FromServerEncoded
    | RpcMessage.FromClientEncoded
    | Array<RpcMessage.FromServerEncoded | RpcMessage.FromClientEncoded>,
  batches: JsonRpcBatches,
  state: JsonRpcParserState
): Array<JsonRpcMessage | Array<JsonRpcMessage>> {
  const responses = Array.isArray(response) ? response : [response]
  const frames: Array<JsonRpcMessage | Array<JsonRpcMessage>> = []
  for (let i = 0; i < responses.length; i++) {
    const frame = encodeJsonRpcRaw(responses[i], batches, state)
    if (frame !== undefined) frames.push(frame)
  }
  return frames
}

function encodeJsonRpcMessage(
  response: RpcMessage.FromServerEncoded | RpcMessage.FromClientEncoded,
  { cancellation, inFlight, strict }: JsonRpcParserState
): JsonRpcMessage | undefined {
  switch (response._tag) {
    case "Request":
      if (strict) {
        return {
          jsonrpc: "2.0",
          method: response.tag,
          ...(response.payload == null ? {} : { params: response.payload }),
          ...(response.isNotification || response.discard ? {} : { id: response.id })
        }
      }
      return {
        jsonrpc: "2.0",
        method: response.tag,
        params: response.payload,
        // a JSON-RPC notification is a request without an id
        ...(response.isNotification ? {} : { id: response.id }),
        ...(response.headers?.length > 0 ? { headers: response.headers } : {}),
        ...(response.discard ? { discard: true } : {}),
        traceId: response.traceId,
        spanId: response.spanId,
        sampled: response.sampled
      }
    case "Interrupt":
      if (cancellation !== undefined) {
        return {
          jsonrpc: "2.0",
          method: cancellation.method,
          params: cancellation.params ? cancellation.params(response.requestId) : { requestId: response.requestId }
        }
      }
      return strict ? undefined : {
        jsonrpc: "2.0",
        method: "@effect/rpc/Interrupt",
        params: { requestId: response.requestId }
      }
    case "Ping":
    case "Pong":
    case "Ack":
    case "Eof":
      return strict ? undefined : {
        jsonrpc: "2.0",
        method: `@effect/rpc/${response._tag}`,
        params: "requestId" in response ? { requestId: response.requestId } : undefined
      }
    case "Chunk":
      return strict ? undefined : {
        jsonrpc: "2.0",
        chunk: true,
        id: response.requestId,
        result: response.values
      }
    case "Exit": {
      if (cancellation !== undefined) {
        const wasCancelled = inFlight.get(response.requestId)
        inFlight.delete(response.requestId)
        if (wasCancelled === undefined) {
          // A cancellation that raced the answer interrupts a request that is already answered.
          if (isInterrupted(response.exit)) return undefined
        } else if (wasCancelled) {
          if (cancellation.error === undefined) return undefined
          if (isInterrupted(response.exit)) {
            return { jsonrpc: "2.0", id: response.requestId, error: cancellation.error }
          }
        }
      }
      if (response.exit._tag === "Success") {
        return {
          jsonrpc: "2.0",
          id: response.requestId ?? undefined,
          // Preserve the required result member for void successes.
          result: response.exit.value ?? null
        } as any
      }
      if (strict) {
        return { jsonrpc: "2.0", id: response.requestId, error: toJsonRpcError(response.exit.cause) }
      }
      const failure = response.exit.cause.find((failure) => failure._tag === "Fail")
      const error = failure?._tag === "Fail" ? failure.error : undefined
      return {
        jsonrpc: "2.0",
        id: response.requestId ?? undefined,
        error: {
          _tag: "Cause",
          code: error && Predicate.hasProperty(error, "code") ? Number(error.code) : 0,
          message: error && hasProperty(error, "message")
            ? error.message
            : JSON.stringify(response.exit.cause),
          data: response.exit.cause
        }
      } as any
    }
    case "Defect": {
      const error = jsonRpcDecodeError(response.defect)
      return {
        jsonrpc: "2.0",
        id: null,
        error: error ?? (strict ? internalError : { _tag: "Defect", ...internalError, data: response.defect })
      }
    }
    case "ClientProtocolError":
      return {} as never
  }
}

const isInterrupted = (exit: RpcMessage.ExitEncoded<unknown, unknown>): boolean =>
  exit._tag === "Failure" && exit.cause.length > 0 && exit.cause.every((failure) => failure._tag === "Interrupt")

const jsonRpcInternalError = -32603

const jsonRpcDecodeError = (defect: unknown): JsonRpcError | undefined => {
  const name = hasProperty(defect, "name") ? defect.name : undefined
  return name === "NdjsonDecodeError"
    ? { code: -32700, message: "Parse error" }
    : name === "JsonRpcDecodeError"
    ? { code: -32600, message: "Invalid Request" }
    : undefined
}

const internalError: JsonRpcError = { code: jsonRpcInternalError, message: "Internal error" }

type InvalidRequest = Parameters<NonNullable<RpcSerialization["Service"]["invalidRequestResponse"]>>[0]

const jsonRpcInvalidRequestErrors: Record<InvalidRequestReason, JsonRpcError> = {
  UnknownTag: { code: -32601, message: "Method not found" },
  InvalidPayload: { code: -32602, message: "Invalid params" },
  InvalidHeaders: { code: -32600, message: "Invalid Request" },
  InvalidId: { code: -32600, message: "Invalid Request" }
}

// Encoded as `jsonRpcDecodeError` reads it, so it is answered with a `null` id.
const invalidRequestDefect: RpcMessage.FromServerEncoded = RpcMessage.ResponseDefectEncoded({
  name: "JsonRpcDecodeError",
  message: ""
})

const jsonRpcInvalidRequestResponse = (invalid: InvalidRequest): RpcMessage.FromServerEncoded =>
  invalid.requestId === undefined ? invalidRequestDefect : {
    _tag: "Exit",
    requestId: invalid.requestId,
    exit: {
      _tag: "Failure",
      cause: [{ _tag: "Fail", error: jsonRpcInvalidRequestErrors[invalid.reason] }]
    }
  }

const toJsonRpcError = (
  cause: Extract<RpcMessage.ExitEncoded<unknown, unknown>, { readonly _tag: "Failure" }>["cause"]
): JsonRpcError => {
  for (const failure of cause) {
    if (failure._tag !== "Fail") continue
    const e = failure.error
    if (
      hasProperty(e, "code") && Number.isInteger(e.code) && hasProperty(e, "message") &&
      Predicate.isString(e.message)
    ) {
      return {
        code: e.code as number,
        message: e.message,
        ...(hasProperty(e, "data") && e.data !== undefined ? { data: e.data } : {})
      }
    }
  }
  return internalError
}

interface JsonRpcError {
  readonly code: number
  readonly message: string
  readonly data?: unknown
}

interface JsonRpcRequest {
  readonly jsonrpc: "2.0"
  readonly id?: number | string | null
  readonly method: string
  readonly params?: unknown
  readonly headers?: ReadonlyArray<[string, string]>
  readonly discard?: true
  readonly traceId?: string
  readonly spanId?: string
  readonly sampled?: boolean
}

interface JsonRpcResponse {
  readonly jsonrpc: "2.0"
  readonly id?: number | string | null
  readonly result?: unknown
  readonly chunk?: boolean
  readonly error?: {
    readonly code: number
    readonly message: string
    readonly data?: unknown
    readonly _tag?: "Cause" | "Defect"
  }
}

type JsonRpcMessage = JsonRpcRequest | JsonRpcResponse

const defaultSchemaBinaryMaxFrameSize = 16 * 1024 * 1024

const schemaBinaryTextEncoder = new TextEncoder()
const emptyBytes = new Uint8Array(0)

const makeSchemaBinary = (options?: {
  readonly maxFrameSize?: number | "unbounded" | undefined
  readonly fingerprintPayloads?: boolean | undefined
}): RpcSerialization["Service"] => {
  const maxFrameSize = options?.maxFrameSize === "unbounded"
    ? undefined
    : options?.maxFrameSize ?? defaultSchemaBinaryMaxFrameSize
  const codecFor: CodecFor = options?.fingerprintPayloads === true
    ? (schema) => SchemaBinary.toCodecDirect(schema, { fingerprint: true })
    : SchemaBinary.toCodecDirect
  const envelopeOptions = { fingerprint: true, maxFrameSize } as const
  // Match NDJSON's size error, so transports handle both alike.
  const rethrow = (e: unknown): never => {
    throw SchemaBinary.isFrameSizeError(e) ? new MaxBufferSizeExceeded({ maxBufferSize: maxFrameSize! }) : e
  }
  return RpcSerialization.of({
    contentType: "application/vnd.effect.rpc+schema-binary",
    includesFraming: true,
    codecFor,
    makeUnsafe: () => {
      const parser = SchemaBinary.parser(RpcMessage.EncodedSchema, envelopeOptions)
      const encoder = SchemaBinary.encoder(RpcMessage.EncodedSchema, envelopeOptions)
      return {
        decode: (data) => {
          try {
            const decoded = parser.feedSync(typeof data === "string" ? schemaBinaryTextEncoder.encode(data) : data)
            // Throw an error held behind complete frames, as the peer may send nothing more.
            if (decoded.length > 0) parser.feedSync(emptyBytes)
            return decoded
          } catch (e) {
            return rethrow(e)
          }
        },
        encode: (response) => {
          try {
            if (!Array.isArray(response)) {
              return encoder.encode(response)
            }
            if (response.length === 0) return undefined
            return encoder.encodeMany(response)
          } catch (e) {
            return rethrow(e)
          }
        }
      }
    }
  })
}

/**
 * RPC serialization layer that uses JSON for serialization.
 *
 * **When to use**
 *
 * Use when you have a transport protocol that already provides message framing.
 *
 * @see {@link layerNdjson} for transports that need newline-delimited framing
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerJson: Layer.Layer<RpcSerialization> = Layer.succeed(RpcSerialization)(json)

/**
 * RPC serialization layer that uses NDJSON for serialization.
 *
 * **When to use**
 *
 * Use when you have a transport protocol that does not provide message framing.
 *
 * @see {@link layerJson} for transports that already provide message framing
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerNdjson: Layer.Layer<RpcSerialization> = Layer.succeed(RpcSerialization)(ndjson)

/**
 * RPC serialization layer that uses NDJSON with custom streaming options.
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerNdjsonWith = (options?: StreamOptions): Layer.Layer<RpcSerialization> =>
  Layer.succeed(RpcSerialization)(makeNdjson(options))

/**
 * RPC serialization layer that uses JSON-RPC for serialization.
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerJsonRpc = (options?: {
  readonly contentType?: string | undefined
  readonly controlMessages?: boolean | undefined
  readonly strict?: boolean | undefined
  readonly batches?: boolean | undefined
  readonly strictIds?: boolean | undefined
  readonly cancellation?: JsonRpcCancellation | undefined
}): Layer.Layer<RpcSerialization> => Layer.succeed(RpcSerialization)(jsonRpc(options))

/**
 * RPC serialization layer that uses newline-delimited JSON-RPC for
 * serialization.
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerNdJsonRpc = (options?: {
  readonly contentType?: string | undefined
  readonly maxBufferSize?: number | "unbounded" | undefined
  readonly controlMessages?: boolean | undefined
  readonly strict?: boolean | undefined
  readonly batches?: boolean | undefined
  readonly strictIds?: boolean | undefined
  readonly cancellation?: JsonRpcCancellation | undefined
}): Layer.Layer<RpcSerialization> => Layer.succeed(RpcSerialization)(ndJsonRpc(options))

/**
 * RPC serialization layer that uses SchemaBinary with fingerprinted RPC
 * envelopes. Payload fingerprints are disabled by default to support compatible
 * schema evolution. Frames over `maxFrameSize` (16 MiB by default) throw
 * `MaxBufferSizeExceeded` when decoded or encoded. Use `"unbounded"` to
 * disable the limit.
 *
 * @stability unstable
 * @category layers
 * @since 4.0.0
 */
export const layerSchemaBinary = (options?: {
  readonly maxFrameSize?: number | "unbounded" | undefined
  readonly fingerprintPayloads?: boolean | undefined
}): Layer.Layer<RpcSerialization> => Layer.sync(RpcSerialization)(() => makeSchemaBinary(options))
