/**
 * Runs an RPC client and an RPC server over one connection.
 *
 * In protocols such as LSP, MCP and ACP both sides of a connection send
 * requests to each other. This module builds an `RpcClient.Protocol` and an
 * `RpcServer.Protocol` that share one transport. Requests read from the
 * connection go to the server, responses go to the client, and both write to
 * the connection.
 *
 * @stability unstable
 * @since 4.2.2
 */
import * as Cause from "../Cause.ts"
import * as Context from "../Context.ts"
import * as Effect from "../Effect.ts"
import * as Exit from "../Exit.ts"
import * as Fiber from "../Fiber.ts"
import { constVoid } from "../Function.ts"
import * as Layer from "../Layer.ts"
import * as Predicate from "../Predicate.ts"
import * as Queue from "../Queue.ts"
import * as Result from "../Result.ts"
import * as Runtime from "../Runtime.ts"
import * as Schedule from "../Schedule.ts"
import * as Schema from "../Schema.ts"
import type * as Scope from "../Scope.ts"
import * as Socket from "../socket/Socket.ts"
import { Stdio } from "../Stdio.ts"
import * as Stream from "../Stream.ts"
import * as RpcClient from "./RpcClient.ts"
import { RpcClientDefect, RpcClientError } from "./RpcClientError.ts"
import type { FromClientEncoded, FromServerEncoded } from "./RpcMessage.ts"
import { constEof, ResponseDefectEncoded } from "./RpcMessage.ts"
import * as RpcSerialization from "./RpcSerialization.ts"
import * as RpcServer from "./RpcServer.ts"

/**
 * The client and server protocols of one connection.
 *
 * @stability unstable
 * @category models
 * @since 4.2.2
 */
export interface Protocols {
  readonly client: RpcClient.Protocol["Service"]
  readonly server: RpcServer.Protocol["Service"]
}

interface Connection {
  readonly protocols: Protocols
  // Fails when the rest of the connection cannot be read.
  readonly receive: (data: Uint8Array | string) => Effect.Effect<void, RpcClientError>
  readonly dispatch: (message: FromClientEncoded) => Effect.Effect<void>
  // Fails the client's calls, now and later.
  readonly close: (error: RpcClientError) => Effect.Effect<void>
  // Interrupts the server's handlers.
  readonly disconnect: Effect.Effect<void>
}

const makeConnection = Effect.fnUntraced(function*(transport: {
  readonly write: (data: Uint8Array | string) => Effect.Effect<void, RpcClientError>
  readonly end: Effect.Effect<void>
}) {
  const serialization = yield* RpcSerialization.RpcSerialization
  const supportsControlMessages = serialization.supportsControlMessages !== false
  const encodeDefect = Schema.encodeSync(serialization.codecFor(Schema.Defect()))
  const errors: Array<unknown> = []
  // One parser, so the state it keeps for a request covers both directions.
  const parser = serialization.makeUnsafe({ onDecodeError: (error) => errors.push(error) })
  const disconnects = yield* Queue.make<number>()
  const requestClients = new Map<string | number, number>()
  let closed: RpcClientError | undefined

  // Both are set before anything is received: `Protocol.make` calls back synchronously.
  let writeRequest!: (clientId: number, message: FromClientEncoded) => Effect.Effect<void>
  let writeResponse!: (clientId: number, response: FromServerEncoded) => Effect.Effect<void>
  let clientIds!: ReadonlySet<number>

  const write = (message: FromClientEncoded | FromServerEncoded): Effect.Effect<void, RpcClientError> =>
    Effect.suspend(() => {
      const encoded = parser.encode(message)
      return encoded === undefined ? Effect.void : transport.write(encoded)
    })

  const broadcast = (response: FromServerEncoded): Effect.Effect<void> => {
    requestClients.clear()
    return Effect.uninterruptible(
      Effect.forEach(Array.from(clientIds), (clientId) => writeResponse(clientId, response), { discard: true })
    )
  }

  const close = (error: RpcClientError): Effect.Effect<void> =>
    Effect.suspend(() => {
      if (closed !== undefined) return Effect.void
      closed = error
      return broadcast({ _tag: "ClientProtocolError", error })
    })

  const respond = (response: FromServerEncoded): Effect.Effect<void> => Effect.catch(write(response), close)

  const route = (message: FromClientEncoded | FromServerEncoded): Effect.Effect<void> => {
    switch (message._tag) {
      case "Request":
      case "Ack":
      case "Interrupt":
      case "Eof":
      case "Ping": {
        return writeRequest(0, message)
      }
      case "Chunk":
      case "Exit": {
        const clientId = requestClients.get(message.requestId)
        if (clientId === undefined) return Effect.void
        if (message._tag === "Exit") requestClients.delete(message.requestId)
        return writeResponse(clientId, message)
      }
      case "Defect": {
        return broadcast(message)
      }
      default: {
        return Effect.void
      }
    }
  }

  const answerErrors = Effect.suspend(() =>
    Effect.forEach(
      errors.splice(0),
      (error) => respond(ResponseDefectEncoded(encodeDefect(error))),
      { discard: true }
    )
  )

  const receive = (data: Uint8Array | string): Effect.Effect<void, RpcClientError> =>
    Effect.suspend(() => {
      let decoded: ReadonlyArray<FromClientEncoded | FromServerEncoded> = []
      try {
        decoded = parser.decode(data) as ReadonlyArray<FromClientEncoded | FromServerEncoded>
      } catch (cause) {
        errors.push(cause)
        if (Predicate.isTagged(cause, "MaxBufferSizeExceeded")) {
          // The message may be a response, and the rest of the stream cannot be framed.
          return Effect.andThen(
            answerErrors,
            Effect.fail(
              new RpcClientError({
                reason: new RpcClientDefect({ message: "Error decoding RPC message", cause })
              })
            )
          )
        }
      }
      let i = 0
      const routed = decoded.length === 0 ? Effect.void : Effect.whileLoop({
        while: () => i < decoded.length,
        body: () => route(decoded[i++]),
        step: constVoid
      })
      // A message that is refused does not cost the ones sent with it.
      return errors.length === 0 ? routed : Effect.andThen(answerErrors, routed)
    })

  const server = yield* RpcServer.Protocol.make((write_) => {
    writeRequest = write_
    return Effect.succeed({
      disconnects,
      send: (_clientId, response) => respond(response),
      end: (_clientId) => transport.end,
      clientIds: Effect.succeed(new Set([0])),
      initialMessage: Effect.succeedNone,
      supportsAck: supportsControlMessages,
      supportsTransferables: false,
      supportsSpanPropagation: true,
      supportsNotifications: true,
      codecFor: serialization.codecFor,
      invalidRequestResponse: serialization.invalidRequestResponse,
      supportsFatalDefects: supportsControlMessages
    })
  })

  const client = yield* RpcClient.Protocol.make((write_, clientIds_) => {
    writeResponse = write_
    clientIds = clientIds_
    return Effect.succeed({
      send(clientId, request) {
        if (closed !== undefined) return Effect.fail(closed)
        if (request._tag === "Interrupt") requestClients.delete(request.requestId)
        if (request._tag !== "Request") return write(request)
        if (request.discard === true && !supportsControlMessages) {
          // A plain peer does not acknowledge a notification.
          return Effect.andThen(
            write(request),
            writeResponse(clientId, {
              _tag: "Exit",
              requestId: request.id,
              exit: { _tag: "Success", value: undefined }
            })
          )
        }
        requestClients.set(request.id, clientId)
        return Effect.onError(write(request), () => Effect.sync(() => requestClients.delete(request.id)))
      },
      supportsAck: true,
      supportsTransferables: false,
      codecFor: serialization.codecFor
    })
  })

  const connection: Connection = {
    protocols: { client, server },
    receive,
    dispatch: (message) => writeRequest(0, message),
    close,
    disconnect: Effect.asVoid(Queue.offer(disconnects, 0))
  }
  return connection
})

const toContext = (protocols: Protocols): Context.Context<RpcClient.Protocol | RpcServer.Protocol> =>
  Context.make(RpcClient.Protocol, protocols.client).pipe(
    Context.add(RpcServer.Protocol, protocols.server)
  )

/**
 * Creates the client and server protocols of one `Socket` connection.
 *
 * **When to use**
 *
 * Use to call a peer and serve its calls on the same socket, in-memory
 * connection or other `Socket` implementation.
 *
 * **Details**
 *
 * The server protocol serves a single client with id `0`. One parser of the
 * current `RpcSerialization` reads and writes the connection.
 *
 * When the socket closes or fails, the client's calls in flight and every
 * later call fail with an `RpcClientError`, and the server's handlers are
 * interrupted. The connection is not reopened and is not pinged.
 *
 * A message that cannot be decoded is answered with a defect, which the strict
 * JSON-RPC serializations write as code `-32700` or `-32600` with a `null` id.
 * A message over the serialization's `maxBufferSize` may be a response, so it
 * also fails the connection, and the socket is closed with code `1009`.
 *
 * **Example** (Serving and calling a JSON-RPC peer)
 *
 * ```ts
 * import { Effect, Layer, Schema } from "effect"
 * import { Rpc, RpcClient, RpcGroup, RpcPeer, RpcSerialization, RpcServer } from "effect/rpc"
 *
 * // What the peer can ask of this side
 * const Local = RpcGroup.make(Rpc.make("ping", { success: Schema.String }))
 * // What this side can ask of the peer
 * const Remote = RpcGroup.make(Rpc.make("initialize", { success: Schema.String }))
 *
 * const PeerLive = RpcServer.layer(Local).pipe(
 *   Layer.provide(Local.toLayer({ ping: () => Effect.succeed("pong") })),
 *   Layer.provideMerge(RpcPeer.layerProtocolSocket()),
 *   Layer.provide(RpcSerialization.layerNdJsonRpc({ strict: true }))
 * )
 *
 * const program = Effect.gen(function*() {
 *   const remote = yield* RpcClient.make(Remote)
 *   return yield* remote.initialize()
 * }).pipe(Effect.scoped, Effect.provide(PeerLive))
 * ```
 *
 * @see {@link makeProtocolStdio} for a peer on standard input and output
 * @stability unstable
 * @category protocols
 * @since 4.2.2
 */
export const makeProtocolSocket: () => Effect.Effect<
  Protocols,
  never,
  Scope.Scope | RpcSerialization.RpcSerialization | Socket.Socket
> = Effect.fnUntraced(function*() {
  const socket = yield* Socket.Socket
  const writer = yield* socket.writer
  const connection = yield* makeConnection({
    write: (data) => Effect.mapError(writer.write(data), (error) => new RpcClientError({ reason: error.reason })),
    end: Effect.void
  })

  yield* Effect.gen(function*() {
    const { pull } = yield* socket.reader
    while (true) {
      const frames = yield* pull
      for (let i = 0; i < frames.length; i++) {
        yield* Effect.tapError(
          connection.receive(frames[i]),
          () => Effect.ignore(writer.write(new Socket.CloseEvent(1009)))
        )
      }
    }
  }).pipe(
    Effect.scoped,
    Effect.catchCause((cause) => {
      if (Cause.hasInterruptsOnly(cause)) return Effect.failCause(cause)
      const error = Cause.findError(cause)
      return Effect.andThen(
        connection.close(
          new RpcClientError({
            reason: Result.isSuccess(error) ? error.success.reason : new RpcClientDefect({
              message: "Unknown socket error",
              cause: Cause.squash(cause)
            })
          })
        ),
        connection.disconnect
      )
    }),
    Effect.annotateLogs({ module: "RpcPeer", method: "makeProtocolSocket" }),
    Effect.forkScoped
  )

  return connection.protocols
})

/**
 * Provides the client and server protocols of one `Socket` connection.
 *
 * **Details**
 *
 * See {@link makeProtocolSocket} for how the connection is shared and what
 * happens when it closes.
 *
 * @stability unstable
 * @category layers
 * @since 4.2.2
 */
export const layerProtocolSocket = (): Layer.Layer<
  RpcClient.Protocol | RpcServer.Protocol,
  never,
  RpcSerialization.RpcSerialization | Socket.Socket
> => Layer.effectContext(Effect.map(makeProtocolSocket(), toContext))

/**
 * Creates client and server protocols that read `Stdio.stdin` and write
 * `Stdio.stdout`.
 *
 * **When to use**
 *
 * Use when a process is started by its peer and talks to it over standard
 * input and output, and both sides send requests.
 *
 * **Details**
 *
 * The server protocol serves a single client with id `0`. One parser of the
 * current `RpcSerialization` reads and writes the connection. When stdout
 * ends, the fiber that created the protocols is interrupted.
 *
 * When stdin ends, the client's calls in flight and every later call fail with
 * an `RpcClientError`. `onStdinEnd` controls the server. With `"drain"`, the
 * default, handlers in flight run to completion and their responses are
 * written before stdout ends. With `"interrupt"`, queued output is flushed
 * and stdout ends, which interrupts the handlers in flight.
 *
 * A message that cannot be decoded is answered with a defect, which the strict
 * JSON-RPC serializations write as code `-32700` or `-32600` with a `null` id.
 * A message over the serialization's `maxBufferSize` may be a response, so it
 * is also handled as the end of stdin.
 *
 * **Gotchas**
 *
 * With `"drain"`, a handler that never completes keeps stdout open and the
 * process alive after stdin ends.
 *
 * @see {@link makeProtocolSocket} for a peer on a `Socket`
 * @stability unstable
 * @category protocols
 * @since 4.2.2
 */
export const makeProtocolStdio = Effect.fnUntraced(function*(options?: {
  readonly onStdinEnd?: "drain" | "interrupt" | undefined
}) {
  const stdio = yield* Stdio
  const fiber = yield* Effect.fiber
  const queue = yield* Queue.bounded<Uint8Array | string, Cause.Done>(8)
  const connection = yield* makeConnection({
    write: (data) => Effect.asVoid(Queue.offer(queue, data)),
    end: Effect.asVoid(Queue.end(queue))
  })
  const stdinEnded = new RpcClientError({
    reason: new RpcClientDefect({ message: "stdin ended", cause: undefined })
  })

  yield* stdio.stdin.pipe(
    Stream.runForEach(connection.receive),
    Effect.as(stdinEnded),
    // Stdin is not read again after a message that cannot be framed.
    Effect.catchTag("RpcClientError", Effect.succeed),
    Effect.sandbox,
    Effect.tapError(Effect.logError),
    Effect.retry(Schedule.spaced(500)),
    Effect.andThen(connection.close),
    Effect.andThen(() => options?.onStdinEnd === "interrupt" ? Queue.end(queue) : connection.dispatch(constEof)),
    Effect.annotateLogs({ module: "RpcPeer", method: "makeProtocolStdio" }),
    Effect.forkScoped
  )

  yield* Stream.fromQueue(queue).pipe(
    Stream.run(stdio.stdout()),
    Effect.retry(Schedule.spaced(500)),
    Effect.onExit((exit) => {
      if (Exit.isFailure(exit) && Cause.hasInterruptsOnly(exit.cause)) return Effect.void
      return Effect.forkDetach(
        Exit.isSuccess(exit)
          ? Fiber.interruptAs(fiber, undefined, Context.make(Runtime.InterruptExitCode, 0))
          : Fiber.interrupt(fiber),
        { startImmediately: true }
      )
    }),
    Effect.forkScoped
  )

  return connection.protocols
})

/**
 * Provides client and server protocols that read `Stdio.stdin` and write
 * `Stdio.stdout`.
 *
 * **Details**
 *
 * See {@link makeProtocolStdio} for how the connection is shared and for the
 * `onStdinEnd` modes.
 *
 * @stability unstable
 * @category layers
 * @since 4.2.2
 */
export const layerProtocolStdio = (options?: {
  readonly onStdinEnd?: "drain" | "interrupt" | undefined
}): Layer.Layer<
  RpcClient.Protocol | RpcServer.Protocol,
  never,
  RpcSerialization.RpcSerialization | Stdio
> => Layer.effectContext(Effect.map(makeProtocolStdio(options), toContext))
