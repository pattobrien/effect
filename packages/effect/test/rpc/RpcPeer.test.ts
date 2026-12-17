import { assert, describe, it } from "@effect/vitest"
import { Deferred, Effect, type Exit, Fiber, Layer, Queue, Runtime, Schema, Sink, Stdio, Stream } from "effect"
import { Rpc, RpcClient, RpcGroup, RpcPeer, RpcSerialization, RpcServer } from "effect/rpc"
import { RpcClientError } from "effect/rpc/RpcClientError"
import * as Socket from "effect/socket/Socket"

class MethodNotFound extends Schema.Error<MethodNotFound>("MethodNotFound")({
  _tag: Schema.tagDefaultOmit("MethodNotFound"),
  code: Schema.Literal(-32601),
  message: Schema.String
}) {}

// What the agent serves
const AgentGroup = RpcGroup.make(
  Rpc.make("initialize", { success: Schema.String }),
  Rpc.make("prompt", { payload: { text: Schema.String }, success: Schema.String }),
  Rpc.make("wait")
)

// What the editor serves
const EditorGroup = RpcGroup.make(
  Rpc.make("request_permission", { payload: { tool: Schema.String }, success: Schema.Boolean }),
  Rpc.make("session/update", { payload: { text: Schema.String } })
)

const SerializationLive = RpcSerialization.layerNdJsonRpc({
  strict: true,
  batches: false,
  strictIds: true,
  cancellation: { method: "$/cancel_request", error: { code: -32800, message: "Request cancelled" } }
})

const closed = new Socket.SocketError({ reason: new Socket.SocketCloseError({ code: 1000 }) })

const makeSocket = (
  inbound: Queue.Queue<string, Socket.SocketError>,
  outbound: Queue.Queue<string, Socket.SocketError>
) =>
  Socket.make({
    reader: Effect.succeed({
      pull: Effect.map(Queue.take(inbound), (frame) => [frame] as const),
      upgrade: () => Effect.fail(new Socket.SocketError({ reason: new Socket.SocketUpgradeError({}) }))
    }),
    writer: Effect.succeed({
      write: (chunk) => typeof chunk === "string" ? Effect.asVoid(Queue.offer(outbound, chunk)) : Effect.void,
      writeAll: () => Effect.void
    })
  })

const makeProtocols = (socket: Socket.Socket, serialization = SerializationLive) =>
  RpcPeer.makeProtocolSocket().pipe(
    Effect.provideService(Socket.Socket, socket),
    Effect.provide(serialization)
  )

// The agent side of a connection: serves `AgentGroup` and calls `EditorGroup`.
const makeAgent = Effect.fnUntraced(function*(socket: Socket.Socket) {
  const protocols = yield* makeProtocols(socket)
  const waiting = yield* Deferred.make<void>()
  const interrupted = yield* Deferred.make<void>()
  const editor = yield* RpcClient.make(EditorGroup).pipe(
    Effect.provideService(RpcClient.Protocol, protocols.client)
  )
  yield* RpcServer.make(AgentGroup).pipe(
    Effect.provideService(RpcServer.Protocol, protocols.server),
    Effect.provide(AgentGroup.toLayer({
      initialize: () => Effect.succeed("ready"),
      prompt: Effect.fnUntraced(function*({ text }) {
        yield* editor["session/update"]({ text: `thinking about ${text}` }, { discard: true })
        const allowed = yield* editor.request_permission({ tool: "shell" })
        yield* editor["session/update"]({ text: "done" }, { discard: true })
        return `allowed: ${allowed}`
      }, Effect.orDie),
      wait: () =>
        Deferred.succeed(waiting, undefined).pipe(
          Effect.andThen(Effect.never),
          Effect.onInterrupt(() => Deferred.succeed(interrupted, undefined))
        )
    })),
    Effect.forkScoped
  )
  return { waiting, interrupted }
})

const exitCode = (exit: Exit.Exit<unknown, unknown>): number => {
  let code = -1
  Runtime.defaultTeardown(exit, (value) => {
    code = value
  })
  return code
}

describe("RpcPeer", () => {
  it.effect("connects two strict JSON-RPC peers that call each other over one connection", () =>
    Effect.gen(function*() {
      const toAgent = yield* Queue.unbounded<string, Socket.SocketError>()
      const toEditor = yield* Queue.unbounded<string, Socket.SocketError>()
      const agentSide = yield* makeAgent(makeSocket(toAgent, toEditor))

      const updates = yield* Queue.unbounded<string>()
      const protocols = yield* makeProtocols(makeSocket(toEditor, toAgent))
      yield* RpcServer.make(EditorGroup).pipe(
        Effect.provideService(RpcServer.Protocol, protocols.server),
        Effect.provide(EditorGroup.toLayer({
          request_permission: ({ tool }) => Effect.succeed(tool === "shell"),
          "session/update": ({ text }) => Effect.asVoid(Queue.offer(updates, text))
        })),
        Effect.forkScoped
      )
      const agent = yield* RpcClient.make(AgentGroup.add(Rpc.make("missing", { error: MethodNotFound }))).pipe(
        Effect.provideService(RpcClient.Protocol, protocols.client)
      )

      assert.strictEqual(yield* agent.initialize(), "ready")

      // The agent notifies the editor and asks it for permission while it handles the prompt.
      assert.strictEqual(yield* agent.prompt({ text: "tests" }), "allowed: true")
      assert.deepStrictEqual(yield* Queue.takeN(updates, 2), ["thinking about tests", "done"])

      const error = yield* Effect.flip(agent.missing())
      assert.instanceOf(error, MethodNotFound)

      const waiting = yield* agent.wait().pipe(Effect.forkChild)
      yield* Deferred.await(agentSide.waiting)
      yield* Fiber.interrupt(waiting)
      yield* Deferred.await(agentSide.interrupted)

      const pending = yield* agent.prompt({ text: "never answered" }).pipe(Effect.flip, Effect.forkChild)
      yield* Queue.take(updates)
      yield* Queue.fail(toEditor, closed)
      assert.instanceOf(yield* Fiber.join(pending), RpcClientError)
      assert.instanceOf(yield* Effect.flip(agent.initialize()), RpcClientError)
    }))

  it.effect("talks to a hand-written JSON-RPC peer in both directions", () =>
    Effect.gen(function*() {
      const toAgent = yield* Queue.unbounded<string, Socket.SocketError>()
      const fromAgent = yield* Queue.unbounded<string, Socket.SocketError>()
      const agentSide = yield* makeAgent(makeSocket(toAgent, fromAgent))
      const send = (...messages: ReadonlyArray<string>) => Queue.offer(toAgent, messages.join("\n") + "\n")
      const receive = Effect.map(Queue.take(fromAgent), (line) => JSON.parse(line))
      const invalidRequest = { jsonrpc: "2.0", id: null, error: { code: -32600, message: "Invalid Request" } }

      yield* send(`{"jsonrpc":"2.0","id":1,"method":"initialize"}`)
      assert.deepStrictEqual(yield* receive, { jsonrpc: "2.0", id: 1, result: "ready" })

      yield* send(`{"jsonrpc":"2.0","id":"p","method":"prompt","params":{"text":"tests"}}`)
      assert.deepStrictEqual(yield* receive, {
        jsonrpc: "2.0",
        method: "session/update",
        params: { text: "thinking about tests" }
      })
      const permission = yield* receive
      assert.deepStrictEqual(permission, {
        jsonrpc: "2.0",
        id: permission.id,
        method: "request_permission",
        params: { tool: "shell" }
      })
      yield* send(JSON.stringify({ jsonrpc: "2.0", id: permission.id, result: false }))
      assert.deepStrictEqual(yield* receive, { jsonrpc: "2.0", method: "session/update", params: { text: "done" } })
      assert.deepStrictEqual(yield* receive, { jsonrpc: "2.0", id: "p", result: "allowed: false" })

      // Refused and malformed messages are answered, and the request sent with them still runs.
      yield* send(
        `[{"jsonrpc":"2.0","id":2,"method":"initialize"}]`,
        `not json`,
        `{"jsonrpc":"2.0","id":3,"method":"nope"}`,
        `{"jsonrpc":"2.0","method":"nope"}`,
        `{"jsonrpc":"2.0","id":4,"method":"initialize"}`
      )
      assert.sameDeepMembers(yield* Effect.all([receive, receive, receive, receive]), [
        invalidRequest,
        { jsonrpc: "2.0", id: null, error: { code: -32700, message: "Parse error" } },
        { jsonrpc: "2.0", id: 3, error: { code: -32601, message: "Method not found" } },
        { jsonrpc: "2.0", id: 4, result: "ready" }
      ])

      yield* send(`{"jsonrpc":"2.0","id":5,"method":"wait"}`)
      yield* Deferred.await(agentSide.waiting)
      yield* send(`{"jsonrpc":"2.0","method":"$/cancel_request","params":{"requestId":5}}`)
      assert.deepStrictEqual(yield* receive, {
        jsonrpc: "2.0",
        id: 5,
        error: { code: -32800, message: "Request cancelled" }
      })
    }))

  it.effect("fails the calls of a peer that receives a message over the buffer size", () =>
    Effect.gen(function*() {
      const toEditor = yield* Queue.unbounded<string, Socket.SocketError>()
      const fromEditor = yield* Queue.unbounded<string, Socket.SocketError>()
      const protocols = yield* makeProtocols(
        makeSocket(toEditor, fromEditor),
        RpcSerialization.layerNdJsonRpc({ strict: true, maxBufferSize: 128 })
      )
      const agent = yield* RpcClient.make(AgentGroup).pipe(
        Effect.provideService(RpcClient.Protocol, protocols.client)
      )

      const pending = yield* agent.initialize().pipe(Effect.flip, Effect.forkChild)
      const request = JSON.parse(yield* Queue.take(fromEditor))
      // The response cannot be read, so nothing says which call it answered.
      yield* Queue.offer(
        toEditor,
        JSON.stringify({ jsonrpc: "2.0", id: request.id, result: "x".repeat(256) }) + "\n"
      )
      assert.instanceOf(yield* Fiber.join(pending), RpcClientError)
      assert.instanceOf(yield* Effect.flip(agent.initialize()), RpcClientError)
    }))

  it.effect("passes undeclared methods between peers through a fallback RPC", () =>
    Effect.gen(function*() {
      const toLeft = yield* Queue.unbounded<string, Socket.SocketError>()
      const toRight = yield* Queue.unbounded<string, Socket.SocketError>()
      const notices = yield* Queue.unbounded<unknown>()
      const Extensions = RpcGroup.make(Rpc.fallback("extension"))
      const makeSide = Effect.fnUntraced(function*(socket: Socket.Socket) {
        const protocols = yield* makeProtocols(socket)
        yield* RpcServer.make(Extensions).pipe(
          Effect.provideService(RpcServer.Protocol, protocols.server),
          Effect.provide(Extensions.toLayerHandler("extension", (call) =>
            call.method === "_custom/echo" ? Effect.succeed(call) : Effect.as(Queue.offer(notices, call), null))),
          Effect.forkScoped
        )
        return yield* RpcClient.make(Extensions).pipe(Effect.provideService(RpcClient.Protocol, protocols.client))
      })
      const left = yield* makeSide(makeSocket(toLeft, toRight))
      const right = yield* makeSide(makeSocket(toRight, toLeft))

      assert.deepStrictEqual(yield* left.extension({ method: "_custom/echo", params: { a: 1 } }), {
        method: "_custom/echo",
        params: { a: 1 }
      })
      yield* right.extension({ method: "_custom/notice", params: [1, 2] }, { discard: true })
      assert.deepStrictEqual(yield* Queue.take(notices), { method: "_custom/notice", params: [1, 2] })
    }))

  it.effect("interrupts the handlers of a peer whose connection closes", () =>
    Effect.gen(function*() {
      const toAgent = yield* Queue.unbounded<string, Socket.SocketError>()
      const fromAgent = yield* Queue.unbounded<string, Socket.SocketError>()
      const agentSide = yield* makeAgent(makeSocket(toAgent, fromAgent))

      yield* Queue.offer(toAgent, `{"jsonrpc":"2.0","id":1,"method":"wait"}\n`)
      yield* Deferred.await(agentSide.waiting)
      yield* Queue.fail(toAgent, closed)
      yield* Deferred.await(agentSide.interrupted)
    }))

  it.effect("serves and calls a peer over stdio, and drains when stdin ends", () =>
    Effect.gen(function*() {
      const output: Array<string> = []
      const Agent = RpcGroup.make(Rpc.make("prompt", { payload: { text: Schema.String }, success: Schema.String }))
      const peer = yield* Effect.gen(function*() {
        const editor = yield* RpcClient.make(EditorGroup)
        return yield* RpcServer.make(Agent).pipe(
          Effect.provide(Agent.toLayerHandler("prompt", ({ text }) =>
            Effect.as(
              Effect.orDie(editor["session/update"]({ text }, { discard: true })),
              "done"
            )))
        )
      }).pipe(
        Effect.scoped,
        Effect.provide(
          RpcPeer.layerProtocolStdio().pipe(
            Layer.provide(SerializationLive),
            Layer.provide(Stdio.layerTest({
              stdin: Stream.make(new TextEncoder().encode(
                `{"jsonrpc":"2.0","id":1,"method":"prompt","params":{"text":"hello"}}\n`
              )),
              stdout: () => Sink.forEach((data) => Effect.sync(() => output.push(String(data))))
            }))
          )
        ),
        Effect.forkScoped
      )

      assert.strictEqual(exitCode(yield* Fiber.await(peer)), 0)
      assert.deepStrictEqual(output.join("").trim().split("\n").map((line) => JSON.parse(line)), [
        { jsonrpc: "2.0", method: "session/update", params: { text: "hello" } },
        { jsonrpc: "2.0", id: 1, result: "done" }
      ])
    }))
})
