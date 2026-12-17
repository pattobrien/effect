import { Context, Schema } from "effect"
import * as Rpc from "effect/rpc/Rpc"
import * as RpcMiddleware from "effect/rpc/RpcMiddleware"
import { describe, expect, it } from "tstyche"

class CurrentUser extends Context.Service<CurrentUser, { id: string }>()("CurrentUser") {}
class DbConnection extends Context.Service<DbConnection, { url: string }>()("DbConnection") {}

class AuthMiddleware extends RpcMiddleware.Service<AuthMiddleware, {
  provides: CurrentUser
}>()("AuthMiddleware", {
  error: Schema.Never,
  requiredForClient: undefined
}) {}

class DbMiddleware extends RpcMiddleware.Service<DbMiddleware, {
  provides: DbConnection
  requires: CurrentUser
}>()("DbMiddleware", {
  error: Schema.Never,
  requiredForClient: undefined
}) {}

const GetUser = Rpc.make("GetUser", { success: Schema.String })
const StreamEvents = Rpc.make("StreamEvents", { success: Schema.String, stream: true })
const AuthedStream = Rpc.make("AuthedStream", { success: Schema.String, stream: true })
  .middleware(AuthMiddleware)
const AuthedGetUser = Rpc.make("AuthedGetUser", { success: Schema.String })
  .middleware(AuthMiddleware)
const MultiMiddleware = Rpc.make("MultiMiddleware", { success: Schema.String, stream: true })
  .middleware(AuthMiddleware)
  .middleware(DbMiddleware)
const Fails = Rpc.make("Fails", { success: Schema.Never, error: Schema.String })

type Mixed = typeof GetUser | typeof StreamEvents
type MixedWithMiddleware = typeof GetUser | typeof AuthedStream

type FallbackPayload = Schema.Struct<{ readonly method: Schema.String; readonly params: Schema.Unknown }>

describe("Rpc", () => {
  describe("fallback", () => {
    it("defaults success to Schema.Unknown and error to Schema.Never", () => {
      expect(Rpc.fallback("extension")).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.Unknown, Schema.Never>
      >()
      expect(Rpc.fallback("extension", {})).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.Unknown, Schema.Never>
      >()
      expect(Rpc.fallback("extension", { success: undefined, error: undefined })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.Unknown, Schema.Never>
      >()
    })

    it("takes success from the options and defaults error to Schema.Never", () => {
      expect(Rpc.fallback("extension", { success: Schema.String })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.String, Schema.Never>
      >()
      expect(Rpc.fallback("extension", { success: Schema.String, error: undefined })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.String, Schema.Never>
      >()
    })

    it("takes error from the options and defaults success to Schema.Unknown", () => {
      expect(Rpc.fallback("extension", { error: Schema.Number })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.Unknown, Schema.Number>
      >()
      expect(Rpc.fallback("extension", { success: undefined, error: Schema.Number })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.Unknown, Schema.Number>
      >()
    })

    it("takes success and error from the options", () => {
      expect(Rpc.fallback("extension", { success: Schema.String, error: Schema.Number })).type.toBe<
        Rpc.Rpc<"extension", FallbackPayload, Schema.String, Schema.Number>
      >()
    })

    it("rejects a success or error type argument without its schema", () => {
      expect(Rpc.fallback<"extension", typeof Schema.String>).type.not.toBeCallableWith("extension")
      expect(Rpc.fallback<"extension", typeof Schema.String, typeof Schema.Number>).type.not.toBeCallableWith(
        "extension"
      )
      expect(Rpc.fallback<"extension", typeof Schema.String, typeof Schema.Number>).type.not.toBeCallableWith(
        "extension",
        { success: Schema.String }
      )
    })
  })

  describe("IsStream", () => {
    it("returns true for stream RPCs in a mixed group", () => {
      expect<Rpc.IsStream<Mixed, "StreamEvents">>().type.toBe<true>()
    })

    it("returns never for non-stream RPCs in a mixed group", () => {
      expect<Rpc.IsStream<Mixed, "GetUser">>().type.toBe<never>()
    })
  })

  describe("ExtractProvides", () => {
    it("extracts provided service from stream RPC with middleware", () => {
      expect<Rpc.ExtractProvides<typeof AuthedStream, "AuthedStream">>().type.toBe<CurrentUser>()
    })

    it("extracts provided service from non-stream RPC with middleware", () => {
      expect<Rpc.ExtractProvides<typeof AuthedGetUser, "AuthedGetUser">>().type.toBe<CurrentUser>()
    })

    it("returns never for RPC without middleware", () => {
      expect<Rpc.ExtractProvides<typeof GetUser, "GetUser">>().type.toBe<never>()
    })

    it("extracts union of provides from multiple middlewares", () => {
      expect<Rpc.ExtractProvides<typeof MultiMiddleware, "MultiMiddleware">>()
        .type.toBe<CurrentUser | DbConnection>()
    })

    it("works in a mixed group", () => {
      expect<Rpc.ExtractProvides<MixedWithMiddleware, "AuthedStream">>().type.toBe<CurrentUser>()
    })

    it("returns never for non-middleware RPC in mixed group", () => {
      expect<Rpc.ExtractProvides<MixedWithMiddleware, "GetUser">>().type.toBe<never>()
    })
  })

  describe("SuccessChunk", () => {
    it("extracts stream elements from a mixed group", () => {
      expect<Rpc.SuccessChunk<Mixed>>().type.toBe<string>()
    })

    it("ignores never-returning RPCs in a group", () => {
      expect<Rpc.SuccessChunk<typeof StreamEvents | typeof Fails>>().type.toBe<string>()
    })
  })

  describe("ExtractTag", () => {
    it("selects every RPC for a string tag", () => {
      expect<Rpc.ExtractTag<Mixed, string>>().type.toBe<Mixed>()
    })

    it("selects the RPCs whose tag the selected tag covers when an RPC tag is not a single literal", () => {
      const Dynamic = Rpc.make("Dynamic" as string, { success: Schema.Number })
      const UnionTagged = Rpc.make("A" as "A" | "B", { success: Schema.Number })
      const PatternTagged = Rpc.make("A" as "A" | `B${string}`, { success: Schema.Number })
      const A = Rpc.make("A", { success: Schema.String })
      const Bee = Rpc.make("Bee", { success: Schema.String })

      expect<Rpc.ExtractTag<typeof Dynamic | typeof A, string>>().type.toBe<typeof Dynamic | typeof A>()
      expect<Rpc.ExtractTag<typeof UnionTagged | typeof A, "A">>().type.toBe<typeof A>()
      expect<Rpc.ExtractTag<typeof PatternTagged | typeof Bee, "A" | `B${string}`>>().type.toBe<
        typeof PatternTagged | typeof Bee
      >()
    })
  })
})
