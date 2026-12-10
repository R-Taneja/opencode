import { Config } from "@opencode/core/config"
import { Credential } from "@opencode/core/credential"
import { Integration } from "@opencode/core/integration"
import { Model } from "@opencode/core/model"
import { Plugin } from "@opencode/core/plugin"
import { PluginHost } from "@opencode/core/plugin/host"
import { ProviderPlugins } from "@opencode/core/plugin/provider"
import { VercelTeamModelsPlugin } from "@opencode/core/plugin/provider/vercel-team-models"
import { Provider } from "@opencode/core/provider"
import { define } from "@opencode/plugin/effect/plugin"
import { Document, Info } from "@opencode/schema/config"
import { describe, expect } from "bun:test"
import { Clock, Effect, Schema } from "effect"
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http"
import { withEnv } from "../fixture/env"
import { drain, trackSleeps } from "../lib/clock"
import { eventually } from "../lib/eventually"
import { testEffect } from "../lib/effect"
import { PluginTestLayer } from "./fixture"

const it = testEffect(PluginTestLayer)
const providerID = Provider.ID.make("vercel")
const integrationID = Integration.ID.make("vercel")
const decode = Schema.decodeUnknownSync(Info)
const unset = { AI_GATEWAY_API_KEY: undefined }
const catalogIDs = ["anthropic/claude-sonnet-4.6", "vercel/auto"]

// What the gateway lists for a key whose team set up its own models, next to the public ones.
const rows = [
  { id: "anthropic/claude-sonnet-4.6", type: "language", context_window: 1_000_000, tags: ["tool-use"] },
  // Public, but not in models.dev's list, as for a model models.dev marks deprecated.
  { id: "openai/gpt-legacy", type: "language", context_window: 128_000, tags: ["tool-use"] },
  {
    id: "vmc/sonnet",
    name: "Team Sonnet",
    owned_by: "virtual",
    type: "language",
    kind: "alias",
    model_slug: "anthropic/claude-sonnet-4.6",
    context_window: 1_000_000,
    max_tokens: 128_000,
    tags: ["file-input", "reasoning", "tool-use", "vision"],
  },
  {
    id: "router/coding",
    owned_by: "router",
    type: "language",
    kind: "router",
    models: ["openai/gpt-oss-20b"],
    context_window: 131_072,
    max_tokens: 8_192,
    tags: ["reasoning"],
  },
  {
    id: "private/house",
    type: "language",
    context_window: 64_000,
    max_tokens: 8_000,
    tags: ["tool-use"],
    pricing: { input: "0.000001", output: "0.000004", input_cache_read: "0.0000001" },
  },
  { id: "vercel/auto", name: "Auto", type: "language", kind: "router", context_window: 1_000, tags: ["tool-use"] },
  // Rows the gateway can't prove serve chat.
  { id: "vmc/unproven", type: "virtual", kind: "alias", model_slug: "inception/mercury-coder-small" },
  { id: "router/unproven", type: "router", kind: "router", models: ["openai/gpt-4o-mini"] },
  { id: 42, type: "language" },
]

// Stands in for models.dev, which lists the gateway's public models.
const Catalog = define({
  id: "test.catalog",
  effect: Effect.fn(function* (ctx) {
    yield* ctx.integration.transform((integrations) => {
      integrations.method.update({ integrationID, method: { type: "key" } })
      integrations.method.update({ integrationID, method: { type: "env", names: ["AI_GATEWAY_API_KEY"] } })
    })
    yield* ctx.provider.transform((providers) => {
      providers.add({
        info: {
          ...Provider.Info.empty(providerID),
          name: "Vercel AI Gateway",
          integrationID,
          activation: "auto",
          package: "@opencode/ai/providers/vercel-ai-gateway",
          settings: { baseURL: "https://ai-gateway.vercel.sh/v1" },
        },
        models: catalogIDs.map((id) => ({
          ...Model.Info.default(providerID, Model.ID.make(id)),
          name: `${id} from models.dev`,
          limit: { context: 200_000, output: 64_000 },
        })),
      })
    })
  }),
})

const gateway = () => {
  const state = {
    reply: { status: 200, body: { object: "list", data: rows } as unknown },
    requests: [] as HttpClientRequest.HttpClientRequest[],
  }
  const client = HttpClient.make((request) =>
    Effect.sync(() => {
      state.requests.push(request)
      return HttpClientResponse.fromWeb(request, Response.json(state.reply.body, { status: state.reply.status }))
    }),
  )
  return { state, client }
}

// The flag is off outside local and dev builds, so each test turns it on the way a user would.
const configure = Effect.fn(function* (options?: { readonly flag?: boolean; readonly apiKey?: string }) {
  const config = yield* Config.Test
  yield* config.setEntries([
    new Document({
      type: "document",
      info: decode({
        experimental: { vercel_team_models: options?.flag ?? true },
        ...(options?.apiKey ? { providers: { vercel: { settings: { apiKey: options.apiKey } } } } : {}),
      }),
    }),
  ])
})

const install = Effect.fn(function* (client: HttpClient.HttpClient) {
  const plugin = yield* Plugin.Service
  yield* Catalog.effect(yield* PluginHost.make(plugin, "test"))
  yield* VercelTeamModelsPlugin.effect(yield* PluginHost.make(plugin, "test")).pipe(
    Effect.provideService(HttpClient.HttpClient, client),
  )
})

const connect = Effect.fn(function* (key: string) {
  const credentials = yield* Credential.Service
  yield* credentials.create({ integrationID, value: Credential.Key.make({ type: "key", key }) })
})

const modelIDs = Effect.gen(function* () {
  const models = yield* Model.Service
  return (yield* models.all())
    .filter((model) => model.providerID === providerID)
    .map((model): string => model.id)
    .toSorted()
})

const model = (id: string) =>
  Effect.gen(function* () {
    const models = yield* Model.Service
    return yield* eventually(models.get(providerID, Model.ID.make(id)), (model) => model !== undefined)
  })

describe("VercelTeamModelsPlugin", () => {
  it.effect("is registered", () =>
    Effect.sync(() => expect(ProviderPlugins.map((item) => item.id)).toContain("opencode.provider.vercel-team-models")),
  )

  it.effect("adds the team's models from the key's list with their limits, tools, media, reasoning and prices", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        yield* configure()
        yield* connect("vck-team")
        yield* install(remote.client)

        const sonnet = yield* model("vmc/sonnet")
        expect(remote.state.requests).toHaveLength(1)
        expect(remote.state.requests[0]).toMatchObject({
          method: "GET",
          url: "https://ai-gateway.vercel.sh/coding-agent/v1/models",
          headers: { authorization: "Bearer vck-team", accept: "application/json", "user-agent": expect.any(String) },
        })
        // Public models and rows that aren't proven chat models are left out. models.dev keeps the IDs it lists.
        expect(yield* modelIDs).toEqual([
          "anthropic/claude-sonnet-4.6",
          "private/house",
          "router/coding",
          "vercel/auto",
          "vmc/sonnet",
        ])
        expect(yield* model("vercel/auto")).toMatchObject({
          name: "vercel/auto from models.dev",
          limit: { context: 200_000, output: 64_000 },
        })
        expect(sonnet).toMatchObject({
          modelID: "vmc/sonnet",
          name: "Team Sonnet",
          // Requests go through the provider's own gateway package.
          package: "@opencode/ai/providers/vercel-ai-gateway",
          capabilities: { tools: true, input: ["text", "image", "pdf"], output: ["text"] },
          limit: { context: 1_000_000, output: 128_000 },
          cost: [],
        })
        expect(sonnet?.variants.map((variant): string => variant.id)).toEqual(["low", "medium", "high"])
        const router = yield* model("router/coding")
        expect(router).toMatchObject({
          name: "router/coding",
          capabilities: { tools: false, input: ["text"], output: ["text"] },
          limit: { context: 131_072, output: 8_192 },
        })
        expect(router?.variants.map((variant): string => variant.id)).toEqual(["low", "medium", "high"])
        const house = yield* model("private/house")
        expect(house).toMatchObject({
          capabilities: { tools: true, input: ["text"], output: ["text"] },
          // Per million tokens. Without a cache write price, cache writes are priced as input.
          cost: [{ input: 1, output: 4, cache: { read: 0.1, write: 1 } }],
        })
        expect(house?.variants).toEqual([])
      }),
    ),
  )

  it.effect("loads the team's models with AI_GATEWAY_API_KEY", () =>
    withEnv({ AI_GATEWAY_API_KEY: "vck-env" }, () =>
      Effect.gen(function* () {
        const remote = gateway()
        yield* configure()
        yield* install(remote.client)

        expect(yield* model("vmc/sonnet")).toBeDefined()
        expect(remote.state.requests[0]?.headers.authorization).toBe("Bearer vck-env")
      }),
    ),
  )

  it.effect("loads the team's models with a sign-in's access token", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        const credentials = yield* Credential.Service
        yield* configure()
        yield* credentials.create({
          integrationID,
          value: Credential.OAuth.make({
            type: "oauth",
            methodID: Integration.MethodID.make("oauth"),
            access: "oauth-access",
            refresh: "oauth-refresh",
            expires: (yield* Clock.currentTimeMillis) + 3_600_000,
          }),
        })
        yield* install(remote.client)

        expect(yield* model("vmc/sonnet")).toBeDefined()
        expect(remote.state.requests[0]?.headers.authorization).toBe("Bearer oauth-access")
      }),
    ),
  )

  it.effect("loads the team's models with the configured apiKey", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        yield* configure({ apiKey: "vck-config" })
        yield* install(remote.client)
        yield* drain

        expect(remote.state.requests[0]?.headers.authorization).toBe("Bearer vck-config")
      }),
    ),
  )

  it.effect("does not fetch or poll without a key", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        const sleeps = yield* trackSleeps
        yield* configure()
        yield* install(remote.client).pipe(Effect.provideService(Clock.Clock, sleeps.clock))
        yield* drain

        expect(remote.state.requests).toEqual([])
        expect(sleeps.pending()).toBe(0)
      }),
    ),
  )

  it.effect("keeps models.dev's models when the gateway refuses the key", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        remote.state.reply = { status: 401, body: { error: { message: "Invalid API key" } } }
        yield* configure()
        yield* connect("vck-revoked")
        yield* install(remote.client)
        yield* drain

        expect(remote.state.requests).toHaveLength(1)
        expect(yield* modelIDs).toEqual(catalogIDs)
      }),
    ),
  )

  it.effect("leaves the provider alone when the flag is off", () =>
    withEnv(unset, () =>
      Effect.gen(function* () {
        const remote = gateway()
        yield* configure({ flag: false })
        yield* connect("vck-team")
        yield* install(remote.client)
        yield* drain

        expect(remote.state.requests).toEqual([])
        expect(yield* modelIDs).toEqual(catalogIDs)
      }),
    ),
  )
})
