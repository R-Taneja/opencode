import { define } from "@opencode/plugin/effect/plugin"
import { Money } from "@opencode/schema/money"
import { Effect, Option, Schema, Stream } from "effect"
import { HttpClient, HttpClientRequest, HttpClientResponse } from "effect/http"
import { App } from "../../app.js"
import { Config } from "../../config.js"
import { Flag } from "../../flag.js"
import { Integration } from "../../integration.js"
import { IntegrationConnection } from "../../integration/connection.js"
import { Model } from "../../model.js"
import { Provider } from "../../provider.js"
import { SharedCache } from "../../shared-cache.js"
import { Variant } from "../../variant.js"
import type { PluginInternal } from "../internal.js"
import { configuredAPIKey, foldSettings } from "./configured.js"
import { activeCredential } from "./credential-settings.js"
import { ProviderRefresh } from "./refresh.js"

const providerID = Provider.ID.make("vercel")
const integrationID = Integration.ID.make("vercel")
// The gateway's list for coding agents. Called with a key, it adds the models the key's team set up for itself.
const modelsURL = "https://ai-gateway.vercel.sh/coding-agent/v1/models"
const teamPrefixes = ["vmc/", "router/", "private/"]

const List = Schema.Struct({ data: Schema.Array(Schema.Unknown) })
const Price = Schema.optional(Schema.FiniteFromString)
const decodeRow = Schema.decodeUnknownOption(
  Schema.Struct({
    id: Schema.NonEmptyString,
    name: Schema.optional(Schema.String),
    type: Schema.String,
    context_window: Schema.optional(Schema.Number),
    max_tokens: Schema.optional(Schema.Number),
    tags: Schema.optional(Schema.Array(Schema.String)),
    // USD per token.
    pricing: Schema.optional(
      Schema.Struct({ input: Price, output: Price, input_cache_read: Price, input_cache_write: Price }),
    ),
  }),
)

type TeamModel = {
  readonly id: string
  readonly name: string
  readonly context: number | undefined
  readonly output: number | undefined
  readonly tags: readonly string[]
  readonly cost?: Model.Info["cost"][number]
}

export const VercelTeamModelsPlugin = define({
  id: "opencode.provider.vercel-team-models",
  effect: Effect.fn(function* (ctx) {
    if (!(yield* Flag.enabled("vercel_team_models"))) return
    const providers = yield* Provider.Service
    const config = yield* Effect.serviceOption(Config.Service)
    const cache = yield* SharedCache.Service
    const http = HttpClient.filterStatusOk(yield* HttpClient.HttpClient)
    const configuredKey = Effect.fnUntraced(function* () {
      const entries = Option.isSome(config) ? yield* config.value.entries() : []
      return configuredAPIKey(foldSettings(entries, providerID, (yield* providers.get(providerID))?.settings))
    })
    const discovered = yield* ProviderRefresh.start({
      integrationID,
      initial: [] as readonly TeamModel[],
      active: ctx.integration.connection.active(integrationID),
      reload: ctx.provider.reload(),
      load: Effect.fn("VercelTeamModelsPlugin.load")(function* (_, options) {
        const { connection, credential } = yield* activeCredential(ctx, integrationID)
        const apiKey =
          credential?.type === "key"
            ? credential.key
            : credential?.type === "oauth"
              ? credential.access
              : yield* configuredKey()
        // Without a key the gateway lists only public models, which come from models.dev.
        if (!apiKey) return { connection, value: [], poll: false }
        const models = yield* cache
          .get({
            key: `vercel-team-models:${IntegrationConnection.key(connection) ?? "settings"}:${SharedCache.fingerprint(apiKey)}`,
            ...options,
            load: fetchTeamModels(http, apiKey, ctx.app),
          })
          .pipe(Effect.orElseSucceed(() => []))
        return { connection, value: models, poll: true }
      }),
    })

    const watched = { key: yield* configuredKey() }
    yield* ctx.event.subscribe({ types: ["config.updated"] }).pipe(
      Stream.runForEach(() =>
        Effect.gen(function* () {
          const next = yield* configuredKey()
          if (next === watched.key) return
          watched.key = next
          yield* discovered.refresh
        }),
      ),
      Effect.forkScoped({ startImmediately: true }),
    )

    yield* ctx.provider.transform((editor) => {
      const vercel = editor.get(providerID)
      if (!vercel) return
      for (const item of discovered.current) {
        if (vercel.models.has(item.id)) continue
        editor.models.update(providerID, item.id, (model) => {
          model.modelID = Model.ID.make(item.id)
          model.name = item.name
          // Tools and media stay off unless the gateway reports them, so a text-only model never receives an image.
          model.capabilities = {
            tools: item.tags.includes("tool-use"),
            input: [
              "text",
              ...(item.tags.includes("vision") ? ["image"] : []),
              ...(item.tags.includes("file-input") ? ["pdf"] : []),
            ],
            output: ["text"],
          }
          if (item.context) model.limit.context = item.context
          if (item.output) model.limit.output = item.output
          if (item.cost) model.cost = [item.cost]
          if (item.tags.includes("reasoning"))
            model.variants = [...Variant.resolve({ ...model, package: vercel.provider.package })]
        })
      }
    })
  }),
} satisfies PluginInternal.InternalPlugin)

function fetchTeamModels(http: HttpClient.HttpClient, apiKey: string, app: App.Info) {
  return http
    .execute(
      HttpClientRequest.get(modelsURL).pipe(
        HttpClientRequest.acceptJson,
        HttpClientRequest.bearerToken(apiKey),
        HttpClientRequest.setHeader("User-Agent", App.useragent(app)),
      ),
    )
    .pipe(
      Effect.flatMap(HttpClientResponse.schemaBodyJson(List)),
      Effect.map((list) =>
        list.data.flatMap((raw): TeamModel[] => {
          const row = Option.getOrUndefined(decodeRow(raw))
          // Rows the gateway can't prove serve chat keep a `virtual` or `router` type. Public models come from
          // models.dev, which also hides the ones it marks deprecated while the gateway still lists them.
          if (row?.type !== "language") return []
          if (row.id !== "vercel/auto" && !teamPrefixes.some((prefix) => row.id.startsWith(prefix))) return []
          const pricing = row.pricing
          return [
            {
              id: row.id,
              name: row.name ?? row.id,
              context: row.context_window,
              output: row.max_tokens,
              tags: row.tags ?? [],
              ...(pricing?.input !== undefined && pricing.output !== undefined
                ? {
                    cost: {
                      input: price(pricing.input),
                      output: price(pricing.output),
                      // Without a cache price, cached tokens are priced as input so a cost is never understated.
                      cache: {
                        read: price(pricing.input_cache_read ?? pricing.input),
                        write: price(pricing.input_cache_write ?? pricing.input),
                      },
                    },
                  }
                : {}),
            },
          ]
        }),
      ),
      Effect.timeout("10 seconds"),
    )
}

function price(perToken: number) {
  return Money.USDPerMillionTokens.make(Math.round(perToken * 1e12) / 1e6)
}
