import { describe, expect, test } from "bun:test"
import { type ComputeWorkerEnvironment, type IWorkflowPlatformClient, runComputeWorker, type TakenStep, WorkflowPlatformClient } from "@jive-sh/workflow-platform/worker/index.ts"
import { Effect, Exit, Option, pipe } from "effect"
import { FetchHttpClient } from "effect/http"
import * as packageWorkflows from "./generated/workflows"

describe("the compute check's graph", () => {
  test("keeps the names an organization's tasks, history and resource binding are stored under", () => {
    // An organization binds the resource `machines` of the workflow `computeCheck` to a compute connection, and its
    // tasks sit at `onMachine` or ended `checked`: renaming any of these strands them.
    expect(packageWorkflows.computeCheck.graph).toEqual({
      name: "computeCheck",
      endStates: ["checked"],
      events: [{ id: "request", kind: "request" }],
      steps: [{ id: "onMachine", kind: "code", endStates: ["checked"], access: { services: ["FileStore"], resources: ["machines"] } }],
      lines: [
        { id: "event.request>step.onMachine", from: { event: "request" }, to: { step: "onMachine" } },
        { id: "step.onMachine.checked>end.checked", from: { step: "onMachine", endState: "checked" }, to: { end: "checked" } },
      ],
      budgets: { agents: 0, cpu: 1 },
      resources: { machines: { provider: "compute", type: "worker" } },
    })
  })
})

/** A platform that hands out `tasks` in turn, then nothing, recording each take's steps and each completion. */
class FakePlatform implements IWorkflowPlatformClient {
  readonly takes: Array<ReadonlyArray<{ readonly workflow: string; readonly step: string }>> = []
  readonly completions: Array<{ readonly endState: string; readonly fields?: unknown; readonly files?: unknown; readonly note?: string }> = []
  constructor(private readonly tasks: Array<TakenStep>) {}
  *budgets() {
    return Option.none()
  }
  *take(input: { readonly steps: ReadonlyArray<{ readonly workflow: string; readonly step: string }> }) {
    this.takes.push(input.steps)
    return this.tasks.shift() ?? null
  }
  *complete(input: { readonly note?: string; readonly endState: string; readonly fields?: unknown; readonly files?: unknown }) {
    this.completions.push({ endState: input.endState, fields: input.fields, files: input.files, note: input.note })
  }
  *fail() {}
  *heartbeat() {}
  *findTasks() {
    return []
  }
}

/** The organization's file routes on 127.0.0.1: they keep what a run posts, under the run, for the right token only. */
const fakeOrganizationSite = () => {
  const kept = new Map<string, Uint8Array>()
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    async fetch(request) {
      const url = new URL(request.url)
      if (url.pathname !== "/worker/files" || request.headers.get("authorization") !== "Bearer the-token") return new Response(null, { status: 401 })
      const run = url.searchParams.get("run") ?? ""
      if (request.method === "POST") {
        const ref = `${run}/${url.searchParams.get("name")}`
        kept.set(ref, new Uint8Array(await request.arrayBuffer()))
        return Response.json({ name: url.searchParams.get("name"), ref })
      }
      const ref = url.searchParams.get("ref") ?? ""
      const bytes = kept.get(ref)
      return bytes === undefined || !ref.startsWith(`${run}/`) ? new Response(null, { status: 404 }) : new Response(bytes)
    },
  })
  return { site: `http://127.0.0.1:${server.port}`, kept, stop: () => server.stop(true) }
}

describe("the compute check on a compute worker", () => {
  test("describes its machine, reads a file back from the organization, keeps machine.json on its task and ends checked", async () => {
    const site = fakeOrganizationSite()
    // The machine's environment names its worker, as the launcher sets it.
    process.env["JIVE_WORKER_ID"] = "checks/one"
    try {
      const platform = new FakePlatform([{ run: "run-9", workflow: "computeCheck", step: "onMachine", task: { id: "task-9", fields: {}, files: [], notes: [] } }])
      // The environment the organization's launcher gives a machine for this workflow.
      const environment: ComputeWorkerEnvironment = {
        JIVE_ORGANIZATION_URL: "https://unused.convex.cloud",
        JIVE_ORGANIZATION_SITE_URL: site.site,
        JIVE_WORKER_MODULE: "workers",
        JIVE_WORKER_TOKEN: "the-token",
        JIVE_WORKER_ID: "checks/one",
        JIVE_WORKFLOW: "computeCheck",
        JIVE_WORKFLOW_MODULE: "jive-agentic-workflow-compute-check/workflows",
        JIVE_COMPUTE_RESOURCE: "machines",
      }
      const exit = await Effect.runPromiseExit(
        pipe(
          // The worker imports the module the launcher names: this package's workflows export.
          Effect.gen(() => runComputeWorker({ environment, importWorkflowModule: async () => packageWorkflows })),
          Effect.provideService(WorkflowPlatformClient, platform),
          Effect.provide(FetchHttpClient.layer),
        ),
      )
      expect(exit).toEqual(Exit.succeed(1))
      expect(platform.takes[0]).toEqual([{ workflow: "computeCheck", step: "onMachine" }])
      expect(platform.completions).toEqual([
        { endState: "checked", fields: { machine: "checks/one" }, files: [{ name: "machine.json", ref: "run-9/machine.json" }], note: expect.stringMatching(/^ran on checks\/one: \d+ CPUs, \d+ MiB, Bun .+; a file written to the organization was read back$/) },
      ])
      expect(JSON.parse(new TextDecoder().decode(site.kept.get("run-9/machine.json")))).toMatchObject({ worker: "checks/one", cpus: expect.any(Number), bun: Bun.version })
      expect(site.kept.has("run-9/probe.json")).toBe(true)
    } finally {
      delete process.env["JIVE_WORKER_ID"]
      site.stop()
    }
  })
})
