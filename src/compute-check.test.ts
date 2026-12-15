import { afterEach, describe, expect, mock, spyOn, test } from "bun:test"
import { type ComputeWorkerEnvironment, type IWorkflowPlatformClient, runComputeWorker, type TakenStep, WorkflowPlatformClient } from "@jive-sh/workflow-platform/worker/index.ts"
import { Effect, Exit, Option, pipe } from "effect"
import { FetchHttpClient } from "effect/http"
import { mountedInputs, verifyMount } from "./mounted-inputs"
import * as packageWorkflows from "./generated/workflows"

afterEach(() => mock.restore())
const fixture = "proof-0123456789abcdef0123456789abcdef"

describe("the compute check's graph", () => {
  test("keeps the names an organization's tasks, history and resource binding are stored under", () => {
    // An organization binds the resource `machines` of the workflow `computeCheck` to a compute connection, and its
    // tasks sit at `onMachine` or ended `checked`: renaming any of these strands them.
    const normal = packageWorkflows.computeCheck.graph
    expect(normal.resources).toEqual({ machines: { provider: "compute", type: "worker", permissions: ["run"] } })
    expect(normal).toMatchObject({
      name: "computeCheck", endStates: ["checked"], events: [{ id: "request", kind: "request" }],
      budgets: { agents: 0, cpu: 1 },
      steps: [{ id: "onMachine", access: { services: ["FileStore"], resources: ["machines"] },
        machine: { most: 1, cpus: 1, memoryGib: 1, timeoutSeconds: 600, filesystems: [] } }],
    })
    expect(normal.lines.map((line) => line.id)).toEqual(["event.request>step.onMachine", "step.onMachine.checked>end.checked"])
    expect(packageWorkflows.computeMountCheck.graph).toMatchObject({
      name: "computeMountCheck", endStates: ["checked", "failed"],
      resources: { machines: { provider: "compute", type: "worker", permissions: ["run"] },
        inputs: { provider: "compute", type: "filesystem", permissions: ["mount"] } },
    })
    const proofSteps = packageWorkflows.computeMountCheck.graph.steps
    expect(proofSteps.map(step => step.id).sort()).toEqual(["cleanupInputs", "onMountedMachine", "seedInputs"])
    for (const step of proofSteps) {
      expect(step.access?.resources).toEqual(["machines", "inputs"])
      expect(step.access?.services).toContain("Resources")
      expect(step.machine).toMatchObject({ most: 1, cpus: 1, memoryGib: 1, timeoutSeconds: 600,
        filesystems: [{ filesystem: "inputs", path: "/mnt/compute-check", readOnly: step.id === "onMountedMachine" }] })
    }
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
  readonly placementCalls: unknown[] = []
  placementStatus = "verified"
  resourceCalls() {
    const platform = this
    return Option.some({ *call(input: unknown) {
      platform.placementCalls.push(input)
      return { status: platform.placementStatus }
    } })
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
  test.each([
    { workflow: "computeCheck", step: "onMachine", mounted: false, status: "verified" },
    { workflow: "computeMountCheck", step: "onMountedMachine", mounted: true, status: "verified" },
    { workflow: "computeMountCheck", step: "onMountedMachine", mounted: true, status: "refused" },
    { workflow: "computeMountCheck", step: "seedInputs", mounted: true, status: "refused" },
  ])("$workflow $step with placement $status", async ({ workflow, step, mounted, status }) => {
    const site = fakeOrganizationSite()
    const read = spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n")
    const write = spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code: "EROFS" }))
    process.env["JIVE_WORKER_ID"] = "checks/one"
    try {
      const platform = new FakePlatform([{ run: "run-9", workflow, step, task: { id: "task-9", fields: mounted ? { fixture } : {}, files: [], notes: [] } }])
      platform.placementStatus = status
      // The environment the platform gives a machine for this workflow.
      const environment: ComputeWorkerEnvironment = {
        JIVE_ORGANIZATION_URL: "https://unused.convex.cloud",
        JIVE_ORGANIZATION_SITE_URL: site.site,
        JIVE_WORKER_MODULE: "workers",
        JIVE_WORKER_TOKEN: "the-token",
        JIVE_WORKER_ID: "checks/one",
        JIVE_WORKFLOW: workflow,
        JIVE_WORKFLOW_MODULE: "jive-agentic-workflow-compute-check/workflows",
        JIVE_COMPUTE_RESOURCE: "machines",
        JIVE_COMPUTE_STEP: step,
      }
      const exit = await Effect.runPromiseExit(
        pipe(
          // The worker imports the module the platform names: this package's workflows export.
          Effect.gen(() => runComputeWorker({ environment, importWorkflowModule: async () => packageWorkflows })),
          Effect.provideService(WorkflowPlatformClient, platform),
          Effect.provide(FetchHttpClient.layer),
        ),
      )
      expect(exit).toEqual(Exit.succeed(1))
      expect(platform.takes[0]).toEqual([{ workflow, step }])
      expect(platform.placementCalls).toEqual(mounted ?
        [{ run: "run-9", resource: "machines", module: "workers", function: "getPlacement", args: {} }] : [])
      if (status === "refused") {
        expect(platform.completions).toEqual([])
        expect(read).not.toHaveBeenCalled()
        expect(write).not.toHaveBeenCalled()
        expect(site.kept.size).toBe(0)
        return
      }
      expect(platform.completions).toEqual([
        { endState: "checked", fields: { ...(mounted ? { fixture } : {}), machine: "checks/one" }, files: [{ name: "machine.json", ref: "run-9/machine.json" }],
          note: expect.stringContaining(mounted ? "(EROFS)" : "The organization returned the same file.") },
      ])
      const report = JSON.parse(new TextDecoder().decode(site.kept.get("run-9/machine.json")))
      expect(report).toMatchObject({ worker: "checks/one", cpus: expect.any(Number), bun: Bun.version })
      if (mounted) {
        expect(report.mount).toEqual({ input: `/mnt/compute-check/${fixture}/known.txt`, contents: "jive-compute-check\n", write: "EROFS" })
      } else {
        expect(read).not.toHaveBeenCalled()
        expect(write).not.toHaveBeenCalled()
        expect(report.mount).toBeUndefined()
      }
      expect(site.kept.has("run-9/probe.json")).toBe(true)
    } finally {
      delete process.env["JIVE_WORKER_ID"]
      site.stop()
    }
  })
})

describe("a mounted input", () => {
  test("isolates both operations inside the proof directory", async () => {
    const read = spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n")
    const write = spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code: "EROFS" }))
    await Effect.runPromise(Effect.gen(() => verifyMount(fixture)))
    expect(read).toHaveBeenCalledWith(`/mnt/compute-check/${fixture}/known.txt`)
    expect(write).toHaveBeenCalledWith(`/mnt/compute-check/${fixture}/write-probe`)
  })

  test("refuses a path supplied as a fixture name", async () => {
    const read = spyOn(mountedInputs, "read").mockResolvedValue("")
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount("../known.txt"))))).toBe(true)
    expect(read).not.toHaveBeenCalled()
  })

  test("rejects unexpected contents before attempting a write", async () => {
    spyOn(mountedInputs, "read").mockResolvedValue("different")
    const write = spyOn(mountedInputs, "write").mockResolvedValue(5)
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount(fixture))))).toBe(true)
    expect(write).not.toHaveBeenCalled()
  })

  test.each([{ code: "EACCES" }, { code: "ENOENT" }, { code: "ENOSPC" }])("rejects $code as evidence of a read-only mount", async ({ code }) => {
    spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n")
    spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code }))
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount(fixture))))).toBe(true)
  })

  test("rejects a writable mount", async () => {
    spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n")
    spyOn(mountedInputs, "write").mockResolvedValue(5)
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount(fixture))))).toBe(true)
  })
})
