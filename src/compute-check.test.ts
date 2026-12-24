import { afterEach, describe, expect, mock, spyOn, test } from "bun:test"
import { activityOfGraph, problemsOf } from "@jive-sh/workflow-platform"
import { type ComputeWorkerEnvironment, type IWorkflowPlatformClient, runComputeWorker, type TakenStep, WorkflowPlatformClient } from "@jive-sh/workflow-platform/worker/index.ts"
import { Effect, Exit, Option, pipe } from "effect"
import { FetchHttpClient } from "effect/http"
import { mkdtemp, rm, symlink } from "node:fs/promises"
import { tmpdir } from "node:os"
import manifest from "../package.json"
import { changeFixture, mountedInputs, verifyMount } from "./mounted-inputs"
import * as packageWorkflows from "./generated/workflows"

afterEach(() => mock.restore())
const fixture = "proof-0123456789abcdef0123456789abcdef"

describe("the compute check's graph", () => {
  test.each([
    {
      name: "computeCheck",
      workflow: packageWorkflows.computeCheck,
      queues: {
        "event.request>step.onMachine": "File store check requested",
        "step.onMachine.checked>end.checked": "Report verified",
      },
    },
    {
      name: "computeMountCheck",
      workflow: packageWorkflows.computeMountCheck,
      queues: {
        "event.request>step.seedInputs": "Mount check requested",
        "step.seedInputs.seeded>step.onMountedMachine": "Fixture ready",
        "step.seedInputs.partial>step.cleanupInputs": "Fixture partially written",
        "step.seedInputs.failed>end.failed": "Setup failed",
        "step.onMountedMachine.checked>step.cleanupInputs": "Check passed",
        "step.onMountedMachine.failed>step.cleanupInputs": "Check failed",
        "step.cleanupInputs.cleaned>end.checked": "Cleaned after success",
        "step.cleanupInputs.cleanedAfterFailure>end.failed": "Cleaned after failure",
        "step.cleanupInputs.failed>end.failed": "Cleanup failed",
      },
    },
  ])("$name keeps the 0.4.0 routes and names each input and outcome queue", ({ name, workflow, queues }) => {
    const { graph, runnableSteps } = workflow
    expect(graph.name).toBe(name)
    expect(problemsOf(graph)).toEqual([])
    expect(graph.events).toEqual([{ id: "request", kind: "request" }])
    expect(graph.modelGroups).toBeUndefined()
    for (const step of graph.steps) {
      expect(step.kind).toBe("code")
      expect(step.modelGroup).toBeUndefined()
      expect(step.endStates.length).toBeGreaterThan(0)
      expect(runnableSteps[step.id]?.endStates).toEqual(step.endStates)
    }
    for (const { from, guard } of graph.lines) {
      if ("step" in from) expect(runnableSteps[from.step]?.outcomeLabels?.get(from.endState)).toBe(guard)
    }
    expect(Object.fromEntries(graph.lines.map(line => [line.id, line.guard]))).toStrictEqual(queues)
    expect(Object.fromEntries(activityOfGraph(graph).edges.map(edge => [edge.id, edge.guard]))).toStrictEqual(queues)
  })

  test("shows the requested checks as code and identifies the worker placement calls", () => {
    const normal = activityOfGraph(packageWorkflows.computeCheck.graph)
    const proof = activityOfGraph(packageWorkflows.computeMountCheck.graph)
    expect(normal.title).toBe("Compute check")
    expect(proof.title).toBe("Compute mount check")
    for (const workflow of [normal, proof]) {
      expect(workflow.inputs).toEqual([{ id: "request", name: "enqueue" }])
      for (const step of workflow.steps) {
        expect(step.kind).toBe("code")
        expect(step.description).toMatch(/\S/)
      }
    }
    expect(normal.steps).toMatchObject([{ id: "onMachine", title: "Check the organization file store" }])
    expect(normal.steps[0]?.effects).toBeUndefined()
    for (const step of proof.steps) {
      expect(step.effects).toEqual([{ op: "action", resource: "machines", name: "getPlacement" }])
    }
  })

  test("keeps each worker on the compiled platform and workflow versions with the same machine limits", () => {
    const platform = `@jive-sh/workflow-platform@${manifest.devDependencies["@jive-sh/workflow-platform"]}`
    for (const workflow of packageWorkflows.workflows) {
      for (const step of workflow.graph.steps) {
        expect(step.machine).toMatchObject({
          most: 1, image: "oven/bun:1", cpus: 1, memoryGib: 1, timeoutSeconds: 600, network: { kind: "internet" },
        })
        const command = step.machine?.command.join(" ")
        expect(command).toContain(` ${platform} `)
        expect(command).toContain(` ${manifest.name}@${manifest.version} `)
      }
    }
  })

  test("keeps the names an organization's tasks, history and resource binding are stored under", () => {
    // An organization binds the resource `machines` of the workflow `computeCheck` to a compute connection, and its
    // tasks sit at `onMachine` or ended `checked`: renaming any of these strands them.
    const normal = packageWorkflows.computeCheck.graph
    expect(normal.resources).toEqual({ machines: { provider: "compute", type: "worker", permissions: ["run"] } })
    expect(normal.endStates).toEqual(["checked"])
    expect(normal.budgets).toEqual({ agents: 0, cpu: 1 })
    expect(normal.steps.map(step => step.id)).toEqual(["onMachine"])
    expect(normal.steps[0]?.access).toEqual({ services: ["FileStore"], resources: ["machines"] })
    expect(normal.steps[0]?.machine?.filesystems).toEqual([])
    const proof = packageWorkflows.computeMountCheck.graph
    expect(proof.endStates).toEqual(["checked", "failed"])
    expect(proof.budgets).toEqual({ agents: 0, cpu: 1 })
    expect(proof.resources).toEqual({
      machines: { provider: "compute", type: "worker", permissions: ["run"] },
      inputs: { provider: "compute", type: "filesystem", permissions: ["mount"] },
    })
    const proofSteps = proof.steps
    expect(proofSteps.map(step => step.id).sort()).toEqual(["cleanupInputs", "onMountedMachine", "seedInputs"])
    for (const step of proofSteps) {
      expect(step.access).toEqual({
        resources: ["machines", "inputs"],
        services: step.id === "onMountedMachine" ? ["FileStore", "Resources"] : ["Resources"],
      })
      expect(step.retries).toEqual({ limit: 1, delayMs: 0, giveUp: "failed" })
      expect(step.machine?.filesystems).toEqual([
        { filesystem: "inputs", path: "/mnt/compute-check", readOnly: step.id === "onMountedMachine" },
      ])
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
    { workflow: "computeMountCheck", step: "cleanupInputs", mounted: true, status: "refused" },
    { workflow: "computeMountCheck", step: "cleanupInputs", mounted: true, status: "verified", result: "cleanedAfterFailure" },
    { workflow: "computeMountCheck", step: "cleanupInputs", mounted: true, status: "verified", result: "cleaned" },
    { workflow: "computeMountCheck", step: "seedInputs", mounted: true, status: "verified", result: "seeded" },
    { workflow: "computeMountCheck", step: "seedInputs", mounted: true, status: "verified", result: "partial" },
  ])("$workflow $step with placement $status ($result)", async ({ workflow, step, mounted, status, result }) => {
    const site = fakeOrganizationSite()
    const read = spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n")
    const write = spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code: "EROFS" }))
    const change = spyOn(mountedInputs, "runScript").mockResolvedValue(result === "partial" ? 42 : 0)
    process.env["JIVE_WORKER_ID"] = "checks/one"
    try {
      const checked = result === "cleaned"
      const fields = step === "cleanupInputs" || step === "seedInputs"
        ? { fixture, requestedBy: "42-1", ...(checked ? { machine: "checks/probe" } : {}) } : mounted ? { fixture } : {}
      const files = checked ? [{ name: "machine.json", ref: "probe/machine.json" }] : []
      const platform = new FakePlatform([{ run: "run-9", workflow, step, task: { id: "task-9", fields, files, notes: [] } }])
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
        expect(change).not.toHaveBeenCalled()
        expect(platform.completions).toEqual([])
        expect(read).not.toHaveBeenCalled()
        expect(write).not.toHaveBeenCalled()
        expect(site.kept.size).toBe(0)
        return
      }
      if (result) {
        expect(change).toHaveBeenCalledTimes(1)
        expect(platform.completions).toMatchObject([{ endState: result }])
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

describe("fixture ownership", () => {
  test.each([
    { name: "owned partial seed", clean: true },
    { name: "other job", clean: false },
    { name: "missing owner", clean: false },
    { name: "symlink owner", clean: false },
    { name: "extra entry", clean: false },
  ])("cleanup of $name", async ({ name, clean }) => {
    const root = await mkdtemp(tmpdir() + "/compute-check-")
    const directory = root + "/" + fixture
    const job = "42-1"
    // Run the actual scripts against an isolated directory. Fail the second printf after opening known.txt.
    const failWrite = 'printf() { if [ "$#" = 1 ]; then return 1; fi; command printf "$@"; }\n'
    spyOn(mountedInputs, "runScript").mockImplementation(({ script, fixture, job }) =>
      Bun.spawn(["sh", "-ec", failWrite + script, "sh", root, fixture, job]).exited)
    try {
      const seed = Effect.gen(() => changeFixture({ fixture, job, operation: "seed" }))
      expect(await Effect.runPromise(seed)).toBe("partial")
      expect(Exit.isFailure(await Effect.runPromiseExit(seed))).toBe(true)
      const owner = directory + "/owner"
      if (name === "other job") await Bun.write(owner, fixture + ":43-1\n")
      if (name === "missing owner" || name === "symlink owner") await rm(owner)
      if (name === "symlink owner") {
        await Bun.write(root + "/outside", fixture + ":" + job + "\n")
        await symlink(root + "/outside", owner)
      }
      if (name === "extra entry") await Bun.write(directory + "/.foreign", "foreign")
      const result = await Effect.runPromiseExit(Effect.gen(() => changeFixture({ fixture, job, operation: "cleanup" })))
      expect(Exit.isSuccess(result)).toBe(clean)
      expect(await Bun.file(directory + "/known.txt").exists()).toBe(!clean)
    } finally {
      await rm(root, { recursive: true, force: true })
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
