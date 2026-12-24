import { FileStore, machineCommand, Resources, Workflow } from "@jive-sh/workflow-platform"
import { Effect } from "effect"
import manifest from "../../package.json"
import { changeFixture, verifyMount, mountPath } from "../mounted-inputs"
import { computeCheckTask, computeMountCheckTask } from "../task"

/** The same command runs from the source tree and the published workflow package. */
const machine = {
  most: 1,
  image: "oven/bun:1",
  command: machineCommand([
    "@jive-sh/workflow-platform@4.0.0",
    "convex@1.51.0",
    "effect@4.1.7",
    `${manifest.name}@${manifest.version}`,
  ]),
  cpus: 1,
  memoryGib: 1,
  timeoutSeconds: 600,
  network: { kind: "internet" },
  filesystems: [],
} as const

export const onMachine = Workflow.stepsOf(computeCheckTask).code({
  activity: {
    title: "Check the organization file store",
    description: "Write a worker report, read it back and compare the bytes before saving machine.json.",
  },
  endStates: ["checked"] as const,
  machine,
  access: { resources: ["machines"], services: [FileStore.FileStore] },
  run: function* () {
    return yield* reportMachine()
  },
})

const placement = { resource: "machines", module: "workers", function: "getPlacement" } as const
const placementEffects = [{ op: "action", resource: placement.resource, name: placement.function }] as const

export const onMountedMachine = Workflow.stepsOf(computeMountCheckTask).code({
  activity: {
    title: "Verify the read-only mount",
    description: "Check worker placement, read the expected file and confirm that a write fails with EROFS. Verify the report in the organization file store.",
    effects: placementEffects,
  },
  endStates: ["checked", "failed"] as const,
  retries: { limit: 1, delayMs: 0, giveUp: "failed" },
  machine: { ...machine, filesystems: [{ filesystem: "inputs", path: mountPath, readOnly: true }] },
  access: { resources: ["machines", "inputs"], services: [FileStore.FileStore, Resources.Resources] },
  run: function* (task) {
    yield* requirePlacement()
    const mount = yield* verifyMount(task.fields.fixture)
    return yield* reportMachine(mount)
  },
})

const writableProofMachine = { ...machine, filesystems: [{ filesystem: "inputs", path: mountPath, readOnly: false }] } as const
const fixtureAccess = { resources: ["machines", "inputs"], services: [Resources.Resources] } as const

export const seedInputs = Workflow.stepsOf(computeMountCheckTask).code({
  activity: {
    title: "Prepare the test file",
    description: "Check worker placement, create a directory for this request and write its owner marker and known.txt.",
    effects: placementEffects,
  },
  endStates: ["seeded", "partial", "failed"] as const,
  retries: { limit: 1, delayMs: 0, giveUp: "failed" },
  machine: writableProofMachine,
  access: fixtureAccess,
  run: function* ({ fields }) {
    yield* requirePlacement()
    const result = yield* changeFixture({ fixture: fields.fixture, job: fields.requestedBy, operation: "seed" })
    return { endState: result === "partial" ? "partial" : "seeded" } as const
  },
})

export const cleanupInputs = Workflow.stepsOf(computeMountCheckTask).code({
  activity: {
    title: "Remove the test directory",
    description: "Check worker placement and ownership before removing the test files. Report success only if the task has a worker ID and machine.json.",
    effects: placementEffects,
  },
  endStates: ["cleaned", "cleanedAfterFailure", "failed"] as const,
  retries: { limit: 1, delayMs: 0, giveUp: "failed" },
  machine: writableProofMachine,
  access: fixtureAccess,
  run: function* ({ fields, files }) {
    yield* requirePlacement()
    yield* changeFixture({ fixture: fields.fixture, job: fields.requestedBy, operation: "cleanup" })
    // Only a completed mounted check writes both results to the task.
    const checked = fields.machine && files.some(file => file.name === "machine.json")
    return { endState: checked ? "cleaned" : "cleanedAfterFailure" } as const
  },
})

/** This call belongs to the active run. The server reads and saves placement while its caller waits. */
function* requirePlacement() {
  const resources = yield* Resources.Resources
  const receipt = yield* Effect.gen(() => resources.call(placement)).pipe(Effect.timeout("30 seconds"))
  if (typeof receipt !== "object" || receipt === null || !("status" in receipt) || receipt.status !== "verified") {
    return yield* Effect.fail(new Error("The organization did not verify the live machine placement"))
  }
}

function* reportMachine(mount?: { input: string; contents: string; write: "EROFS" }) {
  // Only globals: Convex bundles this definition for its own runtime, which has no node:os.
  const startedAt = Date.now()
  const store = yield* FileStore.FileStore
  const memInfo = yield* Effect.promise(() => (typeof Bun === "undefined" ? Promise.resolve("") : Bun.file("/proc/meminfo").text().catch(() => "")))
  const memoryKib = Number(/^MemTotal:\s+(\d+) kB/m.exec(memInfo)?.[1] ?? "0")
  const report = {
    worker: process.env["JIVE_WORKER_ID"] ?? "unknown",
    ...(mount ? { mount } : {}),
    cpus: navigator.hardwareConcurrency,
    memoryMib: Math.round(memoryKib / 1024),
    bun: typeof Bun === "undefined" ? "none" : Bun.version,
    startedAt,
    checkedAt: Date.now(),
  }
  const bytes = new TextEncoder().encode(JSON.stringify(report))
  const probe = yield* store.write({ name: "probe.json", bytes })
  const read = yield* store.read(probe)
  if (new TextDecoder().decode(read) !== new TextDecoder().decode(bytes)) {
    return yield* Effect.fail(new Error("a file read back from the organization differs from what was written"))
  }
  return {
    endState: "checked" as const,
    fields: { machine: report.worker },
    files: [{ name: "machine.json", bytes }],
    note: `ran on ${report.worker}: ${report.cpus} CPUs, ${report.memoryMib} MiB, Bun ${report.bun}${mount ? " with a verified input and a refused write (EROFS)" : ""}. The organization returned the same file.`,
  }
}
