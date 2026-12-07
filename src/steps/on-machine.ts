import { FileStore, Workflow } from "@jive-sh/workflow-platform"
import { Effect } from "effect"
import { computeCheckTask } from "../task"

const step = Workflow.stepsOf(computeCheckTask)

/**
 * ON MACHINE: runs on a machine the organization's launcher starts. It describes the machine (its worker id, CPUs,
 * memory and Bun version), writes that description through the organization's file store and reads it back, keeps it
 * as the task's `machine.json`, and ends `checked`.
 */
export const onMachine = step.code({
  endStates: ["checked"],
  access: { resources: ["machines"], services: [FileStore.FileStore] },
  run: function* () {
    // Only globals: Convex bundles this definition for its own runtime, which has no node:os.
    const startedAt = Date.now()
    const store = yield* FileStore.FileStore
    const memInfo = yield* Effect.promise(() => (typeof Bun === "undefined" ? Promise.resolve("") : Bun.file("/proc/meminfo").text().catch(() => "")))
    const memoryKib = Number(/^MemTotal:\s+(\d+) kB/m.exec(memInfo)?.[1] ?? "0")
    const report = {
      worker: process.env["JIVE_WORKER_ID"] ?? "unknown",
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
      note: `ran on ${report.worker}: ${report.cpus} CPUs, ${report.memoryMib} MiB, Bun ${report.bun}; a file written to the organization was read back`,
    }
  },
})
