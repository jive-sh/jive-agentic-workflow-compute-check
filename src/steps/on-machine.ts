import { FileStore, machineCommand, Resources, Workflow } from "@jive-sh/workflow-platform";
import { Array, type Cause, Effect, Option, pipe, Schema, String } from "effect";
import manifest from "../../package.json";
import { changeFixture, type MountProof, mountPath, verifyMount } from "../mounted-inputs";
import { computeCheckTask, computeMountCheckTask } from "../task";

/** The same command runs from the source tree and the published workflow package. */
export const checkMachine = {
  most: 1,
  image: "oven/bun:1",
  command: machineCommand(["convex@1.51.0", "effect@4.1.7", `${manifest.name}@${manifest.version}`]),
  cpus: 1,
  memoryGib: 1,
  timeoutSeconds: 600,
  network: { kind: "internet" },
  filesystems: [],
} as const;

export const onMachine = Workflow.stepsOf(computeCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Check the organization file store",
    description: "Write a worker report, read it back and compare the bytes before saving machine.json.",
  }),
  endStates: ["checked"],
  maybeMachine: Option.some(checkMachine),
  access: { ...Workflow.NO_ACCESS, resources: ["machines"], services: [FileStore.FileStore] },
  run: function* () {
    return yield* reportMachine(Option.none());
  },
});

const placement = { resource: "machines", module: "workers", function: "getPlacement", args: {} } as const;
const placementEffects = [{ op: "action", resource: placement.resource, name: placement.function }] as const;

/** A run of the proof that fails isn't tried again: the task goes on to the cleanup, or ends. */
const ONCE = { limit: 1, delayMs: 0, giveUp: "failed" } as const;

export const onMountedMachine = Workflow.stepsOf(computeMountCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Verify the read-only mount",
    description: "Check worker placement, read the expected file and confirm that a write fails with EROFS. Verify the report in the organization file store.",
    effects: placementEffects,
  }),
  endStates: ["checked", "failed"],
  maybeRetries: Option.some(ONCE),
  maybeMachine: Option.some({ ...checkMachine, filesystems: [{ filesystem: "inputs", path: mountPath, readOnly: true }] }),
  access: { ...Workflow.NO_ACCESS, resources: ["machines", "inputs"], services: [FileStore.FileStore, Resources.Resources] },
  run: function* (task) {
    yield* requirePlacement();
    const mount = yield* verifyMount(task.fields.fixture);
    return yield* reportMachine(Option.some(mount));
  },
});

const writableProofMachine = { ...checkMachine, filesystems: [{ filesystem: "inputs", path: mountPath, readOnly: false }] } as const;
const fixtureAccess = { ...Workflow.NO_ACCESS, resources: ["machines", "inputs"], services: [Resources.Resources] } as const;

export const seedInputs = Workflow.stepsOf(computeMountCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Prepare the test file",
    description: "Check worker placement, create a directory for this request and write its owner marker and known.txt.",
    effects: placementEffects,
  }),
  endStates: ["seeded", "partial", "failed"],
  maybeRetries: Option.some(ONCE),
  maybeMachine: Option.some(writableProofMachine),
  access: fixtureAccess,
  run: function* ({ fields }) {
    yield* requirePlacement();
    const result = yield* changeFixture({ fixture: fields.fixture, maybeJob: fields.requestedBy, operation: "seed" });
    return Workflow.outcome(result === "partial" ? "partial" : "seeded");
  },
});

export const cleanupInputs = Workflow.stepsOf(computeMountCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Remove the test directory",
    description: "Check worker placement and ownership before removing the test files. Report success only if the task has a worker ID and machine.json.",
    effects: placementEffects,
  }),
  endStates: ["cleaned", "cleanedAfterFailure", "failed"],
  maybeRetries: Option.some(ONCE),
  maybeMachine: Option.some(writableProofMachine),
  access: fixtureAccess,
  run: function* ({ fields, files }) {
    yield* requirePlacement();
    yield* changeFixture({ fixture: fields.fixture, maybeJob: fields.requestedBy, operation: "cleanup" });
    // Only a completed mounted check writes both results to the task.
    const checked = Option.exists(fields.machine, String.isNonEmpty) && files.some((file) => file.name === "machine.json");
    return Workflow.outcome(checked ? "cleaned" : "cleanedAfterFailure");
  },
});

const isVerifiedPlacement = Schema.is(Schema.Struct({ status: Schema.Literal("verified") }));

/**
 * This call belongs to the active run. The server reads and saves placement while its caller waits. A call the organization
 * refuses fails as `ResourceCallRefused`, and one that got no answer as `ResourceCallFailed` (platform 6.11.0); either
 * fails the run, which isn't tried again.
 */
function* requirePlacement(): Effect.fn.Return<
  void,
  Resources.ResourceCallFailed | Resources.ResourceCallRefused | Cause.TimeoutError | Error,
  Resources.Resources
> {
  const resources = yield* Resources.Resources;
  const receipt = yield* pipe(
    Effect.gen(() => resources.call(placement)),
    Effect.timeout("30 seconds"),
  );
  if (!isVerifiedPlacement(receipt)) return yield* Effect.fail(new Error("The organization did not verify the live machine placement"));
}

/**
 * The machine's memory, as Linux reports it. The report has always held 0 for a machine that has no such report, such as a
 * Mac running the tests; the log then says why.
 */
const readMemoryMib = pipe(
  Effect.tryPromise(() => Bun.file("/proc/meminfo").text()),
  Effect.flatMap((memInfo) => pipe(memInfo, String.match(/(?<=^MemTotal:\s+)\d+(?= kB)/m), Option.flatMap(Array.head), Effect.fromOption)),
  Effect.map((kib) => Math.round(Number(kib) / 1024)),
  Effect.catch((cause) => Effect.as(Effect.logWarning("the machine's memory can't be read, so machine.json says 0 MiB:", cause), 0)),
);

function* reportMachine(maybeMount: Option.Option<MountProof>) {
  // Only globals: Convex bundles this definition for its own runtime, which has no node:os.
  const startedAt = Date.now();
  const store = yield* FileStore.FileStore;
  const memoryMib = yield* readMemoryMib;
  const report = {
    worker: Option.getOrElse(Option.fromUndefinedOr(process.env["JIVE_WORKER_ID"]), () => "unknown"),
    ...Option.match(maybeMount, { onNone: () => ({}), onSome: (mount) => ({ mount }) }),
    cpus: navigator.hardwareConcurrency,
    memoryMib,
    bun: "Bun" in globalThis ? Bun.version : "none",
    startedAt,
    checkedAt: Date.now(),
  };
  const bytes = new TextEncoder().encode(JSON.stringify(report));
  const probe = yield* store.write({ name: "probe.json", bytes });
  const read = yield* store.read(probe);
  if (new TextDecoder().decode(read) !== new TextDecoder().decode(bytes)) {
    return yield* Effect.fail(new Error("a file read back from the organization differs from what was written"));
  }
  const machineDescription = `ran on ${report.worker}: ${report.cpus} CPUs, ${report.memoryMib} MiB, Bun ${report.bun}`;
  return pipe(
    Workflow.outcome("checked"),
    Workflow.withFields({ machine: Option.some(report.worker) }),
    Workflow.withFiles([{ name: "machine.json", bytes }]),
    Workflow.withNote(
      `${machineDescription}${Option.isSome(maybeMount) ? " with a verified input and a refused write (EROFS)" : ""}. The organization returned the same file.`,
    ),
  );
}
