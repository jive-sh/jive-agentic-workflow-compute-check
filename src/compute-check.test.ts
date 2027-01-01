import { afterEach, beforeEach, describe, expect, mock, spyOn, test } from "bun:test";
import { activityOfGraph, problemsOf, type RunnableStep } from "@jive-sh/workflow-platform";
import {
  type ComputeWorkerEnvironment,
  type IMachineLaunch,
  MachineLaunch,
  organizationWorkerPlatform,
  runComputeWorker,
  SessionDeadline,
  type WaitingAnswer,
  WorkflowPlatformClient,
} from "@jive-sh/workflow-platform/worker/index.ts";
import { Effect, Exit, Option, pipe, Schema, Struct } from "effect";
import { FetchHttpClient } from "effect/http";
import { mkdtemp, rm, symlink } from "node:fs/promises";
import { tmpdir } from "node:os";
import manifest from "../package.json";
import { changeFixture, mountedInputs, verifyMount } from "./mounted-inputs";
import * as packageWorkflows from "./generated/workflows";

afterEach(() => mock.restore());
const fixture = "proof-0123456789abcdef0123456789abcdef";

/** Every outcome of the steps a worker runs, in order, with the name its step gives the queue it leads to. */
const outcomesOf = <Fields, Services>(runnableSteps: Readonly<Record<string, RunnableStep<Fields, string, Services>>>) =>
  Object.entries(runnableSteps).flatMap(([step, runnable]) => {
    return runnable.endStates.map((endState) => ({ step, endState, label: Option.fromUndefinedOr(runnable.outcomeLabels.get(endState)) }));
  });

describe("the compute check's graph", () => {
  test.each([
    {
      name: "computeCheck",
      graph: packageWorkflows.computeCheck.graph,
      outcomes: outcomesOf(packageWorkflows.computeCheck.runnableSteps),
      queues: {
        "event.request>step.onMachine": "File store check requested",
        "step.onMachine.checked>end.checked": "Report verified",
      },
    },
    {
      name: "computeAlwaysCheck",
      graph: packageWorkflows.computeAlwaysCheck.graph,
      outcomes: outcomesOf(packageWorkflows.computeAlwaysCheck.runnableSteps),
      queues: {
        "event.request>step.onMachine": "Kept machine check requested",
        "step.onMachine.checked>end.checked": "Report verified",
      },
    },
    {
      name: "computeMountCheck",
      graph: packageWorkflows.computeMountCheck.graph,
      outcomes: outcomesOf(packageWorkflows.computeMountCheck.runnableSteps),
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
  ])("$name keeps the 0.4.0 routes and names each input and outcome queue", ({ name, graph, outcomes, queues }) => {
    expect(graph.name).toBe(name);
    expect(problemsOf(graph)).toEqual([]);
    expect(graph.events).toEqual([{ id: "request", kind: "request" }]);
    expect(graph).not.toHaveProperty("modelGroups");
    for (const step of graph.steps) {
      expect(step.kind).toBe("code");
      expect(step).not.toHaveProperty("modelGroup");
      expect(step.endStates.length).toBeGreaterThan(0);
    }
    const stepEnds = outcomes.map(({ step, endState }) => ({ step, endState }));
    expect(graph.steps.flatMap((step) => step.endStates.map((endState) => ({ step: step.id, endState })))).toEqual(stepEnds);
    expect(graph.lines.flatMap((line) => ("step" in line.from ? [{ ...line.from, label: Option.fromUndefinedOr(line.guard) }] : []))).toEqual(outcomes);
    const named = Object.entries(queues).map(([id, title]) => ({ id, title: Option.some(title) }));
    expect(graph.lines.map((line) => ({ id: line.id, title: Option.fromUndefinedOr(line.guard) }))).toStrictEqual(named);
    expect(activityOfGraph(graph).edges.map((edge) => ({ id: edge.id, title: Option.fromUndefinedOr(edge.guard) }))).toStrictEqual(named);
  });

  test("shows the requested checks as code and identifies the worker placement calls", () => {
    const normal = activityOfGraph(packageWorkflows.computeCheck.graph);
    const kept = activityOfGraph(packageWorkflows.computeAlwaysCheck.graph);
    const proof = activityOfGraph(packageWorkflows.computeMountCheck.graph);
    expect(normal.title).toBe("Compute check");
    expect(kept.title).toBe("Compute always check");
    expect(proof.title).toBe("Compute mount check");
    for (const workflow of [normal, kept, proof]) {
      expect(workflow.inputs).toEqual([{ id: "request", name: "enqueue" }]);
      for (const step of workflow.steps) {
        expect(step.kind).toBe("code");
        expect(step.description).toMatch(/\S/);
      }
    }
    for (const workflow of [normal, kept]) {
      expect(workflow.steps).toMatchObject([{ id: "onMachine", title: "Check the organization file store" }]);
      for (const step of workflow.steps) expect(step).not.toHaveProperty("effects");
    }
    for (const step of proof.steps) {
      expect(step).toHaveProperty("effects", [{ op: "action", resource: "machines", name: "getPlacement" }]);
    }
  });

  test("keeps each worker on its organization's platform version and this workflow version, with the same machine limits", () => {
    // Since platform 6.3.0 a machine installs the platform its organization's server runs, whatever a package names.
    const platform = '"@jive-sh/workflow-platform@$JIVE_PLATFORM_VERSION"';
    for (const workflow of packageWorkflows.workflows) {
      for (const step of workflow.graph.steps) {
        const machine = Option.getOrThrow(Option.fromUndefinedOr(step.machine));
        expect(machine).toMatchObject({
          // The mirror check runs two machines at once, so two of them write one mirror together.
          most: workflow.name === "computeMirrorCheck" ? 2 : 1,
          image: "oven/bun:1",
          cpus: 1,
          memoryGib: 1,
          timeoutSeconds: 600,
          network: { kind: "internet" },
        });
        const command = machine.command.join(" ");
        expect(command).toContain(` ${platform} `);
        expect(command).toContain(` ${manifest.name}@${manifest.version} `);
      }
    }
  });

  test("keeps the file store check's machine warm for 120 seconds after each task, the always check's at all times, and the mount check's not at all", () => {
    expect(packageWorkflows.computeCheck.graph).toHaveProperty("keepWarm", { kind: "idle", seconds: 120 });
    expect(packageWorkflows.computeAlwaysCheck.graph).toHaveProperty("keepWarm", { kind: "always" });
    expect(packageWorkflows.computeMountCheck.graph).not.toHaveProperty("keepWarm");
  });

  test("registers the always check with no CPU to start its machine, and the other two with one", () => {
    // A first registration takes its budgets from the graph and a later one keeps the stored ones, so a CPU budget of 0
    // here is what keeps a deploy from starting the always check's machine.
    expect(packageWorkflows.computeAlwaysCheck.graph.budgets).toEqual({ agents: 0, cpu: 0 });
    expect(packageWorkflows.computeCheck.graph.budgets).toEqual({ agents: 0, cpu: 1 });
    expect(packageWorkflows.computeMountCheck.graph.budgets).toEqual({ agents: 0, cpu: 1 });
  });

  test("keeps the names an organization's tasks, history and resource binding are stored under", () => {
    // An organization binds the resource `machines` of the workflow `computeCheck` to a compute connection, and its
    // tasks sit at `onMachine` or ended `checked`: renaming any of these strands them.
    for (const normal of [packageWorkflows.computeCheck.graph, packageWorkflows.computeAlwaysCheck.graph]) {
      expect(normal).toHaveProperty("resources", { machines: { provider: "compute", type: "worker", permissions: ["run"] } });
      expect(normal.endStates).toEqual(["checked"]);
      expect(normal.steps.map((step) => step.id)).toEqual(["onMachine"]);
      for (const step of normal.steps) {
        expect(step).toHaveProperty("access", { services: ["FileStore"], resources: ["machines"] });
        expect(step).toHaveProperty("machine.filesystems", []);
      }
    }
    const proof = packageWorkflows.computeMountCheck.graph;
    expect(proof.endStates).toEqual(["checked", "failed"]);
    expect(proof.budgets).toEqual({ agents: 0, cpu: 1 });
    expect(proof).toHaveProperty("resources", {
      machines: { provider: "compute", type: "worker", permissions: ["run"] },
      inputs: { provider: "compute", type: "filesystem", permissions: ["mount"] },
    });
    const proofSteps = proof.steps;
    expect(proofSteps.map((step) => step.id).sort()).toEqual(["cleanupInputs", "onMountedMachine", "seedInputs"]);
    for (const step of proofSteps) {
      expect(step).toHaveProperty("access", {
        resources: ["machines", "inputs"],
        services: step.id === "onMountedMachine" ? ["FileStore", "Resources"] : ["Resources"],
      });
      expect(step).toHaveProperty("retries", { limit: 1, delayMs: 0, giveUp: "failed" });
      expect(step).toHaveProperty("machine.filesystems", [{ filesystem: "inputs", path: "/mnt/compute-check", readOnly: step.id === "onMountedMachine" }]);
    }
  });
});

type StoredFields = Readonly<Record<string, string>>;

/** A task as the organization stores it and hands it to the worker of one step, and what it answers about the worker's placement. */
interface StoredStep {
  readonly workflow: string;
  readonly step: string;
  readonly fields: StoredFields;
  readonly files: ReadonlyArray<{ readonly name: string; readonly ref: string }>;
  /** The answer to `getPlacement`, as JSON text. */
  readonly placement: string;
}

/** A call of one of the organization's functions, as the worker sends it. */
const FunctionCall = Schema.fromJsonString(Schema.Struct({ path: Schema.String, args: Schema.Tuple([Schema.Record(Schema.String, Schema.Unknown)]) }));

/** The machine's session, which the worker sends as `sessionToken` to each function and as a bearer token to each file route. */
const SESSION = "the-token";

/**
 * The organization's server on 127.0.0.1, for the right session only. Its functions hand out one stored task, then nothing,
 * and record what a worker tells them, as JSON. Its file routes keep what a run posts, under the run.
 */
const fakeOrganization = ({ workflow, step, fields, files, placement }: StoredStep) => {
  const kept = new Map<string, Uint8Array>();
  const takes: Array<unknown> = [];
  /** What each completed run reported: a key that wasn't sent isn't here. */
  const completions: Array<unknown> = [];
  const failures: Array<unknown> = [];
  const placementCalls: Array<unknown> = [];
  const waiting = [JSON.stringify({ run: "run-9", workflow, step, task: { id: "task-9", fields, files, notes: [] } })];
  const answerOf = ({ path, args: [sent] }: typeof FunctionCall.Type): string => {
    switch (path) {
      case "workers:budgets":
        return "[]";
      case "workers:take":
        takes.push(sent["steps"]);
        return waiting.splice(0, 1).concat("null").slice(0, 1).join();
      case "workers:complete":
        completions.push(Struct.omit(sent, ["run", "workflow", "measurements"]));
        return "null";
      case "workers:fail":
        failures.push(sent["error"]);
        return "null";
      case "workers:resourceCall":
        placementCalls.push(sent);
        return placement;
      default:
        return "null";
    }
  };
  const server = Bun.serve({
    port: 0,
    hostname: "127.0.0.1",
    async fetch(request) {
      const url = new URL(request.url);
      if (url.pathname.startsWith("/api/")) {
        const { path, args } = Schema.decodeSync(FunctionCall)(await request.text());
        if (args[0]["sessionToken"] !== SESSION) return new Response("", { status: 401 });
        const answer = answerOf({ path, args: [Struct.omit(args[0], ["sessionToken"])] });
        return new Response(`{"status":"success","value":${answer}}`, { headers: { "Content-Type": "application/json" } });
      }
      if (!Option.contains(Option.fromNullOr(request.headers.get("authorization")), `Bearer ${SESSION}`)) return new Response("", { status: 401 });
      if (url.pathname !== "/worker/files") return new Response("", { status: 404 });
      const run = url.searchParams.getAll("run").join();
      if (request.method === "POST") {
        const name = url.searchParams.getAll("name").join();
        const ref = `${run}/${name}`;
        kept.set(ref, new Uint8Array(await request.arrayBuffer()));
        return Response.json({ name, ref });
      }
      const ref = url.searchParams.getAll("ref").join();
      const maybeBytes = Option.filter(Option.fromUndefinedOr(kept.get(ref)), () => ref.startsWith(`${run}/`));
      return Option.match(maybeBytes, { onNone: () => new Response("", { status: 404 }), onSome: (bytes) => new Response(bytes) });
    },
  });
  return { origin: server.url.origin, kept, takes, completions, failures, placementCalls, stop: () => server.stop(true) };
};

const machineFile = { name: "machine.json", ref: "probe/machine.json" };
/**
 * A placement the organization verified, which only the DigitalOcean connector's `workers.getPlacement` answers. No
 * organization passes that call on to it: see `PLACEMENT_REFUSED`. The tests that pass with it show what the mount check's
 * steps do with a verified placement, not that a platform gives one.
 */
const verified = '{"status":"verified"}';
/**
 * What the organization's server answers the mount check's `workers.getPlacement` on `machines`: a step may call a compute
 * connector only to read its own bound filesystem (`mayReachCompute` in the platform's src/workflows/run-resources.ts, since
 * 5.5.0, and in jive-abstract-organization before it), and the compute contract has no such operation. So every step of
 * the mount check fails on a real organization until its placement check is decided
 * (https://github.com/jive-sh/jive-agentic-workflow-compute-check/issues/4).
 */
const PLACEMENT_REFUSED = '{"status":"refused","reason":"A step can read only its bound filesystem."}';
const placementCall = { run: "run-9", resource: "machines", module: "workers", function: "getPlacement", args: {} };

/**
 * Runs one step on a compute worker, on the worker's own code, and says what it told the organization and how often it
 * watched its launcher for more tasks. The launcher answers `stop` to each watch, as it does once a warm machine's launch
 * should end, and its session lasts longer than one task, so the machine never renews it.
 */
const runStoredStep = async (stored: StoredStep) => {
  const { origin, stop, ...organization } = fakeOrganization(stored);
  const { workflow, step } = stored;
  // The environment the platform gives a machine for this workflow.
  const environment: ComputeWorkerEnvironment = {
    JIVE_ORGANIZATION_URL: origin,
    JIVE_ORGANIZATION_SITE_URL: origin,
    JIVE_WORKER_MODULE: "workers",
    JIVE_ORG_SESSION_TOKEN: SESSION,
    JIVE_WORKER_ID: "checks/one",
    JIVE_WORKFLOW: workflow,
    JIVE_WORKFLOW_MODULE: "jive-agentic-workflow-compute-check/workflows",
    JIVE_COMPUTE_RESOURCE: "machines",
    JIVE_COMPUTE_STEP: Option.some(step),
    // The version the launcher puts in a machine's environment: its server's, here the exact one this package pins.
    JIVE_PLATFORM_VERSION: Option.some(manifest.devDependencies["@jive-sh/workflow-platform"]),
  };
  const watches: Array<Option.Option<WaitingAnswer>> = [];
  const launcher: IMachineLaunch = {
    firstSession: { token: SESSION, expiresAt: Date.now() + 60 * 60_000 },
    *renew() {
      return yield* Effect.die("a session that outlasts one task is never renewed before the task");
    },
    *nextAnswer({ maybeSkipped }) {
      watches.push(maybeSkipped);
      return Option.some<WaitingAnswer>({ status: "stop" });
    },
    platformWith: (session) => organizationWorkerPlatform({ ...environment, JIVE_ORG_SESSION_TOKEN: session.token }),
  };
  try {
    const exit = await Effect.runPromiseExit(
      pipe(
        // The worker imports the module the platform names: this package's workflows export.
        Effect.gen(() => runComputeWorker({ environment, importWorkflowModule: async () => packageWorkflows })),
        Effect.provideService(WorkflowPlatformClient, organizationWorkerPlatform(environment)),
        Effect.provideService(MachineLaunch, launcher),
        Effect.provideService(SessionDeadline, { *move() {} }),
        Effect.provide(FetchHttpClient.layer),
      ),
    );
    expect(exit).toEqual(Exit.succeed(1));
    // It asked for this step alone, and once more after it.
    expect(organization.takes).toEqual([[{ workflow, step }], [{ workflow, step }]]);
    return { ...organization, watches };
  } finally {
    stop();
  }
};

/** The mount as a passing check finds it: the known file is there, a write is refused and each fixture script exits with `status`. */
const mountAnswering = (status: number) => ({
  read: spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n"),
  write: spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code: "EROFS" })),
  change: spyOn(mountedInputs, "runScript").mockResolvedValue(status),
});

const MachineReport = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const machineReportIn = (kept: ReadonlyMap<string, Uint8Array>) =>
  pipe(
    Option.fromUndefinedOr(kept.get("run-9/machine.json")),
    Option.map((bytes) => Schema.decodeSync(MachineReport)(new TextDecoder().decode(bytes))),
    Option.getOrThrow,
  );

describe("the compute check on a compute worker", () => {
  beforeEach(() => {
    process.env["JIVE_WORKER_ID"] = "checks/one";
  });
  afterEach(() => {
    delete process.env["JIVE_WORKER_ID"];
  });

  test.each<{ readonly workflow: string; readonly step: string; readonly stored: StoredFields; readonly mounted: boolean; readonly note: string }>([
    { workflow: "computeCheck", step: "onMachine", stored: {}, mounted: false, note: "." },
    { workflow: "computeCheck", step: "onMachine", stored: { requestedBy: "the deploy" }, mounted: false, note: "." },
    { workflow: "computeAlwaysCheck", step: "onMachine", stored: { requestedBy: "42-1" }, mounted: false, note: "." },
    {
      workflow: "computeMountCheck",
      step: "onMountedMachine",
      stored: { fixture },
      mounted: true,
      note: " with a verified input and a refused write (EROFS).",
    },
    {
      workflow: "computeMountCheck",
      step: "onMountedMachine",
      stored: { fixture, requestedBy: "42-1" },
      mounted: true,
      note: " with a verified input and a refused write (EROFS).",
    },
  ])("$workflow $step on the stored task $stored writes down the same fields, files and note as 0.5.0", async ({ workflow, step, stored, mounted, note }) => {
    const { read, write } = mountAnswering(0);
    const run = await runStoredStep({ workflow, step, fields: stored, files: [], placement: verified });
    expect(run.placementCalls).toEqual(mounted ? [placementCall] : []);
    const report = machineReportIn(run.kept);
    expect(run.completions).toStrictEqual([
      {
        endState: "checked",
        fields: { ...stored, machine: "checks/one" },
        files: [{ name: "machine.json", ref: "run-9/machine.json" }],
        note: `ran on checks/one: ${String(report["cpus"])} CPUs, ${String(report["memoryMib"])} MiB, Bun ${Bun.version}${note} The organization returned the same file.`,
      },
    ]);
    const machine = { cpus: expect.any(Number), memoryMib: expect.any(Number), bun: Bun.version, startedAt: expect.any(Number), checkedAt: expect.any(Number) };
    const mount = { input: `/mnt/compute-check/${fixture}/known.txt`, contents: "jive-compute-check\n", write: "EROFS" };
    expect(report).toStrictEqual(mounted ? { worker: "checks/one", mount, ...machine } : { worker: "checks/one", ...machine });
    expect(Object.keys(report)).toEqual(["worker", ...(mounted ? ["mount"] : []), "cpus", "memoryMib", "bun", "startedAt", "checkedAt"]);
    expect(read).toHaveBeenCalledTimes(mounted ? 1 : 0);
    expect(write).toHaveBeenCalledTimes(mounted ? 1 : 0);
    expect([...run.kept.keys()]).toEqual(["run-9/probe.json", "run-9/machine.json"]);
    // The machines of the file store check and the always check stay to watch for their next task, and stop when their
    // launcher says so; the mount check's machine exits once no task is left, without watching.
    expect(run.watches).toEqual(workflow === "computeMountCheck" ? [] : [Option.none()]);
  });

  test("a machine without a worker ID is recorded as unknown", async () => {
    delete process.env["JIVE_WORKER_ID"];
    const run = await runStoredStep({ workflow: "computeCheck", step: "onMachine", fields: {}, files: [], placement: verified });
    expect(run.completions).toMatchObject([{ endState: "checked", fields: { machine: "unknown" } }]);
    expect(machineReportIn(run.kept)["worker"]).toBe("unknown");
  });

  test.each([
    { name: "missing", path: "/nonexistent/meminfo" },
    { name: "empty", path: "/dev/null" },
  ])("a machine whose memory report is $name passes the check, recorded with 0 MiB", async ({ path }) => {
    spyOn(Bun, "file").mockReturnValue(Bun.file(path));
    const run = await runStoredStep({ workflow: "computeCheck", step: "onMachine", fields: {}, files: [], placement: verified });
    expect(run.completions).toMatchObject([{ endState: "checked", note: expect.stringContaining(" CPUs, 0 MiB, Bun ") }]);
    expect(machineReportIn(run.kept)["memoryMib"]).toBe(0);
  });

  test.each([
    { status: 0, endState: "seeded" },
    { status: 42, endState: "partial" },
  ])("seedInputs ends $endState when its script exits with $status", async ({ status, endState }) => {
    const { change } = mountAnswering(status);
    const run = await runStoredStep({
      workflow: "computeMountCheck",
      step: "seedInputs",
      fields: { fixture, requestedBy: "42-1" },
      files: [],
      placement: verified,
    });
    expect(change).toHaveBeenCalledTimes(1);
    expect(change).toHaveBeenCalledWith({ script: expect.any(String), fixture, job: "42-1" });
    expect(run.completions).toStrictEqual([{ endState }]);
  });

  // Only a completed mounted check stores both the worker's ID and its report, so either one alone proves nothing.
  test.each<{ readonly name: string; readonly stored: StoredFields; readonly files: StoredStep["files"]; readonly endState: string }>([
    { name: "neither result of a check", stored: {}, files: [], endState: "cleanedAfterFailure" },
    { name: "a worker ID without the report", stored: { machine: "checks/probe" }, files: [], endState: "cleanedAfterFailure" },
    { name: "the report without a worker ID", stored: {}, files: [machineFile], endState: "cleanedAfterFailure" },
    { name: "the report and an empty worker ID", stored: { machine: "" }, files: [machineFile], endState: "cleanedAfterFailure" },
    {
      name: "another file and a worker ID",
      stored: { machine: "checks/probe" },
      files: [{ name: "probe.json", ref: "probe/probe.json" }],
      endState: "cleanedAfterFailure",
    },
    { name: "the worker ID and the report", stored: { machine: "checks/probe" }, files: [machineFile], endState: "cleaned" },
  ])("cleanupInputs on a task holding $name ends $endState", async ({ stored, files, endState }) => {
    const { change } = mountAnswering(0);
    const fields = { fixture, requestedBy: "42-1", ...stored };
    const run = await runStoredStep({ workflow: "computeMountCheck", step: "cleanupInputs", fields, files, placement: verified });
    expect(change).toHaveBeenCalledTimes(1);
    expect(change).toHaveBeenCalledWith({ script: expect.any(String), fixture, job: "42-1" });
    expect(run.completions).toStrictEqual([{ endState }]);
  });

  test.each(["onMountedMachine", "seedInputs", "cleanupInputs"])(
    "%s fails, touching nothing on the mount, on the organization's refusal of getPlacement, which the compute contract lacks (issue #4)",
    async (step) => {
      const { read, write, change } = mountAnswering(0);
      const fields = { fixture, requestedBy: "42-1", machine: "checks/probe" };
      const run = await runStoredStep({ workflow: "computeMountCheck", step, fields, files: [machineFile], placement: PLACEMENT_REFUSED });
      expect(run.placementCalls).toEqual([placementCall]);
      expect(run.failures).toEqual([expect.stringContaining("The organization did not verify the live machine placement")]);
      expect(run.completions).toEqual([]);
      for (const touched of [read, write, change]) expect(touched).not.toHaveBeenCalled();
    },
  );

  const notVerified = ['{"status":"refused"}', '{"status":"Verified"}', '{"status":true}', '"verified"', '["verified"]', "{}", "null"];
  test.each(["onMountedMachine", "seedInputs", "cleanupInputs"].flatMap((step) => notVerified.map((placement) => ({ step, placement }))))(
    "$step touches nothing on the mount when the organization answers $placement about its placement",
    async ({ step, placement }) => {
      const { read, write, change } = mountAnswering(0);
      const fields = { fixture, requestedBy: "42-1", machine: "checks/probe" };
      const run = await runStoredStep({ workflow: "computeMountCheck", step, fields, files: [machineFile], placement });
      expect(run.placementCalls).toEqual([placementCall]);
      expect(run.failures).toEqual([expect.stringContaining("The organization did not verify the live machine placement")]);
      expect(run.completions).toEqual([]);
      for (const touched of [read, write, change]) expect(touched).not.toHaveBeenCalled();
      expect(run.kept.size).toBe(0);
    },
  );

  const namingNoJob: ReadonlyArray<StoredFields> = [{}, { requestedBy: "" }, { requestedBy: "42" }, { requestedBy: "42-1 " }, { requestedBy: "42-1; rm -r /" }];
  test.each(["seedInputs", "cleanupInputs"].flatMap((step) => namingNoJob.map((stored) => ({ step, stored }))))(
    "$step runs no script for a task requested by $stored, which names no job that could own the fixture",
    async ({ step, stored }) => {
      const { change } = mountAnswering(0);
      const run = await runStoredStep({ workflow: "computeMountCheck", step, fields: { fixture, ...stored }, files: [], placement: verified });
      expect(change).not.toHaveBeenCalled();
      expect(run.failures).toEqual([expect.stringContaining("Invalid fixture owner")]);
      expect(run.completions).toEqual([]);
    },
  );

  test.each(["onMountedMachine", "seedInputs", "cleanupInputs"])("%s refuses a stored task whose fixture is a path", async (step) => {
    const { read, write, change } = mountAnswering(0);
    const run = await runStoredStep({
      workflow: "computeMountCheck",
      step,
      fields: { fixture: "../known.txt", requestedBy: "42-1" },
      files: [],
      placement: verified,
    });
    for (const touched of [read, write, change]) expect(touched).not.toHaveBeenCalled();
    expect(run.failures).toHaveLength(1);
    expect(run.completions).toEqual([]);
  });
});

describe("fixture ownership", () => {
  test.each([
    { name: "owned partial seed", clean: true },
    { name: "other job", clean: false },
    { name: "missing owner", clean: false },
    { name: "symlink owner", clean: false },
    { name: "extra entry", clean: false },
  ])("cleanup of $name", async ({ name, clean }) => {
    const root = await mkdtemp(tmpdir() + "/compute-check-");
    const directory = root + "/" + fixture;
    const job = "42-1";
    // Run the actual scripts against an isolated directory. Fail the second printf after opening known.txt.
    const failWrite = 'printf() { if [ "$#" = 1 ]; then return 1; fi; command printf "$@"; }\n';
    spyOn(mountedInputs, "runScript").mockImplementation(
      ({ script, fixture, job }) => Bun.spawn(["sh", "-ec", failWrite + script, "sh", root, fixture, job]).exited,
    );
    try {
      const seed = Effect.gen(() => changeFixture({ fixture, maybeJob: Option.some(job), operation: "seed" }));
      expect(await Effect.runPromise(seed)).toBe("partial");
      expect(Exit.isFailure(await Effect.runPromiseExit(seed))).toBe(true);
      const owner = directory + "/owner";
      if (name === "other job") await Bun.write(owner, fixture + ":43-1\n");
      if (name === "missing owner" || name === "symlink owner") await rm(owner);
      if (name === "symlink owner") {
        await Bun.write(root + "/outside", fixture + ":" + job + "\n");
        await symlink(root + "/outside", owner);
      }
      if (name === "extra entry") await Bun.write(directory + "/.foreign", "foreign");
      const result = await Effect.runPromiseExit(Effect.gen(() => changeFixture({ fixture, maybeJob: Option.some(job), operation: "cleanup" })));
      expect(Exit.isSuccess(result)).toBe(clean);
      expect(await Bun.file(directory + "/known.txt").exists()).toBe(!clean);
    } finally {
      await rm(root, { recursive: true, force: true });
    }
  });
});

describe("a mounted input", () => {
  test("isolates both operations inside the proof directory", async () => {
    const read = spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n");
    const write = spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code: "EROFS" }));
    await Effect.runPromise(Effect.gen(() => verifyMount(fixture)));
    expect(read).toHaveBeenCalledWith(`/mnt/compute-check/${fixture}/known.txt`);
    expect(write).toHaveBeenCalledWith(`/mnt/compute-check/${fixture}/write-probe`);
  });

  test("refuses a path supplied as a fixture name", async () => {
    const read = spyOn(mountedInputs, "read").mockResolvedValue("");
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount("../known.txt"))))).toBe(true);
    expect(read).not.toHaveBeenCalled();
  });

  test("rejects unexpected contents before attempting a write", async () => {
    spyOn(mountedInputs, "read").mockResolvedValue("different");
    const write = spyOn(mountedInputs, "write").mockResolvedValue(5);
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount(fixture))))).toBe(true);
    expect(write).not.toHaveBeenCalled();
  });

  test.each([{ code: "EACCES" }, { code: "ENOENT" }, { code: "ENOSPC" }])("rejects $code as evidence of a read-only mount", async ({ code }) => {
    spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n");
    spyOn(mountedInputs, "write").mockRejectedValue(Object.assign(new Error(), { code }));
    expect(Exit.isFailure(await Effect.runPromiseExit(Effect.gen(() => verifyMount(fixture))))).toBe(true);
  });

  test("rejects a writable mount, and says that it is one", async () => {
    spyOn(mountedInputs, "read").mockResolvedValue("jive-compute-check\n");
    spyOn(mountedInputs, "write").mockResolvedValue(5);
    const refusal = await Effect.runPromise(Effect.flip(Effect.gen(() => verifyMount(fixture))));
    expect(refusal).toEqual(new Error("The read-only mount accepted a write"));
  });
});
