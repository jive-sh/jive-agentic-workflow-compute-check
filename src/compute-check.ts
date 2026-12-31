import type { ResourceDeclaration } from "@jive-sh/workflow-platform";
import { computeCheckTask, computeMirrorCheckTask, computeMountCheckTask } from "./task";

const machines = { provider: "compute", type: "worker", permissions: ["run"] } satisfies ResourceDeclaration;

/**
 * The workflow's settings; its flow is workflows/compute-check.bpmn. It uses no agent and one machine at a time, and
 * declares the compute worker resource `machines`, which the organization binds to its compute connection. Its machine
 * waits 120 seconds after each task for the next one, so the check also proves that a warm machine takes a second task
 * and then stops by itself.
 */
export const computeCheck = {
  task: computeCheckTask,
  endStates: ["checked"],
  budgets: { agents: 0, cpu: 1 },
  resources: { machines },
  keepWarm: { kind: "idle", seconds: 120 },
} as const;

/**
 * The settings of the check that a machine kept by `always` starts with no task waiting, renews its session and still takes
 * a task; its flow is workflows/compute-always-check.bpmn, the same one step as `computeCheck`. Its CPU budget is 0, so its
 * first registration starts no machine, and a later registration keeps whatever budget the organization set since: the
 * organization raises it to 1 only while it runs the check, and lowers it to 0 again, which drains the kept machine.
 */
export const computeAlwaysCheck = {
  task: computeCheckTask,
  endStates: ["checked"],
  budgets: { agents: 0, cpu: 0 },
  resources: { machines },
  keepWarm: { kind: "always" },
} as const;

/** The proof has a separate queue and holder. Only the proof needs a temporary inputs binding. */
export const computeMountCheck = {
  task: computeMountCheckTask,
  endStates: ["checked", "failed"],
  budgets: { agents: 0, cpu: 1 },
  resources: {
    machines,
    inputs: { provider: "compute", type: "filesystem", permissions: ["mount"] } satisfies ResourceDeclaration,
  },
} as const;

/**
 * The proof that machines share a cached repository volume (jive-sh/workflow-platform#60); its flow is
 * workflows/compute-mirror-check.bpmn. Its steps run on machines that mount `mirrors` and keep the bare git mirrors of
 * the repository bound to `source` there (`gitMirrors`), two at a time, so two machines write one mirror at once. Each
 * machine waits 300 seconds after a task for the next one, so a second task on a warm machine fetches only the commits
 * that are new. Its CPU budget is 0, as the always check's is: the organization raises it only while it runs the proof,
 * and a deploy never starts its machines.
 */
export const computeMirrorCheck = {
  task: computeMirrorCheckTask,
  endStates: ["checked", "held", "failed"],
  budgets: { agents: 0, cpu: 0 },
  resources: {
    machines,
    mirrors: { provider: "compute", type: "filesystem", permissions: ["mount"] } satisfies ResourceDeclaration,
    source: { provider: "git-host", type: "repository", permissions: ["read"] } satisfies ResourceDeclaration,
  },
  keepWarm: { kind: "idle", seconds: 300 },
} as const;
