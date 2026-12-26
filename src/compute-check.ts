import type { ResourceDeclaration } from "@jive-sh/workflow-platform";
import { computeCheckTask, computeMountCheckTask } from "./task";

const machines = { provider: "compute", type: "worker", permissions: ["run"] } satisfies ResourceDeclaration;

/**
 * The workflow's settings; its flow is workflows/compute-check.bpmn. It uses no agent and one machine at a time, and
 * declares the compute worker resource `machines`, which the organization binds to its compute connection.
 */
export const computeCheck = {
  task: computeCheckTask,
  endStates: ["checked"],
  budgets: { agents: 0, cpu: 1 },
  resources: { machines },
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
