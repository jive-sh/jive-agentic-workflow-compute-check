import { computeWorker } from "@jive-sh/workflow-platform"
import { computeCheckTask } from "./task"

/**
 * The workflow's settings; its flow is workflows/compute-check.bpmn. It uses no agent and one machine at a time, and
 * declares the compute worker resource `machines`, which the organization binds to its compute connection.
 */
export const computeCheck = {
  task: computeCheckTask,
  endStates: ["checked"],
  budgets: { agents: 0, cpu: 1 },
  resources: { machines: computeWorker },
} as const
