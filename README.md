# jive-agentic-workflow-compute-check

The compute check workflow, `computeCheck`. An organization on Jive installs it to prove that its compute path works
end to end: each request runs one step on a cloud machine the organization's launcher starts for it, and the task ends
`checked` only when that machine ran the step, wrote a file through the organization and read it back.

A task that ends `checked` shows each part of the path worked:

- the launcher saw a task queued at a step that declares a compute worker resource, and started a machine on the
  connection that resource is bound to;
- the machine installed the platform and this package, and took the step with the worker token the organization
  signed for it;
- the step ran there, and the files it wrote reached the organization's server and came back unchanged;
- its result and its file `machine.json` were stored on the task.

Any workflow that runs steps on machines (an agent step that needs its own computer, a build too large for a worker)
relies on that same path, so a `checked` task is the evidence that such a workflow can run.

This package is a library: its pipeline publishes it to npm, and an organization (`jive-abstract-organization`)
installs the workflow from `jive-agentic-workflow-compute-check/workflows`, under the name
`jive-agentic-workflow-compute-check/workflow-names` lists.

## The path of one request

```mermaid
sequenceDiagram
    participant O as Organization server
    participant W as computeCheck (workflow)
    participant L as Compute launcher
    participant C as Compute connector (DigitalOcean)
    participant M as Machine

    O->>W: createTask({ workflow: "computeCheck", event: "request" })
    L->>W: a task waits at On machine
    L->>C: start a machine: install the platform and this package, run the compute worker
    C->>M: boot
    M->>W: take On machine, with the machine's worker token
    M->>O: POST /worker/files: probe.json (the machine's description)
    M->>O: GET /worker/files: probe.json, compared with what was written
    M->>O: POST /worker/files: machine.json
    M->>W: complete On machine: checked, machine, machine.json
    M->>M: no task left, so the worker exits
    L->>C: remove the machine
```

## Steps

`workflows/compute-check.bpmn` is the diagram; each element binds to an export of `src/index.ts`.

| Step | Kind | Runs on | What it does | Ends |
| --- | --- | --- | --- | --- |
| On machine | code | a machine of the resource `machines` | Describes its machine (the worker id the launcher gave it, its CPUs, memory and Bun version), writes that description through the organization's file store and reads it back, fails when what comes back differs, then keeps it as the task's file `machine.json` and its worker id as the field `machine` | `checked` |

The task has two optional fields: `requestedBy`, who asked for the check, kept for the record, and `machine`, which
On machine sets. The workflow uses no agent and one machine's worth of work at a time (`budgets: { agents: 0, cpu: 1 }`).

## The resource it declares

`machines`, a compute worker: `{ provider: "compute", type: "worker" }`, `@jive-sh/workflow-platform`'s
`computeWorker`. On machine lists it in its access, so the launcher runs that step, and only that step, on machines of
the connection the organization binds `machines` to. A task can't be created while `machines` is unbound.

## Installing it in an organization

An organization's server, made with `jive create organization` from `jive-abstract-organization`, installs it in five
places. Add workflow (jive-abstract-organization 0.23.0) writes the first three, and the organization writes the other two.

1. `package.json`: the dependency, `"jive-agentic-workflow-compute-check": "<version>"`.
2. `src/convex/installed.ts`: the workflow's name in the list `convex.config.ts` installs one component per name from.
   The names module imports nothing, so the config loads none of the workflow's code.

   ```ts
   import { workflowNames as computeCheckWorkflowNames } from "jive-agentic-workflow-compute-check/workflow-names"

   export const workflowNames: ReadonlyArray<string> = [...computeCheckWorkflowNames]
   ```

3. `src/convex/installedWorkflows.ts`: the workflow's definition in the list the modules that run workflows read.

   ```ts
   import { workflows as computeCheck } from "jive-agentic-workflow-compute-check/workflows"

   export const workflows: ReadonlyArray<Workflow.WorkflowDefinition<any, any>> = [...computeCheck]
   ```

4. `package.json`, `jive.organization.resources`: the binding of `machines` to a compute connection of the
   organization and the pool its machines run in.

   ```json
   { "workflow": "computeCheck", "resource": "machines", "connection": "computeDigitalOcean:<connection id>", "instance": "<pool>" }
   ```

5. `src/convex/computeLauncher.ts`: the machines the launcher starts for it, which install this package beside the
   platform and import the workflow from it.

   ```ts
   computeCheck: {
     machines: {
       install: [...platformPackages, `jive-agentic-workflow-compute-check@${manifest.dependencies["jive-agentic-workflow-compute-check"]}`],
       module: "jive-agentic-workflow-compute-check/workflows",
       cpus: 1,
       memoryGib: 1,
       timeoutSeconds: 600,
       network: { kind: "internet" },
       most: 1,
     },
   },
   ```

After its deploy registers the workflow, a check is one call with the deployment's key:
`workflows:createTask({ workflow: "computeCheck", event: "request", fields: { requestedBy: "<who>" } })`. The task's
note says which machine ran it, and `machine.json` holds what that machine reported.

The workflow's name, its event `request`, its step `onMachine`, its end state `checked` and its resource `machines` are
what an organization stores its tasks, history and binding under. `src/compute-check.test.ts` pins them, so a release
that renamed one would fail its own tests before it could strand an organization's tasks.

## Developing

`bun run compile` checks the diagram against the code and writes `src/generated/`. `bun run jive:cicd:audit`
type-checks and runs the tests: `src/compute-check.test.ts` pins the workflow's graph, and runs a request through the
platform's own compute worker (`runComputeWorker`), importing this package's workflows as a machine does, against a
fake of the platform and of the organization's file routes on 127.0.0.1.
