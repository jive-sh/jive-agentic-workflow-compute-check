# jive-agentic-workflow-compute-check

Use `computeCheck` to verify that the workflow platform can start a worker and that the worker can store and
retrieve a file through the organization. An independent workflow, `computeMountCheck`, tests read-only
filesystem mounts. You can leave its filesystem unbound between acceptance runs.

## Run the normal check

Install the definitions from `jive-agentic-workflow-compute-check/workflows` and their names from
`jive-agentic-workflow-compute-check/workflow-names`. Use the same package version on the server and worker.
Bind `computeCheck.machines` to the organization's named compute worker pool. Each workflow declares
only `run` on its worker resource. The connector checks the creator when a holder reads or removes a
worker. The installation supplies the connection and pool. The `onMachine` step declares an empty
`filesystems` array. It needs no shared storage or fixture.

From the organization's trusted deploy job, call the internal mutation
`workflows:createTask({ workflow: "computeCheck", event: "request", fields: {} })`.
You can include a string `requestedBy` in the fields. Read the result with
`workflows:task({ workflow: "computeCheck", task })`, using the returned task ID.

Both workflows declare one CPU, 1 GiB of memory, internet access, a 600-second limit per task and at most one
worker per workflow. The platform starts `oven/bun:1` with a session for that machine and workflow, and the
machine installs `@jive-sh/workflow-platform` 6.2.0 and this package's own version. The worker compares the
bytes it writes and reads through the organization file store. A successful task ends as `checked`. Its
`machine` field identifies the worker. Its retained `machine.json` file records the worker ID, CPU count,
memory, Bun version and timing.

### A warm machine

`computeCheck` keeps its machine warm (`keepWarm: { kind: "idle", seconds: 120 }`): after each task the machine
waits 120 seconds for the next one, and a task that arrives in that time runs on the same machine without
waiting for a new one to start. A machine that waits the whole 120 seconds with no task exits with code 0,
and the platform removes it. So one check can also prove that a warm machine takes a second task and then
stops by itself. `computeMountCheck` keeps no machine warm: each of its machines exits once no task is left.

The organization needs what the platform's
[Keep machines warm](https://github.com/jive-sh/workflow-platform#keep-machines-warm-620) section lists:
platform 6.2.0 or later, its launcher's `renew` and `waiting` exported as public functions, and a compute
connector that creates a machine without `timeoutSeconds` (`jive-connector-digitalocean` 0.7.0 or later).
Without `renew` and `waiting`, the machine can't watch for its next task or renew its session.

## Test a read-only mount

1. Use the organization's proof submission with an exclusive share verified by its provider ID.
   Keep `computeMountCheck.machines` bound to the test pool and pin `computeMountCheck.inputs` to that ID
   on the same connection. The workflow declares `mount` on its filesystem.
2. `computeMountCheck › seedInputs` writes `known.txt` in the request's fixture directory on a writable mount.
   Each step waits for the organization to verify the live worker's region and VPC against the pinned share
   before accessing the mount.
3. Check the task's `machine.json` and step result. `computeMountCheck › onMountedMachine` reads the known bytes under
   `/mnt/compute-check/<fixture>` and tries to create `write-probe` there. Only `EROFS` proves that the
   operating system refused a write to a read-only filesystem. A successful write, wrong bytes or another
   error fails the check. The report includes the input path, contents and write error.
4. `computeMountCheck › cleanupInputs` removes the owned fixture directory on the pinned share. After
   success the organization retains the task, report and placement receipt, withdraws the input binding
   and waits for the proof workers to stop. A failed reserved-share proof with unfinished cleanup
   must be reconciled before the next proof.

## Read the queues

The [file store check](workflows/compute-check.bpmn) starts at **File store check requested**.
The [mount check](workflows/compute-mount-check.bpmn) starts at **Mount check requested**.
Both still accept the `request` event. All four steps run code and need no model group.

Each step declares its possible outcomes in [`endStates`](src/steps/on-machine.ts). The compiler uses
the BPMN start event's name as the input title and applies each `jive:guard` with
`Workflow.withOutcomeLabels`. For example, `computeMountCheck › seedInputs` returns `partial` if writing
the test file fails after the worker records ownership. Its **Fixture partially written** queue leads
to `computeMountCheck › cleanupInputs`, which removes the owned directory.

The [package tests](src/compute-check.test.ts) compare both generated graphs with the routes and
permissions from version 0.4.0, and check that only `computeCheck` keeps its machine warm. GitHub CI uses a
fake organization, a stand-in for its launcher and local fixtures for the worker checks. Only the
organization's separate, opt-in acceptance run starts cloud workers.
