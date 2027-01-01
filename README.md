# jive-agentic-workflow-compute-check

Use `computeCheck` to verify that the workflow platform can start a worker and that the worker can store and
retrieve a file through the organization. `computeAlwaysCheck` runs the same check on a machine that
`keepWarm: { kind: "always" }` keeps, so an organization can prove that such a machine starts with no task waiting,
renews its session and still takes a task. It starts nothing until the organization gives it a CPU budget. An
independent workflow, `computeMountCheck`, tests read-only filesystem mounts. You can leave its filesystem unbound
between acceptance runs.

## Run the normal check

Install the definitions from `jive-agentic-workflow-compute-check/workflows` and their names from
`jive-agentic-workflow-compute-check/workflow-names`. Use the same package version on the server and worker.
It runs on `@jive-sh/workflow-platform` 7.3.0 and later, and 8 (`^7.3.0 || ^8.0.0`); CI tests it on 7.3.0 and 8.6.0.
Bind `computeCheck.machines` to the organization's named compute worker pool. Each workflow declares
only `run` on its worker resource. From platform 7.0.0 the platform decides which machines its launcher may start,
read and remove, by each launch's own row, and the connector checks nothing of who calls. The installation supplies the
connection and pool. The `onMachine` step declares an empty `filesystems` array. It needs no shared storage or fixture.

From the organization's trusted deploy job, call the internal mutation
`workflows:createTask({ workflow: "computeCheck", event: "request", fields: {} })`.
You can include a string `requestedBy` in the fields. Read the result with
`workflows:task({ workflow: "computeCheck", task })`, using the returned task ID.

Every workflow here declares one CPU, 1 GiB of memory, internet access, a 600-second limit per task and at most one
worker per workflow. The platform starts `oven/bun:1` with a session for that machine and workflow, and the
machine installs the platform version the organization's server runs (platform 6.3.0 and later) and this
package's own version. The worker compares the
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

## Check a machine kept by `always`

`computeAlwaysCheck` has the same one step as `computeCheck`, `onMachine`, and the same `machines` resource. It
keeps one machine for that step at all times (`keepWarm: { kind: "always" }`), started even when no task is waiting,
but its CPU budget is 0. While the budget is 0 it starts no machine:

- A workflow's first registration takes its budgets from the graph, and every later registration, as each deploy
  makes, keeps the budgets the organization has set since. Installing the workflow, and deploying the organization
  again, therefore never starts its machine.
- Pausing it would not do the same: a registration sets each workflow's pause to the organization's own.

To run the check, the organization:

1. binds `computeAlwaysCheck.machines` to a test pool, as it binds `computeCheck.machines`;
2. sets the workflow's budgets to `{ agents: 0, cpu: 1 }` with its internal `workflows:setBudgets`. The launcher then
   starts one machine with no task waiting;
3. waits for the machine to renew its session, which it does about 25 minutes after it starts, while it waits;
4. requests a task with `workflows:createTask({ workflow: "computeAlwaysCheck", event: "request", fields: {} })`, which
   ends `checked` on the same machine;
5. sets the budgets back to `{ agents: 0, cpu: 0 }`. The launcher drains the machine and removes it.

What it costs: while the CPU budget is 1, the workflow keeps one machine (1 CPU and 1 GiB, on DigitalOcean the
droplet those pick) running around the clock, whether or not a task comes. Nothing in this package lowers the budget
again: the organization does, and it should also do so on a timer of its own, so a check that stops halfway leaves no
machine running. [jive-sh/organization](https://github.com/jive-sh/organization#check-a-machine-kept-by-always) lowers
it after 45 minutes. An owner who raises the budget by hand on the workflow page keeps the machine until they set it
back to 0 there.

## Test a read-only mount

**No organization can run this check today.** Each of its steps first asks the organization to verify the machine's
placement with `workers.getPlacement`, which only the DigitalOcean connector has and the compute contract doesn't. The
organization's server refuses it, as it refuses every call a step makes to a compute connector other than reading its
own bound filesystem, so each step fails with "The organization did not verify the live machine placement"
([issue 4](https://github.com/jive-sh/jive-agentic-workflow-compute-check/issues/4)).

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

## Prove the cached repository volume (0.10.0)

`computeMirrorCheck` proves that machines share a volume of bare git mirrors, as
`@jive-sh/workflow-platform` 6.8.0 and later keep them
([Repository affinity and git mirrors](https://github.com/jive-sh/workflow-platform#repository-affinity-and-git-mirrors-570-680)).
It declares three resources: `machines` (run), `mirrors`, a compute filesystem it mounts at `/mnt/mirrors` and keeps the
mirrors on (`gitMirrors`), and `source`, a git-host repository it reads. Its CPU budget is 0, like the always check's, so
it starts no machine until the organization raises it, and it keeps each machine 300 seconds after a task.
Its machines run `oven/bun:1`, which has `flock` but no git, so their command installs git when the machine starts, once
per machine, before the platform's worker, with `@jive-sh/workflow-platform`'s `withGit` (6.10.0); an image that has
git skips it.

A task names the branch it starts from with its own `affinityBranch`, the repository bound to `source`:
`workflows:createTask({ workflow: "computeMirrorCheck", event: "request", fields: {}, affinityBranch: { repo, branch } })`.
Its two steps run on machines of their own, two machines at a time:

| Step | Mount | What it does and records |
| --- | --- | --- |
| `computeMirrorCheck › fetchFromMirror` | read-write | The worker fetches the branch into the mirror and checks the task out from it. The step keeps in `mirror.json` the commit, when the step started, the mirror's packed size, and how long a fresh `git clone --bare` of the repository takes on the same machine. A task with `holdSeconds` (1 to 540) then holds the lock every writer of the mirror takes, `<mirror>.lock`, with `flock` that long and ends `held`: the organization removes its machine while it holds the lock, to show the volume lets the next writer in. |
| `computeMirrorCheck › readFromMirror` | read-only | The worker checks the task out from what the mirror holds, writing nothing. The step keeps in `mirror.json` the commit and that a write to the volume fails with `EROFS`. The task ends `checked`. |

Either step that fails ends its task `failed` at once, with why in the task's note. The organization's run times the
checkout from when the run was taken to `enteredAt`, and compares it with `freshCloneMs`.

## Read the queues

The [file store check](workflows/compute-check.bpmn) starts at **File store check requested**.
The [always check](workflows/compute-always-check.bpmn) starts at **Kept machine check requested**.
The [mount check](workflows/compute-mount-check.bpmn) starts at **Mount check requested**.
The [mirror check](workflows/compute-mirror-check.bpmn) starts at **Mirror check requested**.
All four accept the `request` event. All six steps run code and need no model group.

Each step declares its possible outcomes in [`endStates`](src/steps/on-machine.ts). The compiler uses
the BPMN start event's name as the input title and applies each `jive:guard` with
`Workflow.withOutcomeLabels`. For example, `computeMountCheck › seedInputs` returns `partial` if writing
the test file fails after the worker records ownership. Its **Fixture partially written** queue leads
to `computeMountCheck › cleanupInputs`, which removes the owned directory.

The [package tests](src/compute-check.test.ts) compare the generated graphs with the routes and
permissions from version 0.4.0, check how long each workflow keeps its machine, and check that `computeAlwaysCheck`
is registered with a CPU budget of 0. GitHub CI uses a
fake organization, a stand-in for its launcher and local fixtures for the worker checks. Only the
organization's separate, opt-in acceptance run starts cloud workers.
