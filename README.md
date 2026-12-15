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

Both workflows declare one CPU, 1 GiB of memory, internet access, a 600-second deadline and at most one
worker per workflow. The platform starts `oven/bun:1` with a token for that machine and workflow.
The worker compares the bytes it writes and reads through the organization file store. A successful task
ends as `checked`. Its `machine` field identifies the worker. Its retained `machine.json` file records
the worker ID, CPU count, memory, Bun version and timing.

## Test a read-only mount

1. Reserve a filesystem exclusively for the test. On a separate writable mount, create a new directory
   named `proof-` followed by 32 random lowercase hexadecimal digits. Write `known.txt` inside it with
   the bytes `jive-compute-check` followed by one LF. Remove the writer.
2. Keep `computeMountCheck.machines` bound to the test pool and bind `computeMountCheck.inputs` to the exact
   `<pool>/<name>` filesystem on that connection. The workflow requests only the `mount` permission.
   Submit the `request` event to `computeMountCheck` with the directory name in `fields.fixture`.
3. Check the task's `machine.json` and step result. The `onMountedMachine` step reads the known bytes under
   `/mnt/compute-check/<fixture>` and tries to create `write-probe` there. Only `EROFS` proves that the
   operating system refused a write to a read-only filesystem. A successful write, wrong bytes or another
   error fails the check. The report includes the input path, contents and write error.
4. Retain the task and report reference. Withdraw the proof input binding on success or failure, wait for
   the proof workers to stop and remove only the owned directory and test files. Reconcile a queued
   request before binding the input again. Normal requests can continue throughout.

The package's GitHub pipeline compiles both BPMN files and checks both definitions and worker paths.
The organization runs the separate, opt-in cloud acceptance fixture.
