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

The package's GitHub pipeline compiles both BPMN files and checks both definitions and worker paths.
The organization runs the separate, opt-in cloud acceptance fixture.
