import { TaskSchema } from "@jive-sh/workflow-platform"
import { Schema } from "effect"

/** One request for the check. The step's description of its machine is the task's file `machine.json`. */
export const computeCheckTask = TaskSchema.make({
  fields: Schema.Struct({
    /** Who asked for the check, for the record; anything. */
    requestedBy: Schema.optionalKey(Schema.String),
    /** The machine the step ran on, once it has. */
    machine: Schema.optionalKey(Schema.String),
  }),
  files: ["machine.json"],
})
