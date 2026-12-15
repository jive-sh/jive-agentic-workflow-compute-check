import { TaskSchema } from "@jive-sh/workflow-platform"
import { Schema } from "effect"

export const fixtureDirectory = Schema.String.check(Schema.isPattern(/^proof-[a-f0-9]{32}$/))

/** One request for the check. The step's description of its machine is the task's file `machine.json`. */
const fields = {
  /** Who asked for the check, for the record; anything. */
  requestedBy: Schema.optionalKey(Schema.String),
  /** The machine the step ran on, once it has. */
  machine: Schema.optionalKey(Schema.String),
}

export const computeCheckTask = TaskSchema.make({ fields: Schema.Struct(fields), files: ["machine.json"] })

export const computeMountCheckTask = TaskSchema.make({
  fields: Schema.Struct({ ...fields, fixture: fixtureDirectory }),
  files: ["machine.json"],
})
