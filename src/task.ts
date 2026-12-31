import { TaskSchema } from "@jive-sh/workflow-platform";
import { Schema } from "effect";

export const fixtureDirectory = Schema.String.check(Schema.isPattern(/^proof-[a-f0-9]{32}$/));

/**
 * One request for the check. The step's description of its machine is the task's file `machine.json`. A field that isn't
 * set has no key in the stored task, and is `Option.none()` to a step.
 */
const fields = {
  /** Who asked for the check, for the record; anything. */
  requestedBy: Schema.OptionFromOptionalKey(Schema.String),
  /** The machine the step ran on, once it has. */
  machine: Schema.OptionFromOptionalKey(Schema.String),
};

export const computeCheckTask = TaskSchema.makeWithFiles({ fields: Schema.Struct(fields), files: ["machine.json"] });

export const computeMountCheckTask = TaskSchema.makeWithFiles({
  fields: Schema.Struct({ ...fields, fixture: fixtureDirectory }),
  files: ["machine.json"],
});

/** How long the lock holder of the mirror check holds the mirror's lock, in seconds: within its step's 600-second limit. */
export const holdSeconds = Schema.Int.check(Schema.isBetween({ minimum: 1, maximum: 540 }));

/**
 * One request of the mirror check. Its branch is the task's own `affinityBranch`, which the organization sets to the
 * repository it bound to `source`. What the step saw is the task's file `mirror.json`.
 */
export const computeMirrorCheckTask = TaskSchema.makeWithFiles({
  fields: Schema.Struct({ ...fields, holdSeconds: Schema.OptionFromOptionalKey(holdSeconds) }),
  files: ["mirror.json"],
});
