import { Effect, Result, Schema } from "effect"
import { fixtureDirectory } from "./task"

export const mountPath = "/mnt/compute-check"
const isFixture = Schema.is(fixtureDirectory)
const readOnlyError = Schema.is(Schema.Struct({ code: Schema.Literal("EROFS") }))

// The workflow is also imported in Convex, so defer all Bun calls until the worker runs.
export const mountedInputs = {
  read: (input: string) => Bun.file(input).text(),
  write: (probe: string) => Bun.write(probe, "probe", { createPath: false }),
}

export function* verifyMount(fixture: string) {
  if (!isFixture(fixture)) return yield* Effect.fail(new Error("Invalid fixture directory"))
  const directory = `${mountPath}/${fixture}`
  const input = `${directory}/known.txt`
  const probe = `${directory}/write-probe`
  const contents = yield* Effect.tryPromise(() => mountedInputs.read(input))
  if (contents !== "jive-compute-check\n") return yield* Effect.fail(new Error("Unexpected contents in " + input))
  const attempt = yield* Effect.result(Effect.tryPromise({ try: () => mountedInputs.write(probe), catch: (cause) => cause }))
  if (Result.isSuccess(attempt)) return yield* Effect.fail(new Error("The read-only mount accepted a write"))
  if (!readOnlyError(attempt.failure)) return yield* Effect.fail(new Error("Expected EROFS on the mounted filesystem", { cause: attempt.failure }))
  return { input, contents, write: attempt.failure.code } as const
}
