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

const seedScript = `cd "$1"
set -C
mkdir "$2"
cd "$2"
printf "%s:%s\\n" "$2" "$3" > owner
printf "jive-compute-check\\n" > known.txt`

const cleanupScript = `cd "$1"
test ! -L "$2"
test -d "$2"
cd "$2"
test ! -L owner
test "$(cat owner)" = "$2:$3"
rm -f known.txt write-probe owner
cd ..
rmdir "$2"
test ! -e "$2"`

/** Prepare or clean only this request's directory on its already verified mount. */
export function* changeFixture({ fixture, job, operation }: {
  fixture: string
  job: string | undefined
  operation: "seed" | "cleanup"
}) {
  if (!isFixture(fixture) || !job || !/^[0-9]+-[0-9]+$/.test(job)) {
    return yield* Effect.fail(new Error("Invalid fixture owner"))
  }
  yield* Effect.tryPromise(async () => {
    const process = Bun.spawn(["sh", "-ec", operation === "seed" ? seedScript : cleanupScript, "sh", mountPath, fixture, job])
    const status = await process.exited
    if (status !== 0) throw new Error(`Fixture ${operation} exited with status ${status}`)
  })
}
