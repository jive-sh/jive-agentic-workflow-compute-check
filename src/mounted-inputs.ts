import { Effect, Option, Result, Schema } from "effect";
import { fixtureDirectory } from "./task";

export const mountPath = "/mnt/compute-check";
const isFixture = Schema.is(fixtureDirectory);
const readOnlyError = Schema.is(Schema.Struct({ code: Schema.Literal("EROFS") }));

// The workflow is also imported in Convex, so defer all Bun calls until the worker runs.
export const mountedInputs = {
  runScript: ({ script, fixture, job }: { script: string; fixture: string; job: string }) =>
    Bun.spawn(["sh", "-ec", script, "sh", mountPath, fixture, job]).exited,
  read: (input: string) => Bun.file(input).text(),
  write: (probe: string) => Bun.write(probe, "probe", { createPath: false }),
};

/** What a verified mount showed: the known file's contents, and the error that refused a write beside it. */
export interface MountProof {
  readonly input: string;
  readonly contents: string;
  readonly write: "EROFS";
}

export function* verifyMount(fixture: string) {
  if (!isFixture(fixture)) return yield* Effect.fail(new Error("Invalid fixture directory"));
  const directory = `${mountPath}/${fixture}`;
  const input = `${directory}/known.txt`;
  const probe = `${directory}/write-probe`;
  const contents = yield* Effect.tryPromise(() => mountedInputs.read(input));
  if (contents !== "jive-compute-check\n") return yield* Effect.fail(new Error("Unexpected contents in " + input));
  const attempt = yield* Effect.result(Effect.tryPromise({ try: () => mountedInputs.write(probe), catch: (cause) => cause }));
  if (Result.isSuccess(attempt)) return yield* Effect.fail(new Error("The read-only mount accepted a write"));
  if (!readOnlyError(attempt.failure)) return yield* Effect.fail(new Error("Expected EROFS on the mounted filesystem", { cause: attempt.failure }));
  const proof: MountProof = { input, contents, write: attempt.failure.code };
  return proof;
}

// Only a failed write after the exclusive mkdir and complete owner marker is recoverable.
const partialSeed = 42;
const seedScript = `cd "$1"
set -C
mkdir "$2"
cd "$2"
printf "%s:%s\\n" "$2" "$3" > owner
printf "jive-compute-check\\n" > known.txt || exit ${partialSeed}`;

const cleanupScript = `cd "$1"
test ! -L "$2"
test -d "$2"
cd "$2"
test -r .
test ! -L owner
test -f owner
printf "%s:%s\\n" "$2" "$3" | cmp -s - owner
for entry in * .[!.]* ..?*; do
  test ! -L "$entry"
  test -e "$entry" || continue
  case "$entry" in
    owner|known.txt|write-probe) test -f "$entry" ;;
    *) exit 1 ;;
  esac
done
rm -f known.txt write-probe owner
cd ..
rmdir "$2"
test ! -e "$2"
test ! -L "$2"`;

/** Prepare or clean only this request's directory on its already verified mount. Without the job that owns it, it does neither. */
export function* changeFixture({ fixture, maybeJob, operation }: { fixture: string; maybeJob: Option.Option<string>; operation: "seed" | "cleanup" }) {
  const maybeOwner = Option.filter(maybeJob, (job) => /^[0-9]+-[0-9]+$/.test(job));
  if (!isFixture(fixture) || Option.isNone(maybeOwner)) {
    return yield* Effect.fail(new Error("Invalid fixture owner"));
  }
  const status = yield* Effect.tryPromise(() =>
    mountedInputs.runScript({
      script: operation === "seed" ? seedScript : cleanupScript,
      fixture,
      job: maybeOwner.value,
    }),
  );
  if (operation === "seed" && status === partialSeed) return "partial";
  if (status !== 0) return yield* Effect.fail(new Error(`Fixture ${operation} exited with status ${status}`));
  return "done";
}
