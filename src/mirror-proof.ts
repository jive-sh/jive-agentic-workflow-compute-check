import type { GitWorkspaceCheckout } from "@jive-sh/workflow-platform";
import { Effect, Option, Result, Schema } from "effect";

/** Where the mirror check's machines mount the volume that holds the bare git mirrors. */
export const mirrorsPath = "/mnt/mirrors";
const readOnlyError = Schema.is(Schema.Struct({ code: Schema.Literal("EROFS") }));

/** What one command on the machine answered. */
export interface CommandResult {
  readonly exitCode: number;
  readonly stdout: string;
  readonly stderr: string;
}

// The workflow is also imported in Convex, so every Bun call waits until the worker runs. Tests replace these.
export const mirrorTools = {
  run: async (command: ReadonlyArray<string>): Promise<CommandResult> => {
    const proc = Bun.spawn([...command], { stdout: "pipe", stderr: "pipe" });
    const [stdout, stderr, exitCode] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);
    return { exitCode, stdout, stderr };
  },
  write: (probe: string) => Bun.write(probe, "probe", { createPath: false }),
  now: () => Date.now(),
};

/** Runs `command` on the machine and fails, saying what it printed, when it exits with anything but 0. */
export function* run(command: ReadonlyArray<string>) {
  const result = yield* Effect.tryPromise(() => mirrorTools.run(command));
  if (result.exitCode !== 0) {
    return yield* Effect.fail(new Error(`${command.slice(0, 2).join(" ")} exited with code ${result.exitCode}: ${result.stderr.trim().slice(0, 500)}`));
  }
  return result;
}

/** The task's own checkout, which the worker makes from the mirror before the step runs; none means the task named no branch. */
export function* checkoutOf(maybeCheckout: Option.Option<GitWorkspaceCheckout>) {
  if (Option.isNone(maybeCheckout)) {
    return yield* Effect.fail(new Error("the task has no checkout: request it with an affinityBranch naming the repository bound to source"));
  }
  return maybeCheckout.value;
}

/**
 * The lock file every writer of `checkout`'s mirror holds while it writes: `<mirror>.lock`, beside the mirror, as
 * `@jive-sh/workflow-platform`'s git workspace takes it. A test holds it and checks that the platform's writer waits.
 */
export const lockPathOf = (checkout: GitWorkspaceCheckout): string => `${checkout.mirrorPath}.lock`;

/** How long a fresh bare clone of the repository the checkout came from takes on this machine, in milliseconds, for comparison. */
export function* freshCloneMs(checkout: GitWorkspaceCheckout) {
  const origin = (yield* run(["git", "-C", checkout.worktreePath, "remote", "get-url", "origin"])).stdout.trim();
  const target = `/tmp/jive-fresh-clone-${crypto.randomUUID()}`;
  const startedAt = mirrorTools.now();
  const cloned = yield* Effect.result(Effect.gen(() => run(["git", "clone", "--bare", "--quiet", "--", origin, target])));
  const tookMs = mirrorTools.now() - startedAt;
  yield* Effect.ignore(Effect.gen(() => run(["rm", "-rf", "--", target])));
  if (Result.isFailure(cloned)) return yield* Effect.fail(cloned.failure);
  return tookMs;
}

/** The size of the mirror's packed objects, in KiB, as `git count-objects` reports it. */
export function* mirrorPackKib(checkout: GitWorkspaceCheckout) {
  const counted = yield* run(["git", "-c", `safe.directory=${checkout.mirrorPath}`, "-C", checkout.mirrorPath, "count-objects", "-v"]);
  const maybeSize = Option.flatMap(Option.fromNullOr(/^size-pack: (\d+)$/m.exec(counted.stdout)), (match) => Option.fromUndefinedOr(match[1]));
  return Number(Option.getOrElse(maybeSize, () => "0"));
}

/** Holds the mirror's lock for `seconds`, waiting at most 60 seconds for it. */
export function* holdLock(checkout: GitWorkspaceCheckout, seconds: number) {
  const lockPath = lockPathOf(checkout);
  yield* run(["flock", "-x", "-w", "60", lockPath, "sleep", String(seconds)]);
  return lockPath;
}

/** That a write to the read-only mount is refused with EROFS, and nothing else: a write that succeeds fails the check. */
export function* refusesWrite() {
  const probe = `${mirrorsPath}/write-probe`;
  const attempt = yield* Effect.result(Effect.tryPromise({ try: () => mirrorTools.write(probe), catch: (cause) => cause }));
  if (Result.isSuccess(attempt)) return yield* Effect.fail(new Error("The read-only mirror volume accepted a write"));
  if (!readOnlyError(attempt.failure)) return yield* Effect.fail(new Error("Expected EROFS on the read-only mirror volume", { cause: attempt.failure }));
  return "EROFS" as const;
}
