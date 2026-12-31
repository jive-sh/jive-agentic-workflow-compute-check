import { afterEach, describe, expect, mock, spyOn, test } from "bun:test";
import { activityOfGraph, FileStore, type GitWorkspaceCheckout, INSTALL_GIT, problemsOf, runsBundledWorker } from "@jive-sh/workflow-platform";
import { createGitMirrorWorkspace, GIT_MIRROR_WORKSPACE_DEFAULTS, GitWorkspaceError } from "@jive-sh/workflow-platform/worker/index.ts";
import { Cause, Deferred, Effect, Exit, Fiber, Option, Record, Schema } from "effect";
import { mkdtempSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { holdLock, lockPathOf, mirrorTools } from "./mirror-proof";
import * as packageWorkflows from "./generated/workflows";
import { fetchFromMirror, readFromMirror } from "./steps/mirror";

afterEach(() => mock.restore());

const checkout: GitWorkspaceCheckout = {
  repo: "jive-sh/workflow-platform",
  branch: "main",
  affinityKey: "jive-sh/workflow-platform#main",
  commit: "0123456789abcdef0123456789abcdef01234567",
  worktreePath: "/tmp/jive-checkouts/task-1",
  mirrorPath: "/mnt/mirrors/jive-sh/workflow-platform.git",
};

/** A file store that keeps what a step writes, in memory. */
const keptFiles = () => {
  const kept = new Map<string, Uint8Array>();
  const store: FileStore.IFileStore = {
    *write(input) {
      kept.set(input.name, input.bytes);
      return { name: input.name, ref: `run/${input.name}` };
    },
    *read(file) {
      return Option.getOrThrow(Option.fromUndefinedOr(kept.get(file.name)));
    },
  };
  return { kept, store };
};

/** Runs one of the mirror check's steps on a task of `fields`, with or without the checkout the worker makes. */
const runStep = (
  step: typeof fetchFromMirror | typeof readFromMirror,
  input: { readonly maybeCheckout: Option.Option<GitWorkspaceCheckout>; readonly holdSeconds: Option.Option<number> },
) => {
  const { kept, store } = keptFiles();
  const program = Effect.provideService(
    Effect.gen(() =>
      step.run({
        taskId: "task-1",
        maybeModelChoice: Option.none(),
        fields: { requestedBy: Option.none(), machine: Option.none(), holdSeconds: input.holdSeconds },
        files: [],
        notes: [],
        lastFingerprint: Option.none(),
        resources: {},
        maybeAffinityBranch: Option.map(input.maybeCheckout, ({ repo, branch }) => ({ repo, branch })),
        maybeGitCheckout: input.maybeCheckout,
      }),
    ),
    FileStore.FileStore,
    store,
  );
  return Effect.runPromiseExit(program).then((exit) => ({ exit, kept }));
};

const MirrorReport = Schema.fromJsonString(Schema.Record(Schema.String, Schema.Unknown));
const reportIn = (kept: ReadonlyMap<string, Uint8Array>) =>
  Schema.decodeSync(MirrorReport)(new TextDecoder().decode(Option.getOrThrow(Option.fromUndefinedOr(kept.get("mirror.json")))));

describe("the mirror check's graph", () => {
  const graph = packageWorkflows.computeMirrorCheck.graph;

  test("checks a request's task out from the volume mirrors on a read-write machine, then on a read-only one", () => {
    expect(graph.name).toBe("computeMirrorCheck");
    expect(problemsOf(graph)).toEqual([]);
    expect(graph.events).toEqual([{ id: "request", kind: "request" }]);
    expect(graph.steps.map((step) => step.id)).toEqual(["fetchFromMirror", "readFromMirror"]);
    expect(graph.lines.map((line) => ({ id: line.id, title: Option.fromUndefinedOr(line.guard) }))).toStrictEqual(
      Object.entries({
        "event.request>step.fetchFromMirror": "Mirror check requested",
        "step.fetchFromMirror.checked>step.readFromMirror": "Fetched and checked out",
        "step.fetchFromMirror.held>end.held": "Lock held",
        "step.fetchFromMirror.failed>end.failed": "Fetch failed",
        "step.readFromMirror.checked>end.checked": "Read and write refused",
        "step.readFromMirror.failed>end.failed": "Read failed",
      }).map(([id, title]) => ({ id, title: Option.some(title) })),
    );
    expect(graph.endStates).toEqual(["checked", "held", "failed"]);
    expect(graph).toHaveProperty("resources", {
      machines: { provider: "compute", type: "worker", permissions: ["run"] },
      mirrors: { provider: "compute", type: "filesystem", permissions: ["mount"] },
      source: { provider: "git-host", type: "repository", permissions: ["read"] },
    });
    for (const step of graph.steps) {
      expect(step.kind).toBe("code");
      expect(step).toHaveProperty("retries", { limit: 1, delayMs: 0, giveUp: "failed" });
      expect(step).toHaveProperty("machine.gitMirrors", "mirrors");
      expect(step).toHaveProperty("machine.most", 2);
      expect(step).toHaveProperty("machine.filesystems", [{ filesystem: "mirrors", path: "/mnt/mirrors", readOnly: step.id === "readFromMirror" }]);
      expect(step).toHaveProperty("access.resources", ["machines", "mirrors", "source"]);
    }
    expect(activityOfGraph(graph).title).toBe("Compute mirror check");
  });

  test("starts no machine until the organization gives it a CPU budget, and keeps each machine 300 seconds after a task", () => {
    expect(graph.budgets).toEqual({ agents: 0, cpu: 0 });
    expect(graph).toHaveProperty("keepWarm", { kind: "idle", seconds: 300 });
  });
});

describe("the mirror check's steps", () => {
  test("Fetch from the mirror keeps the commit, the mirror's size and a fresh clone's time in mirror.json", async () => {
    const commands: Array<ReadonlyArray<string>> = [];
    spyOn(mirrorTools, "run").mockImplementation(async (command) => {
      commands.push(command);
      if (command.includes("get-url")) return { exitCode: 0, stdout: "https://github.com/jive-sh/workflow-platform\n", stderr: "" };
      if (command.includes("count-objects")) return { exitCode: 0, stdout: "count: 0\nsize-pack: 2048\n", stderr: "" };
      return { exitCode: 0, stdout: "", stderr: "" };
    });
    const clock = [1_000, 1_000, 4_500];
    spyOn(mirrorTools, "now").mockImplementation(() => Option.getOrElse(Option.fromUndefinedOr(clock.shift()), () => 9_999));
    const { exit, kept } = await runStep(fetchFromMirror, { maybeCheckout: Option.some(checkout), holdSeconds: Option.none() });
    expect(Exit.isSuccess(exit)).toBe(true);
    expect(reportIn(kept)).toMatchObject({
      repo: checkout.repo,
      branch: "main",
      commit: checkout.commit,
      enteredAt: 1_000,
      mirrorPackKib: 2048,
      freshCloneMs: 3_500,
    });
    const maybeClone = Option.fromUndefinedOr(commands.find((command) => command.includes("clone")));
    expect(Option.getOrThrow(maybeClone)).toEqual([
      "git",
      "clone",
      "--bare",
      "--quiet",
      "--",
      "https://github.com/jive-sh/workflow-platform",
      expect.stringMatching(/^\/tmp\/jive-fresh-clone-/),
    ]);
    // The fresh clone is removed again, and the mirror itself is only read.
    expect(commands.some((command) => Option.contains(Option.fromUndefinedOr(command[0]), "rm") && command.includes("-rf"))).toBe(true);
    expect(commands.filter((command) => command.includes(checkout.mirrorPath))).toEqual([
      ["git", "-c", `safe.directory=${checkout.mirrorPath}`, "-C", checkout.mirrorPath, "count-objects", "-v"],
    ]);
  });

  test.each([
    { name: "Fetch from the mirror", step: fetchFromMirror },
    { name: "Read from the mirror", step: readFromMirror },
  ])("$name fails, saying why, for a task that named no branch, so it has no checkout", async ({ step }) => {
    const run = spyOn(mirrorTools, "run");
    const { exit } = await runStep(step, { maybeCheckout: Option.none(), holdSeconds: Option.none() });
    expect(Exit.isFailure(exit) ? Cause.pretty(exit.cause) : "").toContain("the task has no checkout");
    expect(run).not.toHaveBeenCalled();
  });

  test("Fetch from the mirror, given holdSeconds, then holds <mirror>.lock with flock that long and ends held", async () => {
    const commands: Array<ReadonlyArray<string>> = [];
    spyOn(mirrorTools, "run").mockImplementation(async (command) => {
      commands.push(command);
      if (command.includes("count-objects")) return { exitCode: 0, stdout: "size-pack: 1\n", stderr: "" };
      return { exitCode: 0, stdout: "", stderr: "" };
    });
    const { exit, kept } = await runStep(fetchFromMirror, { maybeCheckout: Option.some(checkout), holdSeconds: Option.some(7) });
    expect(Exit.isSuccess(exit) ? exit.value.endState : "failed").toBe("held");
    expect(Option.fromUndefinedOr(commands.at(-1))).toEqual(Option.some(["flock", "-x", "-w", "60", `${checkout.mirrorPath}.lock`, "sleep", "7"]));
    expect(reportIn(kept)).toMatchObject({ commit: checkout.commit });
  });

  test.each([
    { name: "refused with EROFS", refusal: Option.some("EROFS"), passes: true },
    { name: "refused with another error", refusal: Option.some("EACCES"), passes: false },
    { name: "accepted", refusal: Option.none<string>(), passes: false },
  ])("Read from the mirror passes only when a write to the volume is $name", async ({ refusal, passes }) => {
    spyOn(mirrorTools, "write").mockImplementation(() =>
      Option.match(refusal, { onNone: () => Promise.resolve(5), onSome: (code) => Promise.reject(Object.assign(new Error(code), { code })) }),
    );
    const { exit, kept } = await runStep(readFromMirror, { maybeCheckout: Option.some(checkout), holdSeconds: Option.none() });
    expect(Exit.isSuccess(exit)).toBe(passes);
    if (passes) expect(reportIn(kept)).toMatchObject({ commit: checkout.commit, write: "EROFS" });
  });
});

describe("the lock the hold step takes", () => {
  test("is the lock the platform's mirror writers wait for", async () => {
    const root = mkdtempSync(join(tmpdir(), "mirror-lock-convention-"));
    try {
      const git = (args: ReadonlyArray<string>, cwd: string) => {
        const proc = Bun.spawnSync(["git", "-c", "commit.gpgsign=false", ...args], {
          cwd,
          env: {
            ...Record.getSomes(Record.map(process.env, Option.fromUndefinedOr)),
            GIT_AUTHOR_NAME: "t",
            GIT_AUTHOR_EMAIL: "t@jive.sh",
            GIT_COMMITTER_NAME: "t",
            GIT_COMMITTER_EMAIL: "t@jive.sh",
          },
        });
        if (proc.exitCode !== 0) throw new Error(`git ${args.join(" ")}: ${proc.stderr.toString()}`);
      };
      const upstream = join(root, "upstream.git");
      const seed = join(root, "seed");
      git(["init", "--bare", upstream], root);
      git(["init", "-b", "main", seed], root);
      writeFileSync(join(seed, "README.md"), "v1\n");
      git(["add", "README.md"], seed);
      git(["commit", "-m", "first"], seed);
      git(["push", upstream, "main"], seed);
      const workspace = (timeoutMs: number) =>
        createGitMirrorWorkspace({
          ...GIT_MIRROR_WORKSPACE_DEFAULTS,
          mirrorsRoot: join(root, "mirrors"),
          worktreesRoot: join(root, "checkouts"),
          resolveRemoteUrl: () => upstream,
          maybeLockTimeoutMs: Option.some(timeoutMs),
        });
      const branch = { repo: "jive-sh/jive", branch: "main" };
      const made = await Effect.runPromise(workspace(60_000).withCheckout({ taskId: "first", affinityBranch: branch }, (one) => Effect.succeed(one)));
      expect(lockPathOf(made)).toBe(`${made.mirrorPath}.lock`);

      // The hold step's lock, held while a platform writer tries to fetch into the same mirror.
      const held = Deferred.makeUnsafe<boolean>();
      const holder = Effect.runFork(
        Effect.gen(function* () {
          yield* Deferred.succeed(held, true);
          return yield* Effect.gen(() => holdLock(made, 3));
        }),
      );
      await Effect.runPromise(Deferred.await(held));
      await Bun.sleep(300);
      const waited = await Effect.runPromiseExit(workspace(700).withCheckout({ taskId: "second", affinityBranch: branch }, () => Effect.void));
      expect(Exit.isFailure(waited)).toBe(true);
      if (Exit.isFailure(waited)) {
        const error = Option.getOrThrow(Cause.findErrorOption(waited.cause));
        expect(error).toBeInstanceOf(GitWorkspaceError);
        expect(error).toMatchObject({ operation: "lock" });
      }
      await Effect.runPromise(Fiber.join(holder));
    } finally {
      rmSync(root, { recursive: true, force: true });
    }
  });
});

describe("the mirror check's machines", () => {
  const machines = packageWorkflows.computeMirrorCheck.graph.steps.map((step) => Option.getOrThrow(Option.fromUndefinedOr(step.machine)));

  test("install git with the platform's withGit before its worker, which the platform still finds as the command's last statement", () => {
    expect(machines).toHaveLength(2);
    for (const machine of machines) {
      expect(Option.getOrThrow(Option.fromUndefinedOr(machine.command[2]))).toStartWith(`set -e; ${INSTALL_GIT}; `);
      expect(runsBundledWorker(machine.command)).toBe(true);
    }
  });

  // The image is pulled from Docker Hub, so this runs where Docker is: on every CI run, and on a machine that has it.
  const isCi = Option.contains(Option.fromUndefinedOr(process.env["CI"]), "true");
  const maybeDocker = Option.fromNullOr(Bun.which("docker"));
  test.skipIf(Option.isNone(maybeDocker) && !isCi)(
    "run the image they name far enough to have git and flock",
    async () => {
      const docker = Option.getOrThrowWith(maybeDocker, () => new Error("CI runs this test, and its runner has no docker"));
      const images = new Set(machines.map((machine) => machine.image));
      expect([...images]).toEqual(["oven/bun:1"]);
      for (const image of images) {
        const startedAt = Date.now();
        const proc = Bun.spawn([docker, "run", "--rm", image, "sh", "-c", `set -e; ${INSTALL_GIT}; git --version; flock --version`], {
          stdout: "pipe",
          stderr: "pipe",
        });
        const [stdout, stderr, exitCode] = await Promise.all([new Response(proc.stdout).text(), new Response(proc.stderr).text(), proc.exited]);
        const seconds = Math.round((Date.now() - startedAt) / 1000);
        process.stderr.write(`${image}: git installed and checked in ${seconds} s, image pull included\n${stdout}`);
        expect({ exitCode, stderr: exitCode === 0 ? "" : stderr }).toEqual({ exitCode: 0, stderr: "" });
        expect(stdout).toMatch(/^git version \d+\.\d+/m);
        expect(stdout).toMatch(/^flock from util-linux \d+\.\d+/m);
      }
    },
    300_000,
  );
});
