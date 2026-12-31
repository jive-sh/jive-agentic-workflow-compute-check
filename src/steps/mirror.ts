import { FileStore, Workflow } from "@jive-sh/workflow-platform";
import { Array as Arr, Option, pipe } from "effect";
import { checkoutOf, freshCloneMs, holdLock, mirrorPackKib, mirrorsPath, mirrorTools, refusesWrite } from "../mirror-proof";
import { computeMirrorCheckTask } from "../task";
import { checkMachine } from "./on-machine";

/**
 * Installs git when the machine starts, unless its image has it: a git mirror needs git, and no `oven/bun` image has it
 * (Bun's Debian image adds only ca-certificates and Bun to debian:trixie, which has flock). An image of our own would
 * need keeping up; this runs once per machine, not per task, as root, which the image runs as.
 */
export const INSTALL_GIT =
  "command -v git > /dev/null || (export DEBIAN_FRONTEND=noninteractive; apt-get update -qq && apt-get install -qq -y --no-install-recommends git) > /dev/null";

/** `command` with git installed first. The platform still finds its bundled worker in the script's last statement. */
export const withGit = (command: ReadonlyArray<string>): ReadonlyArray<string> =>
  Option.match(Arr.get(command, 2), {
    onNone: () => command,
    onSome: (script) => [...command.slice(0, 2), `set -e; ${INSTALL_GIT}; ${script}`],
  });

/** Two machines at a time, so two of them write one mirror at once; each keeps its mirrors on the volume `mirrors`. */
const mirrorMachine = (readOnly: boolean) =>
  ({
    ...checkMachine,
    command: [...withGit(checkMachine.command)],
    most: 2,
    filesystems: [{ filesystem: "mirrors", path: mirrorsPath, readOnly }],
    gitMirrors: "mirrors",
  }) as const;
const mirrorAccess = (services: ReadonlyArray<typeof FileStore.FileStore>) =>
  ({ ...Workflow.NO_ACCESS, resources: ["machines", "mirrors", "source"], services: [...services] }) as const;

/** A run of the proof that fails isn't tried again: the task ends failed, with why in its note. */
const ONCE = { limit: 1, delayMs: 0, giveUp: "failed" } as const;

const workerId = () => Option.getOrElse(Option.fromUndefinedOr(process.env["JIVE_WORKER_ID"]), () => "unknown");

/** Keeps `report` as the task's `mirror.json`, and says what it holds in the note. */
function* keepReport<const EndState extends "checked" | "held">(report: Readonly<Record<string, unknown>>, note: string, endState: EndState) {
  const store = yield* FileStore.FileStore;
  const bytes = new TextEncoder().encode(JSON.stringify(report));
  yield* store.write({ name: "mirror.json", bytes });
  return pipe(
    Workflow.outcome(endState),
    Workflow.withFields({ machine: Option.some(workerId()) }),
    Workflow.withFiles([{ name: "mirror.json", bytes }]),
    Workflow.withNote(note),
  );
}

export const fetchFromMirror = Workflow.stepsOf(computeMirrorCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Fetch from the mirror",
    description:
      "The worker brings the shared mirror up to the task's branch and checks the task out from it before this step starts. The step records the commit, when it started, the mirror's size and how long a fresh clone takes, in mirror.json. A task with holdSeconds then holds the mirror's lock that long, as a machine does while it writes, so the proof can remove the machine while it holds it.",
  }),
  endStates: ["checked", "held", "failed"],
  maybeRetries: Option.some(ONCE),
  maybeMachine: Option.some(mirrorMachine(false)),
  access: mirrorAccess([FileStore.FileStore]),
  run: function* (task) {
    const enteredAt = mirrorTools.now();
    const checkout = yield* checkoutOf(task.maybeGitCheckout);
    const packKib = yield* mirrorPackKib(checkout);
    const cloneMs = yield* freshCloneMs(checkout);
    const report = {
      worker: workerId(),
      repo: checkout.repo,
      branch: checkout.branch,
      commit: checkout.commit,
      enteredAt,
      mirrorPackKib: packKib,
      freshCloneMs: cloneMs,
    };
    const fetched = `ran on ${report.worker} at ${checkout.repo}#${checkout.branch} ${checkout.commit}, from a mirror of ${packKib} KiB; a fresh clone took ${cloneMs} ms`;
    if (Option.isNone(task.fields.holdSeconds)) return yield* keepReport(report, fetched, "checked");
    const seconds = task.fields.holdSeconds.value;
    const lockPath = yield* holdLock(checkout, seconds);
    return yield* keepReport(report, `${fetched}; then held ${lockPath} for ${seconds} s`, "held");
  },
});

export const readFromMirror = Workflow.stepsOf(computeMirrorCheckTask).code({
  ...Workflow.STEP_DEFAULTS,
  maybeActivity: Option.some({
    ...Workflow.ACTIVITY_DEFAULTS,
    title: "Read from the mirror",
    description:
      "On a machine that mounts the volume read-only, the worker checks the task out from what the mirror holds, writing nothing. The step records the commit and that a write to the volume fails with EROFS, in mirror.json.",
  }),
  endStates: ["checked", "failed"],
  maybeRetries: Option.some(ONCE),
  maybeMachine: Option.some(mirrorMachine(true)),
  access: mirrorAccess([FileStore.FileStore]),
  run: function* (task) {
    const checkout = yield* checkoutOf(task.maybeGitCheckout);
    const write = yield* refusesWrite();
    const report = { worker: workerId(), repo: checkout.repo, branch: checkout.branch, commit: checkout.commit, write };
    return yield* keepReport(
      report,
      `ran on ${report.worker} at ${checkout.repo}#${checkout.branch} ${checkout.commit} from a read-only mirror; a write was refused (EROFS)`,
      "checked",
    );
  },
});
