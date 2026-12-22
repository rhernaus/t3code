import { resolveSshTarget, runSshCommand } from "@t3tools/ssh/command";
import { buildRemoteT3RunnerScript } from "@t3tools/ssh/tunnel";
import * as Clock from "effect/Clock";
import * as Console from "effect/Console";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Option from "effect/Option";
import * as Schema from "effect/Schema";
import * as Stdio from "effect/Stdio";
import * as Stream from "effect/Stream";
import { Argument, Command, Flag, Prompt } from "effect/cli";
import * as CliError from "effect/cli/CliError";

import packageJson from "../../package.json" with { type: "json" };
import { resolveBaseDir } from "../os-jank.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as WorkspaceMachine from "../workspaceHost/WorkspaceMachine.ts";
import { WorkspaceStorage } from "../workspaceHost/WorkspaceRecords.ts";
import { projectLocationFlags } from "./config.ts";

const nameArgument = Argument.String("name").pipe(
  Argument.withDescription("Workspace name: lowercase letters, digits and dashes."),
);
const CONTINUE_FLAG = "continue-from-last-save";
const OVERDUE_MS = 15 * 60_000;

const usage = (message: string) =>
  Effect.fail(new CliError.UserError({ cause: "workspace", userMessage: message }));

const checkName = (name: string) =>
  /^[a-z0-9](?:[a-z0-9-]{0,38}[a-z0-9])?$/u.test(name)
    ? Effect.void
    : usage("Use 1 to 40 lowercase letters, digits and dashes for the name.");

const withMachine = Effect.fn("cli.workspace.withMachine")(function* <A, E extends Error, R>(
  flags: { readonly baseDir: Option.Option<string> },
  use: (machine: WorkspaceMachine.WorkspaceMachine["Service"]) => Effect.Effect<A, E, R>,
) {
  const baseDir = yield* resolveBaseDir(
    // The flag wins; projectLocationFlags does not read the environment.
    Option.getOrElse(flags.baseDir, () => process.env.T3CODE_HOME ?? ""),
  );
  return yield* WorkspaceMachine.WorkspaceMachine.pipe(
    Effect.flatMap(use),
    // Refusals and unreachable machines are expected. Print the message, not a stack.
    Effect.mapError((cause) => new CliError.UserError({ cause, userMessage: cause.message })),
    Effect.provide(
      WorkspaceMachine.layer({ baseDir }).pipe(Layer.provideMerge(ProcessRunner.layer)),
    ),
  );
});

const readFile = Effect.fn("cli.workspace.readFile")(function* (file: string) {
  const fs = yield* FileSystem.FileSystem;
  return yield* fs.readFileString(file);
});

const setupCommand = Command.make("setup", {
  ...projectLocationFlags,
  storage: Flag.String("storage").pipe(
    Flag.withDescription(
      "JSON file with endpoint, bucket, prefix, region, accessKeyId and secretAccessKey for an S3 bucket.",
    ),
  ),
  login: Flag.String("login").pipe(
    Flag.withDescription(
      "File of NAME=value lines that sign agents in, such as ANTHROPIC_AUTH_TOKEN. Stays on this machine and out of saves.",
    ),
    Flag.optional,
  ),
  saveKey: Flag.String("save-key").pipe(
    Flag.withDescription(
      "File with the key an earlier setup printed, to open existing saves when no other machine is left.",
    ),
    Flag.optional,
  ),
  dns: Flag.String("dns").pipe(
    Flag.withDescription("DNS server for workspaces. Repeat for more."),
    Flag.atLeast(0),
  ),
}).pipe(
  Command.withDescription(
    "Choose the bucket that keeps your workspaces. Run once, on one machine.",
  ),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        const storage = yield* readFile(flags.storage).pipe(
          Effect.flatMap(Schema.decodeEffect(Schema.fromJsonString(WorkspaceStorage))),
        );
        const { name, saveKey, first } = yield* machine.setup({
          storage,
          saveKey: Option.isSome(flags.saveKey)
            ? (yield* readFile(flags.saveKey.value)).trim()
            : null,
          login: Option.isSome(flags.login) ? yield* readFile(flags.login.value) : null,
          dns: flags.dns,
          taken: [],
        });
        yield* Console.log(`✓ ${name} is ready for workspaces.`);
        if (first && Option.isNone(flags.saveKey))
          yield* Console.log(
            `\nSave this key somewhere safe. Without it nobody can open your saves, and T3 Code cannot recover it:\n  ${saveKey}`,
          );
      }),
    ),
  ),
);

const createCommand = Command.make("create", {
  ...projectLocationFlags,
  name: nameArgument,
  image: Flag.String("image").pipe(
    Flag.withDescription(
      "Workspace image, built from infra/workspace-image. Every machine must be able to pull it.",
    ),
  ),
}).pipe(
  Command.withDescription("Create an empty workspace and run it on this machine."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        yield* checkName(flags.name);
        yield* machine.ensureService;
        const host = yield* machine.host;
        yield* host.start({ name: flags.name, create: { image: flags.image } });
        yield* Console.log(
          `✓ ${flags.name} is running here.\n\nReach it from your devices with:\n  t3 workspace connect ${flags.name} --for you@example.com`,
        );
      }),
    ),
  ),
);

const startCommand = Command.make("start", {
  ...projectLocationFlags,
  name: nameArgument,
  continueFromLastSave: Flag.Boolean(CONTINUE_FLAG).pipe(
    Flag.withDescription(
      "The machine that has it is lost. Continue here from its last save, without its later work.",
    ),
    Flag.withDefault(false),
  ),
  image: Flag.String("image").pipe(
    Flag.withDescription("Switch to another workspace image, for example to update T3 Code."),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription("Run a saved workspace on this machine."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        yield* checkName(flags.name);
        yield* machine.ensureService;
        const host = yield* machine.host;
        const started = yield* host.start({
          name: flags.name,
          continueFromLastSave: flags.continueFromLastSave,
          image: Option.getOrUndefined(flags.image),
        });
        yield* Console.log(`✓ ${flags.name} is running here.`);
        if (started.continuedFrom !== null)
          yield* Console.log(
            `\nIt continues from the last save. If ${started.continuedFrom} comes back, it stops its copy and keeps that copy's files.\n\nYour devices still reach the old copy if that machine is up. To switch them to this one:\n  1. Remove ${flags.name} from T3 Connect in the app. Skipping this leaves both copies on one address.\n  2. Run: t3 workspace connect ${flags.name} --for you@example.com\n  3. Approve it. If a device still shows it as offline, press Reconnect.`,
          );
      }),
    ),
  ),
);

const releaseCommand = Command.make("release", {
  ...projectLocationFlags,
  name: nameArgument,
}).pipe(
  Command.withDescription("Save a workspace, stop it here, and let any of your machines run it."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        yield* checkName(flags.name);
        yield* (yield* machine.host).release(flags.name);
        yield* Console.log(`✓ ${flags.name} is saved and released.`);
      }),
    ),
  ),
);

const deleteCommand = Command.make("delete", {
  ...projectLocationFlags,
  name: nameArgument,
  yes: Flag.Boolean("yes").pipe(
    Flag.withAlias("y"),
    Flag.withDescription(
      "Delete without asking. Required from a script, where there is no prompt.",
    ),
    Flag.withDefault(false),
  ),
  force: Flag.Boolean("force").pipe(
    Flag.withDescription(
      "Also delete it if the machine that has it is lost, if its threads are unreadable, or if it cannot start and has an unfinished turn.",
    ),
    Flag.withDefault(false),
  ),
}).pipe(
  Command.withDescription("Delete a workspace: its threads, its files and all its saves."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        const { name, force } = flags;
        yield* checkName(name);
        const host = yield* machine.host;
        const planned = yield* host.planRemoval({ name, force });
        const { scope, record, kept } = planned;
        const what = {
          files: `This removes only the old files that this machine still has of a deleted ${name}.`,
          rest: `The deletion of ${name} was interrupted. This finishes it.`,
          everything: `This deletes ${name} for good: its threads, its code, uncommitted work included, and all its saves.\n${record.state === "active" ? `It is on ${record.machine}.` : "It is not running."} Last save: ${record.savedAt ?? "never"}`,
        }[scope];
        const unsaved = kept.map(
          (directory) => `It also deletes work here that is in no save: ${directory}`,
        );
        yield* Console.log([what, ...unsaved].join("\n"));
        if (!flags.yes) {
          if (!(process.stdin.isTTY && process.stdout.isTTY))
            return yield* usage("Not a terminal, so nothing was deleted. Confirm with --yes.");
          const confirmed = yield* Prompt.run(
            Prompt.Confirm({ message: `Delete ${name}?`, initial: false }),
          ).pipe(Effect.catchTags({ QuitError: () => Effect.succeed(false) }));
          if (!confirmed) return yield* Console.log("Left as is.");
        }
        yield* host.remove({ name, force, planned });
        if (scope === "files") return yield* Console.log("✓ The old files are gone.");
        yield* Console.log(
          `✓ ${name} is deleted.\n\nIf you linked it, also remove it from T3 Connect in the app.\nAnother machine that ran it keeps its old files until you run this there too.`,
        );
      }),
    ),
  ),
);

const runOn = Effect.fn("cli.workspace.runOn")(function* (
  target: string,
  command: string,
  options?: { readonly stdin?: string },
) {
  const resolved = yield* resolveSshTarget(target);
  const result = yield* runSshCommand(resolved, {
    remoteCommandArgs: [command],
    // Fetching an image or a large save takes a while.
    timeoutMs: 60 * 60_000,
    ...(options?.stdin === undefined ? {} : { stdin: options.stdin }),
  });
  return result.stdout.trim();
});

const moveCommand = Command.make("move", {
  ...projectLocationFlags,
  name: nameArgument,
  machine: Argument.String("machine").pipe(
    Argument.withDescription("A machine added with `t3 workspace machine add`."),
  ),
}).pipe(
  Command.withDescription("Release a workspace here and start it on another of your machines."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        yield* checkName(flags.name);
        const peers = yield* machine.peers;
        const peer = peers[flags.machine];
        if (peer === undefined)
          return yield* usage(
            `There is no machine named ${flags.machine}. Known: ${Object.keys(peers).join(", ") || "none"}.`,
          );
        const host = yield* machine.host;
        yield* runOn(peer.target, "true");
        yield* host.release(flags.name);
        yield* Console.log(`✓ Saved. Starting on ${flags.machine}…`);
        yield* runOn(peer.target, `${peer.command} workspace start ${flags.name}`).pipe(
          Effect.tapError(() =>
            // Refused if it did start there and only the connection was lost.
            host.start({ name: flags.name }).pipe(
              Effect.matchEffect({
                onSuccess: () => Console.error(`${flags.name} is running here again.`),
                onFailure: (error) =>
                  Console.error(`${flags.name} did not start here either. ${error.message}`),
              }),
            ),
          ),
        );
        yield* Console.log(`✓ ${flags.name} is running on ${flags.machine}.`);
      }),
    ),
  ),
);

const listCommand = Command.make("list", projectLocationFlags).pipe(
  Command.withDescription("Show the workspaces this machine has run and where they are now."),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        const host = yield* machine.host;
        const names = yield* host.local;
        if (names.length === 0) yield* Console.log("No workspaces on this machine yet.");
        for (const name of names) {
          const { record, owned, container, kept } = yield* host.status(name);
          const now = yield* Clock.currentTimeMillis;
          const problem =
            (yield* machine.problem(name)) ??
            // Seen from here, so it also shows when the service is dead or the disk is full.
            (owned &&
            container === "running" &&
            now - Date.parse(record?.savedAt ?? "") > OVERDUE_MS
              ? "It is saved every five minutes, but not lately. See `journalctl --user -u t3-workspaces`."
              : undefined);
          const where =
            record === undefined
              ? `the bucket does not answer. Here: ${container}`
              : record === null
                ? "its record is missing from the bucket"
                : record.state === "deleting"
                  ? `its deletion was interrupted. Finish it with \`t3 workspace delete ${name}\``
                  : record.state === "deleted"
                    ? `deleted, but this machine still has files of it. Remove them with \`t3 workspace delete ${name}\``
                    : record.state === "saved"
                      ? "saved, not running"
                      : owned
                        ? `here (${container})`
                        : `on ${record.machine}`;
          yield* Console.log(
            [
              `${name}: ${where}`,
              ...(record === undefined ||
              record?.state === "deleting" ||
              record?.state === "deleted"
                ? []
                : [`  last save: ${record?.savedAt ?? "never"}`]),
              ...(problem === undefined ? [] : [`  problem: ${problem}`]),
              ...kept.map((directory) => `  unsaved work from before a takeover: ${directory}`),
            ].join("\n"),
          );
        }
      }),
    ),
  ),
);

const connectCommand = Command.make("connect", {
  ...projectLocationFlags,
  name: nameArgument,
  for: Flag.String("for").pipe(Flag.withDescription("Verified email address of your T3 account.")),
}).pipe(
  Command.withDescription(
    "Ask to add a workspace to your T3 account. Approve it from a signed-in device.",
  ),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        yield* checkName(flags.name);
        const host = yield* machine.host;
        yield* Console.log(yield* host.exec(flags.name, ["t3", "connect", "--for", flags.for]));
      }),
    ),
  ),
);

const encodeInvite = Schema.encodeEffect(Schema.fromJsonString(WorkspaceMachine.MachineInvite));
const decodeInvite = Schema.decodeEffect(Schema.fromJsonString(WorkspaceMachine.MachineInvite));
const JoinReply = Schema.fromJsonString(
  Schema.Struct({ name: Schema.NonEmptyString, command: Schema.NonEmptyString }),
);

const decodeJoinReply = Schema.decodeEffect(JoinReply);
const encodeJoinReply = Schema.encodeEffect(JoinReply);

const quote = (value: string) => `'${value.replaceAll("'", "'\\''")}'`;

const machineAddCommand = Command.make("add", {
  ...projectLocationFlags,
  target: Argument.String("ssh-target").pipe(
    Argument.withDescription("Host from your SSH config, or user@host."),
  ),
  shareLogin: Flag.Boolean("share-login").pipe(
    Flag.withDescription("Also copy this machine's agent sign-in file."),
    Flag.withDefault(false),
  ),
  t3: Flag.String("t3").pipe(
    Flag.withDescription("Command that runs t3 there. By default this version is downloaded."),
    Flag.optional,
  ),
}).pipe(
  Command.withDescription(
    "Let another machine run your workspaces. It needs SSH and Docker or Podman, and gets full access to your saves.",
  ),
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        const invite = yield* encodeInvite(yield* machine.invite(flags.target, flags.shareLogin));
        const t3 = Option.getOrElse(
          flags.t3,
          () =>
            `sh -c ${quote(buildRemoteT3RunnerScript({ archiveVersion: packageJson.version }))} t3`,
        );
        const reply = yield* runOn(flags.target, `${t3} workspace join`, { stdin: invite });
        const joined = yield* decodeJoinReply(reply.split("\n").at(-1) ?? "");
        yield* machine.addPeer(joined.name, { target: flags.target, command: joined.command });
        yield* Console.log(
          `✓ ${joined.name} can run your workspaces.${flags.shareLogin ? "" : "\n  Its agents are not signed in yet. Add --share-login to copy this machine's sign-in file."}\n\nMove one there with:\n  t3 workspace move <name> ${joined.name}`,
        );
      }),
    ),
  ),
);

const machineCommand = Command.make("machine").pipe(
  Command.withDescription("Manage the machines that run your workspaces."),
  Command.withSubcommands([machineAddCommand]),
);

const joinCommand = Command.make("join", projectLocationFlags).pipe(
  Command.unlisted,
  Command.withHandler((flags) =>
    withMachine(
      flags,
      Effect.fnUntraced(function* (machine) {
        const stdio = yield* Stdio.Stdio;
        const invite = yield* stdio.stdin.pipe(
          Stream.decodeText(),
          Stream.mkString,
          Effect.flatMap(decodeInvite),
          // The other machine logs what this prints, and the invite holds keys.
          Effect.mapError(
            () =>
              new CliError.UserError({
                cause: "workspace",
                userMessage: "The invite was unreadable. Both machines need the same t3 version.",
              }),
          ),
        );
        const { name } = yield* machine.setup(invite);
        yield* machine.ensureService;
        yield* Console.log(yield* encodeJoinReply({ name, command: machine.command }));
      }),
    ),
  ),
);

const runCommand = Command.make("run", projectLocationFlags).pipe(
  Command.withDescription(
    "Keep this machine's workspaces running and saved. The background service runs this.",
  ),
  Command.withHandler((flags) => withMachine(flags, (machine) => machine.run)),
);

export const workspaceCommand = Command.make("workspace").pipe(
  Command.withDescription(
    "Run T3 Code in containers that you can move between your machines. Linux only, early preview.",
  ),
  Command.withSubcommands([
    setupCommand,
    createCommand,
    startCommand,
    releaseCommand,
    deleteCommand,
    moveCommand,
    listCommand,
    connectCommand,
    machineCommand,
    joinCommand,
    runCommand,
  ]),
);
