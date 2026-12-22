import { writeFileStringAtomically } from "@t3tools/shared/atomicWrite";
import * as HostProcess from "@t3tools/shared/HostProcess";
import * as Clock from "effect/Clock";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ProcessRunner from "../processRunner.ts";
import * as WorkspaceContainers from "./WorkspaceContainers.ts";
import * as WorkspaceContents from "./WorkspaceContents.ts";
import type { WorkspaceRuns } from "./WorkspaceContents.ts";
import * as WorkspaceHost from "./WorkspaceHost.ts";
import * as WorkspaceRecords from "./WorkspaceRecords.ts";
import * as WorkspaceSaves from "./WorkspaceSaves.ts";

const Machine = Schema.Struct({
  name: Schema.NonEmptyString,
  engine: Schema.NonEmptyArray(Schema.NonEmptyString),
  dns: Schema.Array(Schema.NonEmptyString),
});
const Peers = Schema.Record(
  Schema.String,
  Schema.Struct({ target: Schema.NonEmptyString, command: Schema.NonEmptyString }),
);
export type WorkspacePeer = (typeof Peers.Type)[string];

/** Everything another machine of the same owner needs. Travels over SSH's standard input only. */
export const MachineInvite = Schema.Struct({
  storage: WorkspaceRecords.WorkspaceStorage,
  saveKey: Schema.NonEmptyString,
  login: Schema.NullOr(Schema.String),
  dns: Schema.Array(Schema.NonEmptyString),
  /** Names of the owner's other machines. */
  taken: Schema.Array(Schema.String),
});
export type MachineInvite = typeof MachineInvite.Type;

export class WorkspaceSetupError extends Schema.TaggedError<WorkspaceSetupError>()(
  "WorkspaceSetupError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

/** What the supervisor last ran into, for `t3 workspace list`. */
const Problem = Schema.Struct({ detail: Schema.String });

const SERVICE = "t3-workspaces.service";
const SUPERVISE_EVERY = "10 seconds";
const SAVE_AT_LEAST_EVERY_MS = 5 * 60_000;
const SAVE_RETRY_MAX_MS = 5 * 60_000;
const SLOW_SAVE_MS = 15 * 60_000;

/** This machine's part in the owner's pool: its settings, its service, and the other machines. */
export class WorkspaceMachine extends Context.Service<
  WorkspaceMachine,
  {
    /**
     * Checks the engine and bucket before this machine counts as set up. Without a save key it
     * makes one, or keeps the one an earlier attempt made.
     */
    readonly setup: (
      invite: Omit<MachineInvite, "saveKey"> & { readonly saveKey: string | null },
    ) => Effect.Effect<
      { readonly name: string; readonly saveKey: string; readonly first: boolean },
      | WorkspaceSetupError
      | WorkspaceRecords.StorageUnavailableError
      | WorkspaceRecords.StorageUnsafeError
      | WorkspaceSaves.SaveError
    >;
    /** For the machine at SSH address `target`. */
    readonly invite: (
      target: string,
      withLogin: boolean,
    ) => Effect.Effect<MachineInvite, WorkspaceSetupError>;
    /** The workspace host of a machine that is set up. */
    readonly host: Effect.Effect<WorkspaceHost.WorkspaceHost["Service"], WorkspaceSetupError>;
    readonly peers: Effect.Effect<typeof Peers.Type, WorkspaceSetupError>;
    readonly addPeer: (
      name: string,
      peer: WorkspacePeer,
    ) => Effect.Effect<void, WorkspaceSetupError>;
    /** Installs and starts the user service that supervises this machine's workspaces. */
    readonly ensureService: Effect.Effect<void, WorkspaceSetupError>;
    /** Keeps this machine's workspaces running and saved. Never returns. */
    readonly run: Effect.Effect<never, WorkspaceSetupError>;
    readonly problem: (name: string) => Effect.Effect<string | undefined>;
    /** The command that runs this same t3 with this same home. */
    readonly command: string;
  }
>()("t3/workspaceHost/WorkspaceMachine") {}

export interface SaveProgress {
  /** Runs in the last save that no running turn was part of. */
  savedRuns: number;
  savedAt: number;
}

export const isSaveDue = (saved: SaveProgress, runs: WorkspaceRuns, now: number): boolean =>
  (runs.busy === 0 && runs.total !== saved.savedRuns) ||
  now - saved.savedAt >= SAVE_AT_LEAST_EVERY_MS;

const quoteShell = (value: string) =>
  /^[\w@%+=:,./-]+$/u.test(value) ? value : `'${value.replaceAll("'", "'\\''")}'`;
// systemd expands % and $ in ExecStart.
const quoteUnit = (value: string) =>
  `"${value.replaceAll("\\", "\\\\").replaceAll('"', '\\"').replaceAll("%", "%%").replaceAll("$", "$$$$")}"`;

/** Without it no save can be opened. */
const makeSaveKey = Effect.gen(function* () {
  const random = yield* SecureRandom.SecureRandom;
  const parts = yield* Effect.all([random.uuidV4(), random.uuidV4()]);
  return parts.join("").replaceAll("-", "");
}).pipe(Effect.orDie);

const make = Effect.fn("WorkspaceMachine.make")(function* (options: { readonly baseDir: string }) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner.ProcessRunner;
  const context = yield* Effect.context<
    | FileSystem.FileSystem
    | Path.Path
    | ProcessRunner.ProcessRunner
    | SecureRandom.SecureRandom
    | Layer.Services<ReturnType<typeof WorkspaceRecords.layer>>
  >();
  const root = path.join(options.baseDir, "workspace-host");
  const files = {
    storage: path.join(root, "storage.json"),
    saveKey: path.join(root, "save.key"),
    login: path.join(root, "login.env"),
    machine: path.join(root, "machine.json"),
    peers: path.join(root, "machines.json"),
    workspaces: path.join(root, "workspaces"),
  };
  const [executable, script] = [
    yield* HostProcess.ExecutablePath,
    (yield* HostProcess.Arguments)[1],
  ];
  const program = [
    executable,
    ...(script !== undefined && /\.(?:mjs|js|ts)$/u.test(script) ? [path.resolve(script)] : []),
  ];

  const failed = (detail: string) => (cause: { readonly message: string }) =>
    new WorkspaceSetupError({ detail: `${detail} ${cause.message}`, cause });

  const load = Effect.fn("WorkspaceMachine.load")(function* <A, I>(
    file: string,
    schema: Schema.Codec<A, I>,
  ) {
    if (!(yield* fs.exists(file).pipe(Effect.mapError(failed(`Could not read ${file}.`)))))
      return undefined;
    return yield* fs
      .readFileString(file)
      .pipe(
        Effect.flatMap(Schema.decodeEffect(Schema.fromJsonString(schema))),
        Effect.mapError(failed(`Could not read ${file}.`)),
      );
  });
  const store = <A, I>(file: string, schema: Schema.Codec<A, I>, value: A) =>
    Schema.encodeEffect(Schema.fromJsonString(schema))(value).pipe(
      Effect.flatMap((contents) => writeFileStringAtomically({ filePath: file, contents })),
      Effect.provideContext(context),
      Effect.mapError(failed(`Could not write ${file}.`)),
    );
  const storeText = (file: string, contents: string) =>
    writeFileStringAtomically({ filePath: file, contents }).pipe(
      Effect.provideContext(context),
      Effect.mapError(failed(`Could not write ${file}.`)),
    );

  const succeeds = (command: ReadonlyArray<string>) =>
    runner.run({ command: command[0]!, args: command.slice(1), timeout: "20 seconds" }).pipe(
      Effect.map(({ code }) => code === 0),
      Effect.orElseSucceed(() => false),
    );
  const detectEngine = Effect.gen(function* () {
    for (const engine of [["docker"], ["podman"], ["sudo", "-n", "docker"]] as const)
      if (yield* succeeds([...engine, "info"])) return engine;
    return yield* new WorkspaceSetupError({
      detail:
        "Neither Docker nor Podman works for this user. Install one, or give this user access to it, and try again.",
    });
  });

  const services = (machine: typeof Machine.Type, storage: WorkspaceRecords.WorkspaceStorage) => {
    const user = [process.getuid?.() ?? 1000, process.getgid?.() ?? 1000].join(":");
    const containers = WorkspaceContainers.layer({
      engine: machine.engine,
      dns: machine.dns,
      loginFile: files.login,
      user,
    });
    const ports = Layer.mergeAll(
      WorkspaceRecords.layer(storage),
      containers,
      WorkspaceContents.layer,
      WorkspaceSaves.layer({
        storage,
        keyFile: files.saveKey,
        cacheDir: path.join(root, "cache"),
        binary: path.join(root, "restic"),
      }).pipe(Layer.provide(containers)),
    );
    return WorkspaceHost.layer({ directory: files.workspaces, machine: machine.name }).pipe(
      Layer.provideMerge(ports),
    );
  };

  const configured = Effect.gen(function* () {
    const [machine, storage] = [
      yield* load(files.machine, Machine),
      yield* load(files.storage, WorkspaceRecords.WorkspaceStorage),
    ];
    if (machine === undefined || storage === undefined)
      return yield* new WorkspaceSetupError({
        detail:
          "Workspaces are not set up on this machine. Run `t3 workspace setup` here, or `t3 workspace machine add` on a machine that has them.",
      });
    return { machine, storage };
  });
  const built = Effect.gen(function* () {
    const { machine, storage } = yield* configured;
    return yield* Layer.build(services(machine, storage)).pipe(
      Effect.provideContext(context),
      Effect.scoped,
    );
  });
  const host = Effect.map(built, Context.get(WorkspaceHost.WorkspaceHost));

  const setup: WorkspaceMachine["Service"]["setup"] = Effect.fn("WorkspaceMachine.setup")(
    function* (invite) {
      const existing = yield* load(files.storage, WorkspaceRecords.WorkspaceStorage);
      const at = (storage: WorkspaceRecords.WorkspaceStorage) =>
        [storage.endpoint, storage.bucket, storage.prefix].join("/");
      // Local copies would lose the record they are fenced by.
      if (existing !== undefined && at(existing) !== at(invite.storage))
        return yield* new WorkspaceSetupError({
          detail: `This machine already keeps its workspaces in ${at(existing)}. Changing the bucket is not supported.`,
        });
      const enrolled = yield* load(files.machine, Machine);
      // Another engine cannot see the containers this one runs.
      if (enrolled !== undefined && !(yield* succeeds([...enrolled.engine, "info"])))
        return yield* new WorkspaceSetupError({
          detail: `This machine runs its workspaces with \`${enrolled.engine.join(" ")}\`, which does not work now. Fix that first.`,
        });
      const machine = {
        name: yield* HostProcess.Hostname,
        engine: enrolled?.engine ?? (yield* detectEngine),
        dns: invite.dns.length === 0 ? (enrolled?.dns ?? []) : invite.dns,
      };
      // The save tool takes a lock from a machine with its own name for a dead one.
      if (invite.taken.includes(machine.name))
        return yield* new WorkspaceSetupError({
          detail: `Another of your machines is also named ${machine.name}. Give this one its own hostname, then try again.`,
        });
      yield* fs
        .makeDirectory(files.workspaces, { recursive: true, mode: 0o700 })
        .pipe(Effect.mapError(failed(`Could not create ${root}.`)));
      const storedKey = yield* fs
        .readFileString(files.saveKey)
        .pipe(Effect.orElseSucceed(() => undefined));
      if (storedKey !== undefined && invite.saveKey !== null && storedKey !== invite.saveKey)
        return yield* new WorkspaceSetupError({
          detail: `${files.saveKey} holds another save key. Remove ${root} if this machine has no workspaces to keep.`,
        });
      const saveKey =
        storedKey ?? invite.saveKey ?? (yield* makeSaveKey.pipe(Effect.provideContext(context)));
      if (storedKey === undefined) yield* storeText(files.saveKey, saveKey);
      const ports = yield* Layer.build(services(machine, invite.storage)).pipe(
        Effect.provideContext(context),
        Effect.scoped,
      );
      yield* Context.get(ports, WorkspaceRecords.WorkspaceRecords).verify;
      yield* Context.get(ports, WorkspaceSaves.WorkspaceSaves).prepare;
      if (invite.login !== null) yield* storeText(files.login, invite.login);
      else if (!(yield* fs.exists(files.login).pipe(Effect.orElseSucceed(() => false))))
        yield* storeText(files.login, "");
      yield* store(files.storage, WorkspaceRecords.WorkspaceStorage, invite.storage);
      yield* store(files.machine, Machine, machine);
      // A running service keeps the settings it started with.
      if (
        (yield* succeeds(["systemctl", "--user", "is-active", SERVICE])) &&
        !(yield* succeeds(["systemctl", "--user", "restart", SERVICE]))
      )
        return yield* new WorkspaceSetupError({
          detail: `The settings are saved, but the running service still uses the old ones. Run \`systemctl --user restart ${SERVICE}\`.`,
        });
      return { name: machine.name, saveKey, first: existing === undefined };
    },
  );

  const peers = Effect.map(load(files.peers, Peers), (stored) => stored ?? {});
  const invite = Effect.fn("WorkspaceMachine.invite")(function* (
    target: string,
    withLogin: boolean,
  ) {
    const { machine, storage } = yield* configured;
    const read = (file: string) =>
      fs.readFileString(file).pipe(Effect.mapError(failed(`Could not read ${file}.`)));
    return {
      storage,
      saveKey: yield* read(files.saveKey),
      login: withLogin ? yield* read(files.login) : null,
      dns: machine.dns,
      taken: [
        machine.name,
        ...Object.entries(yield* peers).flatMap(([name, peer]) =>
          peer.target === target ? [] : [name],
        ),
      ],
    };
  });

  const addPeer = Effect.fn("WorkspaceMachine.addPeer")(function* (
    name: string,
    peer: WorkspacePeer,
  ) {
    yield* store(files.peers, Peers, { ...(yield* peers), [name]: peer });
  });

  const ensureService = Effect.gen(function* () {
    const manual = `Keep \`${command} workspace run\` running yourself instead.`;
    if (!(yield* succeeds(["systemctl", "--user", "show-environment"])))
      return yield* new WorkspaceSetupError({
        detail: `This user has no systemd user manager, so nothing would keep workspaces running and saved. ${manual}`,
      });
    const lingering = yield* runner
      .run({ command: "loginctl", args: ["show-user", String(process.getuid?.()), "-P", "Linger"] })
      .pipe(
        Effect.map(({ stdout }) => stdout.trim() === "yes"),
        Effect.orElseSucceed(() => false),
      );
    if (!lingering && !(yield* succeeds(["loginctl", "enable-linger", "--no-ask-password"])))
      return yield* new WorkspaceSetupError({
        detail:
          'Workspaces would stop when you log out. Run `sudo loginctl enable-linger "$(id -un)"` on this machine, then try again.',
      });
    const unit = path.join(yield* HostProcess.HomeDirectory, ".config/systemd/user", SERVICE);
    const text = [
      "[Unit]",
      "Description=T3 Code workspaces",
      "",
      "[Service]",
      `Environment=${quoteUnit(`T3CODE_HOME=${options.baseDir}`)}`,
      `ExecStart=${[...program, "workspace", "run"].map(quoteUnit).join(" ")}`,
      // Stopping the supervisor must not stop the workspaces' containers.
      "KillMode=process",
      "Restart=always",
      "RestartSec=5",
      "",
      "[Install]",
      "WantedBy=default.target",
      "",
    ].join("\n");
    const current = yield* fs.readFileString(unit).pipe(Effect.orElseSucceed(() => ""));
    if (current !== text) {
      if (current !== "" && !current.includes(quoteUnit(`T3CODE_HOME=${options.baseDir}`)))
        return yield* new WorkspaceSetupError({
          detail: `${unit} already runs workspaces from another T3 home. ${manual}`,
        });
      yield* storeText(unit, text);
      yield* succeeds(["systemctl", "--user", "daemon-reload"]);
      yield* succeeds(["systemctl", "--user", "restart", SERVICE]);
    }
    if (!(yield* succeeds(["systemctl", "--user", "enable", "--now", SERVICE])))
      return yield* new WorkspaceSetupError({
        detail: `The workspace service did not start. See \`systemctl --user status ${SERVICE}\`.`,
      });
  });

  const problemFile = (name: string) => path.join(files.workspaces, name, "problem.json");
  const problem = (name: string) =>
    load(problemFile(name), Problem).pipe(
      Effect.map((stored) => stored?.detail),
      Effect.orElseSucceed(() => undefined),
    );

  const run = Effect.gen(function* () {
    const ports = yield* built;
    const workspaces = Context.get(ports, WorkspaceHost.WorkspaceHost);
    interface Progress extends SaveProgress {
      stepping: boolean;
      savingSince: number | null;
      failures: number;
      retryAt: number;
      reported: string | null | undefined;
    }
    const progress = new Map<string, Progress>();

    const report = Effect.fn("WorkspaceMachine.report")(function* (
      name: string,
      state: Progress,
      detail: string | null,
    ) {
      if (state.reported === detail) return;
      state.reported = detail;
      if (detail === null) return yield* Effect.ignore(fs.remove(problemFile(name)));
      yield* Effect.logWarning("Workspace needs attention", { name, detail });
      yield* Effect.ignore(store(problemFile(name), Problem, { detail }));
    });

    const save = Effect.fn("WorkspaceMachine.save")(function* (
      name: string,
      state: Progress,
      runs: WorkspaceRuns,
    ) {
      const result = yield* Effect.result(workspaces.save(name));
      const now = yield* Clock.currentTimeMillis;
      if (result._tag === "Failure") {
        // A restart or an image change here. The next step saves the new copy.
        if (
          result.failure._tag === "WorkspaceRefusedError" &&
          result.failure.reason !== "local-state"
        )
          return;
        state.failures += 1;
        // Every attempt freezes the workspace for a moment.
        state.retryAt = now + Math.min(SAVE_RETRY_MAX_MS, 10_000 * 2 ** state.failures);
        return yield* report(name, state, result.failure.message);
      }
      Object.assign(state, { savedAt: now, failures: 0, retryAt: 0 });
      // A turn that was running is saved again when it ends.
      if (runs.busy === 0) state.savedRuns = runs.total;
      yield* Effect.logInfo("Workspace saved", { name, snapshot: result.success.slice(0, 12) });
      yield* report(name, state, null);
    });

    const step = Effect.fn("WorkspaceMachine.step")(function* (name: string, state: Progress) {
      const now = yield* Clock.currentTimeMillis;
      const supervised = yield* workspaces.supervise(name);
      if (supervised === "offline")
        return yield* report(
          name,
          state,
          "The bucket cannot be reached. Work continues, but nothing is saved.",
        );
      if (supervised === "storage-refused")
        return yield* report(
          name,
          state,
          "The bucket refuses this machine's credentials. Work continues, but nothing is saved. Run `t3 workspace setup` with new ones.",
        );
      if (supervised === "record-missing")
        return yield* report(name, state, "Its ownership record is gone from the bucket.");
      if (supervised === "fenced" || supervised === "released" || supervised === "not-here") {
        state.savedAt = 0;
        state.savedRuns = -1;
        return yield* report(name, state, null);
      }
      if (supervised === "started") yield* Effect.logInfo("Workspace started", { name });
      if (state.savingSince === null && state.failures === 0) yield* report(name, state, null);
      if (state.savingSince !== null) {
        if (now - state.savingSince > SLOW_SAVE_MS)
          yield* report(name, state, "A save has been uploading for more than 15 minutes.");
        return;
      }
      if (now < state.retryAt) return;
      const runs = yield* workspaces.runs(name);
      if (!isSaveDue(state, runs, now)) return;
      state.savingSince = now;
      yield* Effect.forkDetach(
        save(name, state, runs).pipe(
          Effect.ensuring(
            Effect.sync(() => {
              state.savingSince = null;
            }),
          ),
        ),
      );
    });

    return yield* Effect.gen(function* () {
      for (const name of yield* workspaces.local) {
        const state: Progress = progress.get(name) ?? {
          stepping: false,
          savingSince: null,
          savedRuns: -1,
          savedAt: 0,
          failures: 0,
          retryAt: 0,
          reported: undefined,
        };
        progress.set(name, state);
        // A start or a stop can outlast the interval.
        if (state.stepping) continue;
        state.stepping = true;
        // One workspace's trouble must not hold up the others.
        yield* Effect.forkDetach(
          step(name, state).pipe(
            Effect.catch((error) => report(name, state, error.message)),
            Effect.ensuring(
              Effect.sync(() => {
                state.stepping = false;
              }),
            ),
          ),
        );
      }
      yield* Effect.sleep(SUPERVISE_EVERY);
    }).pipe(Effect.forever);
  });

  const command = ["env", `T3CODE_HOME=${options.baseDir}`, ...program].map(quoteShell).join(" ");

  return WorkspaceMachine.of({
    setup,
    invite,
    host,
    peers,
    addPeer,
    ensureService,
    run,
    problem,
    command,
  });
});

export const layer = (options: { readonly baseDir: string }) =>
  Layer.effect(WorkspaceMachine, make(options));
