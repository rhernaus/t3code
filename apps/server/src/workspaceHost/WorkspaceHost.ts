import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import type * as PlatformError from "effect/PlatformError";
import * as Schema from "effect/Schema";

import { acquireServiceSelectionLock } from "../cloud/serviceSelectionLock.ts";
import * as WorkspaceContainers from "./WorkspaceContainers.ts";
import * as WorkspaceContents from "./WorkspaceContents.ts";
import * as WorkspaceRecords from "./WorkspaceRecords.ts";
import * as WorkspaceSaves from "./WorkspaceSaves.ts";

const Claim = Schema.Struct({
  claim: Schema.String,
  workspace: Schema.String,
  /** The directory it runs. */
  state: Schema.String,
  /** The save that directory started from. */
  from: Schema.NullOr(Schema.String),
});

/**
 * What this machine knows about its own copy. A claim always names the directory it runs, so
 * a claim that turns out to have won can never start an older copy.
 */
const Lease = Schema.Struct({
  id: Schema.String,
  phase: Schema.Literals(["idle", "running", "released", "fenced"]),
  current: Schema.NullOr(Claim),
  /** Claims whose write may have won. Cleared only once a later write is confirmed. */
  pending: Schema.Array(Claim),
  /**
   * The last published save of the current copy, and later ones whose publication is unconfirmed.
   * A record that names another save means these files are older, as after restoring this
   * machine's disk.
   */
  saved: Schema.Array(Schema.String),
  /** Directories with work that no save contains. */
  kept: Schema.Array(Schema.String),
  /** The workspace whose deletion began here. The name can belong to a newer one before it ends. */
  deleting: Schema.NullOr(Schema.String),
});
type Lease = typeof Lease.Type;

const decodeLease = Schema.decodeEffect(Schema.fromJsonString(Lease));
const encodeLease = Schema.encodeEffect(Schema.fromJsonString(Lease));

export class WorkspaceRefusedError extends Schema.TaggedError<WorkspaceRefusedError>()(
  "WorkspaceRefusedError",
  {
    reason: Schema.Literals([
      "missing",
      "exists",
      "owned-elsewhere",
      "no-save",
      "claimed-first",
      "busy",
      "unreadable",
      "changed",
      "local-state",
    ]),
    detail: Schema.String,
  },
) {
  override get message(): string {
    return this.detail;
  }
}

export type WorkspaceHostError =
  | WorkspaceRefusedError
  | WorkspaceRecords.StorageUnavailableError
  | WorkspaceContainers.ContainerError
  | WorkspaceSaves.SaveError
  | WorkspaceContents.WorkspaceContentsError;

export interface StartInput {
  readonly name: string;
  /** Only `create` may write a workspace's first record. */
  readonly create?: { readonly image: string } | undefined;
  /** Switches to this image, which is how T3 Code inside is updated. */
  readonly image?: string | undefined;
  /** The owner's explicit decision after losing the machine that has it. */
  readonly continueFromLastSave?: boolean | undefined;
}

export interface RemovalInput {
  readonly name: string;
  /** Also when the machine that has it is lost, or its threads are unreadable. */
  readonly force: boolean;
}

export interface Removal {
  readonly workspace: string;
  /**
   * `files`: this machine's old files of a workspace that is deleted already. `rest`: what an
   * interrupted deletion left. `everything`: a workspace that still exists.
   */
  readonly scope: "files" | "rest" | "everything";
  readonly record: WorkspaceRecords.WorkspaceRecord;
  /** Directories here with work that no save contains. */
  readonly kept: ReadonlyArray<string>;
}

export interface StartResult {
  /** The machine that still held the workspace, after an explicit takeover. */
  readonly continuedFrom: string | null;
}

export type SupervisedState =
  | "not-here"
  | "running"
  | "started"
  /** Work goes on, but nothing new starts until ownership can be checked. */
  | "offline"
  /** As offline, because the bucket no longer accepts this machine's credentials. */
  | "storage-refused"
  | "record-missing"
  | "released"
  | "fenced";

export interface WorkspaceStatus {
  readonly name: string;
  readonly phase: Lease["phase"];
  readonly kept: ReadonlyArray<string>;
  readonly container: WorkspaceContainers.ContainerStatus | "unknown";
  /** Null when the bucket has none, undefined when the bucket did not answer. */
  readonly record: Omit<WorkspaceRecords.WorkspaceRecord, "claim"> | null | undefined;
  readonly owned: boolean;
}

/** Above this, copying the files would freeze the workspace longer than uploading what changed. */
const MAX_COPIED_BYTES = 1024 ** 3;

export class WorkspaceHost extends Context.Service<
  WorkspaceHost,
  {
    readonly start: (input: StartInput) => Effect.Effect<StartResult, WorkspaceHostError>;
    readonly release: (name: string) => Effect.Effect<void, WorkspaceHostError>;
    /** Saves without stopping. A running turn is saved as if the machine had lost power. */
    readonly save: (name: string) => Effect.Effect<string, WorkspaceHostError>;
    /** What `remove` would delete, or why it would refuse. Changes nothing. */
    readonly planRemoval: (input: RemovalInput) => Effect.Effect<Removal, WorkspaceHostError>;
    /** Carries out `planned`, or refuses if it would now do more. Repeat it after an interruption. */
    readonly remove: (
      input: RemovalInput & { readonly planned: Removal },
    ) => Effect.Effect<void, WorkspaceHostError>;
    /** One supervision step. Safe to repeat after any interruption. */
    readonly supervise: (name: string) => Effect.Effect<SupervisedState, WorkspaceHostError>;
    readonly runs: (
      name: string,
    ) => Effect.Effect<WorkspaceContents.WorkspaceRuns, WorkspaceHostError>;
    readonly status: (name: string) => Effect.Effect<WorkspaceStatus, WorkspaceHostError>;
    readonly exec: (
      name: string,
      args: ReadonlyArray<string>,
    ) => Effect.Effect<string, WorkspaceHostError>;
    /** Workspaces with anything on this machine. */
    readonly local: Effect.Effect<ReadonlyArray<string>>;
  }
>()("t3/workspaceHost/WorkspaceHost") {}

const make = Effect.fn("WorkspaceHost.make")(function* (options: {
  readonly directory: string;
  readonly machine: string;
}) {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const random = yield* SecureRandom.SecureRandom;
  const records = yield* WorkspaceRecords.WorkspaceRecords;
  const containers = yield* WorkspaceContainers.WorkspaceContainers;
  const saves = yield* WorkspaceSaves.WorkspaceSaves;
  const contents = yield* WorkspaceContents.WorkspaceContents;

  const root = (name: string) => path.join(options.directory, name);
  const stateDir = (name: string, state: string) => path.join(root(name), "states", state);
  const uuid = Effect.orDie(random.uuidV4());
  const refuse = (reason: WorkspaceRefusedError["reason"], detail: string) =>
    new WorkspaceRefusedError({ reason, detail });
  const localFailure = (cause: { readonly message: string }) =>
    refuse("local-state", `Could not use this machine's workspace files. ${cause.message}`);
  const local = <A, E extends { readonly message: string }, R>(effect: Effect.Effect<A, E, R>) =>
    Effect.mapError(effect, localFailure);

  const readLease = Effect.fn("WorkspaceHost.readLease")(function* (name: string) {
    const file = path.join(root(name), "lease.json");
    if (!(yield* local(fs.exists(file)))) return undefined;
    return yield* local(Effect.flatMap(fs.readFileString(file), decodeLease));
  });
  const syncPath = (target: string) =>
    Effect.scoped(Effect.flatMap(fs.open(target), (file) => file.sync));
  const keep = Effect.fn("WorkspaceHost.keep")(function* (name: string, lease: Lease) {
    const file = path.join(root(name), "lease.json");
    yield* local(
      Effect.gen(function* () {
        const temporary = `${file}.next`;
        yield* fs.writeFileString(temporary, yield* encodeLease(lease), { mode: 0o600 });
        yield* syncPath(temporary);
        yield* fs.rename(temporary, file);
        // A power loss must not bring back the lease this one replaced.
        yield* syncPath(root(name));
      }),
    );
    return lease;
  });

  /** One operation at a time per workspace on this machine, across processes. */
  const exclusively = <A, E, R>(name: string, effect: Effect.Effect<A, E, R>) =>
    Effect.acquireUseRelease(
      local(
        Effect.andThen(
          fs.makeDirectory(path.join(root(name), "states"), { recursive: true, mode: 0o700 }),
          Effect.tryPromise({
            try: () => acquireServiceSelectionLock(path.join(root(name), "workspace")),
            catch: (cause) => localFailure(cause instanceof Error ? cause : { message: "" }),
          }),
        ),
      ),
      () => effect,
      // A lock file that cannot be removed names this process, so it dies with it.
      (release) =>
        Effect.sync(() => {
          try {
            release();
          } catch {}
        }),
    );

  const owns = (
    stored: WorkspaceRecords.StoredRecord | undefined,
    lease: Lease | undefined,
  ): boolean =>
    stored !== undefined &&
    lease?.current?.claim === stored.record.claim &&
    [lease.current.from, ...lease.saved].includes(stored.record.snapshot);

  /** Adopts a claim that won although its reply never arrived. */
  const settled = (lease: Lease, stored: WorkspaceRecords.StoredRecord | undefined): Lease => {
    const won = lease.pending.find(({ claim }) => claim === stored?.record.claim);
    return won === undefined ? lease : adopt(lease, won);
  };
  const settle = Effect.fn("WorkspaceHost.settle")(function* (
    name: string,
    lease: Lease,
    stored: WorkspaceRecords.StoredRecord | undefined,
  ) {
    const next = settled(lease, stored);
    return next === lease ? lease : yield* keep(name, next);
  });
  const freshLease = Effect.map(uuid, (id): Lease => ({
    id,
    phase: "idle",
    current: null,
    pending: [],
    saved: [],
    kept: [],
    deleting: null,
  }));
  const adopt = (lease: Lease, won: typeof Claim.Type): Lease => ({
    ...lease,
    phase: "running",
    current: won,
    pending: [],
    saved: [],
    deleting: null,
    // A copy that was not released may hold work the new one does not.
    kept:
      lease.current === null || lease.current.state === won.state || lease.phase === "released"
        ? lease.kept
        : [...new Set([...lease.kept, lease.current.state])],
  });

  const launch = (name: string, lease: Lease, record: WorkspaceRecords.WorkspaceRecord) =>
    containers.launch({
      id: lease.id,
      name,
      image: record.image,
      directory: stateDir(name, lease.current!.state),
    });

  /** Takes a new claim on `state`. Every launch goes through here. */
  const claim = Effect.fn("WorkspaceHost.claim")(function* (
    name: string,
    lease: Lease,
    state: string,
    stored: WorkspaceRecords.StoredRecord | undefined,
    base: Pick<WorkspaceRecords.WorkspaceRecord, "workspace" | "image" | "snapshot" | "savedAt">,
  ) {
    // A claim on an image that cannot run would take the workspace from a machine that can.
    yield* containers.prepare(base.image);
    const { workspace } = base;
    const mine = { claim: yield* uuid, workspace, state, from: base.snapshot };
    const waiting = yield* keep(name, { ...lease, pending: [...lease.pending, mine] });
    const record: WorkspaceRecords.WorkspaceRecord = {
      version: 1,
      workspace,
      epoch:
        (stored === undefined || stored.record.state === "deleted" ? 0 : stored.record.epoch) + 1,
      claim: mine.claim,
      machine: options.machine,
      state: "active",
      image: base.image,
      snapshot: base.snapshot,
      savedAt: base.savedAt,
    };
    if (!(yield* records.write(name, record, stored?.etag ?? null)))
      return yield* refuse("claimed-first", `Another machine claimed ${name} first.`);
    const next = yield* keep(name, adopt(waiting, mine));
    yield* launch(name, next, record);
    return record;
  });

  const removeUnused = Effect.fn("WorkspaceHost.removeUnused")(function* (
    name: string,
    lease: Lease,
  ) {
    const used = new Set([
      ...lease.kept,
      ...(lease.current === null ? [] : [lease.current.state]),
      ...lease.pending.map(({ state }) => state),
    ]);
    const states = path.join(root(name), "states");
    for (const entry of yield* fs.readDirectory(states))
      if (!used.has(entry)) {
        yield* discard(path.join(states, entry));
      }
  });
  const discard = Effect.fn("WorkspaceHost.discard")(function* (directory: string) {
    // Tools such as Go leave read-only directories that cannot be removed as they are.
    yield* Effect.ignore(makeWritable(directory));
    yield* fs.remove(directory, { recursive: true, force: true });
  });
  const makeWritable: (directory: string) => Effect.Effect<void, PlatformError.PlatformError> =
    Effect.fn("WorkspaceHost.makeWritable")(function* (directory) {
      yield* fs.chmod(directory, 0o700);
      for (const entry of yield* fs.readDirectory(directory)) {
        const child = path.join(directory, entry);
        const link = yield* Effect.option(fs.readLink(child));
        if (link._tag === "None" && (yield* fs.stat(child)).type === "Directory")
          yield* makeWritable(child);
      }
    });

  const stopIdle = Effect.fn("WorkspaceHost.stopIdle")(function* (name: string, lease: Lease) {
    const directory = stateDir(name, lease.current!.state);
    const before = yield* contents.runs(directory);
    if (before.busy > 0)
      return yield* refuse(
        "busy",
        `A turn in ${name} is running or waiting for you. Finish or stop it first.`,
      );
    yield* containers.stop(lease.id);
    const after = yield* contents.runs(directory);
    if (after.busy > 0 || after.total !== before.total)
      return yield* refuse(
        "busy",
        `A message reached ${name} while it was stopping, so it stays here.`,
      );
  });

  const start: WorkspaceHost["Service"]["start"] = Effect.fn("WorkspaceHost.start")(
    function* (input) {
      const { name } = input;
      return yield* exclusively(
        name,
        Effect.gen(function* () {
          const stored = yield* records.read(name);
          let lease = (yield* readLease(name)) ?? (yield* freshLease);
          lease = yield* settle(name, lease, stored);
          const owned = owns(stored, lease);
          if (stored?.record.state === "deleting")
            return yield* refuse(
              "missing",
              `The deletion of ${name} was interrupted. Finish it with \`t3 workspace delete ${name}\`.`,
            );
          if (stored === undefined || stored.record.state === "deleted") {
            if (input.create === undefined)
              return yield* refuse(
                "missing",
                stored === undefined
                  ? `There is no workspace named ${name} in this bucket. Create it with \`t3 workspace create ${name}\`.`
                  : `${name} was deleted. To use the name again, run \`t3 workspace create ${name}\`.`,
              );
            // The deleted workspace may still run here. Its container must not pass for the new one.
            yield* containers.stop(lease.id);
            const state = yield* uuid;
            yield* local(fs.makeDirectory(stateDir(name, state), { mode: 0o700 }));
            yield* claim(name, lease, state, stored, {
              workspace: yield* uuid,
              image: input.create.image,
              snapshot: null,
              savedAt: null,
            });
            return { continuedFrom: null };
          }
          if (input.create !== undefined && !(owned && stored.record.epoch === 1))
            return yield* refuse("exists", `A workspace named ${name} already exists.`);

          const record = { ...stored.record, image: input.image ?? stored.record.image };
          // Repeating a takeover that worked must not roll back the work since.
          if (record.state === "active" && owned) {
            const container = yield* containers.status(lease.id);
            if (container === "paused") yield* containers.unpause(lease.id);
            if (container === "paused" || container === "running") {
              if (record.image === stored.record.image) return { continuedFrom: null };
              yield* containers.prepare(record.image);
              yield* stopIdle(name, lease);
            }
            yield* claim(name, lease, lease.current!.state, stored, record);
            return { continuedFrom: null };
          }
          if (record.state === "active" && input.continueFromLastSave !== true)
            return yield* refuse(
              "owned-elsewhere",
              record.machine === options.machine
                ? `This machine's files of ${name} are not its latest, as after restoring a disk. If no other machine runs it, continue from the last save (${record.savedAt ?? "none"}) with --continue-from-last-save.`
                : `${name} belongs to ${record.machine}. Release it there first. If that machine is lost, continue from the last save (${record.savedAt ?? "none"}) with --continue-from-last-save.`,
            );
          if (record.snapshot === null)
            return yield* refuse(
              "no-save",
              `${name} has never been saved, so it cannot continue here.`,
            );

          yield* containers.prepare(record.image);
          // Something of ours may still run here after a takeover.
          yield* containers.stop(lease.id);
          const reusable =
            owned && lease.phase === "released" && lease.current !== null
              ? yield* local(fs.exists(stateDir(name, lease.current.state)))
              : false;
          let state = lease.current?.state ?? "";
          if (!reusable) {
            yield* local(removeUnused(name, lease));
            state = yield* uuid;
            const target = stateDir(name, state);
            yield* saves.restore(record.snapshot, target);
            yield* contents.check(target);
            if (record.state === "active") {
              yield* contents.forgetConnectLink(target);
              yield* contents.separateHistory(target, record.epoch + 1);
            }
            yield* contents.sync(target);
          }
          yield* claim(name, lease, state, stored, record);
          return { continuedFrom: record.state === "active" ? record.machine : null };
        }),
      ).pipe(
        // An image change stops it first. Put it back in service.
        Effect.tapError(() => Effect.ignore(supervise(name))),
      );
    },
  );

  const supervise: WorkspaceHost["Service"]["supervise"] = Effect.fn("WorkspaceHost.supervise")(
    function* (name) {
      return yield* exclusively(
        name,
        Effect.gen(function* () {
          let lease = yield* readLease(name);
          if (lease === undefined) return "not-here" as const;
          if (lease.phase !== "running" && lease.pending.length === 0) {
            // A start whose own process was killed can still finish later.
            yield* containers.stop(lease.id);
            return lease.phase === "fenced" ? ("fenced" as const) : ("not-here" as const);
          }
          // An interrupted save leaves it frozen. It is our own container, whoever owns the record.
          if ((yield* containers.status(lease.id)) === "paused")
            yield* containers.unpause(lease.id);

          const answer = yield* Effect.result(records.read(name));
          if (answer._tag === "Failure")
            return answer.failure.rejected ? ("storage-refused" as const) : ("offline" as const);
          const stored = answer.success;
          // A deleted record proves nothing about ownership.
          if (stored === undefined)
            return lease.phase === "running" ? ("record-missing" as const) : ("not-here" as const);
          lease = yield* settle(name, lease, stored);
          if (lease.phase !== "running") return "not-here" as const;
          if (!owns(stored, lease)) {
            yield* containers.stop(lease.id);
            // It may hold work the other copy does not.
            const kept = [...new Set([...lease.kept, lease.current!.state])];
            yield* keep(name, { ...lease, phase: "fenced", kept });
            return "fenced" as const;
          }
          if (stored.record.state === "saved") {
            yield* containers.stop(lease.id);
            yield* keep(name, { ...lease, phase: "released" });
            return "released" as const;
          }
          if ((yield* containers.status(lease.id)) === "running") return "running" as const;
          yield* claim(name, lease, lease.current!.state, stored, stored.record);
          return "started" as const;
        }),
      );
    },
  );

  const exists = (
    stored: WorkspaceRecords.StoredRecord | undefined,
  ): stored is WorkspaceRecords.StoredRecord =>
    stored !== undefined && stored.record.state !== "deleting" && stored.record.state !== "deleted";

  const owned = Effect.fn("WorkspaceHost.owned")(function* (name: string) {
    const stored = yield* records.read(name);
    const found = yield* readLease(name);
    const lease = found === undefined ? undefined : yield* settle(name, found, stored);
    if (stored === undefined || lease === undefined || !owns(stored, lease))
      return yield* refuse(
        !exists(stored) ? "missing" : "owned-elsewhere",
        !exists(stored)
          ? `There is no workspace named ${name} in this bucket.`
          : `${name} does not belong to this machine. It is on ${stored.record.machine}.`,
      );
    return { stored, lease };
  });

  const publish = Effect.fn("WorkspaceHost.publish")(function* (
    name: string,
    state: "active" | "saved",
    snapshot: string,
    /** The claim whose files were saved. */
    from: string,
  ) {
    const savedAt = DateTime.formatIso(yield* DateTime.now);
    const { stored, lease } = yield* owned(name);
    const changed = refuse("claimed-first", `${name} changed hands before this save finished.`);
    if (stored.record.claim !== from || stored.record.state !== "active") return yield* changed;
    const noted = yield* keep(name, { ...lease, saved: [...new Set([...lease.saved, snapshot])] });
    if (!(yield* records.write(name, { ...stored.record, state, snapshot, savedAt }, stored.etag)))
      return yield* changed;
    return yield* keep(name, { ...noted, saved: [snapshot] });
  });

  /** Holds the container still while `use` reads its files. */
  const frozen = Effect.fn("WorkspaceHost.frozen")(function* <A, E>(
    lease: Lease,
    use: Effect.Effect<A, E>,
  ) {
    if ((yield* containers.status(lease.id)) !== "running") return yield* use;
    return yield* Effect.acquireUseRelease(
      containers.pause(lease.id),
      () => use,
      // If this fails, the next supervision step unfreezes it.
      () => Effect.ignore(containers.unpause(lease.id)),
    );
  });

  const saveable = Effect.fn("WorkspaceHost.saveable")(function* (name: string) {
    const { stored, lease } = yield* owned(name);
    if (stored.record.state !== "active")
      return yield* refuse("claimed-first", `${name} is already saved and released.`);
    return { record: stored.record, lease, directory: stateDir(name, lease.current!.state) };
  });

  const saveCopy = Effect.fn("WorkspaceHost.saveCopy")(function* (name: string) {
    const stage = path.join(root(name), "stage");
    const record = yield* exclusively(
      name,
      Effect.gen(function* () {
        const { record, lease, directory } = yield* saveable(name);
        yield* local(discard(stage));
        yield* frozen(lease, contents.copy(directory, stage));
        return record;
      }),
    );
    // Not under the lock: a slow upload must not delay the ownership check.
    const snapshot = yield* saves.backup({
      name,
      workspace: record.workspace,
      directory: stage,
      parent: record.snapshot,
      source: "still",
    });
    yield* exclusively(name, publish(name, "active", snapshot, record.claim));
    return snapshot;
  });

  /** Uploads twice: while work goes on, then what changed meanwhile with the workspace frozen. */
  const saveInPlace = Effect.fn("WorkspaceHost.saveInPlace")(function* (name: string) {
    const before = yield* saveable(name);
    const live = yield* saves.backup({
      name,
      workspace: before.record.workspace,
      directory: before.directory,
      parent: before.record.snapshot,
      source: "live",
    });
    return yield* exclusively(
      name,
      Effect.gen(function* () {
        const { record, lease, directory } = yield* saveable(name);
        if (record.claim !== before.record.claim)
          return yield* refuse("claimed-first", `${name} changed hands before this save finished.`);
        // Not the live save as parent: a file caught halfway could look unchanged. Its uploaded
        // data is still found. The first save has no other parent.
        const snapshot = yield* frozen(
          lease,
          saves.backup({
            name,
            workspace: record.workspace,
            directory,
            parent: record.snapshot ?? live,
            source: "frozen",
          }),
        );
        yield* publish(name, "active", snapshot, record.claim);
        return snapshot;
      }),
    );
  });

  const save = Effect.fn("WorkspaceHost.save")(function* (name: string) {
    const bytes = yield* contents.bytes((yield* saveable(name)).directory);
    return yield* bytes > MAX_COPIED_BYTES ? saveInPlace(name) : saveCopy(name);
  });

  const release = Effect.fn("WorkspaceHost.release")(function* (name: string) {
    const releasing = Effect.gen(function* () {
      const { stored, lease } = yield* owned(name);
      if (stored.record.state === "saved") {
        yield* containers.stop(lease.id);
        yield* keep(name, { ...lease, phase: "released" });
        return;
      }
      const directory = stateDir(name, lease.current!.state);
      yield* stopIdle(name, lease);
      const snapshot = yield* saves.backup({
        name,
        workspace: stored.record.workspace,
        directory,
        parent: stored.record.snapshot,
        source: "still",
      });
      const noted = yield* publish(name, "saved", snapshot, stored.record.claim);
      yield* keep(name, { ...noted, phase: "released" });
    });
    yield* exclusively(name, releasing).pipe(
      // Puts it back in service, or finishes the release if the last write did win.
      Effect.tapError(() => Effect.ignore(supervise(name))),
    );
  });

  /** Decides what a deletion covers. Shared, so what the user confirmed is what happens. */
  const removal = Effect.fn("WorkspaceHost.removal")(function* (
    { name, force }: RemovalInput,
    stored: WorkspaceRecords.StoredRecord | undefined,
    lease: Lease | undefined,
  ) {
    if (stored === undefined)
      return yield* refuse("missing", `There is no workspace named ${name} in this bucket.`);
    const { record } = stored;
    const here =
      lease?.current?.workspace ??
      lease?.deleting ??
      lease?.pending.at(-1)?.workspace ??
      record.workspace;
    // A copy the supervisor has not stopped yet can hold work that no save contains.
    const running =
      lease?.phase === "running" && lease.current !== null && !owns(stored, lease)
        ? [lease.current.state]
        : [];
    const covers = (scope: Removal["scope"]): Removal => ({
      workspace: here,
      scope,
      record,
      kept: [...new Set([...(lease?.kept ?? []), ...running])].map((state) =>
        stateDir(name, state),
      ),
    });
    // The name can belong to a newer workspace, which these old files say nothing about.
    if (here !== record.workspace) return covers("files");
    if (record.state === "deleted")
      return lease === undefined
        ? yield* refuse("missing", `${name} is already deleted.`)
        : covers("files");
    if (record.state === "deleting") return covers("rest");
    if (record.state === "active" && !owns(stored, lease) && !force)
      return yield* refuse(
        "owned-elsewhere",
        record.machine === options.machine
          ? `This machine's files of ${name} are not its latest. If no other machine runs it, delete it with --force.`
          : `${name} belongs to ${record.machine}. Delete it there. If that machine is lost, use --force here.`,
      );
    return covers("everything");
  });

  const planRemoval: WorkspaceHost["Service"]["planRemoval"] = Effect.fn(
    "WorkspaceHost.planRemoval",
  )(function* (input) {
    const stored = yield* records.read(input.name);
    const lease = yield* readLease(input.name);
    return yield* removal(input, stored, lease && settled(lease, stored));
  });

  const remove: WorkspaceHost["Service"]["remove"] = Effect.fn("WorkspaceHost.remove")(
    function* (input) {
      const { name } = input;
      const { scope, workspace } = yield* exclusively(name, stopAndMark(input)).pipe(
        Effect.tapError(() => Effect.ignore(supervise(name))),
      );
      if (scope !== "files") {
        // Not under the lock: other workspaces' saves can hold this up.
        yield* saves.remove(workspace);
        const stored = yield* records.read(name);
        if (stored?.record.workspace === workspace && stored.record.state === "deleting")
          yield* records.write(name, { ...stored.record, state: "deleted" }, stored.etag);
      }
      // The lease goes last, so an interrupted deletion still shows up in the list.
      yield* exclusively(
        name,
        Effect.gen(function* () {
          // The name can be in use again here.
          const lease = yield* readLease(name);
          if (lease?.deleting !== workspace || lease.pending.length > 0) return;
          for (const entry of ["states", "problem.json", "lease.json"])
            yield* local(discard(path.join(root(name), entry)));
        }),
      );
    },
  );

  const stopAndMark = Effect.fn("WorkspaceHost.stopAndMark")(function* (
    input: RemovalInput & { readonly planned: Removal },
  ) {
    const { name, force, planned } = input;
    const stored = yield* records.read(name);
    const found = yield* readLease(name);
    const lease = found === undefined ? yield* freshLease : yield* settle(name, found, stored);
    const plan = yield* removal(input, stored, found && lease);
    // Saves keep the claim. A start, a takeover, a deletion or a new workspace changes it.
    if (
      plan.workspace !== planned.workspace ||
      plan.scope !== planned.scope ||
      plan.record.claim !== planned.record.claim
    )
      return yield* refuse(
        "changed",
        `${name} changed since you confirmed, so nothing was deleted. Run the command again.`,
      );
    if (plan.scope === "everything" && stored?.record.state === "active" && owns(stored, lease)) {
      const threads = yield* Effect.result(contents.runs(stateDir(name, lease.current!.state)));
      const alive = ["running", "paused"].includes(yield* containers.status(lease.id));
      // A turn that a dead container left behind never ends by itself.
      if (threads._tag === "Success" && (alive || !force)) yield* stopIdle(name, lease);
      else if (!force)
        return yield* refuse(
          "unreadable",
          `The threads of ${name} are unreadable, so a running turn would not be noticed. Delete it anyway with --force.`,
        );
    }
    yield* containers.stop(lease.id);
    // Before the bucket learns about it, so an interruption always shows up in the list here.
    yield* keep(name, { ...lease, deleting: plan.workspace });
    // From here no machine can start it, and a repeated command finishes the rest.
    if (plan.scope === "everything" && stored !== undefined) {
      const deleting = {
        ...stored.record,
        claim: yield* uuid,
        state: "deleting" as const,
        snapshot: null,
        savedAt: null,
      };
      if (!(yield* records.write(name, deleting, stored.etag)))
        return yield* refuse("claimed-first", `${name} changed hands, so it was not deleted.`);
    }
    yield* keep(name, {
      id: lease.id,
      phase: "released",
      current: null,
      pending: [],
      saved: [],
      kept: [],
      deleting: plan.workspace,
    });
    for (const entry of ["states", "stage"]) yield* local(discard(path.join(root(name), entry)));
    return plan;
  });

  const requireLocal = Effect.fn("WorkspaceHost.requireLocal")(function* (name: string) {
    const lease = yield* readLease(name);
    if (lease?.current == null) return yield* refuse("missing", `${name} is not on this machine.`);
    return { ...lease, current: lease.current };
  });
  const runs = Effect.fn("WorkspaceHost.runs")(function* (name: string) {
    const lease = yield* requireLocal(name);
    return yield* contents.runs(stateDir(name, lease.current.state));
  });
  const exec = Effect.fn("WorkspaceHost.exec")(function* (
    name: string,
    args: ReadonlyArray<string>,
  ) {
    return yield* containers.exec((yield* requireLocal(name)).id, args);
  });

  const status = Effect.fn("WorkspaceHost.status")(function* (name: string) {
    const found = yield* readLease(name);
    const answer = yield* Effect.result(records.read(name));
    const stored = answer._tag === "Success" ? answer.success : undefined;
    const lease = found === undefined ? undefined : settled(found, stored);
    const container =
      lease === undefined
        ? ("absent" as const)
        : yield* Effect.orElseSucceed(containers.status(lease.id), () => "unknown" as const);
    const { claim: _claim, ...record } = stored?.record ?? { claim: "" };
    return {
      name,
      phase: lease?.phase ?? "idle",
      kept: (lease?.kept ?? []).map((state) => stateDir(name, state)),
      container,
      record:
        answer._tag === "Failure"
          ? undefined
          : stored === undefined
            ? null
            : (record as WorkspaceStatus["record"]),
      owned: owns(stored, lease),
    };
  });

  const localNames = Effect.gen(function* () {
    const names: string[] = [];
    for (const entry of yield* fs.readDirectory(options.directory))
      if (yield* fs.exists(path.join(options.directory, entry, "lease.json"))) names.push(entry);
    return names;
  }).pipe(Effect.orElseSucceed(() => []));

  return WorkspaceHost.of({
    start,
    release,
    save,
    planRemoval,
    remove,
    supervise,
    runs,
    status,
    exec,
    local: localNames,
  });
});

export const layer = (options: { readonly directory: string; readonly machine: string }) =>
  Layer.effect(WorkspaceHost, make(options));
