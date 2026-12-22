import { EventId, ThreadId, TurnItemId, type OrchestrationV2DomainEvent } from "@t3tools/contracts";
import * as NodeCrypto from "@effect/platform-node/NodeCrypto";
import * as NodeServices from "@effect/platform-node/NodeServices";
import { assert, it } from "@effect/vitest";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as Exit from "effect/Exit";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";

import { planShellResume } from "../orchestration-v2/ShellStream.ts";
import * as OrchestrationEventStore from "../persistence/OrchestrationEventStore.ts";
import * as SqlitePersistence from "../persistence/Sqlite.ts";
import * as ProcessRunner from "../processRunner.ts";
import * as WorkspaceContainers from "./WorkspaceContainers.ts";
import * as WorkspaceContents from "./WorkspaceContents.ts";
import * as WorkspaceHost from "./WorkspaceHost.ts";
import { isSaveDue } from "./WorkspaceMachine.ts";
import * as WorkspaceRecords from "./WorkspaceRecords.ts";
import * as WorkspaceSaves from "./WorkspaceSaves.ts";

const NAME = "demo";

/** One bucket and any number of machines. A machine is recreated after a crash, keeping its disk. */
const makeWorld = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const directory = yield* fs.makeTempDirectoryScoped();
  const objects = new Map<string, WorkspaceRecords.StoredRecord>();
  const snapshots = new Map<string, { workspace: string; work: string }>();
  const containers = new Map<string, { directory: string; status: "running" | "paused" }>();
  let versions = 0;
  let backups = 0;
  let messageDuringStop = false;
  let size = 1;
  // Writes that left this machine without an answer and may still arrive.
  let holdWrites = false;
  const held: Array<() => boolean> = [];
  let busy = 0;
  const missingImages = new Set<string>();
  const offline = new Set<string>();
  const engineDown = new Set<string>();
  // Kills the process at one external step, before it happens or right after it took effect.
  let crash: { at: number; when: "before" | "after" } | undefined;
  let steps = 0;

  const external = <A, E>(effect: Effect.Effect<A, E>): Effect.Effect<A, E> =>
    Effect.suspend(() => {
      const here = steps;
      steps += 1;
      // A killed process cannot clean up either.
      if (crash !== undefined && here > crash.at) return Effect.interrupt;
      if (crash?.at !== here) return effect;
      const { when } = crash;
      return when === "before" ? Effect.interrupt : Effect.andThen(effect, Effect.interrupt);
    });

  const file = (state: string) => path.join(state, "work.txt");
  const readWork = (state: string) =>
    Effect.orElseSucceed(fs.readFileString(file(state)), () => "");

  const machine = (label: string) => {
    const unreachable = new WorkspaceRecords.StorageUnavailableError({
      detail: "offline",
      rejected: false,
    });
    const reach = <A>(
      effect: Effect.Effect<A, WorkspaceRecords.StorageUnavailableError>,
    ): Effect.Effect<A, WorkspaceRecords.StorageUnavailableError> =>
      external(Effect.suspend(() => (offline.has(label) ? Effect.fail(unreachable) : effect)));
    const engine = <A>(effect: Effect.Effect<A>) =>
      external(
        Effect.suspend(() =>
          engineDown.has(label)
            ? Effect.fail(
                new WorkspaceContainers.ContainerError({ operation: "answer", detail: "down" }),
              )
            : effect,
        ),
      );
    const ports = Layer.mergeAll(
      Layer.succeed(WorkspaceRecords.WorkspaceRecords, {
        read: (name) => reach(Effect.sync(() => objects.get(name))),
        write: (name, record, etag) =>
          reach(
            Effect.suspend(() => {
              const put = () => {
                if ((objects.get(name)?.etag ?? null) !== etag) return false;
                versions += 1;
                objects.set(name, { record, etag: `v${versions}` });
                return true;
              };
              if (!holdWrites) return Effect.succeed(put());
              held.push(put);
              return Effect.fail(unreachable);
            }),
          ),
        verify: Effect.void,
      }),
      Layer.succeed(WorkspaceContainers.WorkspaceContainers, {
        status: (id) => engine(Effect.sync(() => containers.get(id)?.status ?? "absent")),
        prepare: (image) =>
          external(
            missingImages.has(image)
              ? Effect.fail(
                  new WorkspaceContainers.ContainerError({
                    operation: `get the image ${image}`,
                    detail: "not found",
                  }),
                )
              : Effect.void,
          ),
        launch: (spec) =>
          engine(
            Effect.sync(() => {
              containers.set(spec.id, { directory: spec.directory, status: "running" });
            }),
          ),
        pause: (id) =>
          engine(
            Effect.sync(() => {
              containers.get(id)!.status = "paused";
            }),
          ),
        unpause: (id) =>
          engine(
            Effect.sync(() => {
              containers.get(id)!.status = "running";
            }),
          ),
        stop: (id) => engine(Effect.sync(() => void containers.delete(id))),
        exec: () => Effect.succeed(""),
        extract: () => Effect.void,
      }),
      Layer.succeed(WorkspaceSaves.WorkspaceSaves, {
        backup: (input) =>
          external(
            Effect.map(readWork(input.directory), (work) => {
              backups += 1;
              const id = `save${backups}`;
              snapshots.set(id, { workspace: input.workspace, work });
              return id;
            }),
          ),
        restore: (snapshot, target) =>
          external(
            Effect.orDie(
              Effect.andThen(
                fs.makeDirectory(target),
                fs.writeFileString(file(target), snapshots.get(snapshot)!.work),
              ),
            ),
          ),
        remove: (workspace) =>
          external(
            Effect.sync(() => {
              for (const [id, save] of snapshots)
                if (save.workspace === workspace) snapshots.delete(id);
            }),
          ),
        prepare: Effect.void,
      }),
      Layer.succeed(WorkspaceContents.WorkspaceContents, {
        // Every line of work is one finished turn.
        runs: (state) =>
          Effect.gen(function* () {
            const stopped = ![...containers.values()].some((c) => c.directory === state);
            if (stopped && messageDuringStop) {
              messageDuringStop = false;
              yield* Effect.orDie(fs.writeFileString(file(state), "late\n", { flag: "a" }));
            }
            return { busy, total: (yield* readWork(state)).split("\n").length };
          }),
        check: () => Effect.void,
        bytes: () => Effect.sync(() => size),
        copy: (source, target) =>
          external(Effect.orDie(fs.copy(source, target, { overwrite: true }))),
        forgetConnectLink: (state) =>
          Effect.orDie(fs.writeFileString(path.join(state, "unlinked"), "")),
        separateHistory: (state, epoch) =>
          Effect.orDie(fs.writeFileString(path.join(state, "separated"), String(epoch))),
        sync: () => Effect.void,
      }),
    );
    // Built for every call: nothing but the disk survives a crash.
    const use = <A, E>(
      run: (host: WorkspaceHost.WorkspaceHost["Service"]) => Effect.Effect<A, E>,
    ) =>
      WorkspaceHost.WorkspaceHost.pipe(
        Effect.flatMap(run),
        Effect.provide(
          WorkspaceHost.layer({ directory: path.join(directory, label), machine: label }).pipe(
            Layer.provide(ports),
            // A crash can also come between two removals on this disk.
            Layer.provide(
              Layer.succeed(FileSystem.FileSystem, {
                ...fs,
                remove: (target, options) => external(fs.remove(target, options)),
              }),
            ),
          ),
        ),
      );
    const running = Effect.sync(() =>
      [...containers.values()].filter((c) =>
        c.directory.startsWith(path.join(directory, label) + path.sep),
      ),
    );
    return {
      start: (input?: Omit<WorkspaceHost.StartInput, "name">) =>
        use((host) => host.start({ name: NAME, ...input })),
      release: use((host) => host.release(NAME)),
      save: use((host) => host.save(NAME)),
      plan: (force = false) => use((host) => host.planRemoval({ name: NAME, force })),
      remove: (force = false) =>
        use((host) =>
          Effect.flatMap(host.planRemoval({ name: NAME, force }), (planned) =>
            host.remove({ name: NAME, force, planned }),
          ),
        ),
      removePlanned: (planned: WorkspaceHost.Removal, force = false) =>
        use((host) => host.remove({ name: NAME, force, planned })),
      supervise: use((host) => host.supervise(NAME)),
      status: use((host) => host.status(NAME)),
      disk: path.join(directory, label),
      running,
      /** What a user on this machine sees, or undefined when nothing runs here. */
      work: Effect.gen(function* () {
        const [container] = yield* running;
        return container === undefined ? undefined : yield* readWork(container.directory);
      }),
      write: (line: string) =>
        Effect.gen(function* () {
          const [container] = yield* running;
          yield* fs.writeFileString(file(container!.directory), `${line}\n`, { flag: "a" });
        }),
    };
  };

  return {
    machine,
    objects,
    offline,
    engineDown,
    snapshots,
    containers,
    grow: (bytes: number) => {
      size = bytes;
    },
    holdWrites: (hold: boolean) => {
      holdWrites = hold;
    },
    held,
    missingImages,
    setBusy: (runs: number) => {
      busy = runs;
    },
    messageDuringStop: () => {
      messageDuringStop = true;
    },
    /** Runs `effect` with a crash at external step `at`. False once the effect has fewer steps. */
    crashing: <A, E, R>(at: number, when: "before" | "after", effect: Effect.Effect<A, E, R>) =>
      Effect.gen(function* () {
        steps = 0;
        crash = { at, when };
        yield* Effect.exit(effect);
        crash = undefined;
        return steps > at;
      }),
  };
});

const provide = Effect.provide(Layer.mergeAll(NodeServices.layer, NodeCrypto.layer));

/** Repeats a scenario in a fresh world, crashing it at each external step in turn. */
const atEveryStep = <E, R>(
  scenario: (at: number, when: "before" | "after") => Effect.Effect<boolean, E, R>,
) =>
  Effect.gen(function* () {
    let crashes = 0;
    for (const when of ["before", "after"] as const)
      for (let at = 0; yield* scenario(at, when); at += 1) crashes += 1;
    assert.isAbove(crashes, 8);
  });

const image = "image:1";

it.effect("an interrupted start on a machine with an older copy never runs that copy", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const world = yield* makeWorld;
        const [a, b] = [world.machine("a"), world.machine("b")];
        yield* b.start({ create: { image } });
        yield* b.write("one");
        yield* b.release;
        yield* a.start();
        yield* a.write("two");
        yield* a.release;

        const crashed = yield* world.crashing(at, when, b.start());
        // The service may come back first, and may run any number of times.
        yield* b.supervise;
        yield* b.supervise;
        const label = `step ${at} ${when}`;
        assert.include([undefined, "one\ntwo\n"], yield* b.work, label);
        yield* b.start();
        assert.strictEqual(yield* b.work, "one\ntwo\n", label);
        yield* b.write("three");
        yield* b.release;
        yield* a.start();
        assert.strictEqual(yield* a.work, "one\ntwo\nthree\n", label);
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("an interrupted release loses nothing and never leaves two copies running", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const world = yield* makeWorld;
        const [a, b] = [world.machine("a"), world.machine("b")];
        yield* a.start({ create: { image } });
        yield* a.write("one");
        const crashed = yield* world.crashing(at, when, a.release);
        const label = `step ${at} ${when}`;

        const elsewhere = yield* Effect.exit(b.start());
        if (Exit.isSuccess(elsewhere)) {
          assert.strictEqual(yield* b.work, "one\n", label);
          assert.lengthOf(yield* a.running, 0, label);
          yield* a.supervise;
          assert.lengthOf(yield* a.running, 0, label);
          return crashed;
        }
        yield* a.supervise;
        const still = yield* a.work;
        if (still !== undefined) assert.strictEqual(still, "one\n", label);
        if (still !== undefined) yield* a.release;
        yield* b.start();
        assert.strictEqual(yield* b.work, "one\n", label);
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect.each([
  ["small", 1],
  ["large", 5 * 1024 ** 3],
] as const)("an interrupted save of a %s workspace never leaves it frozen", ([, bytes]) =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const world = yield* makeWorld;
        world.grow(bytes);
        const a = world.machine("a");
        yield* a.start({ create: { image } });
        yield* a.write("one");
        const crashed = yield* world.crashing(at, when, a.save);
        assert.strictEqual(yield* a.supervise, "running");
        assert.deepStrictEqual(
          (yield* a.running).map(({ status }) => status),
          ["running"],
          `step ${at} ${when}`,
        );
        yield* a.save;
        assert.strictEqual([...world.snapshots.values()].at(-1)?.work, "one\n");
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("continuing after a loss fences the lost machine and keeps its later work", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const world = yield* makeWorld;
        const [a, b] = [world.machine("a"), world.machine("b")];
        yield* a.start({ create: { image } });
        yield* a.write("one");
        yield* a.save;
        yield* a.write("unsaved");
        world.offline.add("a");
        const label = `step ${at} ${when}`;

        const refused = yield* Effect.flip(b.start());
        assert.strictEqual(refused._tag, "WorkspaceRefusedError", label);
        const takeOver = b.start({ continueFromLastSave: true });
        const crashed = yield* world.crashing(at, when, takeOver);
        yield* b.supervise;
        yield* takeOver;
        assert.strictEqual(yield* b.work, "one\n", label);
        const { claim } = world.objects.get(NAME)!.record;
        yield* takeOver;
        assert.strictEqual(world.objects.get(NAME)!.record.claim, claim, label);
        const [taken] = yield* b.running;
        const fs = yield* FileSystem.FileSystem;
        assert.isTrue(yield* fs.exists(`${taken!.directory}/unlinked`), label);
        assert.isTrue(yield* fs.exists(`${taken!.directory}/separated`), label);

        // Cut off, the old copy may go on but not start again.
        assert.strictEqual(yield* a.supervise, "offline", label);
        world.containers.delete(
          [...world.containers].find(([, c]) => c.directory.includes("/a/"))![0],
        );
        assert.strictEqual(yield* a.supervise, "offline", label);
        assert.lengthOf(yield* a.running, 0, label);

        world.offline.delete("a");
        assert.strictEqual(yield* a.supervise, "fenced", label);
        assert.lengthOf((yield* a.status).kept, 1, label);
        assert.isTrue(Exit.isFailure(yield* Effect.exit(a.save)), label);
        assert.isTrue(Exit.isFailure(yield* Effect.exit(a.release)), label);
        yield* b.release;
        yield* a.start();
        assert.strictEqual(yield* a.work, "one\n", label);
        assert.lengthOf((yield* a.status).kept, 1, label);
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("an engine that cannot answer blocks a release instead of passing for a stop", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    world.engineDown.add("a");
    assert.strictEqual((yield* Effect.flip(a.release))._tag, "ContainerError");
    assert.isTrue(Exit.isFailure(yield* Effect.exit(b.start())));
    world.engineDown.delete("a");
    assert.strictEqual(yield* a.supervise, "running");
  }).pipe(Effect.scoped, provide),
);

it.effect("a message that arrives while stopping keeps the workspace here", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    yield* a.write("one");
    world.messageDuringStop();
    const refused = yield* Effect.flip(a.release);
    assert.strictEqual(refused._tag === "WorkspaceRefusedError" && refused.reason, "busy");
    assert.strictEqual(yield* a.work, "one\nlate\n");
    yield* a.release;
  }).pipe(Effect.scoped, provide),
);

it.effect("a deleted ownership record neither stops the owner nor starts an empty workspace", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    yield* a.write("one");
    world.objects.clear();
    assert.strictEqual(yield* a.supervise, "record-missing");
    assert.strictEqual(yield* a.work, "one\n");
    const refused = yield* Effect.flip(b.start());
    assert.strictEqual(refused._tag === "WorkspaceRefusedError" && refused.reason, "missing");
  }).pipe(Effect.scoped, provide),
);

it.effect("an interrupted deletion can be finished, and nothing old returns under the name", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const world = yield* makeWorld;
        const [a, b] = [world.machine("a"), world.machine("b")];
        world.snapshots.set("other", { workspace: "other", work: "" });
        yield* b.start({ create: { image } });
        yield* b.write("one");
        yield* b.release;
        yield* a.start();
        yield* a.save;
        const label = `step ${at} ${when}`;
        assert.isTrue(Exit.isFailure(yield* Effect.exit(b.plan())), label);

        const crashed = yield* world.crashing(at, when, a.remove());
        // Whatever the crash left, it is either still whole or gone for good.
        yield* a.supervise;
        const { state } = world.objects.get(NAME)!.record;
        assert.strictEqual(yield* a.work, state === "active" ? "one\n" : undefined, label);
        if (state === "active") assert.strictEqual(world.snapshots.size, 3, label);
        // An unfinished one stays listed, and the name stays taken.
        if (state === "deleting") {
          assert.isTrue(yield* fs.exists(path.join(a.disk, NAME, "lease.json")), label);
          assert.isTrue(Exit.isFailure(yield* Effect.exit(b.start({ create: { image } }))), label);
        }

        yield* Effect.exit(a.remove());
        assert.deepEqual([...world.snapshots.keys()], ["other"], label);
        assert.strictEqual(world.objects.get(NAME)!.record.state, "deleted", label);
        assert.lengthOf(yield* a.running, 0, label);
        const states = fs.readDirectory(path.join(a.disk, NAME, "states"));
        assert.lengthOf(yield* Effect.orElseSucceed(states, () => []), 0, label);
        for (const start of [a.start(), b.start(), b.start({ continueFromLastSave: true })])
          assert.isTrue(Exit.isFailure(yield* Effect.exit(start)), label);

        yield* a.start({ create: { image } });
        assert.strictEqual(yield* a.work, "", label);
        yield* a.save;
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("deleting old files never touches a newer workspace with the same name", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    yield* a.write("old");
    yield* a.release;
    yield* b.start();
    const planned = yield* b.plan();
    yield* b.remove();
    yield* b.start({ create: { image } });
    yield* b.write("new");
    // Confirmed for the old one, answered only now.
    const late = yield* Effect.flip(b.removePlanned(planned));
    assert.strictEqual(late._tag === "WorkspaceRefusedError" && late.reason, "changed");
    assert.strictEqual(yield* b.work, "new\n");
    yield* b.release;

    assert.strictEqual((yield* a.plan()).scope, "files");
    yield* a.remove();
    yield* a.start();
    assert.strictEqual(yield* a.work, "new\n");
  }).pipe(Effect.scoped, provide),
);

it.effect(
  "a deletion is refused for a running or late turn, and planned before a claim settles",
  () =>
    Effect.gen(function* () {
      const world = yield* makeWorld;
      const a = world.machine("a");
      // Dies right after its claim reached the bucket.
      yield* world.crashing(3, "after", a.start({ create: { image } }));
      assert.isDefined(world.objects.get(NAME));
      assert.strictEqual((yield* a.plan()).scope, "everything");
      yield* a.supervise;
      yield* a.write("one");
      world.setBusy(1);
      assert.isTrue(Exit.isFailure(yield* Effect.exit(a.remove())));
      world.setBusy(0);
      world.messageDuringStop();
      assert.isTrue(Exit.isFailure(yield* Effect.exit(a.remove())));
      assert.strictEqual(yield* a.work, "one\nlate\n");
    }).pipe(Effect.scoped, provide),
);

it.effect("repeating an interrupted deletion never reaches a newer workspace", () =>
  Effect.gen(function* () {
    // Old files of a workspace deleted elsewhere, or the deletion of the workspace itself.
    for (const deleter of ["elsewhere", "here"] as const)
      yield* atEveryStep((at, when) =>
        Effect.scoped(
          Effect.gen(function* () {
            const fs = yield* FileSystem.FileSystem;
            const path = yield* Path.Path;
            const world = yield* makeWorld;
            const [a, b] = [world.machine("a"), world.machine("b")];
            const label = `${deleter} step ${at} ${when}`;
            yield* a.start({ create: { image } });
            yield* a.write("old");
            yield* a.release;
            const replace = Effect.gen(function* () {
              yield* b.start({ create: { image } });
              yield* b.write("new");
              yield* b.release;
            });
            if (deleter === "elsewhere") {
              yield* b.start();
              yield* b.remove();
              yield* replace;
            }
            const crashed = yield* world.crashing(at, when, a.remove());
            // Only while it is unfinished here. Afterwards the name means the new one.
            const unfinished = yield* fs.exists(path.join(a.disk, NAME, "lease.json"));
            if (!unfinished) return crashed;
            if (deleter === "here") {
              if (world.objects.get(NAME)!.record.state !== "deleted") yield* b.remove();
              yield* replace;
            }
            assert.strictEqual((yield* a.plan(true)).scope, "files", label);
            yield* a.remove(true);
            yield* a.start();
            assert.strictEqual(yield* a.work, "new\n", label);
            return crashed;
          }),
        ),
      );
  }).pipe(provide),
);

it.effect("a deleted workspace that still runs never passes for a new one with its name", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const world = yield* makeWorld;
        const [a, b] = [world.machine("a"), world.machine("b")];
        yield* a.start({ create: { image } });
        yield* a.write("old");
        yield* b.remove(true);
        const planned = yield* a.plan();
        assert.lengthOf(planned.kept, 1);
        const create = a.start({ create: { image } });
        const crashed = yield* world.crashing(at, when, create);
        yield* a.supervise;
        const label = `step ${at} ${when}`;
        if (world.objects.get(NAME)!.record.state === "active")
          assert.strictEqual(yield* a.work, "", label);
        // Refused if the supervisor already started it.
        yield* Effect.exit(create);
        assert.strictEqual(yield* a.work, "", label);
        // The old files were confirmed, not the new workspace.
        assert.isTrue(Exit.isFailure(yield* Effect.exit(a.removePlanned(planned, true))), label);
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("a confirmed deletion does not follow the workspace to another machine", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    yield* a.release;
    const planned = yield* a.plan(true);
    yield* b.start();
    yield* b.write("since");
    const refused = yield* Effect.flip(a.removePlanned(planned, true));
    assert.strictEqual(refused._tag === "WorkspaceRefusedError" && refused.reason, "changed");
    assert.strictEqual(yield* b.work, "since\n");
  }).pipe(Effect.scoped, provide),
);

it.effect("a workspace that cannot start can be deleted by force despite an unfinished turn", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    world.setBusy(1);
    assert.isTrue(Exit.isFailure(yield* Effect.exit(a.remove(true))));
    world.containers.clear();
    assert.isTrue(Exit.isFailure(yield* Effect.exit(a.remove())));
    world.containers.clear();
    yield* a.remove(true);
    assert.strictEqual(world.objects.get(NAME)!.record.state, "deleted");
  }).pipe(Effect.scoped, provide),
);

it.effect("a first start that never won does not claim the workspace that has the name now", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    world.holdWrites(true);
    yield* Effect.exit(a.start({ create: { image } }));
    world.holdWrites(false);
    yield* b.start({ create: { image } });
    yield* b.write("new");
    yield* b.release;
    assert.strictEqual((yield* a.plan(true)).scope, "files");
    yield* a.remove(true);
    yield* a.start();
    assert.strictEqual(yield* a.work, "new\n");
  }).pipe(Effect.scoped, provide),
);

it.effect("an interrupted deletion is listed on a machine that never ran the workspace", () =>
  atEveryStep((at, when) =>
    Effect.scoped(
      Effect.gen(function* () {
        const fs = yield* FileSystem.FileSystem;
        const path = yield* Path.Path;
        const world = yield* makeWorld;
        const [a, c] = [world.machine("a"), world.machine("c")];
        yield* a.start({ create: { image } });
        yield* a.release;
        const crashed = yield* world.crashing(at, when, c.remove());
        if (world.objects.get(NAME)!.record.state === "deleting")
          assert.isTrue(
            yield* fs.exists(path.join(c.disk, NAME, "lease.json")),
            `step ${at} ${when}`,
          );
        return crashed;
      }),
    ),
  ).pipe(provide),
);

it.effect("a workspace on a lost machine can be deleted by force, even without any save", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    yield* a.write("unsaved");
    assert.isTrue(Exit.isFailure(yield* Effect.exit(b.remove())));
    yield* b.remove(true);
    // It comes back: it stops, keeps its work, and can clean up.
    assert.strictEqual(yield* a.supervise, "fenced");
    assert.lengthOf((yield* a.plan()).kept, 1);
    yield* a.remove();
    yield* b.start({ create: { image } });
  }).pipe(Effect.scoped, provide),
);

it.effect("saves that cannot be recorded never make the owner give up its workspace", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    yield* a.write("one");
    yield* a.save;
    world.holdWrites(true);
    for (let failed = 0; failed < 12; failed += 1) yield* Effect.exit(a.save);
    world.holdWrites(false);
    assert.strictEqual(yield* a.supervise, "running");
    // The first of them arrives late.
    assert.isTrue(world.held[0]!());
    assert.strictEqual(yield* a.supervise, "running");
    yield* a.save;
    assert.strictEqual(yield* a.supervise, "running");
  }).pipe(Effect.scoped, provide),
);

it.effect("two copies continued from one save never share event numbers", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const world = yield* makeWorld;
    const [a, b, c] = [world.machine("a"), world.machine("b"), world.machine("c")];
    yield* a.start({ create: { image } });
    yield* a.write("one");
    yield* a.save;
    const numbers = [];
    for (const next of [b, c]) {
      yield* next.start({ continueFromLastSave: true });
      const [taken] = yield* next.running;
      numbers.push(yield* fs.readFileString(`${taken!.directory}/separated`));
    }
    assert.notStrictEqual(numbers[0], numbers[1]);
  }).pipe(Effect.scoped, provide),
);

it.effect("a device that saw a lost copy gets a full snapshot from every later copy", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const path = yield* Path.Path;
    const directory = yield* fs.makeTempDirectoryScoped();
    const contents = yield* WorkspaceContents.WorkspaceContents;
    const threadId = ThreadId.make("thread:one");
    /** Adds turns to a copy as its server would, then asks how it would answer these devices. */
    const serve = (copy: string, turns: number, cursors: ReadonlyArray<number> = []) =>
      Effect.gen(function* () {
        const store = yield* OrchestrationEventStore.OrchestrationEventStore;
        const now = yield* DateTime.now;
        const before = yield* store.latestApplicationSequence;
        const events = Array.from({ length: turns }, (_, turn): OrchestrationV2DomainEvent => {
          const id = `${copy}:${before + turn}`;
          return {
            id: EventId.make(id),
            type: "turn-item.updated",
            threadId,
            occurredAt: now,
            payload: {
              id: TurnItemId.make(id),
              type: "command_execution",
              threadId,
              runId: null,
              nodeId: null,
              providerThreadId: null,
              providerTurnId: null,
              nativeItemRef: null,
              parentItemId: null,
              ordinal: turn,
              status: "completed",
              title: null,
              input: "",
              startedAt: now,
              completedAt: now,
              updatedAt: now,
            },
          };
        });
        yield* store.publishCommitted(yield* store.appendAgentEvents({ events }));
        const head = yield* store.latestApplicationSequence;
        const pruned = yield* store.prunedThroughSequence;
        const answers = [];
        for (const cursor of cursors) {
          const { kind } = yield* planShellResume(store, cursor, head);
          // The same comparison as a thread subscription makes.
          answers.push([kind, cursor > head || (cursor < head && cursor < pruned)]);
        }
        return { head, answers };
      }).pipe(
        Effect.provide(
          OrchestrationEventStore.layer.pipe(
            Layer.provideMerge(
              SqlitePersistence.layerFromPath(
                path.join(directory, copy, "t3", "userdata", "statev2.sqlite"),
              ),
            ),
          ),
        ),
        Effect.scoped,
      );

    yield* fs.makeDirectory(path.join(directory, "lost", "t3", "userdata"), { recursive: true });
    yield* serve("lost", 2);
    for (const copy of ["second", "third"])
      yield* fs.copy(path.join(directory, "lost"), path.join(directory, copy));
    const lost = yield* serve("lost", 3);
    yield* contents.separateHistory(path.join(directory, "second"), 4);
    const second = yield* serve("second", 3, [lost.head]);
    assert.deepEqual(second.answers, [["snapshot", true]]);
    yield* contents.separateHistory(path.join(directory, "third"), 5);
    // Neither before its first new turn nor when it has passed what those devices saw.
    for (const turns of [0, 9]) {
      const third = yield* serve("third", turns, [lost.head, second.head]);
      assert.deepEqual(third.answers, [
        ["snapshot", true],
        ["snapshot", true],
      ]);
    }
  }).pipe(
    Effect.scoped,
    Effect.provide(WorkspaceContents.layer.pipe(Layer.provideMerge(ProcessRunner.layer))),
    provide,
  ),
);

it.effect("a claim that reaches the bucket late still belongs to the machine that sent it", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    yield* a.write("one");
    world.containers.clear();
    world.holdWrites(true);
    yield* Effect.exit(a.supervise);
    yield* Effect.exit(a.supervise);
    world.holdWrites(false);
    assert.isTrue(world.held[0]!());
    assert.isFalse(world.held[1]!());
    assert.strictEqual(yield* a.supervise, "started");
    assert.strictEqual(yield* a.work, "one\n");
  }).pipe(Effect.scoped, provide),
);

it.effect("files older than the latest save never replace it, even with a matching claim", () =>
  Effect.gen(function* () {
    const fs = yield* FileSystem.FileSystem;
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    yield* a.write("one");
    yield* a.save;
    yield* fs.copy(a.disk, `${a.disk}.backup`);
    yield* a.write("two");
    yield* a.save;
    world.containers.clear();
    yield* fs.remove(a.disk, { recursive: true });
    yield* fs.rename(`${a.disk}.backup`, a.disk);

    assert.strictEqual(yield* a.supervise, "fenced");
    assert.isTrue(Exit.isFailure(yield* Effect.exit(a.start())));
    assert.lengthOf(yield* a.running, 0);
    yield* a.start({ continueFromLastSave: true });
    assert.strictEqual(yield* a.work, "one\ntwo\n");
  }).pipe(Effect.scoped, provide),
);

it.effect("an image that cannot be fetched changes nothing, here or on the next machine", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    yield* a.write("one");
    world.missingImages.add("typo:1");
    assert.isTrue(Exit.isFailure(yield* Effect.exit(a.start({ image: "typo:1" }))));
    assert.strictEqual(yield* a.work, "one\n");
    yield* a.release;
    world.missingImages.add(image);
    assert.isTrue(Exit.isFailure(yield* Effect.exit(b.start())));
    world.missingImages.delete(image);
    yield* a.start();
    assert.strictEqual(yield* a.work, "one\n");
  }).pipe(Effect.scoped, provide),
);

it.effect("a container that starts after its workspace moved away is stopped", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const [a, b] = [world.machine("a"), world.machine("b")];
    yield* a.start({ create: { image } });
    const [id, container] = [...world.containers][0]!;
    yield* a.release;
    yield* b.start();
    world.containers.set(id, container);
    yield* a.supervise;
    assert.lengthOf(yield* a.running, 0);
    assert.lengthOf(yield* b.running, 1);
  }).pipe(Effect.scoped, provide),
);

it.effect("a running turn blocks a release and an image change", () =>
  Effect.gen(function* () {
    const world = yield* makeWorld;
    const a = world.machine("a");
    yield* a.start({ create: { image } });
    world.setBusy(1);
    for (const attempt of [a.release, a.start({ image: "image:2" })]) {
      const refused = yield* Effect.flip(Effect.asVoid(attempt));
      assert.strictEqual(refused._tag === "WorkspaceRefusedError" && refused.reason, "busy");
    }
    assert.lengthOf(yield* a.running, 1);
  }).pipe(Effect.scoped, provide),
);

it("saves when a turn ends, although a save during that turn already counted it", () => {
  const saved = { savedRuns: 3, savedAt: 1000 };
  assert.isFalse(isSaveDue(saved, { busy: 1, total: 4 }, 2000));
  assert.isTrue(isSaveDue(saved, { busy: 0, total: 4 }, 2000));
  assert.isFalse(isSaveDue(saved, { busy: 0, total: 3 }, 2000));
  assert.isTrue(isSaveDue(saved, { busy: 1, total: 4 }, 1000 + 5 * 60_000));
});
