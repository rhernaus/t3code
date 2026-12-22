import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import * as Semaphore from "effect/Semaphore";

import * as ProcessRunner from "../processRunner.ts";
import * as WorkspaceContainers from "./WorkspaceContainers.ts";
import type { WorkspaceStorage } from "./WorkspaceRecords.ts";

export class SaveError extends Schema.TaggedError<SaveError>()("SaveError", {
  operation: Schema.String,
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `Could not ${this.operation} the workspace: ${this.detail}`;
  }
}

export class WorkspaceSaves extends Context.Service<
  WorkspaceSaves,
  {
    /**
     * Uploads a directory. `still` files do not change meanwhile. `live` is being written, so the
     * result only speeds up the next save. `frozen` holds up the workspace, so it gives up early.
     */
    readonly backup: (input: {
      readonly name: string;
      readonly workspace: string;
      readonly directory: string;
      readonly parent: string | null;
      readonly source: "still" | "live" | "frozen";
    }) => Effect.Effect<string, SaveError>;
    /** `directory` must not exist yet. */
    readonly restore: (snapshot: string, directory: string) => Effect.Effect<void, SaveError>;
    /** Removes all its saves and any data no other save uses. Saving elsewhere waits for it. */
    readonly remove: (workspace: string) => Effect.Effect<void, SaveError>;
    /** Opens the save repository, creating it on first use. */
    readonly prepare: Effect.Effect<void, SaveError>;
  }
>()("t3/workspaceHost/WorkspaceSaves") {}

const RESTIC_IMAGE =
  "docker.io/restic/restic@sha256:39d9072fb5651c80d75c7a811612eb60b4c06b32ffe87c2e9f3c7222e1797e76";
const EXCLUDED = [
  // Built for one platform, and fetched again when missing.
  "t3/tools",
  "t3/caches",
  "t3/userdata/logs",
  // An agent sign-in made inside the workspace stays on the machine where it was made.
  "claude/.credentials.json",
  "codex/auth.json",
];

const summaryLine = Schema.decodeUnknownEffect(
  Schema.fromJsonString(
    Schema.Struct({
      message_type: Schema.Literal("summary"),
      // Absent when nothing changed since the parent.
      snapshot_id: Schema.optionalKey(Schema.String),
    }),
  ),
);

/** Its exit code when another machine or a crashed run holds the repository. */
const LOCKED = 11;

const make = Effect.fn("WorkspaceSaves.make")(function* (options: {
  readonly storage: WorkspaceStorage;
  readonly keyFile: string;
  readonly cacheDir: string;
  /** Where the restic binary is kept. */
  readonly binary: string;
}) {
  const runner = yield* ProcessRunner.ProcessRunner;
  const fs = yield* FileSystem.FileSystem;
  const containers = yield* WorkspaceContainers.WorkspaceContainers;
  const { storage } = options;

  // The image's binary is static, so it runs on the host and needs no user mapping.
  const installing = yield* Semaphore.make(1);
  const install = installing.withPermits(1)(
    Effect.gen(function* () {
      if (yield* fs.exists(options.binary)) return;
      const extracted = `${options.binary}.extracted`;
      const partial = `${options.binary}.partial`;
      yield* containers.extract(RESTIC_IMAGE, "/usr/bin/restic", extracted);
      // The engine may run as root and own what it wrote. A copy is ours.
      yield* fs.copyFile(extracted, partial);
      yield* fs.remove(extracted, { force: true });
      yield* fs.chmod(partial, 0o700);
      yield* fs.rename(partial, options.binary);
    }).pipe(
      Effect.mapError(
        (cause) =>
          new SaveError({ operation: "fetch the save tool for", detail: cause.message, cause }),
      ),
    ),
  );

  const restic = Effect.fn("WorkspaceSaves.restic")(function* (
    operation: string,
    args: ReadonlyArray<string>,
    scope?: {
      readonly cwd: string;
      readonly timeout: "30 seconds" | "12 hours";
      readonly partial: boolean;
    },
  ) {
    yield* install;
    const attempt = (attemptArgs: ReadonlyArray<string>) =>
      runner
        .run({
          command: options.binary,
          args: attemptArgs,
          ...(scope === undefined ? {} : { cwd: scope.cwd }),
          timeout: scope?.timeout ?? "12 hours",
          env: {
            PATH: "/usr/bin:/bin",
            HOME: options.cacheDir,
            RESTIC_CACHE_DIR: options.cacheDir,
            // Its JSON progress would outgrow the output limit during a long upload.
            RESTIC_PROGRESS_FPS: "0.01",
            RESTIC_PASSWORD_FILE: options.keyFile,
            RESTIC_REPOSITORY: `s3:${storage.endpoint}/${storage.bucket}/${storage.prefix}/saves`,
            AWS_ACCESS_KEY_ID: storage.accessKeyId,
            AWS_SECRET_ACCESS_KEY: storage.secretAccessKey,
            AWS_DEFAULT_REGION: storage.region,
            ...(storage.sessionToken === undefined
              ? {}
              : { AWS_SESSION_TOKEN: storage.sessionToken }),
          },
        })
        .pipe(
          Effect.mapError(
            (cause) => new SaveError({ operation, detail: "restic did not finish", cause }),
          ),
        );
    // A frozen workspace cannot wait. Its save is tried again later.
    const canWait = scope?.timeout !== "30 seconds";
    let result = yield* attempt(canWait ? ["--retry-lock", "1m", ...args] : args);
    if (result.code === LOCKED && canWait) {
      // Removes locks that were not renewed for 30 minutes, or whose process on a machine with
      // this name is gone. That is why no two machines may share a name.
      yield* attempt(["unlock"]);
      result = yield* attempt(["--retry-lock", "5m", ...args]);
    }
    // Exit 3: some files could not be read, so the save is incomplete. Live files come and go.
    if (result.code !== 0 && !(result.code === 3 && scope?.partial === true))
      return yield* new SaveError({ operation, detail: result.stderr.trim().slice(-400) });
    return result.stdout;
  });
  const parse = <A, E>(operation: string, decoded: Effect.Effect<A, E>) =>
    Effect.mapError(
      decoded,
      (cause) => new SaveError({ operation, detail: "restic's reply was unreadable", cause }),
    );

  const backup: WorkspaceSaves["Service"]["backup"] = Effect.fn("WorkspaceSaves.backup")(
    function* (input) {
      const output = yield* restic(
        "save",
        [
          "backup",
          "--json",
          "--host",
          input.name,
          "--tag",
          input.workspace,
          ...(input.parent === null
            ? ["--force"]
            : ["--parent", input.parent, "--skip-if-unchanged"]),
          ...EXCLUDED.map((entry) => `--exclude=${input.directory}/${entry}`),
          ".",
        ],
        {
          cwd: input.directory,
          timeout: input.source === "frozen" ? "30 seconds" : "12 hours",
          partial: input.source === "live",
        },
      );
      const summary = yield* parse("save", summaryLine(output.trim().split("\n").at(-1)));
      const saved = summary.snapshot_id || input.parent;
      if (saved === null)
        return yield* new SaveError({ operation: "save", detail: "restic named no save" });
      return saved;
    },
  );

  const restore = Effect.fn("WorkspaceSaves.restore")(function* (
    snapshot: string,
    directory: string,
  ) {
    yield* restic("restore", ["restore", snapshot, "--target", directory]);
  });

  const remove = Effect.fn("WorkspaceSaves.remove")(function* (workspace: string) {
    // The name is not enough: a newer workspace can have it.
    const forget = ["forget", "--quiet", "--tag", workspace, "--unsafe-allow-remove-all"];
    yield* restic("delete the saves of", forget);
    // Also without saves: an earlier attempt may have stopped before this.
    yield* restic("delete the saves of", ["prune", "--quiet"]);
    // An upload that was under way held this up, and can have added one more.
    yield* restic("delete the saves of", [...forget, "--prune"]);
  });

  const prepare = Effect.gen(function* () {
    const opened = yield* Effect.result(restic("open saves of", ["cat", "config"]));
    if (opened._tag === "Success") return;
    yield* restic("create saves for", ["init"]);
  });

  return WorkspaceSaves.of({ backup, restore, remove, prepare });
});

export const layer = (options: Parameters<typeof make>[0]) =>
  Layer.effect(WorkspaceSaves, make(options));
