import * as NodeSqlite from "node:sqlite";

import { ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES } from "@t3tools/contracts";
import * as Context from "effect/Context";
import * as DateTime from "effect/DateTime";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import { CLOUD_CLI_DESIRED_LINK_SECRET } from "../cloud/CliState.ts";
import * as CloudConfig from "../cloud/config.ts";
import { ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION } from "../orchestration-v2/ProjectionStore.ts";
import { EVENT_LOG_PRUNED_THROUGH } from "../persistence/OrchestrationEventStore.ts";
import * as ProcessRunner from "../processRunner.ts";

const CONNECT_LINK_SECRETS = [
  CloudConfig.CLOUD_ENDPOINT_RUNTIME_CONFIG,
  CloudConfig.CLOUD_ENDPOINT_CONFIRMED_ORIGIN,
  CloudConfig.RELAY_ENVIRONMENT_CREDENTIAL_SECRET,
  CloudConfig.CLOUD_LINKED_USER_ID,
  CloudConfig.CLOUD_LINK_REVOKED,
  CloudConfig.CLOUD_MINT_PUBLIC_KEY,
  CloudConfig.RELAY_URL_SECRET,
  CloudConfig.RELAY_ISSUER_SECRET,
  CloudConfig.PUBLISH_AGENT_ACTIVITY_SECRET,
  CloudConfig.HOLD_WEBHOOKS_WHILE_OFFLINE_SECRET,
  CloudConfig.CLOUD_HOST_REQUEST_SECRET,
  CLOUD_CLI_DESIRED_LINK_SECRET,
  "cloud-cli-oauth-token",
];

/** More events than one copy adds between two launches. */
const HISTORY_GAP = 1_000_000_000;

export class WorkspaceContentsError extends Schema.TaggedError<WorkspaceContentsError>()(
  "WorkspaceContentsError",
  { detail: Schema.String, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.detail;
  }
}

export interface WorkspaceRuns {
  readonly busy: number;
  readonly total: number;
}

/** Reads and copies a workspace's state directory from outside its container. */
export class WorkspaceContents extends Context.Service<
  WorkspaceContents,
  {
    readonly runs: (directory: string) => Effect.Effect<WorkspaceRuns, WorkspaceContentsError>;
    /** Fails when a restored T3 database is damaged. */
    readonly check: (directory: string) => Effect.Effect<void, WorkspaceContentsError>;
    readonly bytes: (directory: string) => Effect.Effect<number, WorkspaceContentsError>;
    /** `target` must not exist yet. */
    readonly copy: (
      directory: string,
      target: string,
    ) => Effect.Effect<void, WorkspaceContentsError>;
    /**
     * Forgets the T3 Connect link in a copy. After a loss, the other machine may still hold the
     * same tunnel. The environment's own key stays, so the relay recognises it when linked again.
     */
    readonly forgetConnectLink: (directory: string) => Effect.Effect<void, WorkspaceContentsError>;
    /**
     * Numbers the events of a copy that continues after a loss apart from those of every other
     * copy. Otherwise a device that saw the lost copy resumes in the middle of this one: it keeps
     * showing the lost turns and never shows the new ones. Only one claim wins each `epoch`, so
     * two copies made from the same save differ too.
     */
    readonly separateHistory: (
      directory: string,
      epoch: number,
    ) => Effect.Effect<void, WorkspaceContentsError>;
    /** Forces a directory's files to disk. */
    readonly sync: (directory: string) => Effect.Effect<void, WorkspaceContentsError>;
  }
>()("t3/workspaceHost/WorkspaceContents") {}

const make = Effect.gen(function* () {
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const runner = yield* ProcessRunner.ProcessRunner;
  const database = (directory: string) => path.join(directory, "t3", "userdata", "statev2.sqlite");

  const query = <A>(
    directory: string,
    use: (db: NodeSqlite.DatabaseSync) => A,
    { readOnly = true }: { readonly readOnly?: boolean } = {},
  ) =>
    Effect.try({
      try: () => {
        const db = new NodeSqlite.DatabaseSync(database(directory), {
          readOnly,
          timeout: 5000,
        });
        try {
          return use(db);
        } finally {
          db.close();
        }
      },
      catch: (cause) =>
        new WorkspaceContentsError({ detail: "The workspace's threads are unreadable.", cause }),
    });

  // A new workspace has no database until T3 first starts.
  const hasDatabase = (directory: string) =>
    Effect.mapError(
      fs.exists(database(directory)),
      (cause) =>
        new WorkspaceContentsError({ detail: "The workspace's threads are unreadable.", cause }),
    );

  const runs = Effect.fn("WorkspaceContents.runs")(function* (directory: string) {
    if (!(yield* hasDatabase(directory))) return { busy: 0, total: 0 };
    return yield* query(directory, (db) => {
      const rows = db
        .prepare(
          "SELECT status, count(*) AS n FROM orchestration_v2_projection_runs GROUP BY status",
        )
        .all();
      const blocking: ReadonlyArray<string> = ORCHESTRATION_V2_HANDOFF_BLOCKING_RUN_STATUSES;
      let busy = 0;
      let total = 0;
      for (const row of rows) {
        total += Number(row.n);
        if (blocking.includes(String(row.status))) busy += Number(row.n);
      }
      return { busy, total };
    });
  });

  const check = Effect.fn("WorkspaceContents.check")(function* (directory: string) {
    if (!(yield* hasDatabase(directory))) return;
    const result = yield* query(directory, (db) => db.prepare("PRAGMA quick_check").get());
    if (result?.quick_check !== "ok")
      return yield* new WorkspaceContentsError({
        detail: "The saved workspace's thread database is damaged.",
      });
  });

  const run = Effect.fn("WorkspaceContents.run")(function* (
    detail: string,
    command: string,
    args: ReadonlyArray<string>,
  ) {
    const result = yield* runner
      .run({ command, args, timeout: "30 minutes" })
      .pipe(Effect.mapError((cause) => new WorkspaceContentsError({ detail, cause })));
    if (result.code !== 0)
      return yield* new WorkspaceContentsError({
        detail: `${detail} ${result.stderr.trim().slice(-300)}`,
      });
    return result.stdout;
  });

  const bytes = (directory: string) =>
    Effect.map(run("Could not measure the workspace.", "du", ["-sxk", directory]), (output) => {
      const kilobytes = Number.parseInt(output, 10);
      return Number.isNaN(kilobytes) ? 0 : kilobytes * 1024;
    });
  const copy = (directory: string, target: string) =>
    Effect.asVoid(
      run("Could not copy the workspace.", "cp", ["-a", "--reflink=auto", directory, target]),
    );
  const sync = (directory: string) =>
    Effect.asVoid(run("Could not write the workspace to disk.", "sync", ["-f", directory]));

  const forgetConnectLink = (directory: string) =>
    Effect.forEach(
      CONNECT_LINK_SECRETS,
      (name) =>
        fs.remove(path.join(directory, "t3", "userdata", "secrets", `${name}.bin`), {
          force: true,
        }),
      { discard: true },
    ).pipe(
      Effect.mapError(
        (cause) =>
          new WorkspaceContentsError({ detail: "Could not reset the T3 Connect link.", cause }),
      ),
    );

  const separateHistory = Effect.fn("WorkspaceContents.separateHistory")(function* (
    directory: string,
    epoch: number,
  ) {
    if (!(yield* hasDatabase(directory))) return;
    const now = DateTime.formatIso(yield* DateTime.now);
    yield* query(
      directory,
      (db) => {
        const table = "orchestration_events";
        const last = db.prepare("SELECT seq FROM sqlite_sequence WHERE name = ?").get(table)?.seq;
        const next = Math.max(Number(last ?? 0), epoch * HISTORY_GAP);
        db.exec("BEGIN IMMEDIATE");
        db.prepare("DELETE FROM sqlite_sequence WHERE name = ?").run(table);
        db.prepare("INSERT INTO sqlite_sequence (name, seq) VALUES (?, ?)").run(table, next);
        // The server answers any older position with a full copy instead of what changed since.
        db.prepare(
          `INSERT INTO orchestration_v2_projection_metadata
             (projection_name, schema_version, last_sequence, updated_at)
           VALUES (?, ?, ?, ?)
           ON CONFLICT(projection_name) DO UPDATE SET
             last_sequence = excluded.last_sequence, updated_at = excluded.updated_at`,
        ).run(EVENT_LOG_PRUNED_THROUGH, ORCHESTRATION_V2_PROJECTION_SCHEMA_VERSION, next, now);
        db.exec("COMMIT");
      },
      { readOnly: false },
    );
  });

  return WorkspaceContents.of({
    runs,
    check,
    bytes,
    copy,
    forgetConnectLink,
    separateHistory,
    sync,
  });
});

export const layer = Layer.effect(WorkspaceContents, make);
