import { AwsV4Signer } from "aws4fetch";
import * as Context from "effect/Context";
import * as SecureRandom from "effect/crypto/SecureRandom";
import * as Effect from "effect/Effect";
import * as Layer from "effect/Layer";
import * as Schema from "effect/Schema";
import { HttpClient, HttpClientRequest } from "effect/http";

export const WorkspaceStorage = Schema.Struct({
  endpoint: Schema.String.check(Schema.isPattern(/^https:\/\/[^/?#\s]+$/u)),
  bucket: Schema.NonEmptyString,
  prefix: Schema.String.check(Schema.isPattern(/^[\w.-]+(?:\/[\w.-]+)*$/u)),
  region: Schema.NonEmptyString,
  accessKeyId: Schema.NonEmptyString,
  secretAccessKey: Schema.NonEmptyString,
  sessionToken: Schema.optionalKey(Schema.NonEmptyString),
});
export type WorkspaceStorage = typeof WorkspaceStorage.Type;

/** Who may run a workspace. Exactly one conditional write wins each change. */
export const WorkspaceRecord = Schema.Struct({
  version: Schema.Literal(1),
  /** Made once, by `create`. A deleted name can be used again, its old copies and saves cannot. */
  workspace: Schema.NonEmptyString,
  epoch: Schema.Int,
  claim: Schema.NonEmptyString,
  machine: Schema.NonEmptyString,
  image: Schema.NonEmptyString,
  /**
   * `deleting` still has saves to remove. `deleted` stays in the bucket, so a machine that was
   * away learns about it.
   */
  state: Schema.Literals(["active", "saved", "deleting", "deleted"]),
  snapshot: Schema.NullOr(Schema.NonEmptyString),
  savedAt: Schema.NullOr(Schema.String),
});
export type WorkspaceRecord = typeof WorkspaceRecord.Type;

const decodeRecord = Schema.decodeUnknownEffect(Schema.fromJsonString(WorkspaceRecord));
const encodeRecord = Schema.encodeEffect(Schema.fromJsonString(WorkspaceRecord));

/** The outcome of a write that fails this way is unknown. */
export class StorageUnavailableError extends Schema.TaggedError<StorageUnavailableError>()(
  "StorageUnavailableError",
  { detail: Schema.String, rejected: Schema.Boolean, cause: Schema.optional(Schema.Defect()) },
) {
  override get message(): string {
    return this.rejected
      ? `The bucket refused this machine's credentials (${this.detail}). Update them with \`t3 workspace setup\`.`
      : `Cannot reach the workspace bucket (${this.detail}).`;
  }
}

export class StorageUnsafeError extends Schema.TaggedError<StorageUnsafeError>()(
  "StorageUnsafeError",
  { detail: Schema.String },
) {
  override get message(): string {
    return `This bucket cannot keep two machines from running one workspace: ${this.detail}`;
  }
}

export interface StoredRecord {
  readonly record: WorkspaceRecord;
  readonly etag: string;
}

export class WorkspaceRecords extends Context.Service<
  WorkspaceRecords,
  {
    readonly read: (
      name: string,
    ) => Effect.Effect<StoredRecord | undefined, StorageUnavailableError>;
    /** Replaces the version `etag` names, or creates it when null. False when another write won. */
    readonly write: (
      name: string,
      record: WorkspaceRecord,
      etag: string | null,
    ) => Effect.Effect<boolean, StorageUnavailableError>;
    /** Proves conditional create and replace. Some S3 services accept the headers and ignore them. */
    readonly verify: Effect.Effect<void, StorageUnavailableError | StorageUnsafeError>;
  }
>()("t3/workspaceHost/WorkspaceRecords") {}

const make = Effect.fn("WorkspaceRecords.make")(function* (storage: WorkspaceStorage) {
  const http = yield* HttpClient.HttpClient;
  const random = yield* SecureRandom.SecureRandom;

  const request = Effect.fn("WorkspaceRecords.request")(function* (
    method: "GET" | "PUT" | "DELETE",
    key: string,
    options?: { readonly body?: string; readonly headers?: Record<string, string> },
  ) {
    const signed = yield* Effect.tryPromise({
      try: () =>
        new AwsV4Signer({
          method,
          url: `${storage.endpoint}/${storage.bucket}/${storage.prefix}/${key}`,
          // A compressed reply carries a weak ETag, which no conditional write matches.
          headers: { "accept-encoding": "identity", ...options?.headers },
          ...(options?.body === undefined ? {} : { body: options.body }),
          accessKeyId: storage.accessKeyId,
          secretAccessKey: storage.secretAccessKey,
          ...(storage.sessionToken === undefined ? {} : { sessionToken: storage.sessionToken }),
          service: "s3",
          region: storage.region,
        }).sign(),
      catch: (cause) =>
        new StorageUnavailableError({ detail: "request signing failed", rejected: false, cause }),
    });
    const base = HttpClientRequest.make(method)(signed.url.toString(), {
      headers: Object.fromEntries(signed.headers.entries()),
    });
    const response = yield* http
      .execute(
        options?.body === undefined
          ? base
          : HttpClientRequest.bodyText(base, options.body, "application/json"),
      )
      .pipe(
        Effect.flatMap((reply) =>
          Effect.map(reply.text, (text) => ({
            status: reply.status,
            text,
            etag: reply.headers.etag,
          })),
        ),
        Effect.timeout("15 seconds"),
        Effect.mapError(
          (cause) => new StorageUnavailableError({ detail: "no answer", rejected: false, cause }),
        ),
      );
    if ([200, 204, 404, 409, 412].includes(response.status)) return response;
    return yield* new StorageUnavailableError({
      detail: `HTTP ${response.status}`,
      rejected: response.status === 401 || response.status === 403,
    });
  });

  const put = (key: string, body: string, etag: string | null) =>
    Effect.map(
      request("PUT", key, {
        body,
        headers: etag === null ? { "if-none-match": "*" } : { "if-match": etag },
      }),
      ({ status }) => status === 200 || status === 204,
    );

  const read = Effect.fn("WorkspaceRecords.read")(function* (name: string) {
    const reply = yield* request("GET", `workspaces/${name}.json`);
    if (reply.status === 404) return undefined;
    if (reply.status !== 200 || !reply.etag)
      return yield* new StorageUnavailableError({
        detail: `unusable reply, HTTP ${reply.status}`,
        rejected: false,
      });
    const record = yield* decodeRecord(reply.text).pipe(
      Effect.mapError(
        (cause) =>
          new StorageUnavailableError({
            detail: `the ownership record of ${name} is unreadable`,
            rejected: false,
            cause,
          }),
      ),
    );
    return { record, etag: reply.etag };
  });

  const write = Effect.fn("WorkspaceRecords.write")(function* (
    name: string,
    record: WorkspaceRecord,
    etag: string | null,
  ) {
    const body = yield* Effect.orDie(encodeRecord(record));
    return yield* put(`workspaces/${name}.json`, body, etag);
  });

  const verify = Effect.gen(function* () {
    const key = `probe/${yield* Effect.orDie(random.uuidV4())}.json`;
    const refuse = (detail: string) => new StorageUnsafeError({ detail });
    const check = Effect.gen(function* () {
      // Long enough that a service which compresses replies would compress this one.
      const body = (version: number) => JSON.stringify({ version, padding: " ".repeat(4096) });
      if (!(yield* put(key, body(1), null))) return yield* refuse("it refused a new object.");
      if (yield* put(key, body(2), null))
        return yield* refuse("it replaced an object that already existed.");
      const { etag } = yield* request("GET", key);
      if (!etag) return yield* refuse("it returns no ETag.");
      if (!(yield* put(key, body(3), etag))) return yield* refuse("it refused a matching update.");
      if (yield* put(key, body(4), etag)) return yield* refuse("it accepted an outdated update.");
    });
    yield* check.pipe(Effect.ensuring(Effect.ignore(request("DELETE", key))));
  });

  return WorkspaceRecords.of({ read, write, verify });
});

export const layer = (storage: WorkspaceStorage) => Layer.effect(WorkspaceRecords, make(storage));
