import * as Context from "effect/Context";
import * as Effect from "effect/Effect";
import * as FileSystem from "effect/FileSystem";
import * as Layer from "effect/Layer";
import * as Path from "effect/Path";
import * as Schema from "effect/Schema";

import * as ProcessRunner from "../processRunner.ts";

export class ContainerError extends Schema.TaggedError<ContainerError>()("ContainerError", {
  operation: Schema.String,
  detail: Schema.String,
  cause: Schema.optional(Schema.Defect()),
}) {
  override get message(): string {
    return `The container engine could not ${this.operation}: ${this.detail}`;
  }
}

export interface ContainerSpec {
  readonly id: string;
  readonly name: string;
  readonly image: string;
  /** Mounted at /state. */
  readonly directory: string;
}

/** `stopped` still occupies its name. An engine that cannot answer is an error, never `absent`. */
export type ContainerStatus = "absent" | "stopped" | "paused" | "running";

export class WorkspaceContainers extends Context.Service<
  WorkspaceContainers,
  {
    readonly status: (id: string) => Effect.Effect<ContainerStatus, ContainerError>;
    /** Makes an image available here, pulling it if it is missing. */
    readonly prepare: (image: string) => Effect.Effect<void, ContainerError>;
    /** Returns once T3 inside serves requests. */
    readonly launch: (spec: ContainerSpec) => Effect.Effect<void, ContainerError>;
    readonly pause: (id: string) => Effect.Effect<void, ContainerError>;
    readonly unpause: (id: string) => Effect.Effect<void, ContainerError>;
    /** Returns only after the engine confirms the container is gone. */
    readonly stop: (id: string) => Effect.Effect<void, ContainerError>;
    readonly exec: (
      id: string,
      args: ReadonlyArray<string>,
    ) => Effect.Effect<string, ContainerError>;
    /** Copies one file out of an image. */
    readonly extract: (
      image: string,
      source: string,
      target: string,
    ) => Effect.Effect<void, ContainerError>;
  }
>()("t3/workspaceHost/WorkspaceContainers") {}

export interface ContainerOptions {
  /** Such as `["podman"]` or `["sudo", "-n", "docker"]`. */
  readonly engine: ReadonlyArray<string>;
  readonly dns: ReadonlyArray<string>;
  /** Provider sign-in for this machine. Never part of a save. */
  readonly loginFile: string;
  readonly user: string;
}

const containerName = (id: string) => `t3-workspace-${id}`;

const parseContainerStatus = (output: string): ContainerStatus | undefined => {
  const states = output.split("\n").filter((line) => line.trim() !== "");
  if (states.length === 0) return "absent";
  if (states.length > 1) return undefined;
  const state = states[0]!.trim().toLowerCase();
  if (state === "paused") return "paused";
  if (["created", "configured", "initialized", "exited", "stopped", "dead"].includes(state))
    return "stopped";
  // Also restarting, stopping and removing: its processes may still write.
  return "running";
};

const make = Effect.fn("WorkspaceContainers.make")(function* (options: ContainerOptions) {
  const runner = yield* ProcessRunner.ProcessRunner;
  const fs = yield* FileSystem.FileSystem;
  const path = yield* Path.Path;
  const [command, ...prefix] = options.engine;

  const call = Effect.fn("WorkspaceContainers.call")(function* (
    operation: string,
    args: ReadonlyArray<string>,
    timeout: "2 minutes" | "15 minutes" = "2 minutes",
  ) {
    const result = yield* runner
      .run({ command: command!, args: [...prefix, ...args], timeout })
      .pipe(
        Effect.mapError(
          (cause) => new ContainerError({ operation, detail: "it did not answer", cause }),
        ),
      );
    if (result.code !== 0)
      return yield* new ContainerError({ operation, detail: result.stderr.trim().slice(-400) });
    return result.stdout.trim();
  });

  const status = Effect.fn("WorkspaceContainers.status")(function* (id: string) {
    const output = yield* call("list containers", [
      "ps",
      "-a",
      "--filter",
      `label=t3.workspace=${id}`,
      "--format",
      "{{.State}}",
    ]);
    const parsed = parseContainerStatus(output);
    if (parsed === undefined)
      return yield* new ContainerError({
        operation: "list containers",
        detail: `more than one container belongs to workspace ${id}`,
      });
    return parsed;
  });

  const pause = (id: string) =>
    Effect.asVoid(call("pause the workspace", ["pause", containerName(id)]));
  const unpause = (id: string) =>
    Effect.asVoid(call("unpause the workspace", ["unpause", containerName(id)]));

  const stop = Effect.fn("WorkspaceContainers.stop")(function* (id: string) {
    const before = yield* status(id);
    if (before === "absent") return;
    if (before === "paused") yield* unpause(id);
    if (before !== "stopped")
      yield* call("stop the workspace", ["stop", "-t", "30", containerName(id)]);
    // Podman can report a dead container as stopping, and a removal can commit before it fails.
    const removed = yield* Effect.result(
      call("remove the container", ["rm", "-f", containerName(id)]),
    );
    if ((yield* status(id)) === "absent") return;
    if (removed._tag === "Failure") return yield* removed.failure;
    return yield* new ContainerError({
      operation: "remove the container",
      detail: "it is still listed",
    });
  });

  const launch = Effect.fn("WorkspaceContainers.launch")(function* (spec: ContainerSpec) {
    yield* stop(spec.id);
    const podman = options.engine.at(-1) === "podman";
    // Written again once this start is ready. A crash or a restore leaves an older one.
    const runtime = path.join(spec.directory, "t3", "userdata", "server-runtime.json");
    yield* fs
      .remove(runtime, { force: true })
      .pipe(
        Effect.mapError(
          (cause) =>
            new ContainerError({ operation: "start the workspace", detail: cause.message, cause }),
        ),
      );
    // Created first: that can take a while, and a created container does not run.
    yield* call(
      "create the workspace's container",
      [
        "create",
        "--pull=never",
        "--name",
        containerName(spec.id),
        "--hostname",
        spec.name,
        "--label",
        `t3.workspace=${spec.id}`,
        // Only the workspace host may start it again, after checking who owns it.
        "--restart=no",
        ...(podman ? ["--userns=keep-id"] : []),
        ...options.dns.map((server) => `--dns=${server}`),
        "--user",
        options.user,
        "--cap-drop=ALL",
        "--security-opt=no-new-privileges",
        "--tmpfs",
        "/tmp:rw,exec,mode=1777",
        "--env-file",
        options.loginFile,
        "-v",
        `${spec.directory}:/state`,
        spec.image,
      ],
      "15 minutes",
    );
    yield* call("start the workspace", ["start", containerName(spec.id)]);
    for (let attempt = 0; attempt < 480; attempt += 1) {
      if (yield* fs.exists(runtime).pipe(Effect.orElseSucceed(() => false))) return;
      if (attempt % 8 === 7 && (yield* status(spec.id)) !== "running")
        return yield* new ContainerError({
          operation: "start the workspace",
          detail: `it stopped during startup. See the log of container ${containerName(spec.id)}`,
        });
      yield* Effect.sleep("250 millis");
    }
    return yield* new ContainerError({
      operation: "start the workspace",
      detail: "T3 Code inside it was not ready after two minutes",
    });
  });

  const prepare = Effect.fn("WorkspaceContainers.prepare")(function* (image: string) {
    const present = yield* Effect.result(call("look for an image", ["image", "inspect", image]));
    if (present._tag === "Success") return;
    yield* call(`get the image ${image}`, ["pull", image], "15 minutes");
  });

  const exec = (id: string, args: ReadonlyArray<string>) =>
    call("run a command in the workspace", ["exec", containerName(id), ...args]);

  const extract = Effect.fn("WorkspaceContainers.extract")(function* (
    image: string,
    source: string,
    target: string,
  ) {
    const id = (yield* call("fetch an image", ["create", image], "15 minutes")).split("\n").at(-1)!;
    yield* call("copy a tool", ["cp", `${id}:${source}`, target]).pipe(
      Effect.ensuring(Effect.ignore(call("remove a container", ["rm", id]))),
    );
  });

  return WorkspaceContainers.of({ status, prepare, launch, pause, unpause, stop, exec, extract });
});

export const layer = (options: ContainerOptions) =>
  Layer.effect(WorkspaceContainers, make(options));
