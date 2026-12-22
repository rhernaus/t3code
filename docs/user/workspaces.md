# Movable workspaces (preview)

A workspace is T3 Code in a container, with its threads, code and agent memory. You can move it
between your own machines. Your phone keeps the same thread, with no new pairing. When a machine
restarts, its workspaces resume by themselves.

This is an early preview for one owner on Linux x64 machines. It has no screens in the app yet.

## What you need

- Two or more Linux x64 machines with Docker or Podman, and SSH access to them.
- A private S3 bucket. It must support conditional writes. Setup checks this and refuses a bucket
  that does not. Cloudflare R2 works.
- A workspace image in a registry your machines can pull from. See
  [infra/workspace-image](../../infra/workspace-image/README.md).

## Set up the first machine

Put the bucket's details in a file:

```json
{
  "endpoint": "https://<account>.r2.cloudflarestorage.com",
  "bucket": "my-workspaces",
  "prefix": "home",
  "region": "auto",
  "accessKeyId": "…",
  "secretAccessKey": "…"
}
```

Put your agents' sign-in in another, one `NAME=value` per line, such as `ANTHROPIC_API_KEY=…`. Then:

```sh
t3 workspace setup --storage bucket.json --login agents.env
t3 workspace create demo --image <your image>
t3 workspace connect demo --for you@example.com
```

**Save the key that setup prints.** Saves are encrypted with it, and nobody can recover it for you.
If you ever lose every machine, put it in a file and set up a new one with `--save-key <file>`.
Approve the workspace in the T3 Code app, and it appears next to your other environments.

## Add a machine, move a workspace

```sh
t3 workspace machine add my-server
t3 workspace move demo my-server
```

`my-server` is a host from your SSH config. Every machine you add can read and change all your
workspaces, so add only machines you trust. Each needs its own hostname. T3 Code
refuses a duplicate only among machines added from the same one. Add `--share-login` to copy the agents' sign-in file too.

A move waits for no one: it is refused while a turn is running or waiting for your answer. Commits,
uncommitted changes, untracked files and agent memory move. Running programs, such as a dev server,
stop.

To move a workspace without SSH between the machines, run `t3 workspace release demo` on one and
`t3 workspace start demo` on the other.

## Saves

A workspace is saved after each turn, and at least every five minutes while it changes. A save
freezes it briefly, usually for well under a second. Above 1 GB, expect a few seconds. `t3 workspace list` shows the
last save and any problem with it. Old saves stay in the bucket for now. If the bucket cannot be reached, work continues and saves resume
later.

## When a machine is lost

Nothing takes over by itself, because a silent machine may still be working. If it is really gone,
run this on another machine:

```sh
t3 workspace start demo --continue-from-last-save
```

Work after the last save is not included. If the lost machine returns, it stops its copy and keeps
those files. `t3 workspace list` there shows where they are.

Your devices do not switch by themselves, because the old machine may still answer them:

1. In the app, open **Settings**, click your account picture, and choose **Manage account → T3 Connect**.
   Deregister the workspace. If you skip this, your devices can reach either copy.
2. Run `t3 workspace connect demo --for you@example.com` and approve it on the same page.
3. If a device still shows the workspace as offline, press **Reconnect**. If the old machine is still
   online, a page that was already open can stay on it for a few minutes.

The same command recovers a machine whose disk was restored from a backup older than the last save.

If a machine is stolen rather than broken, also replace the bucket's keys and your agents' sign-in,
and revoke its devices under **Settings → Sharing & access**.

## Delete a workspace

```sh
t3 workspace delete demo
```

This deletes its threads, its code and all its saves, and cannot be undone. It asks first. Run it on
the machine that has the workspace, or on any of them if it is released. It is refused while a turn is
running. If it is interrupted, run it again. Other workspaces keep working, but their saves wait until
it finishes.

Add `--force` on another machine if the one that has it is lost, or on the same one if the workspace
no longer starts and its last turn never finished.

Two things stay, and the command reminds you of both:

- The entry in your T3 account. Deregister it on the T3 Connect page.
- Old files on other machines that ran it. Run the same command there. It never touches a newer
  workspace with the same name.

## Update T3 Code in a workspace

```sh
t3 workspace start demo --image <newer image>
```
