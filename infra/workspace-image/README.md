# Workspace image

What `t3 workspace` runs. It holds T3 Code, the agent CLIs, Git and the tunnel client. Everything a
workspace must keep is under `/state`; nothing else survives a move.

Build it from a Linux x64 release archive, and push it to a registry all your machines can pull from:

```sh
cp t3-<version>-linux-x64.tar.gz infra/workspace-image/t3.tar.gz
docker build -t <registry>/t3-workspace:<version> infra/workspace-image
```

To add a toolchain, build your own image `FROM` this one. Keep the entry point, and stay on a
glibc distribution: the T3 Code archive does not run on Alpine.

To update T3 Code in a workspace, build an image from the new archive and run
`t3 workspace start <name> --image <ref>`.
