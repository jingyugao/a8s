# Agent Package v2

The local `agentpkg` library and `a8s-agent` command validate content but never
execute it or contact a registry, cluster, MCP server, or credential provider.
The existing `artifacts` v1 format and registry APIs are unchanged.

```text
my-agent/
├── AGENTS.md                  # required UTF-8 Markdown
├── sandbox.yaml               # required
├── mcp.json                   # optional
├── prompts/                   # optional, direct *.md files
└── skills/                    # optional
    └── review/
        ├── SKILL.md
        └── scripts/check.sh
```

All entries are checked recursively; unexpected top-level paths are errors, not
silently ignored. Each direct Skill directory needs `SKILL.md`. A leading YAML
front matter `name` sets the Skill identity; otherwise the directory name is
used. Both identities and paths are checked for case-insensitive collisions.
Files may have nested directories inside a Skill, but not nested Skills. Empty
asset directories are omitted from the artifact.

`sandbox.yaml` requires an OCI `image` (prefer a pinned digest). `serviceKind`
defaults to `pod` and cannot be set to another value. The optional `resources`
map accepts positive Kubernetes quantities for `cpu`, `memory`, and
`ephemeral-storage`. The MCP config is an object with a `mcpServers` map. Each
server declares either an HTTP(S) `url` (no inline credentials, query or
fragment) or a stdio `command` (binary name or absolute Box path) and optional
`args`. Stdio defaults to `execution: "box"`; HTTP doesn't take `execution`
or `args`. Either transport can specify a `credentialRef` name and a `direct`
or `deferred` `exposure`. No `headers`, `env`, or inline Secret fields are
accepted. Use credential references instead of embedding credentials in text,
URLs, or arguments. Validation blocks known private paths, private-key markers,
and explicit secret fields in supported metadata; it is not a secret scanner
for arbitrary scripts, Markdown, URL path segments, or binary assets.

```sh
a8s-agent validate --source ./my-agent
a8s-agent build --source ./my-agent --output ./my-agent.oci
a8s-agent inspect --layout ./my-agent.oci
a8s-agent materialize --layout ./my-agent.oci --digest sha256:<OCI-manifest-hex> --output ./version
```

In the last example, replace `sha256:<OCI-manifest-hex>` with the `digest`
returned by build or inspect, rather than `manifestDigest`. Build and
materialize require a new destination in a trusted, existing parent directory.
For build, choose an output outside the source tree. Safe no-follow reads and
atomic no-replace publication are supported on Linux and macOS on filesystems
that support the required rename flags. Do not edit the source during build.

The layout is OCI Image Layout 1.0.0 with a single `package` tag. Its OCI config
is the canonical `a8s.package/v2` JSON manifest and its single uncompressed tar
layer contains exactly the declared files. `manifestDigest` is the config blob
SHA-256; `digest` is the OCI image manifest SHA-256. File paths are sorted,
permissions become `0444` or `0555`, and source timestamps, owners, and other
mode bits are not encoded. File digests cover exact bytes: even a source YAML
comment changes the artifact, although the parsed SandboxSpec is normalized.
Both inspect and materialize verify the whole layer, per-file hashes, and the
reconstructed manifest. Materialize publishes read-only files and directories
plus `a8s-package.json` only on success. The materialized directory is a
runtime artifact, not a build source.
EOF
