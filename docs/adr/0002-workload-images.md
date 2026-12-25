# 0002. Build workload images natively for amd64 and arm64, tag them by their inputs, pin them by digest

* **Status:** Accepted (platform plan Step K.0; approved by the owner on 2026-12-20)
* **Date:** 2026-12-20
* **Roadmap step:** K.0 decides, K.1 builds the first pipeline (platform plan "Detour": the first workloads image
  build moved from E.2 to K.1)

## Context
Until now this repository shipped only manifests. `examples/11-kafka-markets` is the first unit with its own code:
Rust services linked against librdkafka, and a React SPA served by a Rust BFF. Every later unit (`apps/`, `mcp/`,
`services/`, `harnesses/`) needs the same pipeline, so it is decided once.

Constraints:
* **Multi-arch is a rule** (AGENTS.md rule 4). The kind host is an arm64 Mac mini; EKS node groups may be amd64 or
  Graviton.
* **GitHub-hosted runners only** (platform D18). `ubuntu-24.04-arm` is a standard runner for private repositories,
  so arm64 builds can run natively. Under QEMU, a Rust build with vendored OpenSSL, curl and librdkafka takes tens
  of minutes.
* **Pulling private packages.** kind nodes authenticate to GHCR at the kubelet level (`kind/kind-config.yaml`), so
  private packages pull without `imagePullSecrets`. This repository and its packages are public since 2026-12-24
  (platform Step 0.8c), so that is no longer needed.
* **Platform precedent** (`build-images.yml`): build on every branch push, then on `main` open a digest-update PR
  with a fine-grained token. That flow needs a bot token. A squash merge also rebuilds the same source and, without
  reproducible builds, gets a new digest, so `main` churns.
* **The ruleset requires `ci-ok`** on the head commit of every PR. Commits pushed with `GITHUB_TOKEN` don't trigger
  workflows.

## Decision
1. **Names.** `ghcr.io/archistrate/workloads/<path>`, where `<path>` is the unit's repository path
   (`apps/kafka-console`, `services/market-sim`) or `examples/<NN-name>/<image>` for examples. The packages are
   public, like the repository (since 0.8c).
2. **Declaration.** Each unit or example lists its images in an `images.yaml`: name, build context, Dockerfile,
   target, and the **input paths** that make up the image (for example its crate directories, the root `Cargo.toml`
   and `Cargo.lock`, and its Dockerfile).
3. **Tag = hash of the inputs.** `inputs-<12 hex>` is the SHA-256 of the Git tree hashes of the input paths. A build
   is skipped when that tag already exists. Tags are immutable: never overwritten, never `latest`. The commit goes
   into the OCI label `org.opencontainers.image.revision`. Squash-merging a branch leaves the input trees unchanged,
   so `main` reuses the branch's images and their digests.
4. **Native multi-arch.** A matrix job builds on `ubuntu-24.04` (amd64) and `ubuntu-24.04-arm` (arm64) and pushes by
   digest. A merge job runs `docker buildx imagetools create` to publish the manifest list under the tag. There is no
   QEMU for compiled code. buildx attaches an SBOM and provenance (`mode=max`) to each image. Signing (cosign keyless)
   is deferred until admission policy can verify it.
5. **Pin by digest, pinned by a human.** Manifests reference images only as `name@sha256:…` (kustomize `images:` with
   `digest:`).
   * `scripts/images/pin.sh <dir>` computes the inputs tag, waits until it exists, and writes its digest.
   * The developer commits the result, which is a normal commit, so `ci-ok` runs on it.
   * `ci-ok` fails when a manifest image has no digest, or its digest isn't the digest of its current inputs tag.
     "Run `scripts/images/pin.sh`" is the fix.
   * No bot token, no digest PRs.
6. **Base images and patches.** Every `FROM` is pinned by digest. A base-image update (Dependabot) changes an input,
   so it produces a new tag, and the PR is pinned like any other. There are no silent weekly rebuilds.
7. **Runtime shape.** Non-root, a read-only root filesystem, and distroless bases where the language allows
   (`gcr.io/distroless/cc-debian12:nonroot` for Rust).
8. **Licenses.** `cargo deny check licenses` (and the npm equivalent for UIs) runs in CI with an allow-list. Each image
   carries the generated third-party notices of what it links statically (for example librdkafka, OpenSSL, curl and
   zstd) under `/usr/share/doc/<image>/`.
   A Java archive is outside both checks (added in platform Step K.7b): list what it bundles, with licenses, in a file
   next to the Dockerfile, and let the image build fail if the archive contains anything else
   (`examples/11-kafka-markets/connect/`).

9. **Build cache** (added in platform Step K.2a, 2026-12-20). Each Dockerfile compiles its dependencies in their
   own layer, keyed only by the lock files: `cargo chef cook` for Rust (librdkafka, OpenSSL, curl and zstd are most of
   the build time), `npm ci` for UIs. The images workflow keeps the layers in BuildKit's GitHub Actions cache, one
   scope per image × architecture (`--cache-to type=gha,mode=max`). A branch reads only its own and `main`'s cache
   entries, so a push to `main` rebuilds every image whose inputs changed with a cache-only output: nothing is pushed
   or tagged, and the next branch starts warm. Tags and digest pins are unchanged. Images are release builds on every
   branch (owner decision: the tested digest is the deployed digest); the release profile has no LTO, to keep our
   own crates' compile short. Measured: a cold build took 7–8.5 minutes per architecture, a warm rebuild after a
   source change 1.6–2.5 minutes.

10. **One Cargo workspace per independently released image set** (added in platform Step E.2, 2026-12-23). The root
    `Cargo.toml` and `Cargo.lock` are inputs of the 11-kafka-markets images. A new member of the root workspace would
    change both, so an unrelated example would rebuild, re-pin and redeploy that lab. An example or unit that shares
    no crate with the root workspace is therefore its own workspace: an empty `[workspace]` table and its own
    `Cargo.lock`, next to its code. `scripts/rust.sh` (CI) checks every workspace against the one `deny.toml`. The
    cost is that dependency versions are declared per workspace.

## Consequences
* **Builds.** A branch push builds only images whose inputs changed. Merging never rebuilds an image that is pushed,
  so the tested digest is the deployed digest; `main` only refreshes the build cache (decision 9).
* **No secret is needed** beyond `GITHUB_TOKEN` (`packages: write`). The platform's digest-PR flow stays as it is.
  This repository diverges from it on purpose, and the platform can adopt this scheme later.
* **The input lists must be complete.** If an input path is missing from `images.yaml`, a change to it doesn't
  produce a new tag. CI checks that every path a Dockerfile `COPY`s is covered.
* **Pinning is a manual step.** One script, but a missing pin fails CI loudly instead of deploying a stale image.
* **Visibility.** A new package starts private: make it public by hand, or nobody else can run the example. Images that
  bundle non-open-source software stay private, as in ADR 0001.

## References
* Platform plan, Detour and Step K.1; platform `.github/workflows/build-images.yml`
  (precedent); `kind/kind-config.yaml` (node-level GHCR auth)
* `examples/11-kafka-markets/DESIGN.md` §10; ADR 0001
