# libs

Shared libraries: `rust/` (`ae-mcp`, `ae-events`, `ae-auth`, `ae-testkit`), `go/`, `python/`. The root `Cargo.toml`
workspace, `go.work` and `pyproject.toml` (uv workspace) are added with the first library, and CI then runs
`cargo fmt --check` and `cargo clippy`.
