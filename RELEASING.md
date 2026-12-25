# Releasing

The crate and the Python package have the same version, which is in
`Cargo.toml` under `[workspace.package]`. Publishing a GitHub release uploads
both. A published version can never be replaced, only yanked.

## Every release

1. Set the version in `Cargo.toml` and run `cargo check` to update
   `Cargo.lock`. Until 1.0, raise the minor version for breaking changes.
2. Merge to `master` and wait for CI.
3. Optional: run the workflow **Publish** by hand on `master`. It builds and
   tests all packages without uploading them.
4. Publish a GitHub release from `master` with the tag `v` and the version,
   such as `v0.12.0`.

If only one upload fails, run the failed jobs again. Files that were already
uploaded are skipped.

## Access

The workflow needs no tokens. PyPI and crates.io each have a trusted publisher
for the repository `sebmne/oceldb` and the workflow `publish.yml`, with the
environment `pypi` on PyPI and `crates-io` on crates.io.
