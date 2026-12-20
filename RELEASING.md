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
   such as `v0.11.0`.

If only one upload fails, run the failed jobs again. Files that were already
uploaded are skipped.

## Once, before the first release

PyPI already trusts `publish.yml` with the environment `pypi`. crates.io needs
the first version by hand, before it can trust the workflow:

1. Create a token at <https://crates.io/settings/tokens> with the scope
   `publish-new`, and run `cargo login`.
2. On a clean checkout of `master`, after CI passed, run
   `cargo publish -p oceldb`. Then delete the token.
3. In the settings of the crate, add a trusted publisher for GitHub: owner
   `sebmne`, repository `oceldb`, workflow `publish.yml`, environment
   `crates-io`.
4. Publish the GitHub release. The workflow uploads the Python package and
   skips the crate, as its version exists.
