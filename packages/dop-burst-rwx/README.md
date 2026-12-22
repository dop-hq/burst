# dop-burst-rwx

RWX Cloud `BurstBackend` plugin (`rwx`) for `dop-burst`.

Wraps the `rwx` CLI with Compute-Optimized runner sizing, 60 s minimum-billed pricing, fail-closed `rwx billing usage` checks across month boundaries, `.rwx/` tree-hash exclusion, git-index staging after RWX patches, `unset CI`, process-mark orphan cleanup without `| tee` deadlocks, quoted-heredoc custom definition wrapping, and full un-truncated artifact downloads.
