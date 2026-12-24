# API

A backend distribution builds against one module, `dop_burst.plugin`, and imports nothing else from `dop-burst`.
Every other module of `dop-burst` is private and may change without notice.
The API is provisional while `dop-burst` is at `0.x`; minor releases may change it with a `CHANGELOG.md` entry and a `CONTRACT_VERSION` bump.
`dop_burst.testing` ships `FakeBurstBackend` and `BACKEND_CONTRACT_CHECKS` to verify every backend against the same contract.

Import each symbol below from `dop_burst.plugin`, never from the internal module that defines it.

::: dop_burst.protocols
    options:
      members:
        - CONTRACT_VERSION
        - REMOTE_FAILED_EXIT
        - CANCELLED_EXIT
        - TIMEOUT_EXIT
        - WATCHDOG_GRACE_SECONDS
        - SETUP_RESERVE_SECONDS
        - RUN_RESERVE_SECONDS
        - TaskSpec
        - WorkspaceBundle
        - BurstJobRequest
        - BurstHandle
        - TaskOutcome
        - BurstPoll
        - ExternalCostReading
        - BurstBackend

::: dop_burst.wrapper
    options:
      members:
        - MARK_ENV
        - EXIT_LINE_PREFIX
        - build_wrapper_script
        - parse_exit_line

::: dop_burst.bundle
    options:
      members:
        - unpack_and_verify_bundle

::: dop_burst.policy
    options:
      members:
        - https_clone_url
