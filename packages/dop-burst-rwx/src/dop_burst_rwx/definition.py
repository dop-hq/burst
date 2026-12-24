"""RWX remote command wrapper, default YAML generator, and quoted-heredoc definition wrapper."""

from __future__ import annotations

import json
from typing import Any

import yaml

from dop_burst.plugin import EXIT_LINE_PREFIX, MARK_ENV, TIMEOUT_EXIT, TaskSpec

COPY_PREFIX = ".dop-burst-rwx-"
SCRIPT_END = "DOP_BURST_RWX_SCRIPT_END"


def shell_quote(word: str) -> str:
    """POSIX single-quote a shell word."""
    return "'" + word.replace("'", "'\\''") + "'"


def _end_body_statements(
    run_id: str, log_word: str | None, *, write_run_json: bool
) -> list[str]:
    """Cleanup marked leftover processes, drain/kill tee `$T`, and emit `burst: exit=<code>`."""
    lines = [
        (
            f'marked() {{ grep -lzxF "{MARK_ENV}=$1" /proc/[0-9]*/environ 2>/dev/null '
            f"| cut -d/ -f3 || true; }}"
        ),
        'B=$(marked "$M")',
        "k=0",
        'names=""',
        (
            'for p in $B; do c=$(tr -d "\\n" < "/proc/$p/comm" 2>/dev/null) || continue; '
            'k=$((k+1)); case ", $names, " in *", $c, "*) ;; *) names="${names:+$names, }$c" ;; '
            "esac; done"
        ),
        (
            'if [ -n "$B" ]; then kill $B 2>/dev/null || true; '
            'for i in 1 2 3 4 5 6 7 8 9 10; do B=$(marked "$M"); '
            'if [ -z "$B" ]; then break; fi; sleep 0.2; done; '
            'B=$(marked "$M"); if [ -n "$B" ]; then kill -9 $B 2>/dev/null || true; fi; fi'
        ),
        (
            'if [ -n "${T:-}" ]; then for i in 1 2 3 4 5 6 7 8 9 10; do '
            'if ! kill -0 "$T" 2>/dev/null; then break; fi; sleep 0.2; done; '
            'kill "$T" 2>/dev/null || true; wait "$T" 2>/dev/null || true; fi'
        ),
    ]
    if write_run_json:
        lines.append(
            'TREE=$(cat "$RWX_ARTIFACTS/run/tree.txt" 2>/dev/null | tr -d "\\r\\n" || true)'
        )
        lines.append(
            "END_TS=$(date +%s); DUR=$((END_TS - START_TS)); "
            'python3 -c \'import json, pathlib, sys; '
            'p = pathlib.Path(sys.argv[1]); '
            'd = json.loads(p.read_text()) if p.is_file() else {}; '
            'd = d if isinstance(d, dict) else {}; '
            'd.update({"exit_code": int(sys.argv[2]), "duration_seconds": int(sys.argv[3]), '
            '"tree": sys.argv[4] or d.get("tree")}); '
            'p.write_text(json.dumps(d) + "\\n")\' '
            '"$RWX_ARTIFACTS/run/run.json" "$s" "$DUR" "$TREE" 2>/dev/null || '
            'printf \'{"exit_code": %d, "duration_seconds": %d, "tree": "%s"}\\n\' '
            '"$s" "$DUR" "$TREE" > "$RWX_ARTIFACTS/run/run.json"'
        )
    lines.extend(
        [
            f"R={shell_quote(run_id)}",
            f'X="{EXIT_LINE_PREFIX}$s run=$R (body ended, $k processes left"',
            'if [ -n "$names" ]; then X="$X and ended: $names"; fi',
            'X="$X)"',
            # A leading newline keeps the line whole when the body's output did not end one.
            "printf '\\n%s\\n' \"$X\"",
        ]
    )
    if log_word is not None:
        lines.append(f"printf '\\n%s\\n' \"$X\" >> {log_word}")
    return lines


def _limited(command: str, timeout_seconds: int) -> str:
    """Prefix `command` so that it ends after `timeout_seconds`, keeping its process group."""
    return f"timeout --foreground -k 2 {timeout_seconds} {command}"


def _timeout_status(timeout_seconds: int) -> str:
    """Report a command that had to be killed (`137`) at its limit as timed out."""
    return (
        f'if [ "$s" -eq 137 ] && [ $((SECONDS - C)) -ge {timeout_seconds} ]; '
        f"then s={TIMEOUT_EXIT}; fi"
    )


def build_rwx_remote_line(task: TaskSpec, run_id: str) -> str:
    """Build the shell payload passed to RWX `--init cmd=...` / `e2e-cmd=...`.

    Covers known RWX runtime traps:
    - `unset CI` unless explicitly requested in `task.env`
    - `git add -A` so `git ls-files` sees renamed/moved files after RWX's working-tree-only patch
    - Throwaway index tree hash excluding `.rwx` written to `$RWX_ARTIFACTS/run/tree.txt`
    - Process substitution `> >(tee -a ...)` instead of `| tee` so orphan children cannot deadlock
    - `timeout` at `task.timeout_seconds`, so the task outlives its command and keeps artifacts
    - `/proc/*/environ` `DOP_BURST_MARK` cleanup + `run.json` + deterministic `burst: exit=<code>`
    """
    quoted_cmd = " ".join(shell_quote(arg) for arg in task.cmd)
    run_dir = '"$RWX_ARTIFACTS/run"'
    log_file = '"$RWX_ARTIFACTS/run/log.txt"'
    parts: list[str] = [
        "START_TS=$(date +%s)",
        f"mkdir -p {run_dir}",
    ]
    if "CI" not in task.env:
        parts.append("unset CI")
    for key, val in sorted(task.env.items()):
        parts.append(f"export {key}={shell_quote(val)}")
    parts.extend(
        [
            f"export DOP_BURST_ARTIFACTS={run_dir}",
            "export DOP_BURST_DEDICATED=1",
            "git add -A",
            "IDX=$(mktemp -u)",
            (
                '{ GIT_INDEX_FILE="$IDX" git add -A && '
                'GIT_INDEX_FILE="$IDX" git rm -r -q --cached --ignore-unmatch -- .rwx && '
                'GIT_INDEX_FILE="$IDX" git write-tree > "$RWX_ARTIFACTS/run/tree.txt"; } || true'
            ),
            'rm -f "$IDX"',
            "T=",
            'M="$$.$RANDOM"',
            "s=0",
            "C=$SECONDS",
            (
                f'{MARK_ENV}="$M" {_limited(quoted_cmd, task.timeout_seconds)} '
                f"> >(tee -a {log_file}) 2>&1 || s=$?"
            ),
            "T=$!",
            _timeout_status(task.timeout_seconds),
            *_end_body_statements(run_id, log_file, write_run_json=True),
            'exit "$s"',
        ]
    )
    return "; ".join(parts)


def generate_default_ci_yml(repo_https_url: str, *, base_image: str = "ubuntu:24.04") -> str:
    """Generate a Compute-Optimized RWX definition using `${{ event.git.sha }}`."""
    return (
        "on:\n"
        "  cli:\n"
        "    init:\n"
        "      commit-sha: ${{ event.git.sha }}\n"
        '      cmd: "echo no cmd"\n'
        '      e2e-cmd: "echo no cmd"\n'
        '      cpus: "4"\n'
        '      e2e-cpus: "4"\n'
        '      run-timeout: "30m"\n'
        '      e2e-timeout: "20m"\n'
        "\n"
        "base:\n"
        f"  image: {base_image}\n"
        "  config: rwx/base 1.2.2\n"
        "\n"
        "tasks:\n"
        "  - key: code\n"
        "    call: git/clone 2.4.1\n"
        "    with:\n"
        f"      repository: {json.dumps(repo_https_url)}\n"
        "      ref: ${{ init.commit-sha }}\n"
        "      github-token: ${{ github.token }}\n"
        "      preserve-git-dir: true\n"
        "\n"
        "  - key: run\n"
        "    use: code\n"
        "    runner:\n"
        "      cpus: ${{ init.cpus }}\n"
        "    timeout: ${{ init.run-timeout }}\n"
        "    run: |\n"
        "      unset CI\n"
        "      ${{ init.cmd }}\n"
        "\n"
        "  - key: e2e\n"
        "    use: code\n"
        "    runner:\n"
        "      cpus: ${{ init.e2e-cpus }}\n"
        "    timeout: ${{ init.e2e-timeout }}\n"
        "    run: |\n"
        "      unset CI\n"
        "      ${{ init.e2e-cmd }}\n"
    )


def wrap_custom_script(script: str, run_id: str, timeout_seconds: int) -> str:
    """Wrap a custom task `run:` script in a single-quoted heredoc + cleanup + exit line."""
    body = script.rstrip("\n")
    lines = [
        "T=",
        'M="$$.$RANDOM"',
        "F=$(mktemp)",
        f"cat > \"$F\" <<'{SCRIPT_END}'",
        body,
        SCRIPT_END,
        "s=0",
        "C=$SECONDS",
        f'{MARK_ENV}="$M" {_limited('bash -e -o pipefail "$F"', timeout_seconds)} || s=$?',
        _timeout_status(timeout_seconds),
        'rm -f "$F"',
        *_end_body_statements(run_id, None, write_run_json=False),
        'exit "$s"',
        "",
    ]
    return "\n".join(lines)


def wrap_custom_definition(
    yaml_text: str, timeout_seconds: int, task_timeout_minutes: int, run_id: str
) -> tuple[str, list[str]]:
    """Wrap every task with a `run:` field in an arbitrary RWX YAML definition."""
    doc: Any = yaml.safe_load(yaml_text)
    if not isinstance(doc, dict) or not isinstance(doc.get("tasks"), list):
        raise ValueError("RWX definition has no tasks list")
    keys: list[str] = []
    for task in doc["tasks"]:
        if not isinstance(task, dict) or "run" not in task:
            continue
        task["run"] = wrap_custom_script(str(task["run"]), run_id, timeout_seconds)
        task["timeout"] = f"{task_timeout_minutes}m"
        keys.append(str(task.get("key", f"task-{len(keys)}")))
    if not keys:
        raise ValueError("RWX definition has no task with a run: script to watch")
    dumped = yaml.safe_dump(doc, sort_keys=False, width=10_000)
    return dumped, keys
