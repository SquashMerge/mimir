#!/bin/sh
set -eu
compile_third_party() (
    # Keep newly created caches owner-writable only, even under a shared umask.
    umask 022
    # Skip interpreter startup hooks and compile with the target venv's Python.
    "$1/bin/python" -I -S -B - "$1" <<'PY'
import os
import py_compile
import sys
import sysconfig

# Before Python 3.14, -S leaves sys.prefix pointing at the base interpreter.
paths = sysconfig.get_paths(vars={"base": sys.argv[1], "platbase": sys.argv[1]})
compiled = 0
for site in sorted({paths["purelib"], paths["platlib"]}):
    for directory, dirs, files in os.walk(site):
        if directory == site:
            # The installed wheel identity rejects bytecode in these trees.
            dirs[:] = [name for name in dirs if name not in {"mimir", "mimir_cultivate"}]
        for name in files:
            if not name.endswith(".py"):
                continue
            try:
                py_compile.compile(
                    os.path.join(directory, name),
                    doraise=True,
                    invalidation_mode=py_compile.PycInvalidationMode.TIMESTAMP,
                )
            except py_compile.PyCompileError as exc:
                # Some wheels bundle templates or tests for other Python versions.
                print(exc, file=sys.stderr)
            else:
                compiled += 1
if not compiled:
    raise SystemExit(f"No third-party Python files compiled in {sys.argv[1]}")
print(f"Compiled {compiled} third-party Python files in {sys.argv[1]}")
PY
)

# The Dockerfile uses this entry point as the controller venv's owner.
if [ "${1:-}" = --compile-third-party ]; then
    compile_third_party "$2"
    exit 0
fi

install_pytest_guard() {
    # Both exact wheels carry these assets, including in source-free PyPI
    # images. Never execute the builder checkout's helper or startup hook.
    /opt/mimir-worklink/venv/bin/python -c '
import pathlib
import mimir
import mimir_cultivate
import shutil
Path = pathlib.Path
guard = Path("/opt/mimir-worklink/pytest-guard")
for directory in ("bin", "python"):
    (guard / directory).mkdir(parents=True, exist_ok=True)
assets = Path(mimir_cultivate.__file__).parent / "docker/pytest_guard"
for name in ("pytest", "worklink-job", "worklink_pytest.py", "worklink_pytest_args.py", "sitecustomize.py"):
    target = guard / ("bin" if name in ("pytest", "worklink-job") else "python") / name
    shutil.copyfile(assets / name, target)
    target.chmod(0o755 if name in ("pytest", "worklink-job") else 0o644)
for name in ("heavy_run.sh", "heavy_run.py"):
    target = guard / name
    shutil.copyfile(Path(mimir.__file__).parent / "heavy_run" / name, target)
    target.chmod(0o644)
'
}
if [ "${MIMIR_INSTALL_MODE:-}" = pypi ]; then
    python3 /opt/cultivate-docker/verify_wheels.py /opt/mimir-worklink/wheels \
        "$MIMIR_VERSION" "$MIMIR_AGENT_WHEEL" "$MIMIR_AGENT_SHA256" \
        "$MIMIR_CULTIVATE_WHEEL" "$MIMIR_CULTIVATE_SHA256" \
        > /opt/mimir-worklink/executor-install-identity.json
    python3 -m venv /opt/mimir-worklink/venv
    /opt/mimir-worklink/venv/bin/pip install --no-cache-dir --upgrade pip
    # Match the controller's CPU-only local embeddings dependency.
    case ",${MIMIR_EXTRAS}," in *,local-embeddings,*)
        /opt/mimir-worklink/venv/bin/pip install --no-cache-dir 'torch==2.16.0+cpu' \
            --extra-index-url https://download.pytorch.org/whl/cpu ;;
    esac
    /opt/mimir-worklink/venv/bin/pip install --no-cache-dir --no-deps 'uv==0.11.12'
    ln -sf /opt/mimir-worklink/venv/bin/uv /usr/local/bin/uv
    # Populate the root-owned seed cache without needing a source checkout.
    UV_CACHE_DIR=/opt/mimir-worklink/uv-cache /opt/mimir-worklink/venv/bin/uv pip install \
        --python /opt/mimir-worklink/venv/bin/python \
        "/opt/mimir-worklink/wheels/$MIMIR_AGENT_WHEEL[${MIMIR_EXTRAS}]" \
        "/opt/mimir-worklink/wheels/$MIMIR_CULTIVATE_WHEEL"
    compile_third_party /opt/mimir-worklink/venv
    /opt/mimir-worklink/venv/bin/python -c 'from mimir_cultivate.install_identity import write_startup_hooks, EXECUTOR_HOOKS, executor_identity; write_startup_hooks(EXECUTOR_HOOKS); executor_identity()'
    install_pytest_guard
    chown -R root:root /opt/mimir-worklink
    chmod -R go-w /opt/mimir-worklink
    exit 0
fi
git check-ref-format "$MIMIR_GIT_REF"
git init /opt/mimir-worklink/source
git -C /opt/mimir-worklink/source remote add origin "$MIMIR_GIT_URL"
git -C /opt/mimir-worklink/source fetch --no-tags --depth=1 origin "$MIMIR_EXECUTOR_COMMIT" \
    || git -C /opt/mimir-worklink/source fetch --no-tags --depth=1 origin "$MIMIR_GIT_REF"
test "$(git -C /opt/mimir-worklink/source rev-parse FETCH_HEAD)" = "$MIMIR_EXECUTOR_COMMIT"
git -C /opt/mimir-worklink/source checkout --detach FETCH_HEAD
test "$(git -C /opt/mimir-worklink/source rev-parse HEAD)" = "$MIMIR_EXECUTOR_COMMIT"
test -z "$(git -C /opt/mimir-worklink/source status --porcelain=v1)"
printf '%s\n' "$MIMIR_EXECUTOR_COMMIT" > /opt/mimir-worklink/executor-source-commit
rm -rf /opt/mimir-worklink/source/.git
python3 -m venv /opt/mimir-worklink/venv
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --upgrade pip
# worker_exec never embeds: keep the controller's local model stack out of
# this separate executor venv while retaining all other requested extras.
MIMIR_EXTRAS="$(python3 -c 'print(",".join(extra for extra in __import__("os").environ.get("MIMIR_EXTRAS", "").split(",") if extra and extra != "local-embeddings"))')"
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir "mimir-agent[${MIMIR_EXTRAS}]"
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir 'pypdf>=6.16'
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --no-deps /opt/mimir-worklink/source
# Cultivate comes from the same verified tree as the core overlay, never an index:
# --no-deps keeps its exact mimir-agent pin from replacing the overlaid core.
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --no-deps /opt/mimir-worklink/source/plugins/cultivate
/opt/mimir-worklink/venv/bin/pip install --no-cache-dir uv
ln -sf /opt/mimir-worklink/venv/bin/uv /usr/local/bin/uv
UV_CACHE_DIR=/opt/mimir-worklink/uv-cache uv sync --directory /opt/mimir-worklink/source \
    --locked --extra dev --extra bench --no-install-workspace
rm -rf /opt/mimir-worklink/source/.venv
rm -rf /opt/mimir-worklink/source
install_pytest_guard
chown -R root:root /opt/mimir-worklink
chmod -R go-w /opt/mimir-worklink
