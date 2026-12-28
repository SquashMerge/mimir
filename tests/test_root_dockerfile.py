"""Validation for the published runtime image (``./Dockerfile``).

The repo root ``Dockerfile`` is the canonical mimir image. These checks keep
operationally-relied-on CLI tools present and the apt layer hygienic so a clean
rebuild can't silently drop them.
"""

from __future__ import annotations

import os
import re
import shlex
import shutil
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock, call

import pytest

FACTORY_VERSION = "0.15.1"
OPENCODE_VERSION = "2.5.1"
from mimir.plugin_dockerfile import main as assemble_main, verify_pins

DOCKERFILE = Path(__file__).resolve().parents[1] / "Dockerfile"
ROOT = DOCKERFILE.parent


def _text() -> str:
    root = DOCKERFILE.read_text(encoding="utf-8")
    fragments = ROOT / "plugins/cultivate/mimir_cultivate/docker"
    return root + "\n" + "\n".join((fragments / name).read_text(encoding="utf-8") for name in (
        "base.sh", "users.sh", "executor.sh", "controller.sh", "bootstrap.sh", "service.sh"
    ))


def test_trusted_fragment_preserves_pre_extraction_instruction_contract() -> None:
    fixture = (ROOT / "tests/fixtures/cultivate_docker_pre_extraction.txt").read_text()
    assert "b421db2550853af57ba7c579d358fd62b036977c05ac177a4bd653d32d3b16f4" in fixture
    blocks = fixture.split("\n\n")
    assert len(blocks) == 6
    source = ROOT / "plugins/cultivate/mimir_cultivate/docker"
    root = DOCKERFILE.read_text()
    assert "COPY plugins/cultivate/mimir_cultivate/docker/ /opt/cultivate-docker/" in root
    names = ("base.sh", "users.sh", "executor.sh", "bootstrap.sh", "service.sh")
    invocations = [root.index(f"sh /opt/cultivate-docker/{name}") for name in names]
    assert invocations == sorted(invocations)
    assert root.index("USER root\nARG MIMIR_GIT_URL") < invocations[2] < root.index("USER mimir", invocations[2])
    # controller.sh is new since the extraction: it runs as mimir, after the
    # root worker build and before the bootstrap that needs the plugin installed.
    controller = root.index("sh /opt/cultivate-docker/controller.sh")
    assert root.index("USER mimir", invocations[2]) < controller < invocations[3]
    assert root.index("COPY deploy/s6-overlay/s6-rc.d/") < invocations[4] < root.index('ENTRYPOINT ["/init"]')
    assert f"ARG FACTORY_VERSION={FACTORY_VERSION}" in root
    assert "ARG FACTORY_VERSION=0.10.16" in fixture  # Historical snapshot; pins have since advanced.

    def normal(text: str) -> str:
        text = " ".join(text.replace("\\\n", " ").replace('"', "").replace("'", "").split())
        return (text.replace("opencode-ai@1.18.21", f"@opencode/cli@{OPENCODE_VERSION} @openai/codex@0.139.0")
                .replace("opencode-feature-factory@", "opencode2-feature-factory@")
                .replace("opencode-project-memory@0.1.0 opencode-openai-codex-auth@4.4.0 opencode-anthropic-auth@0.0.13",
                         "@devtheops/opencode-plugin-otel@2.1.0"))

    baseline = (
        blocks[0], blocks[1], blocks[2] + "\n" + blocks[3], blocks[4], blocks[5]
    )
    # Each entry is an instruction or complete command/argument sequence, not a
    # bag of keywords: its presence and order must hold in both the original
    # inlined block and the build script invoked at that root stage.
    operations = (
        ("apt-get update", "apt-get install -y --no-install-recommends",
         "ca-certificates curl gnupg git jq procps ripgrep xz-utils",
         "poppler-utils tesseract-ocr tesseract-ocr-eng libjemalloc2",
         "curl -fsSL https://deb.nodesource.com/setup_${NODE_VERSION}.x | bash -",
         "apt-get install -y --no-install-recommends nodejs",
           "npm install --global --prefix /opt/mimir-opencode", f"@opencode/cli@{OPENCODE_VERSION}", "@openai/codex@0.139.0",
          "feature-factory@${FACTORY_VERSION}", "opencode2-feature-factory@${FACTORY_VERSION}",
           "apt-get clean", "rm -rf /var/lib/apt/lists/*"),
        ("groupadd --gid 1001 mimir", "groupadd --gid 1002 worklink",
         "useradd --create-home --uid 1001 --gid mimir --groups worklink --shell /bin/bash mimir",
         "useradd --no-create-home --uid 1002 --gid worklink --home-dir /nonexistent --shell /usr/sbin/nologin worklink",
         "chmod 0700 /home/mimir", "install -d -o root -g root -m 0711 /var/lib/mimir-worklink",
         "install -d -o root -g mimir -m 0771 /var/lib/mimir-worklink/checkouts",
         "install -d -o root -g mimir -m 0771 /var/lib/mimir-worklink/repo-test-checkouts",
         "install -d -o root -g mimir -m 0771 /var/lib/mimir-worklink/opencode-checkouts",
         "install -d -o root -g worklink -m 0710 /var/lib/mimir-worklink/homes"),
        ("git check-ref-format $MIMIR_GIT_REF", "git init /opt/mimir-worklink/source",
         "git -C /opt/mimir-worklink/source remote add origin $MIMIR_GIT_URL",
         "git -C /opt/mimir-worklink/source fetch --no-tags --depth=1 origin $MIMIR_EXECUTOR_COMMIT",
         "git -C /opt/mimir-worklink/source fetch --no-tags --depth=1 origin $MIMIR_GIT_REF",
         "git -C /opt/mimir-worklink/source rev-parse FETCH_HEAD",
         "git -C /opt/mimir-worklink/source checkout --detach FETCH_HEAD",
         "git -C /opt/mimir-worklink/source rev-parse HEAD",
         "git -C /opt/mimir-worklink/source status --porcelain=v1",
         "printf %s\\n $MIMIR_EXECUTOR_COMMIT > /opt/mimir-worklink/executor-source-commit",
         "rm -rf /opt/mimir-worklink/source/.git", "python3 -m venv /opt/mimir-worklink/venv",
         "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --upgrade pip",
         "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir mimir-agent[${MIMIR_EXTRAS}]",
         "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir pypdf>=6.16",
         "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --no-deps /opt/mimir-worklink/source",
         "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir uv",
         "ln -s",
         "UV_CACHE_DIR=/opt/mimir-worklink/uv-cache uv sync --directory /opt/mimir-worklink/source",
         "--locked --extra dev --extra bench --no-install-workspace",
         "rm -rf /opt/mimir-worklink/source/.venv", "rm -rf /opt/mimir-worklink/source",
         "chown -R root:root /opt/mimir-worklink", "chmod -R go-w /opt/mimir-worklink"),
        ("mimir opencode-bootstrap --home /home/mimir",),
        ("install -d -o root -g root -m 0755 /usr/local/libexec",
         "chmod 0755 /usr/local/libexec/worklink-execd",
         "/etc/s6-overlay/s6-rc.d/mimir/run"),
    )
    for name, original, expected in zip(names, baseline, operations, strict=True):
        if name == "bootstrap.sh":
            assert "opencode-bootstrap" not in (source / name).read_text()
            continue  # Native service-owned configuration replaces image-time agent seeding.
        original_text = normal(original).replace("mimir.worklink.worker_exec", "mimir_cultivate.worklink.worker_exec")
        script_text = normal((source / name).read_text())
        for text in (original_text, script_text):
            start = 0
            for operation in expected:
                found = text.find(operation, start)
                assert found >= 0, f"{name}: missing or reordered instruction {operation!r}"
                start = found + len(operation)
        if name == "service.sh":
            for path in ("watchdog", "worklink-execd"):
                assert f"/etc/s6-overlay/s6-rc.d/{path}/run" in original_text
                assert f"/etc/s6-overlay/s6-rc.d/{path}/run" in script_text
            assert "exec /opt/mimir-worklink/venv/bin/python -m mimir_cultivate.worklink.worker_exec $@" in original_text
            assert "exec /opt/mimir-worklink/venv/bin/python -m mimir_cultivate.worklink.worker_exec $@" in script_text

    def steps(text: str) -> list[str]:
        text = re.sub(r"\\\n\s*", " ", text)
        text = text.replace("mimir.worklink.worker_exec", "mimir_cultivate.worklink.worker_exec")
        text = re.sub(r"(?m)^\s*(?:#.*|ENV .*|ARG .*)$", "", text)
        text = text.replace("&&", "\n").replace("||", "\n").replace(";", "\n")
        commands = []
        for line in text.splitlines():
            command = re.sub(r"^\s*RUN\s+", "", line).strip().strip("{} ")
            command = command.replace('"', "").replace("'", "")
            command = command.removeprefix("then ")
            if not command or command in {"set -eu", "fi"} or command.startswith("#!/"):
                continue
            if command.startswith("if [ ") or command == "then":
                continue
            commands.append(" ".join(command.split()))
        return commands

    for name, original in zip(names, baseline, strict=True):
        if name == "bootstrap.sh":
            continue  # Replaced by independent native daemon preparation.
        expected_steps = steps(original)
        script = (source / name).read_text()
        if name == "base.sh":
            script = "apt-get update" + script.split("apt-get update", 1)[1]
            # Project only the legacy branch when comparing the historical oracle.
            before, claude = script.split('if [ "${MIMIR_WORKLINK_HOST:-opencode}" = claude_code ]; then', 1)
            script = before + claude.split("\nfi\n", 1)[1]
        if name == "executor.sh":
            script = "git check-ref-format" + script.split("git check-ref-format", 1)[1]
        if name == "service.sh":
            before, selected = script.split('if [ "$(cat /opt/cultivate-docker/worklink-host)" = claude_code ]; then', 1)
            legacy = selected.split("\nelse\n", 1)[1]
            script = before + legacy.replace("\nfi\n", "\n", 1)
        actual_steps = steps(script)
        if name == "base.sh":
            # Common developer tools were added after the historical extraction.
            old = "xz-utils poppler-utils"
            new = "xz-utils lsof file unzip less make netcat-openbsd iproute2 psmisc poppler-utils"
            expected_steps = [step.replace(old, new) for step in expected_steps]
            # The formatter's fail-closed network sandbox requires libseccomp.
            expected_steps = [step.replace("libjemalloc2", "libjemalloc2 libseccomp2")
                              for step in expected_steps]
            # The container-owned Codex login uses a pinned CLI in the image.
            expected_steps = [normal(step) for step in expected_steps]
            # The headless factory now installs separately without its optional
            # TUI peers. Runtime/telemetry still use normal peer resolution.
            npm_index = next(i for i, step in enumerate(expected_steps) if step.startswith("npm install "))
            expected_steps[npm_index:npm_index + 1] = [
                f"npm install --global --prefix /opt/mimir-opencode @opencode/cli@{OPENCODE_VERSION} "
                "@openai/codex@0.139.0 @devtheops/opencode-plugin-otel@2.1.0",
                "npm install --global --prefix /opt/mimir-opencode --legacy-peer-deps "
                "feature-factory@${FACTORY_VERSION} opencode2-feature-factory@${FACTORY_VERSION}",
            ]
        if name == "executor.sh":
            # Intentional post-extraction changes, each pinned exactly:
            # 0. The executor never embeds; filter the controller-only extra.
            extra_install = "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir mimir-agent[${MIMIR_EXTRAS}]"
            expected_steps.insert(expected_steps.index(extra_install),
                'MIMIR_EXTRAS=$(python3 -c print(,.join(extra for extra in __import__(os).environ.get(MIMIR_EXTRAS, ).split(,) if extra and extra != local-embeddings)))')
            # 1. Cultivate is overlaid from the same verified tree as core, with
            #    --no-deps so its exact mimir-agent pin cannot replace the overlay.
            overlay = "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir --no-deps /opt/mimir-worklink/source"
            expected_steps.insert(expected_steps.index(overlay) + 1, overlay + "/plugins/cultivate")
            # 2. The uv link replaces a uv the scaffold image already installed.
            link = "ln -s /opt/mimir-worklink/venv/bin/uv /usr/local/bin/uv"
            expected_steps[expected_steps.index(link)] = link.replace("ln -s", "ln -sf")
            # 3. Image-owned pytest enforcement is installed before permissions
            #    are sealed, in both source and source-free wheel builds.
            expected_steps.insert(expected_steps.index("chown -R root:root /opt/mimir-worklink"),
                                  "install_pytest_guard")
        if name == "service.sh":
            # The installed daemon wrapper now sets its own umask (#2140).
            expected_steps = [step.replace("#!/bin/sh exec", "#!/bin/sh umask 022 exec")
                              for step in expected_steps]
            # The original single chmod is intentionally split so scaffold's
            # absent watchdog is optional. Both present services remain required.
            original_chmod = expected_steps.pop()
            assert original_chmod == (
                "chmod +x /etc/s6-overlay/s6-rc.d/mimir/run "
                "/etc/s6-overlay/s6-rc.d/watchdog/run /etc/s6-overlay/s6-rc.d/worklink-execd/run"
            )
            expected_steps += [
                "test -f /opt/cultivate-docker/opencode-enabled",
                "install -o root -g root -m 0755 /opt/cultivate-docker/worklink-opencode-service /usr/local/libexec/worklink-opencode-service",
                "install -o root -g root -m 0755 /opt/cultivate-docker/worklink-daemon-gate /usr/local/libexec/worklink-daemon-gate",
                "install -o root -g root -m 0755 /opt/cultivate-docker/worklink-opencode-login /usr/local/bin/worklink-opencode-login",
                "chmod +x /etc/s6-overlay/s6-rc.d/worklink-opencode/run",
                "chmod +x /etc/s6-overlay/s6-rc.d/mimir/run /etc/s6-overlay/s6-rc.d/worklink-execd/run",
                "chmod +x /etc/s6-overlay/s6-rc.d/watchdog/run",
            ]
        assert actual_steps == expected_steps, name


@pytest.mark.parametrize("extras,expected", [
    ("openai,mcp,local-embeddings", "mimir-agent[openai,mcp]"),
    ("local-embeddings,openai,local-embeddings,mcp", "mimir-agent[openai,mcp]"),
    ("openai,mcp", "mimir-agent[openai,mcp]"),
    ("local-embeddings", "mimir-agent[]"),
    ("", "mimir-agent[]"),
])
def test_executor_install_excludes_local_embeddings(extras, expected):
    script = (ROOT / "plugins/cultivate/mimir_cultivate/docker/executor.sh").read_text()
    assert "'torch==2.16.0+cpu'" in script
    assert "https://download.pytorch.org/whl/cpu" in script
    # Execute the real filter and install command, replacing only pip with an
    # argv recorder. No Git, venv creation, package install or cleanup runs.
    program = script.split('MIMIR_EXTRAS="$(', 1)[1]
    program = 'MIMIR_EXTRAS="$(' + program.split(
        "/opt/mimir-worklink/venv/bin/pip install --no-cache-dir 'pypdf", 1)[0]
    program = program.replace("/opt/mimir-worklink/venv/bin/pip", "record_install")
    program = 'record_install() { printf "%s\\n" "$@"; }\n' + program
    result = subprocess.run(["/bin/sh", "-eu", "-c", program], capture_output=True, text=True,
                            env={**os.environ, "MIMIR_EXTRAS": extras})
    assert result.returncode == 0, result.stderr
    assert result.stdout.splitlines() == ["install", "--no-cache-dir", expected]


def _run_instructions(text: str) -> list[str]:
    """Each ``RUN`` instruction's shell program, continuation lines kept."""
    programs, current = [], None
    for line in text.splitlines():
        if current is not None:
            current.append(line)
            if not line.rstrip().endswith("\\"):
                programs.append("\n".join(current))
                current = None
        elif line.startswith("RUN "):
            current = [line[4:]]
            if not line.rstrip().endswith("\\"):
                programs.append(current[0])
                current = None
    return programs


def test_pypi_compiles_third_party_as_each_venv_owner_before_identity() -> None:
    root = DOCKERFILE.read_text()
    programs = _run_instructions(root)
    controller, = (p for p in programs if "--compile-third-party" in p)
    assert 'if [ "$MIMIR_INSTALL_MODE" = pypi ]; then' in controller
    assert 'sh /opt/cultivate-docker/executor.sh --compile-third-party "$VIRTUAL_ENV"' in controller
    assert "ENV VIRTUAL_ENV=/home/mimir/venv" in root
    last_optional_install, = (p for p in programs if "$MIMIR_AGENT_WHEEL[claude-code]" in p)
    position = root.index("RUN " + controller)
    assert root.index(last_optional_install) < position < root.index("controller_identity()")
    assert root[:position].rsplit("\nUSER ", 1)[-1].splitlines()[0] == "mimir"

    executor, = (p for p in programs if "sh /opt/cultivate-docker/executor.sh;" in p)
    assert root[:root.index("RUN " + executor)].rsplit("\nUSER ", 1)[-1].splitlines()[0] == "root"
    script = (ROOT / "plugins/cultivate/mimir_cultivate/docker/executor.sh").read_text()
    _, pypi = script.split('if [ "${MIMIR_INSTALL_MODE:-}" = pypi ]; then\n', 1)
    pypi, source = pypi.split("\nfi\n", 1)
    compile_step = "compile_third_party /opt/mimir-worklink/venv"
    install = pypi.index('"/opt/mimir-worklink/wheels/$MIMIR_CULTIVATE_WHEEL"')
    assert install < pypi.index(compile_step) < pypi.index("executor_identity()")
    assert pypi.index("executor_identity()") < pypi.index("chmod -R go-w /opt/mimir-worklink")
    assert compile_step not in source


@pytest.mark.parametrize("valid", [True, False])
def test_wheel_preinstall_run_fails_closed_on_hash_mismatch(tmp_path, valid) -> None:
    import hashlib
    import zipfile

    scripts = tmp_path / "cultivate-docker"
    wheels = scripts / "wheels"
    wheels.mkdir(parents=True)
    staged = tmp_path / "worklink/wheels"
    names = ("mimir_agent-1.0-py3-none-any.whl", "mimir_cultivate-1.0-py3-none-any.whl")
    digests = []
    for name in names:
        with zipfile.ZipFile(wheels / name, "w") as archive:
            archive.writestr("metadata", name)
        digests.append(hashlib.sha256((wheels / name).read_bytes()).hexdigest())
    program, = (p for p in _run_instructions(DOCKERFILE.read_text())
                if "verify_wheels.py" in p and "cp /opt/cultivate-docker/wheels" in p)
    program = program.replace("/opt/cultivate-docker", str(scripts)).replace(
        "/opt/mimir-worklink/wheels", str(staged))
    (scripts / "verify_wheels.py").write_bytes(
        (ROOT / "plugins/cultivate/mimir_cultivate/docker/verify_wheels.py").read_bytes())
    result = subprocess.run(["/bin/sh", "-c", program], capture_output=True, text=True,
                            env={**os.environ, "MIMIR_INSTALL_MODE": "pypi", "MIMIR_VERSION": "1.0",
                                 "MIMIR_AGENT_WHEEL": names[0], "MIMIR_CULTIVATE_WHEEL": names[1],
                                 "MIMIR_AGENT_SHA256": digests[0] if valid else "0" * 64,
                                 "MIMIR_CULTIVATE_SHA256": digests[1]})
    assert (result.returncode == 0) is valid, result.stderr
    assert staged.exists() is valid, "a rejected wheel must never reach the install location"


@pytest.mark.parametrize("selection,packages,selected,success", [
    ("", "", "0", True),
    ("other", "example-provider==1.0", "0", True),
    ("cultivate", "", "1", True),
    (" cultivate , other", "", "1", True),
    ("all", "", "1", True),
    ("cultivate", "mimir-cultivate==0.9.10", None, False),
    ("", "Mimir_Cultivate==0.9.10", None, False),
])
@pytest.mark.parametrize("unrelated_words", ["", "github high ghcr"])
def test_root_cultivate_selection_executes_verified_build_branches(
    tmp_path, selection, packages, selected, success, unrelated_words,
) -> None:
    root = DOCKERFILE.read_text()
    # Unrelated gh substrings must not remove an actual gated branch.
    users = "sh /opt/cultivate-docker/users.sh;"
    assert users in root
    root = root.replace(users, users + f" : {unrelated_words};", 1)
    marker_dir = tmp_path / "cultivate-docker"
    marker_dir.mkdir()
    s6 = tmp_path / "s6-rc.d"
    (s6 / "worklink-execd").mkdir(parents=True)
    bundle = s6 / "user/contents.d/worklink-execd"
    bundle.parent.mkdir(parents=True)
    bundle.touch()
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    log = tmp_path / "commands.log"
    for command in ("sh", "groupadd", "useradd", "chmod"):
        (bin_dir / command).write_text(f'#!/bin/sh\nprintf "{command} %s\\n" "$*" >> "$COMMAND_LOG"\n')
        (bin_dir / command).chmod(0o755)
    env = {**os.environ, "MIMIR_INSTALL_MODE": "source", "MIMIR_PLUGIN_SELECTION": selection, "MIMIR_PLUGIN_PACKAGES": packages,
           "COMMAND_LOG": str(log)}

    def run(program: str, *, stubbed: bool) -> subprocess.CompletedProcess[str]:
        program = program.replace("/opt/cultivate-docker", str(marker_dir)).replace(
            "/etc/s6-overlay/s6-rc.d", str(s6))
        path = f"{bin_dir}:{os.environ['PATH']}" if stubbed else os.environ["PATH"]
        return subprocess.run(["/bin/sh", "-c", program], capture_output=True, text=True,
                              env={**env, "PATH": path})

    programs = _run_instructions(root)
    selector, = (p for p in programs if "printf '%s\\n' \"$selected\" > /opt/cultivate-docker/selected" in p)
    result = run(selector, stubbed=False)
    assert (result.returncode == 0) is success, result.stderr
    if not success:
        assert "remove it from MIMIR_PLUGIN_PACKAGES and set MIMIR_PLUGIN_SELECTION=cultivate" in result.stderr
        return
    assert (marker_dir / "selected").read_text() == selected + "\n"

    gated = [p for p in programs if "cat /opt/cultivate-docker/selected" in p
             and "chainlink" not in p and "/usr/local/bin/gh" not in p
             and "gh --version" not in p]
    # users, executor, controller, bootstrap, worker-service removal, assembler pin.
    assert len(gated) == 6
    for program in gated:
        if "plugin_dockerfile import main" in program:
            continue
        assert run(program, stubbed=True).returncode == 0
    calls = log.read_text().splitlines() if log.exists() else []
    scripts = [line.split()[1].rsplit("/", 1)[1] for line in calls if line.startswith("sh ")]
    if selected == "1":
        assert scripts == ["users.sh", "executor.sh", "controller.sh", "bootstrap.sh"]
        assert not any(line.startswith(("groupadd", "useradd")) for line in calls)
    else:
        assert scripts == []
        assert "groupadd --gid 1001 mimir" in calls
        assert "useradd --create-home --uid 1001 --gid mimir --shell /bin/bash mimir" in calls
        assert not any("worklink" in line for line in calls)
    assert (s6 / "worklink-execd").exists() is (selected == "1")
    assert bundle.exists() is (selected == "1")


def test_cultivate_chainlink_is_pinned_and_kept_out_of_core_runtime() -> None:
    root = DOCKERFILE.read_text()
    builder = root.split("FROM provenance-validation AS chainlink-build\n", 1)[1].split(
        "FROM provenance-validation AS base\n", 1)[0]
    runtime = root.split("FROM provenance-validation AS base\n", 1)[1]
    assert root.startswith("# syntax=docker/dockerfile:1\n")
    assert "ARG CHAINLINK_RUST_TOOLCHAIN=1.96.0" in builder
    pin = re.search(r"(?m)^ARG CHAINLINK_COMMIT=([0-9a-f]{40})$", builder)
    assert pin is not None, "Chainlink source must be pinned to a full SHA"
    assert "if ! printf '%s\\n' \"$CHAINLINK_COMMIT\" | grep -Eq '^[0-9a-f]{40}$'" in builder
    assert "if ! printf '%s\\n' \"$CHAINLINK_RUST_TOOLCHAIN\" | grep -Eq '^[0-9]+\\.[0-9]+\\.[0-9]+$'" in builder
    assert "--default-toolchain \"$CHAINLINK_RUST_TOOLCHAIN\"" in builder
    assert re.search(
        r"cargo install --locked\s*\\\s*\n\s*--git "
        r"https://github.com/dollspace-gay/chainlink\.git\s*\\\s*\n"
        r"\s*--rev \"\$CHAINLINK_COMMIT\" --root /usr/local chainlink-tracker",
        builder,
    ), "the pinned Chainlink revision must be installed in the isolated builder"
    assert "CARGO_BUILD_JOBS=1" in builder
    assert "COPY --from=chainlink-build" not in runtime
    assert "cargo install" not in runtime and "rustup" not in runtime
    assert "--mount=type=bind,from=chainlink-artifact,source=/usr/local/bin/chainlink" in runtime


@pytest.mark.parametrize("commit,toolchain,exit_code", [
    ("a" * 40, "1.96.0", 0),
    ("main", "1.96.0", 2),
    ("a" * 39, "1.96.0", 2),
    ("a" * 40, "stable", 2),
])
def test_chainlink_builder_rejects_floating_build_args(commit, toolchain, exit_code) -> None:
    builder = DOCKERFILE.read_text().split("FROM provenance-validation AS chainlink-build\n", 1)[1].split(
        "FROM provenance-validation AS base\n", 1)[0]
    validation = builder.split("RUN set -eu; \\\n", 1)[1].split("    curl --proto", 1)[0]
    result = subprocess.run(["/bin/sh", "-c", "set -eu; " + validation], capture_output=True, text=True,
                            env={**os.environ, "CHAINLINK_COMMIT": commit,
                                 "CHAINLINK_RUST_TOOLCHAIN": toolchain})
    assert result.returncode == exit_code, result.stderr


def _runtime_stage_dependencies(text: str, **build_args: str) -> set[str]:
    """Walk FROM, COPY and bind-mount edges, not conditional shell branches."""
    global_args = dict(re.findall(r"(?m)^ARG (\w+)=(.*)$", text.split("\nFROM ", 1)[0]))
    global_args.update(build_args)
    graph: dict[str, set[str]] = {}
    current = None
    for line in text.splitlines():
        stage = re.fullmatch(r"FROM (\S+) AS (\S+)", line)
        if stage:
            parent, current = stage.groups()
            parent = re.sub(r"\$\{(\w+)\}", lambda m: global_args[m[1]], parent)
            graph[current] = {parent}
        elif current is not None:
            graph[current].update(re.findall(r"(?:--from=|\bfrom=)([\w-]+)", line))
    assert current is not None
    pending, seen = [current], set()
    while pending:
        stage = pending.pop()
        if stage not in seen:
            seen.add(stage)
            pending.extend(graph.get(stage, ()))
    return seen


def _assert_core_skips_chainlink_builder(text: str) -> None:
    reachable = _runtime_stage_dependencies(text, MIMIR_INSTALL_MODE="source")
    assert "chainlink-none" in reachable
    assert "chainlink-build" not in reachable, "core build schedules the Rust builder"


def test_chainlink_builder_is_only_reachable_when_explicitly_selected() -> None:
    text = DOCKERFILE.read_text()
    _assert_core_skips_chainlink_builder(text)
    for mode in ("source", "pypi"):
        reachable = _runtime_stage_dependencies(text, MIMIR_INSTALL_MODE=mode,
                                                CHAINLINK_ARTIFACT_STAGE="chainlink-build")
        assert "chainlink-build" in reachable
        assert "chainlink-none" not in reachable
        assert ("source-assembly" in reachable) is (mode == "source")
    proof = (ROOT / "scripts/worklink_image_identity.py").read_text()
    assert '"CHAINLINK_ARTIFACT_STAGE=chainlink-build"' in proof
    assert '"MIMIR_PLUGIN_SELECTION=cultivate"' in proof


@pytest.mark.parametrize("old,new", [
    ("from=chainlink-artifact,", "from=chainlink-build,"),
    ("ARG CHAINLINK_ARTIFACT_STAGE=chainlink-none", "ARG CHAINLINK_ARTIFACT_STAGE=chainlink-build"),
    ("FROM ${CHAINLINK_ARTIFACT_STAGE} AS chainlink-artifact", "FROM chainlink-build AS chainlink-artifact"),
])
def test_core_dependency_guard_detects_unconditional_builder_edges(old, new) -> None:
    text = DOCKERFILE.read_text()
    assert old in text
    with pytest.raises(AssertionError):
        _assert_core_skips_chainlink_builder(text.replace(old, new))


@pytest.mark.parametrize("selected,artifact", [("0", "binary"), ("1", "binary"),
                                                ("0", "placeholder"), ("1", "placeholder")])
def test_chainlink_install_and_version_check_follow_cultivate_selection(tmp_path, selected, artifact) -> None:
    programs = _run_instructions(DOCKERFILE.read_text())
    install_program, = (p for p in programs if p.startswith("--mount=type=bind,from=chainlink-artifact,"))
    version_program, = (p for p in programs if "chainlink --version" in p)
    assert "install -m 0755 /tmp/chainlink /usr/local/bin/chainlink" in install_program
    assert "chainlink --version" in version_program

    marker = tmp_path / "selected"
    marker.write_text(selected + "\n")
    source = tmp_path / "built-chainlink"
    if artifact == "placeholder":
        placeholder, = (p for p in programs if p == "touch /usr/local/bin/chainlink")
        subprocess.run(["/bin/sh", "-ceu", placeholder.replace("/usr/local/bin/chainlink", str(source))],
                       check=True)
        assert source.stat().st_size == 0
    else:
        source.write_text('#!/bin/sh\n[ "$1" = --version ] && printf "%s\\n" "chainlink 1.6.0"\n')
        source.chmod(0o755)
    binary = tmp_path / "bin/chainlink"
    binary.parent.mkdir()
    install_program = install_program.split("\n", 1)[1].replace(
        "/opt/cultivate-docker/selected", str(marker)).replace(
        "/tmp/chainlink", str(source)).replace("/usr/local/bin/chainlink", str(binary))
    version_program = version_program.replace("/opt/cultivate-docker/selected", str(marker))
    env = {**os.environ, "PATH": f"{binary.parent}:/usr/bin:/bin"}
    result = subprocess.run(["/bin/sh", "-ceu", install_program], env=env, capture_output=True, text=True)
    if selected == "1" and artifact == "placeholder":
        assert result.returncode == 2
        assert "Cultivate requires --build-arg CHAINLINK_ARTIFACT_STAGE=chainlink-build" in result.stderr
        assert not binary.exists()
        return
    assert result.returncode == 0, result.stderr
    assert binary.exists() is (selected == "1")
    if selected == "1":
        assert binary.stat().st_mode & 0o777 == 0o755
    result = subprocess.run(["/bin/sh", "-ceu", version_program], env=env, capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == ("chainlink 1.6.0" if selected == "1" else "")


def _assert_cultivate_gh_install(root: str) -> None:
    pin = re.search(r"(?m)^ARG GH_VERSION=(\d+\.\d+\.\d+)$", root)
    assert pin is not None and tuple(map(int, pin[1].split("."))) >= (2, 102, 0), "gh must include the advisory fixes"
    for arch in ("AMD64", "ARM64"):
        assert re.search(rf"(?m)^ARG GH_{arch}_SHA256=[0-9a-f]{{64}}$", root)
    programs = _run_instructions(root)
    installs = [p for p in programs if "install -m 0755" in p and "/usr/local/bin/gh" in p]
    assert len(installs) == 1, "Cultivate must install the pinned gh binary"
    install, = installs
    assert 'if [ "$(cat /opt/cultivate-docker/selected)" = 1 ]; then' in install
    assert "amd64) arch=amd64; digest=\"$GH_AMD64_SHA256\"" in install
    assert "arm64) arch=arm64; digest=\"$GH_ARM64_SHA256\"" in install
    assert 'https://github.com/cli/cli/releases/download/v${GH_VERSION}/${archive}' in install
    assert "sha256sum -c -" in install
    assert install.index("sha256sum -c -") < install.index("tar -xzf") < install.index("install -m 0755")
    assert 'printf \'%s  %s\\n\' "$digest" /tmp/gh.tar.gz | sha256sum -c -' in install
    assert "gh_${GH_VERSION}_linux_${arch}/bin/gh" in install
    assert "Unsupported architecture for gh" in install
    assert 'case "$GH_VERSION" in *[!0-9.]*|.*|*..*|*.)' in install
    controller_check = next(p for p in programs if "gh --version" in p and "s6-setuidgid" not in p)
    assert 'gh --version;' in controller_check
    assert controller_check.startswith("set -eu;"), "gh probe must fail closed"
    assert 'gh api --help | grep -q -- --allow-escape-sequences;' in controller_check, "gh capability probe missing"
    assert 'export HOME=/home/mimir XDG_CONFIG_HOME=/home/mimir/.config GH_CONFIG_DIR=/home/mimir/.config/gh;' in controller_check
    worker_check = next(p for p in programs if "s6-setuidgid" in p and "gh --version" in p)
    assert worker_check.startswith("set -eu;"), "worker gh probe must fail closed"
    assert 'mktemp -d /var/lib/mimir-worklink/homes/gh-build-XXXXXX' in worker_check
    assert 'chown worklink:worklink "$home";' in worker_check
    assert 'chmod 0700 "$home";' in worker_check
    assert 'trap \'rm -rf "$home"\' EXIT;' in worker_check
    prefix = '/command/s6-setuidgid worklink env HOME="$home" XDG_CONFIG_HOME="$home/.config" GH_CONFIG_DIR="$home/.config/gh" '
    assert prefix + 'gh --version;' in worker_check
    assert prefix + 'gh api --help | grep -q -- --allow-escape-sequences;' in worker_check, "worker gh capability probe missing"
    # A core build selects 0; only the selected branch may fetch or install gh.
    assert root.count("/usr/local/bin/gh") == 1
    assert "gh" not in (ROOT / "plugins/cultivate/mimir_cultivate/docker/base.sh").read_text().split("apt-get install", 1)[1].split("curl -fsSL", 1)[0].split()


def test_cultivate_gh_is_pinned_verified_and_core_does_not_install_it() -> None:
    _assert_cultivate_gh_install(DOCKERFILE.read_text())


def test_core_gh_install_branch_does_not_fetch_or_install(tmp_path) -> None:
    install, = (p for p in _run_instructions(DOCKERFILE.read_text())
                if "install -m 0755" in p and "/usr/local/bin/gh" in p)
    selected = tmp_path / "selected"
    selected.write_text("0\n")
    install = install.replace("/opt/cultivate-docker/selected", str(selected))
    result = subprocess.run(["/bin/sh", "-ceu", install], capture_output=True, text=True,
                            env={**os.environ, "PATH": "/usr/bin:/bin", "GH_VERSION": "2.103.2"})
    assert result.returncode == 0, result.stderr
    assert not result.stdout


def test_cultivate_gh_static_guard_rejects_missing_install() -> None:
    root = DOCKERFILE.read_text()
    old = 'install -m 0755 "/tmp/gh_${GH_VERSION}_linux_${arch}/bin/gh" /usr/local/bin/gh;'
    assert old in root
    with pytest.raises(AssertionError, match="install the pinned gh"):
        _assert_cultivate_gh_install(root.replace(old, "true;"))


@pytest.mark.parametrize("old,new", [
    ("sha256sum -c -", "true"),
    ('if [ "$(cat /opt/cultivate-docker/selected)" = 1 ]; then', "if true; then"),
])
def test_cultivate_gh_static_guard_rejects_integrity_or_selection_bypass(old, new) -> None:
    root = DOCKERFILE.read_text()
    install = next(p for p in _run_instructions(root) if "/usr/local/bin/gh" in p)
    assert old in install
    with pytest.raises(AssertionError):
        _assert_cultivate_gh_install(root.replace(install, install.replace(old, new), 1))


@pytest.mark.parametrize("old,new,message", [
    ("gh api --help | grep -q -- --allow-escape-sequences;", "true;", "capability probe"),
    ("ARG GH_VERSION=2.103.2", "ARG GH_VERSION=2.83.1", "advisory fixes"),
])
def test_cultivate_gh_guard_rejects_missing_capability_or_old_pin(old, new, message) -> None:
    root = DOCKERFILE.read_text()
    assert old in root
    with pytest.raises(AssertionError, match=message):
        _assert_cultivate_gh_install(root.replace(old, new))


@pytest.mark.parametrize("identity", ["mimir", "worklink"])
@pytest.mark.parametrize("selected,version_exit,supports_flag,expected", [
    ("0", 1, False, 0),
    ("1", 0, True, 0),
    ("1", 0, False, 1),
    ("1", 1, True, 1),
])
def test_cultivate_gh_build_probe_requires_working_binary_and_flag(
    tmp_path, identity, selected, version_exit, supports_flag, expected,
) -> None:
    result, calls = _run_gh_probe(tmp_path, identity, selected, version_exit, supports_flag)
    assert result.returncode == expected, result.stderr
    assert calls == ([] if selected == "0" else ["--version"] if version_exit else ["--version", "api --help"])


def _run_gh_probe(tmp_path, identity, selected="1", version_exit=0, supports_flag=True,
                  *, inherit_home=False):
    probe, = (p for p in _run_instructions(DOCKERFILE.read_text())
              if "gh --version" in p and ("s6-setuidgid" in p) == (identity == "worklink"))
    marker = tmp_path / "selected"
    marker.write_text(selected + "\n")
    homes = tmp_path / "homes"
    homes.mkdir()
    controller_home = tmp_path / "controller"
    controller_home.mkdir()
    log = tmp_path / "calls"
    binary = tmp_path / "gh"
    # Model gh's config lookup, not just its output: inherited root config must
    # fail even for --version. Both calls must see the identity-specific HOME.
    binary.write_text(
        '#!/bin/sh\nprintf "%s\\n" "$*" >> "$GH_TEST_LOG"\n'
        'case "$GH_TEST_IDENTITY" in\n'
        'mimir) [ "$HOME" = "$GH_TEST_CONTROLLER_HOME" ] || exit 41 ;;\n'
        'worklink) case "$HOME" in "$GH_TEST_HOMES"/gh-build-*) ;; *) exit 41 ;; esac; '
        '[ -d "$HOME" ] && [ "$(stat -c %a "$HOME" 2>/dev/null || stat -f %Lp "$HOME")" = 700 ] || exit 41 ;;\n'
        'esac\n'
        '[ "$XDG_CONFIG_HOME" = "$HOME/.config" ] || exit 41\n'
        '[ "$GH_CONFIG_DIR" = "$HOME/.config/gh" ] || exit 41\n'
        'if [ "$1" = --version ]; then exit "$GH_TEST_VERSION_EXIT"; fi\n'
        'if [ "$GH_TEST_FLAG" = 1 ]; then echo --allow-escape-sequences; else echo usage; fi\n'
    )
    binary.chmod(0o755)
    # Portable unit execution doesn't impersonate host accounts; ownership is
    # asserted statically above and the real uid boundary is the image CI gate.
    for name, body in (("s6-setuidgid", 'shift; exec "$@"'), ("chown", ":")):
        stub = tmp_path / name
        stub.write_text("#!/bin/sh\n" + body + "\n")
        stub.chmod(0o755)
    probe = probe.replace("/opt/cultivate-docker/selected", str(marker)).replace(
        "/var/lib/mimir-worklink/homes", str(homes)).replace(
        "/home/mimir", str(controller_home)).replace(
        "/command/s6-setuidgid", str(tmp_path / "s6-setuidgid"))
    if inherit_home:
        if identity == "mimir":
            probe = re.sub(r"export HOME=.*?;", "true;", probe)
        else:
            probe = probe.replace('env HOME="$home" XDG_CONFIG_HOME="$home/.config" GH_CONFIG_DIR="$home/.config/gh" ', "")
    result = subprocess.run(["/bin/sh", "-c", probe], capture_output=True, text=True, env={
        **os.environ, "PATH": f"{tmp_path}:/usr/bin:/bin", "GH_TEST_LOG": str(log),
        "HOME": "/root", "XDG_CONFIG_HOME": "/root/.config", "GH_CONFIG_DIR": "/root/.config/gh",
        "GH_TEST_IDENTITY": identity, "GH_TEST_CONTROLLER_HOME": str(controller_home),
        "GH_TEST_HOMES": str(homes), "GH_TEST_VERSION_EXIT": str(version_exit),
        "GH_TEST_FLAG": str(int(supports_flag)),
    })
    assert list(homes.iterdir()) == [], "disposable worker HOME must be removed on success and failure"
    return result, log.read_text().splitlines() if log.exists() else []


@pytest.mark.parametrize("identity", ["mimir", "worklink"])
def test_cultivate_gh_probe_rejects_inherited_root_environment(tmp_path, identity):
    result, calls = _run_gh_probe(tmp_path, identity, inherit_home=True)
    assert result.returncode == 41, result.stderr
    assert calls == ["--version"]


def test_root_assembler_pins_selected_cultivate_to_the_built_version(tmp_path) -> None:
    program, = (p for p in _run_instructions(DOCKERFILE.read_text())
                if "plugin_dockerfile import main" in p)
    marker_dir = tmp_path / "cultivate-docker"
    marker_dir.mkdir()
    python = tmp_path / "python"
    python.write_text('#!/bin/sh\nif [ "$1" = -c ] && [ "${3:-}" = "" ] && printf %s "$2" | grep -q metadata; '
                      'then echo 9.8.7; else shift 2; printf "%s\\n" "$@" > "$ARGS_LOG"; fi\n')
    python.chmod(0o755)
    for selected, packages, expected in (("1", "", "mimir-cultivate==9.8.7"),
                                         ("1", "third==1.0", "third==1.0,mimir-cultivate==9.8.7"),
                                         ("0", "third==1.0", "third==1.0")):
        (marker_dir / "selected").write_text(selected + "\n")
        log = tmp_path / f"args-{selected}-{packages}"
        local = program.replace("/opt/cultivate-docker", str(marker_dir)).replace(
            "/home/mimir/venv/bin/python", str(python)).replace("&& rm -rf /opt/mimir-image-assembly", "")
        subprocess.run(["/bin/sh", "-c", local], check=True, env={
            **os.environ, "MIMIR_PLUGIN_PACKAGES": packages, "MIMIR_PLUGIN_SELECTION": "",
            "MIMIR_INSTALL_MODE": "source", "MIMIR_PLUGIN_ALL_INSTALLED": "0", "ARGS_LOG": str(log)})
        args = log.read_text().splitlines()
        assert args[args.index("--packages") + 1] == expected


def test_root_image_never_installs_cultivate_from_an_index() -> None:
    text = _text()
    assert '"mimir-cultivate==' not in text
    assert "pip install --no-cache-dir --no-deps /opt/mimir-worklink/source/plugins/cultivate" in text
    controller = (ROOT / "plugins/cultivate/mimir_cultivate/docker/controller.sh").read_text()
    assert 'origin "$MIMIR_CONTROLLER_COMMIT"' in controller
    assert 'test "$(git -C "$source" rev-parse HEAD)" = "$MIMIR_CONTROLLER_COMMIT"' in controller
    assert 'pip install --no-cache-dir "$core" "$source/plugins/cultivate"' in controller
    assert "npm run build" in controller


def test_apt_install_layer_includes_jq() -> None:
    """jq must be installed in the same ``--no-install-recommends`` apt layer
    that also cleans the cache, so it ships without a sloppy extra layer (#560)."""
    text = _text()
    block = re.search(
        r"apt-get install -y --no-install-recommends(?P<body>[\s\S]*?)apt-get clean",
        text,
    )
    assert block is not None, "could not find the apt install -> clean layer"
    assert re.search(r"(?m)^\s*ca-certificates\b.*\bjq\b", block.group("body")) or re.search(
        r"(?m)^\s+jq\b", block.group("body")
    ), "jq is not listed in the apt install layer"


def test_apt_install_layer_includes_ripgrep() -> None:
    """ripgrep (rg) must be installed so the agent's grep tool uses the fast,
    GIL-free, .gitignore-respecting subprocess rather than deepagents' unbounded
    pure-Python os.walk+regex fallback — which, on large file-tool roots, ran
    for minutes and starved the event loop into an unclean restart (#673)."""
    text = _text()
    block = re.search(
        r"apt-get install -y --no-install-recommends(?P<body>[\s\S]*?)apt-get clean",
        text,
    )
    assert block is not None, "could not find the apt install -> clean layer"
    assert re.search(r"(?m)^\s*ca-certificates\b.*\bripgrep\b", block.group("body")) or re.search(
        r"(?m)^\s+ripgrep\b", block.group("body")
    ), "ripgrep is not listed in the apt install layer"


def test_runtime_preloads_jemalloc_via_arch_independent_symlink() -> None:
    """glibc malloc fragmentation grew the long-running agent to ~2 GB RSS;
    jemalloc held ~550 MB (muninn, 2026-10-06). The package must ship in the
    cleaned apt layer, and LD_PRELOAD must name the build-time symlink rather
    than an arch-specific path (amd64 and arm64 install it in different dirs)."""
    text = _text()
    block = re.search(
        r"apt-get install -y --no-install-recommends(?P<body>[\s\S]*?)apt-get clean",
        text,
    )
    assert block is not None, "could not find the apt install -> clean layer"
    assert re.search(r"\blibjemalloc2\b", block.group("body")), (
        "libjemalloc2 is not listed in the apt install layer"
    )
    assert re.search(
        r"dpkg -L libjemalloc2[^\n]*\n[\s\S]*?ln -sf \"\$lib\" /usr/local/lib/libjemalloc\.so\.2",
        text,
    ), "the jemalloc symlink is not resolved from the installed package"
    assert re.search(r"(?m)^ENV LD_PRELOAD=/usr/local/lib/libjemalloc\.so\.2$", text), (
        "LD_PRELOAD must point at the arch-independent jemalloc symlink"
    )
    assert "-linux-gnu/libjemalloc" not in text, "LD_PRELOAD must not hardcode an arch path"


def _assert_provenance_stage_ancestry(text: str, **build_args: str) -> None:
    """Every build target must inherit the validation RUN, not merely copy it."""
    global_args = dict(re.findall(r"(?m)^ARG (\w+)=(.*)$", text.split("\nFROM ", 1)[0]))
    global_args.update(build_args)
    # Join Docker continuation lines before reading instructions. FROM supports
    # an optional platform flag and optional alias; unnamed stages still have
    # numeric indexes that later FROM instructions may inherit.
    logical_lines = re.sub(r"\\\r?\n", " ", text).splitlines()
    stages: list[tuple[str, str | None]] = []
    for line in logical_lines:
        if not re.match(r"^\s*FROM\b", line, re.IGNORECASE):
            continue
        match = re.fullmatch(
            r"\s*FROM\s+(?:--platform=\S+\s+)?(?P<parent>\S+)"
            r"(?:\s+AS\s+(?P<alias>[\w.-]+))?\s*",
            line, re.IGNORECASE,
        )
        assert match is not None, f"unparsed FROM instruction: {line}"
        stages.append((match["parent"], match["alias"]))

    assert stages, "Dockerfile has no image stages"
    assert stages[0] == ("${BASE_IMAGE}", "provenance-validation"), (
        "provenance-validation must be the sole external-image root"
    )
    validated: set[str] = set()
    aliases: set[str] = set()
    for index, (parent, alias) in enumerate(stages):
        if index:
            parent = re.sub(r"\$\{(\w+)\}", lambda m: global_args.get(m[1], m[0]), parent)
            assert parent.lower() in validated, (
                f"stage {alias or index} bypasses provenance-validation: FROM {parent}"
            )
        if alias is not None:
            normalized = alias.lower()
            assert normalized not in aliases, f"duplicate stage alias: {alias}"
            aliases.add(normalized)
            validated.add(normalized)
        validated.add(str(index))
    # The final stage is Docker's default build target, including when unnamed.
    assert str(len(stages) - 1) in validated, "default target bypasses provenance-validation"


def test_every_image_stage_inherits_provenance_validation() -> None:
    for artifact in ("chainlink-none", "chainlink-build"):
        for mode in ("source", "pypi"):
            _assert_provenance_stage_ancestry(_text(), CHAINLINK_ARTIFACT_STAGE=artifact, MIMIR_INSTALL_MODE=mode)


@pytest.mark.parametrize("mode", ["invalid", "wheel", "typo"])
def test_unrecognized_install_modes_still_require_validation(mode):
    text = DOCKERFILE.read_text()
    runtime = text.split("FROM ${MIMIR_INSTALL_MODE}-assembly AS runtime\n", 1)[1]
    assert "COPY --from=provenance-validation /etc/os-release /mimir-provenance-base-os-release" in runtime
    # Unlike FROM ancestry for recognized modes, this dependency must survive
    # even when Docker interprets the assembly name as an external image.
    assert "provenance-validation" in _runtime_stage_dependencies(text, MIMIR_INSTALL_MODE=mode)
    result = _run_provenance_validation(MIMIR_INSTALL_MODE=mode)
    assert result.returncode == 2
    assert "MIMIR_INSTALL_MODE must be source or pypi" in result.stdout


def test_unrecognized_mode_guard_detects_removed_validation_edge(monkeypatch):
    text = DOCKERFILE.read_text().replace(
        "COPY --from=provenance-validation /etc/os-release /mimir-provenance-base-os-release\n", "")
    monkeypatch.setattr(type(DOCKERFILE), "read_text", lambda *args, **kwargs: text)
    with pytest.raises(AssertionError):
        test_unrecognized_install_modes_still_require_validation("wheel")


def test_provenance_stage_ancestry_rejects_external_artifact_default() -> None:
    text = _text().replace("ARG CHAINLINK_ARTIFACT_STAGE=chainlink-none",
                           "ARG CHAINLINK_ARTIFACT_STAGE=python:3.11-slim")
    with pytest.raises(AssertionError, match="bypasses provenance-validation"):
        _assert_provenance_stage_ancestry(text)


def test_provenance_stage_ancestry_accepts_transitive_and_numeric_parents() -> None:
    _assert_provenance_stage_ancestry(
        "FROM ${BASE_IMAGE} AS provenance-validation\n"
        "from --platform=$BUILDPLATFORM provenance-validation as base\n"
        "FROM base AS runtime\n"
        "FROM 2\n"
    )


@pytest.mark.parametrize("mutation", [
    "appended_base_image", "appended_external_image", "appended_scratch",
    "detached_intermediate", "copy_only", "missing_validation", "duplicate_alias",
])
def test_provenance_stage_ancestry_rejects_bypass_mutations(monkeypatch, mutation) -> None:
    text = _text()
    if mutation == "appended_base_image":
        text += "\nFROM ${BASE_IMAGE} AS unvalidated-runtime\nRUN true\n"
    elif mutation == "appended_external_image":
        text += "\nFROM python:3.11-slim AS unvalidated-runtime\nRUN true\n"
    elif mutation == "appended_scratch":
        text += "\nFROM scratch\n"
    elif mutation == "detached_intermediate":
        text = text.replace("FROM provenance-validation AS base", "FROM ${BASE_IMAGE} AS base")
    elif mutation == "copy_only":
        text += "\nFROM scratch AS copied-runtime\nCOPY --from=base /opt /opt\n"
    elif mutation == "missing_validation":
        text = text.replace("AS provenance-validation", "AS unvalidated")
    else:
        text += "\nFROM base AS provenance-validation\n"
    monkeypatch.setattr(f"{__name__}._text", lambda: text)
    with pytest.raises(AssertionError, match="provenance-validation|duplicate stage alias"):
        test_every_image_stage_inherits_provenance_validation()


def _run_provenance_validation(**build_args: str) -> subprocess.CompletedProcess[str]:
    """Execute the actual early-stage shell program, without a registry pull.

    Docker can fail fetching its base before executing any RUN instruction.
    Keep the validation proof offline; the positive built-image test below
    remains the end-to-end Docker integration proof.
    """
    stage = _text().split("FROM ${BASE_IMAGE} AS provenance-validation\n", 1)[1]
    stage = re.split(r"(?m)^FROM ", stage, maxsplit=1)[0]
    names = ("MIMIR_GIT_REF", "MIMIR_CONTROLLER_COMMIT", "MIMIR_EXECUTOR_COMMIT", "MIMIR_GIT_URL", "MIMIR_INSTALL_MODE", "MIMIR_VERSION", "MIMIR_AGENT_WHEEL", "MIMIR_AGENT_SHA256", "MIMIR_CULTIVATE_WHEEL", "MIMIR_CULTIVATE_SHA256")
    defaults = {}
    for name in names:
        declaration = re.search(rf'(?m)^ARG {name}(?:=(.*))?$', stage)
        assert declaration is not None
        if declaration[1] is not None:
            defaults[name] = shlex.split(declaration[1])[0] if declaration[1] != '""' else ""
    program = stage.split("RUN ", 1)[1].strip().replace("\\\n", "\n")
    # Only explicit ARG defaults are exported. Undeclared values remain unset,
    # as Docker actually presents them to a set -u shell.
    env = {key: value for key, value in os.environ.items() if key not in names}
    env.update({**defaults, "MIMIR_INSTALL_MODE": "source", **build_args})
    return subprocess.run(
        ["/bin/sh", "-c", program], cwd=ROOT, env=env, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT, check=False, timeout=30,
    )


def test_build_without_provenance_args_fails_with_named_error() -> None:
    """The canonical root image must never build without pinned provenance."""
    result = _run_provenance_validation()
    assert result.returncode == 2
    assert "MIMIR_GIT_REF is required" in result.stdout


@pytest.mark.parametrize("build_args,error", [
    ({"MIMIR_GIT_REF": "main"}, "MIMIR_GIT_REF must be a fully qualified"),
    ({"MIMIR_GIT_REF": "refs/heads/main"}, "MIMIR_CONTROLLER_COMMIT must be a full"),
    ({"MIMIR_GIT_REF": "refs/heads/main", "MIMIR_CONTROLLER_COMMIT": "a" * 40},
     "MIMIR_EXECUTOR_COMMIT must be a full"),
    ({"MIMIR_GIT_REF": "refs/heads/main", "MIMIR_CONTROLLER_COMMIT": "a" * 40,
      "MIMIR_EXECUTOR_COMMIT": "b" * 40}, "MIMIR_EXECUTOR_COMMIT must equal"),
])
def test_provenance_validation_rejects_invalid_args(build_args, error) -> None:
    result = _run_provenance_validation(**build_args)
    assert result.returncode == 2
    assert error in result.stdout


def test_provenance_validation_accepts_pinned_args() -> None:
    result = _run_provenance_validation(
        MIMIR_GIT_REF="refs/heads/main", MIMIR_CONTROLLER_COMMIT="a" * 40,
        MIMIR_EXECUTOR_COMMIT="a" * 40,
    )
    assert result.returncode == 0, result.stdout


@pytest.mark.parametrize("change,message", [
    ({"MIMIR_INSTALL_MODE": ""}, "MIMIR_INSTALL_MODE must be source or pypi"),
    ({"MIMIR_GIT_REF": "refs/heads/main"}, "pypi mode refuses Mimir source arguments"),
    ({"MIMIR_GIT_URL": "https://example.test/source"}, "pypi mode refuses Mimir source arguments"),
    ({"MIMIR_VERSION": ""}, "MIMIR_VERSION must be exact"),
    ({"MIMIR_AGENT_WHEEL": ""}, "MIMIR_AGENT wheel required"),
    ({"MIMIR_CULTIVATE_SHA256": "f" * 63}, "MIMIR_CULTIVATE SHA256 required"),
])
def test_pypi_provenance_rejects_missing_or_source_inputs(change, message) -> None:
    pins = {"MIMIR_INSTALL_MODE": "pypi", "MIMIR_VERSION": "1.0.0rc2",
            "MIMIR_AGENT_WHEEL": "mimir_agent-1.0.0rc2-py3-none-any.whl",
            "MIMIR_CULTIVATE_WHEEL": "mimir_cultivate-1.0.0rc2-py3-none-any.whl",
            "MIMIR_AGENT_SHA256": "a" * 64, "MIMIR_CULTIVATE_SHA256": "b" * 64}
    assert _run_provenance_validation(**pins).returncode == 0
    result = _run_provenance_validation(**(pins | change))
    assert result.returncode == 2
    assert message in result.stdout


_MERGE_QUEUE_REF_PREFIX = "refs/heads/gh-readonly-queue/"


def _resolve_source_ref() -> str:
    source_ref = os.environ.get("MIMIR_GIT_REF") or os.environ.get("GITHUB_REF")
    if source_ref:
        return source_ref
    try:
        branch = subprocess.run(
            ["git", "symbolic-ref", "--quiet", "--short", "HEAD"], cwd=ROOT,
            text=True, stdout=subprocess.PIPE, check=True,
        ).stdout.strip()
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 1:
            raise
        pytest.skip("detached HEAD has no source ref")
    try:
        return subprocess.run(
            ["git", "config", "--get", f"branch.{branch}.merge"], cwd=ROOT,
            text=True, stdout=subprocess.PIPE, check=True,
        ).stdout.strip()
    except subprocess.CalledProcessError as exc:
        if exc.returncode != 1:
            raise
        pytest.skip(f"branch {branch} has no upstream source ref")


def _check_source_publication(
    source_ref: str, source_commit: str, *, after_build_failure: bool = False,
) -> None:
    queue_ref = source_ref.startswith(_MERGE_QUEUE_REF_PREFIX)
    superseded = f"merge-queue ref {source_ref} no longer published (group superseded)"
    try:
        remote_commit = subprocess.run(
            ["git", "ls-remote", "--exit-code", "origin", source_ref], cwd=ROOT,
            text=True, stdout=subprocess.PIPE, check=True, timeout=60,
        ).stdout.split()[0]
    except subprocess.CalledProcessError as exc:
        # Exit 2 means no matching ref; transport/authentication errors must fail.
        if queue_ref and exc.returncode == 2:
            pytest.skip(superseded)
        raise
    if remote_commit != source_commit:
        if queue_ref and after_build_failure:
            pytest.skip(superseded)
        pytest.skip(f"HEAD is not published at {source_ref}")


def _build_process_tools_image(image: str, source_ref: str, source_commit: str) -> None:
    try:
        subprocess.run(
            [
                "docker", "build",
                "--build-arg", f"MIMIR_GIT_REF={source_ref}",
                "--build-arg", "MIMIR_INSTALL_MODE=source",
                "--build-arg", f"MIMIR_CONTROLLER_COMMIT={source_commit}",
                "--build-arg", f"MIMIR_EXECUTOR_COMMIT={source_commit}",
                "--tag", image, ".",
            ],
            cwd=ROOT,
            check=True,
            timeout=1200,
        )
    except subprocess.CalledProcessError:
        if source_ref.startswith(_MERGE_QUEUE_REF_PREFIX):
            _check_source_publication(source_ref, source_commit, after_build_failure=True)
        raise


@pytest.mark.skipif(shutil.which("docker") is None, reason="Docker is unavailable")
# Hang guard above the subprocess bounds this test already owns (60s ls-remote,
# 1200s build, 60s run). The suite-wide 300s default killed a cold-cache image
# build that was still inside its own 1200s bound.
@pytest.mark.timeout(1500)
def test_built_image_provides_process_tools() -> None:
    """The shipped artifact must provide the process tools used by runbooks."""
    image = f"mimir-process-tools-test:{os.getpid()}"
    try:
        source_commit = subprocess.run(
            ["git", "rev-parse", "HEAD"], cwd=ROOT, text=True,
            stdout=subprocess.PIPE, check=True,
        ).stdout.strip()
        source_ref = _resolve_source_ref()
        _check_source_publication(source_ref, source_commit)
        _build_process_tools_image(image, source_ref, source_commit)
        subprocess.run(
            [
                "docker",
                "run",
                "--rm",
                "--entrypoint",
                "/bin/sh",
                image,
                "-ceu",
                "command -v ps && command -v pgrep"
                " && test -e /usr/local/lib/libjemalloc.so.2"
                " && python3 -c \"import sys; sys.exit(0 if any('libjemalloc' in l"
                " for l in open('/proc/self/maps')) else 1)\"",
            ],
            check=True,
            timeout=60,
        )
    finally:
        subprocess.run(
            ["docker", "image", "rm", "--force", image],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            check=False,
        )


@pytest.fixture
def source_ref_run(monkeypatch):
    """Own the environment and subprocess boundary; never contact Git or Docker."""
    monkeypatch.delenv("MIMIR_GIT_REF", raising=False)
    monkeypatch.delenv("GITHUB_REF", raising=False)
    run = Mock()
    monkeypatch.setattr(subprocess, "run", run)
    return run


@pytest.mark.parametrize("env_ref", ["MIMIR_GIT_REF", "GITHUB_REF", "both"])
@pytest.mark.parametrize("local_state", ["detached", "no-upstream"])
def test_source_ref_environment_bypasses_local_resolution(source_ref_run, monkeypatch, env_ref, local_state):
    # Either local failure would raise if resolution incorrectly invoked Git.
    source_ref_run.side_effect = subprocess.CalledProcessError(
        1, ["git", "symbolic-ref" if local_state == "detached" else "config"],
    )
    if env_ref in {"GITHUB_REF", "both"}:
        monkeypatch.setenv("GITHUB_REF", "refs/heads/github")
    if env_ref in {"MIMIR_GIT_REF", "both"}:
        monkeypatch.setenv("MIMIR_GIT_REF", "refs/heads/explicit")
    expected = "refs/heads/github" if env_ref == "GITHUB_REF" else "refs/heads/explicit"
    assert _resolve_source_ref() == expected
    source_ref_run.assert_not_called()


@pytest.mark.parametrize("local_state,reason", [
    ("detached", "detached HEAD"),
    ("no-upstream", "branch local has no upstream"),
])
def test_source_ref_local_unpublished_skips(source_ref_run, local_state, reason):
    error = subprocess.CalledProcessError(1, ["git"])
    source_ref_run.side_effect = (
        [error] if local_state == "detached" else [SimpleNamespace(stdout="local\n"), error]
    )
    with pytest.raises(pytest.skip.Exception, match=reason):
        _resolve_source_ref()
    assert source_ref_run.call_count == (1 if local_state == "detached" else 2)


def test_source_ref_local_upstream(source_ref_run):
    source_ref_run.side_effect = [
        SimpleNamespace(stdout="local\n"), SimpleNamespace(stdout="refs/heads/main\n"),
    ]
    assert _resolve_source_ref() == "refs/heads/main"
    assert source_ref_run.call_args_list == [
        call(["git", "symbolic-ref", "--quiet", "--short", "HEAD"], cwd=ROOT,
             text=True, stdout=subprocess.PIPE, check=True),
        call(["git", "config", "--get", "branch.local.merge"], cwd=ROOT,
             text=True, stdout=subprocess.PIPE, check=True),
    ]


@pytest.mark.parametrize("local_state", ["detached", "no-upstream"])
def test_source_ref_local_git_errors_fail(source_ref_run, local_state):
    error = subprocess.CalledProcessError(128, ["git"])
    source_ref_run.side_effect = (
        [error] if local_state == "detached" else [SimpleNamespace(stdout="local\n"), error]
    )
    with pytest.raises((subprocess.CalledProcessError, pytest.skip.Exception)) as raised:
        _resolve_source_ref()
    assert raised.value is error


@pytest.mark.parametrize("source_ref", [
    _MERGE_QUEUE_REF_PREFIX + "main/pr-265-abc", "refs/heads/main", "refs/tags/v1", "misconfigured",
])
@pytest.mark.parametrize("failure", [2, 128, "timeout"])
def test_source_publication_absence_is_only_skipped_for_queue_refs(source_ref_run, source_ref, failure):
    command = ["git", "ls-remote", "--exit-code", "origin", source_ref]
    error = (subprocess.TimeoutExpired(command, 60) if failure == "timeout"
             else subprocess.CalledProcessError(failure, command))
    source_ref_run.side_effect = error
    if source_ref.startswith(_MERGE_QUEUE_REF_PREFIX) and failure == 2:
        with pytest.raises(pytest.skip.Exception) as raised:
            _check_source_publication(source_ref, "a" * 40)
        assert str(raised.value) == (
            f"merge-queue ref {source_ref} no longer published (group superseded)"
        )
    else:
        # Catch an unexpected skip too, so an over-broad skip is a test failure,
        # not a silently skipped regression test.
        with pytest.raises((type(error), pytest.skip.Exception)) as raised:
            _check_source_publication(source_ref, "a" * 40)
        assert raised.value is error
    source_ref_run.assert_called_once_with(
        command, cwd=ROOT, text=True, stdout=subprocess.PIPE, check=True, timeout=60,
    )


@pytest.mark.parametrize("source_ref", [_MERGE_QUEUE_REF_PREFIX + "main/pr-265-abc", "refs/heads/main"])
@pytest.mark.parametrize("matches", [True, False])
def test_source_publication_commit_comparison(source_ref_run, source_ref, matches):
    source_ref_run.return_value = SimpleNamespace(
        stdout=f"{'a' * 40 if matches else 'b' * 40}\t{source_ref}\n",
    )
    if matches:
        _check_source_publication(source_ref, "a" * 40)
    else:
        with pytest.raises(pytest.skip.Exception) as raised:
            _check_source_publication(source_ref, "a" * 40)
        assert str(raised.value) == f"HEAD is not published at {source_ref}"


@pytest.mark.parametrize("queue_ref", [True, False])
@pytest.mark.parametrize("publication", ["absent", "moved", "same", "network", "timeout"])
def test_process_tools_build_failure_publication_recheck(source_ref_run, queue_ref, publication):
    source_ref = _MERGE_QUEUE_REF_PREFIX + "main/pr-265-abc" if queue_ref else "refs/heads/main"
    build_error = subprocess.CalledProcessError(1, ["docker", "build"])
    if publication in {"absent", "network"}:
        recheck = subprocess.CalledProcessError(2 if publication == "absent" else 128, ["git", "ls-remote"])
    elif publication == "timeout":
        recheck = subprocess.TimeoutExpired(["git", "ls-remote"], 60)
    else:
        recheck = SimpleNamespace(stdout=f"{'a' * 40 if publication == 'same' else 'b' * 40}\t{source_ref}\n")
    source_ref_run.side_effect = [build_error, recheck]
    if queue_ref and publication in {"absent", "moved"}:
        with pytest.raises(pytest.skip.Exception) as raised:
            _build_process_tools_image("test-image", source_ref, "a" * 40)
        assert str(raised.value) == f"merge-queue ref {source_ref} no longer published (group superseded)"
    else:
        expected = recheck if queue_ref and publication in {"network", "timeout"} else build_error
        with pytest.raises((type(expected), pytest.skip.Exception)) as raised:
            _build_process_tools_image("test-image", source_ref, "a" * 40)
        assert raised.value is expected
    assert source_ref_run.call_count == (2 if queue_ref else 1)
    build = source_ref_run.call_args_list[0]
    assert build.kwargs == {"cwd": ROOT, "check": True, "timeout": 1200}
    assert build.args[0] == [
        "docker", "build", "--build-arg", f"MIMIR_GIT_REF={source_ref}",
        "--build-arg", "MIMIR_INSTALL_MODE=source",
        "--build-arg", f"MIMIR_CONTROLLER_COMMIT={'a' * 40}",
        "--build-arg", f"MIMIR_EXECUTOR_COMMIT={'a' * 40}", "--tag", "test-image", ".",
    ]
    if queue_ref:
        assert source_ref_run.call_args_list[1] == call(
            ["git", "ls-remote", "--exit-code", "origin", source_ref], cwd=ROOT,
            text=True, stdout=subprocess.PIPE, check=True, timeout=60,
        )


@pytest.mark.parametrize("outcome", ["success", "superseded", "build-error", "run-error"])
def test_process_tools_image_always_cleaned_up(source_ref_run, monkeypatch, outcome):
    source_ref = _MERGE_QUEUE_REF_PREFIX + "main/pr-265-abc"
    monkeypatch.setenv("GITHUB_REF", source_ref)
    published = SimpleNamespace(stdout=f"{'a' * 40}\t{source_ref}\n")
    error = subprocess.CalledProcessError(1, ["docker"])
    steps = [SimpleNamespace(stdout="a" * 40), published]
    if outcome in {"superseded", "build-error"}:
        steps += [error, subprocess.CalledProcessError(2, ["git"]) if outcome == "superseded" else published]
    else:
        steps += [SimpleNamespace(returncode=0), error if outcome == "run-error" else SimpleNamespace(returncode=0)]
    source_ref_run.side_effect = steps + [SimpleNamespace(returncode=0)]
    if outcome == "success":
        test_built_image_provides_process_tools()
    else:
        expected = pytest.skip.Exception if outcome == "superseded" else subprocess.CalledProcessError
        with pytest.raises(expected):
            test_built_image_provides_process_tools()
    image = f"mimir-process-tools-test:{os.getpid()}"
    assert source_ref_run.call_args_list[-1] == call(
        ["docker", "image", "rm", "--force", image], stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL, check=False,
    )
    if outcome in {"success", "run-error"}:
        run = source_ref_run.call_args_list[-2]
        assert run.kwargs == {"check": True, "timeout": 60}
        assert run.args[0][:7] == ["docker", "run", "--rm", "--entrypoint", "/bin/sh", image, "-ceu"]
        assert "command -v ps && command -v pgrep" in run.args[0][-1]
        assert "test -e /usr/local/lib/libjemalloc.so.2" in run.args[0][-1]
        assert "for l in open('/proc/self/maps')" in run.args[0][-1]


def test_apt_layer_keeps_cache_hygiene() -> None:
    """The package layer still cleans apt caches (no image bloat regression)."""
    text = _text()
    assert "apt-get clean" in text
    assert "rm -rf /var/lib/apt/lists/*" in text


def test_s6_release_downloads_retry_transient_http_errors() -> None:
    """A transient GitHub release error must not fail the published image build."""
    text = _text()
    block = re.search(
        r'base="https://github.com/just-containers/s6-overlay(?P<body>[\s\S]*?)tar -C /',
        text,
    )
    assert block is not None, "could not find the s6-overlay download layer"
    body = block.group("body")
    assert "--fail" in body
    assert "--show-error" in body
    assert "--retry 5" in body
    assert "--retry-all-errors" in body
    assert body.count("curl ${curl_args}") == 2


def test_claude_code_build_arg_installs_managed_official_cli_and_adapter() -> None:
    text = _text()
    assert "ARG MIMIR_ENABLE_CLAUDE_CODE=0" in text
    assert "npm install -g @anthropic-ai/claude-code" not in text
    assert 'pip install --no-cache-dir "mimir-agent[claude-code]"' in text
    assert "ARG MIMIR_WORKLINK_HOST=opencode" in text
    assert "npm install --global --prefix /opt/mimir-claude" in text
    assert "@anthropic-ai/claude-code@2.1.326" in text
    assert '"claude-code-feature-factory@${FACTORY_VERSION}"' in text
    assert "claude-code-feature-factory/vendor/feature-factory" in text
    assert "git+https://github.com/jasoncarreira/langchain-claude-code" not in text


def _run_toolchain_script(tmp_path, host, opencode, claude, cli_version="2.1.326"):
    """Execute the actual installer with fixture-owned, offline command boundaries."""
    import json

    bin_dir = tmp_path / "commands"
    bin_dir.mkdir()
    log = tmp_path / "commands.jsonl"
    stub = ("#!/usr/bin/env python3\nimport json, os, sys\n"
            "with open(os.environ['COMMAND_LOG'], 'a') as out:\n"
            " out.write(json.dumps([os.path.basename(sys.argv[0]), *sys.argv[1:]]) + '\\n')\n"
            "if os.path.basename(sys.argv[0]) == 'curl': print(':')\n")
    for name in ("apt-get", "curl", "npm", "node"):
        path = bin_dir / name
        path.write_text(stub)
        path.chmod(0o755)
    prefix = tmp_path / "opt"
    cli = prefix / "mimir-claude/bin/claude"
    cli.parent.mkdir(parents=True)
    cli.write_text(f"#!/bin/sh\nprintf '{cli_version} (Claude Code)\\n'\n")
    cli.chmod(0o755)
    (prefix / "mimir-opencode/bin").mkdir(parents=True)
    source = (ROOT / "plugins/cultivate/mimir_cultivate/docker/base.sh").read_text()
    source = source.replace("/opt/", str(prefix) + "/").replace(
        "/var/lib/apt/lists/*", str(tmp_path / "apt-lists") + "/*").replace("-o root -g root ", "")
    result = subprocess.run(["sh", "-c", source], capture_output=True, text=True,
                            env={**os.environ, "PATH": str(bin_dir) + ":" + os.environ["PATH"],
                                 "COMMAND_LOG": str(log), "MIMIR_WORKLINK_HOST": host,
                                 "MIMIR_ENABLE_OPENCODE": opencode, "MIMIR_ENABLE_CLAUDE_CODE": claude,
                                 "FACTORY_VERSION": FACTORY_VERSION, "NODE_VERSION": "22"})
    commands = [json.loads(line) for line in log.read_text().splitlines()] if log.exists() else []
    return result, commands


def test_claude_route_does_not_install_opencode(tmp_path):
    result, commands = _run_toolchain_script(tmp_path, "claude_code", "0", "1")
    assert result.returncode == 0, result.stderr
    installs = [argv for argv in commands if argv[0] == "npm"]
    assert installs == [["npm", "install", "--global", "--prefix", str(tmp_path / "opt/mimir-claude"),
                         "@anthropic-ai/claude-code@2.1.326", f"claude-code-feature-factory@{FACTORY_VERSION}"]]
    assert any(argv[0] == "node" and "vendor/feature-factory" in argv[-1] for argv in commands)
    assert not any("opencode" in " ".join(argv) for argv in commands)


def test_claude_agent_with_opencode_builders_gets_the_cli_without_its_factory(tmp_path):
    result, commands = _run_toolchain_script(tmp_path, "opencode", "1", "1")
    assert result.returncode == 0, result.stderr
    installs = [argv for argv in commands if argv[0] == "npm"]
    assert len(installs) == 3 and all(str(tmp_path / "opt/mimir-opencode") in argv for argv in installs[:2])
    assert installs[2] == ["npm", "install", "--global", "--prefix", str(tmp_path / "opt/mimir-claude"),
                           "@anthropic-ai/claude-code@2.1.326"]
    # The OpenCode image has only this directory of the two on its PATH.
    found = shutil.which("claude", path=str(tmp_path / "opt/mimir-opencode/bin"))
    assert found is not None and Path(found).resolve() == (tmp_path / "opt/mimir-claude/bin/claude").resolve()
    assert (tmp_path / "opt/cultivate-docker/worklink-host").read_text() == "opencode\n"
    assert (tmp_path / "opt/cultivate-docker/opencode-enabled").read_text() == "1\n"


@pytest.mark.parametrize("host,opencode", [("opencode", "1"), ("claude_code", "0")])
def test_installed_claude_cli_must_have_the_pinned_version(tmp_path, host, opencode):
    result, _ = _run_toolchain_script(tmp_path, host, opencode, "1", cli_version="2.1.325")
    assert result.returncode != 0


@pytest.mark.parametrize("package", [
    "claude-code-feature-factory",
    "claude-code-feature-factory/vendor/feature-factory",
])
def test_claude_install_metadata_guard_rejects_previous_patch(tmp_path, package):
    """Run the installer's real Node check, not the npm/node recording stubs."""
    import json

    node = shutil.which("node")
    if node is None:
        pytest.skip("Node is required to execute the container metadata guard")
    source = (ROOT / "plugins/cultivate/mimir_cultivate/docker/base.sh").read_text()
    match = re.search(r"    node -e '([\s\S]*?)\n    '", source)
    assert match is not None
    prefix = tmp_path / "node_modules"
    for relative, name, version in (
        ("@anthropic-ai/claude-code", "@anthropic-ai/claude-code", "2.1.326"),
        ("claude-code-feature-factory", "claude-code-feature-factory", FACTORY_VERSION),
        ("claude-code-feature-factory/vendor/feature-factory", "feature-factory", FACTORY_VERSION),
    ):
        directory = prefix / relative
        directory.mkdir(parents=True, exist_ok=True)
        (directory / "package.json").write_text(json.dumps({"name": name, "version": version}))
    entrypoint = prefix / "claude-code-feature-factory/vendor/feature-factory/bin/factory.js"
    entrypoint.parent.mkdir()
    entrypoint.write_text("// fixture-owned installed entrypoint\n")
    program = match[1].replace("/opt/mimir-claude/lib/node_modules/", str(prefix) + "/")
    # This is a hang guard, not a Node startup latency contract. Leave room for
    # process scheduling in the parallel worker-uid CI lane; assert exit codes
    # below so a stale install still fails closed.
    good = subprocess.run([node, "-e", program], capture_output=True, timeout=30)
    assert good.returncode == 0, good.stderr
    manifest = prefix / package / "package.json"
    data = json.loads(manifest.read_text())
    data["version"] = f"0.14.{int(FACTORY_VERSION.split('.')[2]) - 1}"
    manifest.write_text(json.dumps(data))
    stale = subprocess.run([node, "-e", program], capture_output=True, timeout=30)
    assert stale.returncode == 1


@pytest.mark.parametrize("enabled", ["0", "1"])
def test_legacy_routes_do_not_install_claude(tmp_path, enabled):
    result, commands = _run_toolchain_script(tmp_path, "opencode", enabled, "0")
    assert result.returncode == 0, result.stderr
    installs = [argv for argv in commands if argv[0] == "npm"]
    assert len(installs) == 2 * int(enabled)
    assert not any("claude" in " ".join(argv) for argv in commands)
    if enabled == "1":
        assert installs == [
            ["npm", "install", "--global", "--prefix", str(tmp_path / "opt/mimir-opencode"),
             f"@opencode/cli@{OPENCODE_VERSION}", "@openai/codex@0.139.0",
             "@devtheops/opencode-plugin-otel@2.1.0"],
            ["npm", "install", "--global", "--prefix", str(tmp_path / "opt/mimir-opencode"),
             "--legacy-peer-deps", f"feature-factory@{FACTORY_VERSION}",
             f"opencode2-feature-factory@{FACTORY_VERSION}"],
        ]


@pytest.mark.parametrize("host,opencode,claude", [
    ("claude_code", "1", "1"), ("claude_code", "0", "0"),
    ("opencode", "0", "1"), ("unknown", "0", "0"),
])
def test_toolchain_switches_refuse_inconsistency_before_installs(tmp_path, host, opencode, claude):
    result, commands = _run_toolchain_script(tmp_path, host, opencode, claude)
    assert result.returncode != 0
    assert "inconsistent Worklink host" in result.stderr
    assert commands == []


def test_opencode_build_arg_installs_pinned_runtime() -> None:
    """One root-image switch should install OpenCode runtime with pinned plugins."""
    text = _text()
    assert "ARG MIMIR_ENABLE_OPENCODE=0" in text
    assert f"ARG FACTORY_VERSION={FACTORY_VERSION}" in text
    assert "npm install --global --prefix /opt/mimir-opencode" in text
    assert f"@opencode/cli@{OPENCODE_VERSION}" in text
    assert '"feature-factory@${FACTORY_VERSION}"' in text
    assert '"opencode2-feature-factory@${FACTORY_VERSION}"' in text
    assert "@devtheops/opencode-plugin-otel@2.1.0" in text
    for retired in ("opencode-ai@", "opencode-feature-factory@", "opencode-project-memory@",
                    "opencode-openai-codex-auth@", "opencode-anthropic-auth@"):
        assert retired not in text
    assert "MIMIR_FACTORY_ENTRYPOINT=/opt/mimir-opencode/lib/node_modules/feature-factory/bin/factory.js" in text
    assert "prime" not in text.lower()
    assert 'if [ "$MIMIR_ENABLE_OPENCODE" = "1" ]; then' in text
    assert "mimir opencode-bootstrap --home /home/mimir" not in text
    assert "/opt/cultivate-docker/opencode-enabled" in text


def test_root_factory_install_resolves_both_packages_to_pinned_version(tmp_path: Path) -> None:
    """Execute the root RUN and its real fragment, recording npm without Docker."""
    import json

    root = DOCKERFILE.read_text()
    match = re.search(r"(?m)^ARG FACTORY_VERSION=(\S+)$", root)
    assert match is not None
    program, = (p for p in _run_instructions(root) if "sh /opt/cultivate-docker/base.sh" in p)
    bin_dir = tmp_path / "bin"
    bin_dir.mkdir()
    for command in ("apt-get", "curl", "bash", "rm"):
        stub = bin_dir / command
        stub.write_text("#!/bin/sh\nexit 0\n")
        stub.chmod(0o755)
    npm = bin_dir / "npm"
    npm.write_text("#!/usr/bin/env python3\nimport json, os, sys\n"
                   "with open(os.environ['NPM_LOG'], 'a') as out:\n"
                   " out.write(json.dumps(sys.argv[1:]) + '\\n')\n")
    npm.chmod(0o755)
    source = ROOT / "plugins/cultivate/mimir_cultivate/docker/base.sh"
    local = tmp_path / "base.sh"
    local.write_text(source.read_text().replace("/opt/cultivate-docker", str(tmp_path / "scripts"))
                     .replace("-o root -g root ", ""))
    log = tmp_path / "npm.log"
    result = subprocess.run(
        ["/bin/sh", "-eu", "-c", program.replace("/opt/cultivate-docker/base.sh", str(local))],
        env={**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}", "NPM_LOG": str(log),
             "NODE_VERSION": "22", "MIMIR_ENABLE_OPENCODE": "1", "FACTORY_VERSION": match[1],
             "MIMIR_WORKLINK_HOST": "opencode", "MIMIR_ENABLE_CLAUDE_CODE": "0"},
        capture_output=True, text=True, timeout=5,
    )
    assert result.returncode == 0, result.stderr
    assert [json.loads(line) for line in log.read_text().splitlines()] == [
        ["install", "--global", "--prefix", "/opt/mimir-opencode",
         f"@opencode/cli@{OPENCODE_VERSION}", "@openai/codex@0.139.0",
         "@devtheops/opencode-plugin-otel@2.1.0"],
        ["install", "--global", "--prefix", "/opt/mimir-opencode", "--legacy-peer-deps",
         f"feature-factory@{FACTORY_VERSION}", f"opencode2-feature-factory@{FACTORY_VERSION}"],
    ]


def test_worklink_service_run_script_is_made_executable() -> None:
    text = _text()
    assert "/etc/s6-overlay/s6-rc.d/worklink-execd/run" in text


def test_provider_services_are_build_time_opt_in_and_preserve_core_bundle() -> None:
    text = _text()
    assert 'ARG MIMIR_PLUGIN_PACKAGES=""' in text
    assert 'ARG MIMIR_PLUGIN_SELECTION=""' in text
    assert 'ARG MIMIR_PLUGIN_ALL_INSTALLED=0' in text
    assert 'pip install --no-cache-dir "$package"' in text
    assert '--enable "$MIMIR_PLUGIN_SELECTION"' in text
    assert '--all-installed "$MIMIR_PLUGIN_ALL_INSTALLED"' in text
    assert "from mimir.plugin_dockerfile import main; main()" in text
    assert '--destination /etc/s6-overlay/s6-rc.d' in text
    assert '--scripts /usr/local/libexec/mimir-plugin-services' in text
    assert text.index('pip install --no-cache-dir "mimir-agent[${MIMIR_EXTRAS}]"') < text.index('pip install --no-cache-dir "$package"') < text.index('COPY deploy/s6-overlay/s6-rc.d/')
    assert 'COPY deploy/s6-overlay/s6-rc.d/ /etc/s6-overlay/s6-rc.d/' in text
    for service in ("mimir", "watchdog", "worklink-execd"):
        assert f"/etc/s6-overlay/s6-rc.d/{service}/run" in text or service == "mimir" and "deploy/s6-overlay/s6-rc.d/" in text


def test_mode_selection_and_source_assembler_have_real_stage_dependencies():
    text = DOCKERFILE.read_text()
    assert "ARG MIMIR_INSTALL_MODE=invalid\n" in text
    assert "FROM provenance-validation AS invalid-assembly\n" in text
    assert "FROM ${MIMIR_INSTALL_MODE}-assembly AS runtime\n" in text
    assert "FROM base AS source-assembly\nCOPY mimir/ /opt/mimir-image-assembly/mimir/\n" in text
    assert "ENV MIMIR_INSTALL_MODE=${MIMIR_INSTALL_MODE}" in text
    reachable = _runtime_stage_dependencies(text)
    assert "provenance-validation" in reachable
    assert "source-assembly" not in reachable


@pytest.mark.parametrize("host", ["opencode", "claude_code"])
def test_root_runtime_defaults_select_exactly_one_toolchain(host):
    text = DOCKERFILE.read_text()
    reachable = _runtime_stage_dependencies(text, MIMIR_WORKLINK_HOST=host)
    assert f"{host}-runtime" in reachable
    other = "opencode" if host == "claude_code" else "claude_code"
    assert f"{other}-runtime" not in reachable
    _assert_provenance_stage_ancestry(text, MIMIR_WORKLINK_HOST=host, MIMIR_INSTALL_MODE="pypi")
    stage = text.split(f"FROM runtime AS {host}-runtime\n", 1)[1].split("\nFROM ", 1)[0]
    prefix = "/opt/mimir-claude" if host == "claude_code" else "/opt/mimir-opencode"
    assert f'ENV PATH="{prefix}/bin:${{PATH}}"' in stage
    assert f"ENV MIMIR_FACTORY_ENTRYPOINT={prefix}/lib/node_modules/" in stage


def test_pypi_install_scripts_keep_dependency_cache_and_no_bytecode_policy():
    text = DOCKERFILE.read_text()
    scripts = ROOT / "plugins/cultivate/mimir_cultivate/docker"
    controller = (scripts / "controller.sh").read_text().split("git check-ref-format", 1)[0]
    executor = (scripts / "executor.sh").read_text().split("git check-ref-format", 1)[0]
    assert "pip install --no-cache-dir --no-compile" in controller
    assert "ENV PYTHONDONTWRITEBYTECODE=1" in text
    assert "UV_CACHE_DIR=/opt/mimir-worklink/uv-cache /opt/mimir-worklink/venv/bin/uv pip install" in executor
    plugin_install = next(program for program in _run_instructions(text)
                          if "for package in $MIMIR_PLUGIN_PACKAGES" in program and "pip install" in program)
    assert "--no-deps" not in plugin_install
    assert "--no-compile" in plugin_install
    # Both allowlists are created during the image build, not from the mutable
    # venv at health time. Controller snapshot runs as root after optional extras.
    snapshot = text.index("write_startup_hooks(CONTROLLER_HOOKS)")
    assert text.rfind("USER root", 0, snapshot) > text.rfind("USER mimir", 0, snapshot)
    assert text.index('ARG MIMIR_ENABLE_CLAUDE_CODE=0') < snapshot
    assert "chown root:root /opt/mimir-worklink/controller-startup-hooks.json" in text
    assert "write_startup_hooks(EXECUTOR_HOOKS); executor_identity()" in executor


@pytest.mark.parametrize("mode", ["source", "pypi"])
def test_controller_package_lockdown_is_pypi_only(tmp_path, mode):
    import shlex
    import stat

    text = DOCKERFILE.read_text()
    program = next(p for p in _run_instructions(text) if "write_startup_hooks(CONTROLLER_HOOKS)" in p)
    assert 'if [ "$MIMIR_INSTALL_MODE" = pypi ]' in program
    ownership_commands = [
        shlex.split(command.strip())
        for command in program.replace('\\\n', '').split(';')
        if command.strip().startswith('chown -R ')
    ]
    assert ownership_commands == [[
        'chown', '-R', 'root:root',
        '/home/mimir/venv/lib/python*/site-packages/mimir',
        '/home/mimir/venv/lib/python*/site-packages/mimir_cultivate',
    ]]
    assert text.index('ARG MIMIR_ENABLE_CLAUDE_CODE=0') < text.index('chown -R root:root /home/mimir/venv/lib/')
    assert text.rfind('USER root', 0, text.index('chown -R root:root /home/mimir/venv/lib/')) > text.rfind('USER mimir', 0, text.index('chown -R root:root /home/mimir/venv/lib/'))
    venv = tmp_path / 'venv'
    site = venv / 'lib/python3.11/site-packages'
    for package in ('mimir', 'mimir_cultivate'):
        (site / package / 'nested').mkdir(parents=True)
        (site / package / 'nested/module.py').write_text('value = 42\n')
    (venv / 'controller-install-identity.json').write_text('{}')
    # Execute the actual Docker RUN against a fixture venv. Only privileged
    # ownership and the earlier snapshot writer are substituted; chmod and its
    # mode guard remain real. Live image proof independently attests uid 0.
    program = program.replace('/home/mimir/venv', str(venv))
    program = program.replace('/opt/mimir-worklink/controller-startup-hooks.json', str(tmp_path / 'hooks.json'))
    program = program.replace(str(venv) + '/bin/python -c', 'true -c')
    program = program.replace('chown ', 'true ')
    (tmp_path / 'hooks.json').write_text('{}')
    result = subprocess.run(['/bin/sh', '-c', program], capture_output=True, text=True,
                            env={**os.environ, 'MIMIR_INSTALL_MODE': mode})
    try:
        assert result.returncode == 0, result.stderr
        for package in ('mimir', 'mimir_cultivate'):
            for path in (site / package, *(site / package).rglob('*')):
                assert bool(path.stat().st_mode & 0o222) == (mode == 'source'), path
                if path.is_dir():
                    assert path.stat().st_mode & stat.S_IXUSR
    finally:
        for path in venv.rglob('*'):
            path.chmod(path.stat().st_mode | stat.S_IWUSR)


def test_image_assembly_rejects_missing_selected_package() -> None:
    with pytest.raises(ValueError, match="selected provider packages differ"):
        verify_pins(("missing-provider==1.0",), ())


def test_production_assembler_selects_verified_services_without_replacing_core(tmp_path, monkeypatch) -> None:
    import mimir.plugin_dockerfile as assembly

    package = tmp_path / "package"
    service = package / "services" / "worker"
    service.mkdir(parents=True)
    (package / "mimir-plugin.toml").write_text("test")
    (service / "type").write_text("longrun\n")
    (service / "run").write_text('#!/bin/sh\nprintf "%s" "$MESSAGE" > "$OUTPUT"\nexit 19\n')
    (service / "run").chmod(0o755)
    dist = SimpleNamespace(version="1.4", files=[Path("mimir-plugin.toml")],
                           locate_file=lambda path: package / path)
    candidate = SimpleNamespace(name="sample", distribution="example-provider", enabled=False,
        diagnostic=None, manifest=SimpleNamespace(dockerfile={"s6_services": ["services/worker"]}),
        entry_point=SimpleNamespace(dist=dist, load=lambda: pytest.fail("disabled provider imported")))
    monkeypatch.setattr(assembly, "discover_plugins", lambda *, enable: (
        (SimpleNamespace(**{**vars(candidate), "enabled": enable == "sample"}),)
    ))

    def run(*, pins="", enable="", all_installed="0", destination=None, scripts=None):
        destination = destination or tmp_path / "s6-rc.d"
        scripts = scripts or tmp_path / "scripts"
        bundle = destination / "user/contents.d"
        bundle.mkdir(parents=True, exist_ok=True)
        for name in ("mimir", "watchdog", "worklink-execd"):
            (destination / name).mkdir(exist_ok=True)
            (destination / name / "run").write_text(f"core-{name}\n")
            (bundle / name).touch()
        monkeypatch.setattr(sys, "argv", ["image-assembler", "--packages", pins,
            "--enable", enable, "--all-installed", all_installed,
            "--destination", str(destination), "--scripts", str(scripts)])
        return assemble_main(), destination, scripts

    _, destination, scripts = run()
    assert {p.name for p in (destination / "user/contents.d").iterdir()} == {
        "mimir", "watchdog", "worklink-execd"}
    _, destination, scripts = run(pins="example-provider==1.4")
    assert not (destination / "sample-worker").exists(), "disabled pinned plugin must not install services"
    with pytest.raises(ValueError, match="missing pinned distribution"):
        run(enable="sample")
    with pytest.raises(ValueError, match="selected provider packages differ"):
        run(pins="example-provider==1.5", enable="sample")
    _, destination, scripts = run(pins="example-provider==1.4", enable="sample")
    assert (destination / "sample-worker/type").read_text() == "longrun\n"
    assert (destination / "user/contents.d/sample-worker").exists()
    for name in ("mimir", "watchdog", "worklink-execd"):
        assert (destination / name / "run").read_text() == f"core-{name}\n"
    assert (scripts / "sample/worker/run").stat().st_mode & 0o111
    wrapper = (destination / "sample-worker/run").read_text()
    assert ("exec s6-setuidgid mimir env HOME=/home/mimir USER=mimir LOGNAME=mimir "
            "/usr/local/libexec/mimir-plugin-services/sample/worker/run") in wrapper

    shim = tmp_path / "bin"
    shim.mkdir()
    (shim / "s6-setuidgid").write_text('#!/bin/sh\nprintf "%s" "$1" > "$USER_LOG"\nshift\nexec "$@"\n')
    (shim / "s6-setuidgid").chmod(0o755)
    local_wrapper = tmp_path / "wrapper"
    local_wrapper.write_text(wrapper.replace(
        "/usr/local/libexec/mimir-plugin-services/sample/worker/run", str(scripts / "sample/worker/run")))
    local_wrapper.chmod(0o755)
    output = tmp_path / "output"
    user_log = tmp_path / "user-log"
    result = subprocess.run([str(local_wrapper)], env={**os.environ, "PATH": f"{shim}:{os.environ['PATH']}",
        "MESSAGE": "hello", "OUTPUT": str(output), "USER_LOG": str(user_log)}, check=False)
    assert result.returncode == 19
    assert output.read_text() == "hello"
    assert user_log.read_text() == "mimir"

    other_destination = tmp_path / "all/s6-rc.d"
    _, other_destination, _ = run(pins="example-provider==1.4", all_installed="1",
                                  destination=other_destination, scripts=tmp_path / "all/scripts")
    assert (other_destination / "user/contents.d/sample-worker").exists()


def test_s6_privilege_drops_set_matching_user_environment() -> None:
    """Every service that changes uid must replace /init's root identity env."""
    homes = {}
    for line in _text().splitlines():
        if not line.lstrip().startswith("&& useradd "):
            continue
        args = shlex.split(line.rstrip(" \\"))
        user = args[-1]
        if "--home-dir" in args:
            homes[user] = args[args.index("--home-dir") + 1]
        elif "--create-home" in args:
            homes[user] = f"/home/{user}"

    scripts = sorted((ROOT / "deploy/s6-overlay/s6-rc.d").rglob("run"))
    assert scripts, "no s6 run scripts discovered"
    drops = 0
    for script in scripts:
        # Join shell continuations before tokenizing, so comments and quoted
        # arguments cannot masquerade as executable environment assignments.
        for line in script.read_text(encoding="utf-8").replace("\\\n", " ").splitlines():
            tokens = shlex.split(line, comments=True)
            for index, token in enumerate(tokens):
                if token != "s6-setuidgid":
                    continue
                drops += 1
                assert len(tokens) > index + 2, f"{script}: missing uid or command"
                user = tokens[index + 1]
                assert user in homes, f"{script}: unknown home for {user}"
                assert tokens[index + 2] == "env", f"{script}: {user} needs env after uid drop"
                expected = {f"HOME={homes[user]}", f"USER={user}", f"LOGNAME={user}"}
                actual = set(tokens[index + 3:index + 6])
                assert actual == expected, f"{script}: {user} needs {sorted(expected)}, got {sorted(actual)}"
    assert drops, "no s6-setuidgid commands discovered"
