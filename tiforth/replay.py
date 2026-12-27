"""Run the native fixture corpus against the consolidated TiFlash adapter."""

import argparse
import hashlib
import importlib.util
import json
import os
import shlex
import shutil
from pathlib import Path
import subprocess
import sys

import native_build

ADAPTER = Path(__file__).resolve().parent
NATIVE = ADAPTER / "native"
BASE = native_build.TIFLASH
FAMILIES = {
    "bound": "BOUND",
    "locate": "PROJECTION",
    "projection": "PROJECTION",
    "scheduled_count": "COUNT",
    "selection": "SELECTION",
}
FIXTURE_SWITCHES = {
    "host-tests/tiflash/ProjectionControlsPage.patch": "TIFORTH_FIXTURE_PROJECTION_PAGES",
    "host-tests/tiflash/locate-page.patch": "TIFORTH_FIXTURE_LOCATE_PAGES",
    "host-tests/tiflash/bounded-read-ranges.patch": "TIFORTH_FIXTURE_BOUNDED_READ",
    "host-tests/tiflash/selection-partitions.patch": "TIFORTH_FIXTURE_SELECTION_PARTITIONS",
}


def git(repo, *args):
    return subprocess.check_output(["git", "-C", repo, *args], text=True).strip()


def load_runner(runner):
    spec = importlib.util.spec_from_file_location("tiflash_fixtures", runner)
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


def output(args, cwd):
    return subprocess.check_output(args, cwd=cwd, text=True)


def command(args, cwd):
    subprocess.run(args, cwd=cwd, check=True)


def native_test_link(native, build):
    # Keep TiFlash's gtest main and the explicit DBMS support units, without
    # compiling all upstream gtests. Ninja builds their native dependency graph.
    args = shlex.split(output(["ninja", "-t", "commands", "-s", "dbms/gtests_dbms"], build))
    if args[:2] == [":", "&&"] and args[-2:] == ["&&", ":"]:
        args = args[2:-2]
    if "&&" in args or "-o" not in args:
        raise ValueError("Unsupported TiFlash Ninja gtest link recipe")
    support = [arg for arg in args if arg.endswith(native.SUPPORT)]
    if len(support) != len(native.SUPPORT):
        raise ValueError("TiFlash gtest support units differ from the pinned build")
    targets = list(dict.fromkeys(arg for arg in args if not arg.startswith(("-", "/"))
                                 and (arg.endswith((".a", ".dylib", ".so")) or ".so." in arg)))
    command(["ninja", "-j", os.environ.get("TIFLASH_BUILD_JOBS", "4"), *targets, *support], build)
    return [arg for arg in args if not arg.endswith(".o") or arg in support]


def checksum(path):
    digest = hashlib.sha256()
    with path.open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


def concurrent_sources(_projection, _locate, out):
    stage = out / "observations"
    stage.mkdir(parents=True, exist_ok=True)
    trace = stage / "ConcurrentTrace.cpp"
    transform = stage / "ConcurrentLocateTransform.cpp"
    shutil.copyfile(NATIVE / "projection/tiflash-pipeline/Trace.cpp", trace)
    shutil.copyfile(NATIVE / "locate/tiflash-bp/LocateTransform.cpp", transform)
    command(["git", "apply", ADAPTER / "concurrent-locate-observation.patch"], stage)
    return trace, transform


class FixtureBuild:
    def __init__(self, fixture_root, source, build, root, target):
        self.stock = source
        self.build = build
        self.root = root
        self.target = target
        self.parity = fixture_root
        self.adapter_revision = git(ADAPTER, "rev-parse", "HEAD")
        if git(ADAPTER, "rev-parse", "HEAD^") != BASE:
            raise ValueError("The TiFlash adapter must be one commit over its classic build base")
        if git(ADAPTER, "status", "--porcelain"):
            raise ValueError("The TiFlash adapter checkout must be clean")
        self.patch = ADAPTER / "host.patch"
        self.commands = json.loads((build / "compile_commands.json").read_text())
        extension = "dylib" if sys.platform == "darwin" else "so"
        self.library = target / "release" / f"libtiforth_tiflash.{extension}"
        self.link_receipts = []

    def build_bridge(self, *, messages=None, commands=None):
        env = dict(os.environ, CARGO_TARGET_DIR=str(self.target), RUSTUP_TOOLCHAIN="1.94.0")
        args = ["cargo", "build", "--locked", "--release"]
        if messages is None and commands is None:
            subprocess.run(args, cwd=ADAPTER / "bridge", env=env, check=True)
        else:
            args.extend(("--verbose", "--message-format=json-render-diagnostics"))
            with messages.open("wb") as out, commands.open("wb") as err:
                subprocess.run(args, cwd=ADAPTER / "bridge", env=env, stdout=out, stderr=err, check=True)

    def historical_region_sources(self):
        stage = self.root / "candidate-source"
        stage.mkdir(parents=True, exist_ok=True)
        for name in ("WireRegion.h", "BoundExpressionTest.cpp"):
            shutil.copyfile(NATIVE / "host-tests/tiflash" / name, stage / name)
        command(["git", "apply", ADAPTER / "region-history/historical-writer.patch"], stage)
        return stage / "BoundExpressionTest.cpp"

    def native_path(self, item):
        item = Path(item)
        if item.is_relative_to(self.parity):
            result = NATIVE / item.relative_to(self.parity)
            if not result.exists():
                raise ValueError(f"missing migrated TiFlash unit: {result}")
            return result
        return item

    def compiler_flag(self, flag):
        if flag.startswith("-I"):
            return "-I" + str(self.native_path(flag[2:]))
        return flag

    def compile_test(self, _, host, build, out, cargo_target, link_args, driver, family, patches, units, *,
                     flags=None, historical_region=False):
        if host != self.stock or build != self.build or cargo_target != self.target:
            raise ValueError("The fixture runner changed the selected build inputs")
        flags = flags or {}
        stage = out / "overlay"
        stage.mkdir(parents=True, exist_ok=True)
        source_files = dict.fromkeys(source for source, _ in patches)
        # A shared MockStorage implementation also declares the bound fixture's
        # native block registration method.
        if "dbms/src/Debug/MockStorage.cpp" in source_files:
            source_files["dbms/src/Debug/MockStorage.h"] = None
        defines = [f"-DTIFORTH_ADAPTER_{FAMILIES[family]}=1"]
        for source, patch in patches:
            if patch.is_relative_to(self.parity):
                switch = FIXTURE_SWITCHES.get(patch.relative_to(self.parity).as_posix())
                if switch:
                    defines.append(f"-D{switch}=1")
        for source in source_files:
            destination = stage / source
            destination.parent.mkdir(parents=True, exist_ok=True)
            destination.write_bytes(subprocess.check_output(["git", "-C", host, "show", f"{BASE}:{source}"]))
        subprocess.run(
            ["git", "apply", *(f"--include={source}" for source in source_files), self.patch],
            cwd=stage, check=True,
        )

        if historical_region:
            command(["git", "apply", ADAPTER / "region-history/preserve-at-ingress.patch"], stage)
        native_driver = self.native_path(driver)
        fixture_support = NATIVE / "host-tests/tiflash"
        objects = []
        sources = [stage / source for source in source_files if source.endswith(".cpp")]
        sources.extend(self.native_path(unit) for unit in units)
        for index, source in enumerate(sources):
            obj = out / f"{index:02d}-{source.stem}.o"
            options = [
                "-I" + str(NATIVE), "-I" + str(fixture_support), *defines,
                *(self.compiler_flag(flag) for flag in (*flags.get("*", ()), *flags.get(source.name, ()))
                  if not flag.startswith("-DTiForthPipeline=")),
            ]
            native_build.compile_unit(
                self.commands, "/TestUtils/gtests_dbms_main.cpp", source, obj, stage, native_driver,
                extra_flags=options,
            )
            objects.append(obj)

        executable = out / f"tiflash-{family}-gtest"
        args = link_args.copy()
        position = args.index("-o")
        args[position + 1] = str(executable)
        args[position:position] = [*objects, self.library]
        subprocess.run(args, cwd=build, check=True)
        self.link_receipts.append({
            "test_binary": str(executable.relative_to(self.root)),
            "sha256": checksum(executable),
            "link_arguments": [str(argument) for argument in args],
            "family": family,
            "patched_units": list(source_files),
            "bridge": str(self.library),
        })
        return executable

    def finish(self, core):
        report = self.root / "report.json"
        result = json.loads(report.read_bytes())
        identity = git(core, "rev-parse", "HEAD")
        if result["tiforth"] != identity or result["tiflash"] != BASE:
            raise ValueError("The fixture report does not match its exact inputs")
        provenance = {
            "tiflash": self.adapter_revision,
            "base": BASE,
            "tiforth": identity,
            "adapter_patch_sha256": checksum(self.patch),
            "bridge_sha256": checksum(self.library),
            "binaries": self.link_receipts,
        }
        (self.root / "adapter-build.json").write_text(json.dumps(provenance, indent=2) + "\n")
        result["tiflash"] = self.adapter_revision
        updated = report.with_suffix(".json.tmp")
        updated.write_text(json.dumps(result, indent=2) + "\n")
        updated.replace(report)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("core", type=Path)
    parser.add_argument("stock", type=Path)
    parser.add_argument("out", type=Path)
    parser.add_argument("--runner", type=Path, required=True, help="TiForth's native replay runner")
    parser.add_argument("--fixture-root", type=Path, required=True, help="root of TiForth's host parity fixtures")
    args = parser.parse_args()
    core, stock, out = (path.resolve() for path in (args.core, args.stock, args.out))
    build = Path(os.environ.get("TIFLASH_BUILD_DIR", stock / "cmake-build-release")).resolve()
    target = Path(os.environ.get("TIFLASH_CARGO_TARGET_DIR", out / "cargo-target")).resolve()
    runner = load_runner(args.runner.resolve(strict=True))
    fixture = FixtureBuild(args.fixture_root.resolve(strict=True), stock, build, out, target)
    fixture.build_bridge()
    runner.native = native_build
    runner.compile_test = fixture.compile_test
    runner.native_test_link = native_test_link
    runner.concurrent_locate.observation_sources = concurrent_sources
    sys.argv = [str(runner.__file__), str(stock), str(out)]
    runner.main()
    fixture.finish(core)


if __name__ == "__main__":
    main()
