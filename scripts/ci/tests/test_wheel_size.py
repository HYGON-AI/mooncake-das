"""Exercise wheel stripping and size limits without a native Mooncake build."""

import os
from pathlib import Path
import shlex
import shutil
import subprocess
import tempfile
import unittest


ROOT = Path(__file__).resolve().parents[3]
BUILD_SCRIPT = (ROOT / "scripts/build_wheel.sh").read_text()


def script_block(start, end):
    lines = BUILD_SCRIPT.splitlines()
    for marker in (start, end):
        if lines.count(marker) != 1:
            raise AssertionError(
                f"Expected exactly one script line matching {marker!r}"
            )
    start_index = lines.index(start)
    end_index = lines.index(end)
    if start_index >= end_index:
        raise AssertionError(f"Script marker {start!r} must precede {end!r}")
    return "\n".join(lines[start_index + 1 : end_index]) + "\n"


class WheelSizeTest(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.directory = Path(temporary.name)
        self.package = self.directory / "mooncake-wheel/mooncake"
        self.package.mkdir(parents=True)
        self.bin = self.directory / "bin"
        self.bin.mkdir()
        # The builder runs on Linux. Use GNU stat for its size gate on macOS.
        stat = shutil.which("gstat")
        if stat:
            (self.bin / "stat").symlink_to(stat)

    def run_block(self, source, **environment):
        return subprocess.run(
            ["bash", "-e", "-o", "pipefail", "-c", source],
            cwd=self.directory,
            env={
                **os.environ,
                "PATH": f"{self.bin}:{os.environ['PATH']}",
                "CI": "true",
                "NPU_BUILD": "0",
                "KEEP_DEBUG_SYMBOLS": "0",
                "WHEEL_PACKAGE_DIR": str(self.package),
                "OUTPUT_DIR": str(self.directory),
                **environment,
            },
            capture_output=True,
            text=True,
            timeout=20,
        )

    def strip(self, **environment):
        return self.run_block(
            script_block(
                'WHEEL_PACKAGE_DIR="$(pwd)/mooncake-wheel/mooncake"',
                "# Make the post-repair device library discoverable while auditwheel resolves",
            ),
            **environment,
        )

    def test_local_build_and_explicit_opt_out_preserve_debug_files(self):
        library = self.package / "engine.so"
        library.write_bytes(b"developer build")
        for options in ({"CI": "false"}, {"KEEP_DEBUG_SYMBOLS": "1"}):
            with self.subTest(options=options):
                result = self.strip(STRIP="missing-strip-tool", **options)
                self.assertEqual(result.returncode, 0, result.stderr)
                self.assertEqual(library.read_bytes(), b"developer build")

    def test_missing_strip_tool_fails_ci(self):
        result = self.strip(STRIP="missing-strip-tool")
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("not found", result.stdout)

    def test_real_elf_loses_debug_but_keeps_code_and_symbols(self):
        compiler = shutil.which("clang")
        strip = shutil.which("llvm-strip") or shutil.which("strip")
        readelf = shutil.which("llvm-readelf") or shutil.which("readelf")
        if not all((compiler, strip, readelf)):
            self.skipTest("clang, ELF strip and readelf are required")
        library = self.package / "engine.so"
        subprocess.run(
            [
                compiler,
                "--target=x86_64-linux-gnu",
                "-g",
                "-c",
                "-x",
                "c",
                "-o",
                str(library),
                "-",
            ],
            input="int mooncake_test(int value) { return value + 7; }\n",
            text=True,
            check=True,
            capture_output=True,
        )

        def inspect(*arguments):
            return subprocess.check_output(
                [readelf, *arguments, str(library)], text=True
            )

        self.assertIn(".debug_info", inspect("-S"))
        before_size = library.stat().st_size
        before_code = inspect("--hex-dump=.text")
        script = self.package / "launcher"
        script.write_text("#!/bin/sh\necho launch\n")
        script.chmod(0o755)
        result = self.strip(STRIP=strip)
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertNotIn(".debug_info", inspect("-S"))
        self.assertIn(".symtab", inspect("-S"))
        self.assertIn("mooncake_test", inspect("-s"))
        self.assertEqual(inspect("--hex-dump=.text"), before_code)
        self.assertLess(library.stat().st_size, before_size)
        self.assertEqual(script.read_text(), "#!/bin/sh\necho launch\n")

        # A strip failure must stop packaging rather than upload an oversized wheel.
        failing_strip = self.bin / "failing-strip"
        failing_strip.write_text("#!/bin/sh\nexit 23\n")
        failing_strip.chmod(0o755)
        self.assertNotEqual(self.strip(STRIP=str(failing_strip)).returncode, 0)

    def test_non_npu_keeps_dependency_search_paths_for_auditwheel(self):
        library = self.package / "engine.so"
        original = b"\x7fELF" + bytes(60)
        library.write_bytes(original)
        patchelf = self.bin / "patchelf"
        called = self.directory / "patchelf-called"
        patchelf.write_text(f"#!/bin/sh\ntouch {shlex.quote(str(called))}\nexit 1\n")
        patchelf.chmod(0o755)
        result = self.run_block(
            script_block(
                "# Run after installing patchelf above so the supported version is used.",
                "REPAIRED_DIR=$(mktemp -d)",
            ),
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(called.exists())
        self.assertEqual(library.read_bytes(), original)

    def test_bundled_client_prefers_sibling_store_before_auditwheel(self):
        (self.package / "libmooncake_store.so").touch()
        source = """
patchelf() {
    case "$1" in
        --print-rpath) printf '%s\n' '/build/store:/opt/dtk/hip/lib' ;;
        --set-rpath) printf '%s\n' "$2" "$(basename "$3")" ;;
        *) return 1 ;;
    esac
}
""" + script_block(
            "# Resolve the bundled Store, Asio and etcd libraries "
            "before external copies.",
            "REPAIRED_DIR=$(mktemp -d)",
        )
        rpath = "$ORIGIN:/build/store:/opt/dtk/hip/lib"
        for mode in ("OFF", "ON"):
            with self.subTest(moonindex=mode):
                result = self.run_block(
                    source, BUNDLE_PRIVATE_EXT="1", WITH_MOONINDEX=mode
                )
                self.assertEqual(result.returncode, 0, result.stderr)
                expected = [rpath, "mooncake_client"]
                if mode == "ON":
                    expected = [rpath, "moonindex_server", *expected]
                self.assertEqual(result.stdout.splitlines(), expected)

    def test_bundle_rejects_client_linked_to_copied_store(self):
        (self.package / "libmooncake_store.so").touch()
        source = """
package_dir="$WHEEL_PACKAGE_DIR"
patchelf() { printf '%s\n' "$TEST_STORE_NEEDED"; }
""" + script_block(
            "        # The Store loader looks for plugins beside the library "
            "it runs from.",
            '        plugin_dir="${package_dir}/plugins"',
        )
        result = self.run_block(source, TEST_STORE_NEEDED="libmooncake_store.so")
        self.assertEqual(result.returncode, 0, result.stderr)

        result = self.run_block(
            source, TEST_STORE_NEEDED="libmooncake_store-1a897b99.so"
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("wheel-local libmooncake_store.so", result.stderr)

    def check_size(self, **environment):
        start = 'wheels=("${OUTPUT_DIR}"/*.whl)'
        return self.run_block(
            start + "\n" + script_block(start, "cd .."), **environment
        )

    def test_failed_bundle_preflight_removes_old_wheel(self):
        dist = self.package.parent / "dist"
        dist.mkdir()
        old_wheel = dist / "old.whl"
        old_wheel.touch()
        build_log = dist / "build.log"
        build_log.touch()
        result = self.run_block(
            script_block(
                'echo "Building wheel for Python ${PYTHON_VERSION} with output directory ${OUTPUT_DIR}"',
                "# Ensure LD_LIBRARY_PATH includes /usr/local/lib",
            ),
            BUNDLE_PRIVATE_EXT="1",
            OUTPUT_DIR="dist",
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("missing or empty private extension artifact", result.stderr)
        self.assertFalse(old_wheel.exists())
        self.assertTrue(build_log.exists())

    def test_private_release_gate_runs_from_plugins(self):
        plugins = self.directory / "plugins"
        plugins.mkdir()
        for artifact in (
            "libmooncake_dfe.so.1",
            "libmooncake_ahe.so.1",
            "mc_copy_kernel.co",
        ):
            (plugins / artifact).write_bytes(b"stub")
        (plugins / "verify_release.sh").write_text(
            "#!/usr/bin/env bash\n"
            'printf "%s\\n" "$1" "$REQUIRE_ABI_SMOKE" "$EXPECT_PROVIDERS"\n'
        )

        result = self.run_block(
            script_block(
                'echo "Building wheel for Python ${PYTHON_VERSION} with output directory ${OUTPUT_DIR}"',
                "# Ensure LD_LIBRARY_PATH includes /usr/local/lib",
            ),
            BUNDLE_PRIVATE_EXT="1",
            OUTPUT_DIR="dist",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            result.stdout.splitlines(), [str(plugins.resolve()), "1", "all"]
        )

    def test_empty_output_is_rejected(self):
        result = self.check_size()
        self.assertNotEqual(result.returncode, 0)
        self.assertIn("no wheel found", result.stdout)

    def test_size_limit_is_checked_without_rounding(self):
        wheel = self.directory / "test.whl"
        limit = 100 * 1024 * 1024
        for size, expected in ((limit - 1, 0), (limit, 0), (limit + 1, 1)):
            with self.subTest(size=size):
                with wheel.open("wb") as output:
                    output.truncate(size)
                result = self.check_size()
                self.assertEqual(result.returncode, expected, result.stderr)

        result = self.check_size(CI="false")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("Warning:", result.stdout)


if __name__ == "__main__":
    unittest.main()
