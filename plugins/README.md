# Private Mooncake wheel

Stage these files next to this README in the private Mooncake checkout:

- `libmooncake_dfe.so.1`
- `libmooncake_ahe.so.1`
- `mc_copy_kernel.co`
- `verify_release.sh` (release gate invoked by the wheel build)

Build the providers against this checkout's shared ABI header in the target
Linux/HIP build environment. From the root of the transition branch:

```bash
bash private/package_private_ext.sh
install -m 0644 private/dist/{libmooncake_dfe.so.1,libmooncake_ahe.so.1,mc_copy_kernel.co} plugins/
```

`install` copies the library contents behind the versioned symlinks. Use the
same staging step with the build output from the private extension repository.
Commit these binaries with the matching host revision in the private
Sourcefind Mooncake repository and distribute the resulting wheel internally.

```bash
GOPROXY='https://goproxy.cn,https://goproxy.io,direct' \
    bash scripts/variant_build.sh --shca --hip --etcd --bundle-private-ext
```

The wheel in `mooncake-wheel/dist/` carries the three files under
`mooncake/plugins/`. After installation, the loader looks only in this
directory beside the installed native Store libraries and executables. The
target still needs the compatible HIP/DTK runtime required by AHE.

Set `MOONCAKE_ENABLE_EXT=0` before starting Mooncake to run the baseline.

## What the release gate does and does not cover

`BUNDLE_PRIVATE_EXT=1 bash scripts/build_wheel.sh ...` runs
`plugins/verify_release.sh` over `plugins/` before packaging
(`REQUIRE_ABI_SMOKE=1 EXPECT_PROVIDERS=all`). The gate fails on file layout,
architecture, exported symbols, the DFE/AHE dependency boundary, an
unresolvable `ldd` dependency, a failed ABI handshake, and the DFE
batch-placement policy. Two checks are reported but never counted as
failures: the AHE `RUNPATH` (missing or not pointing at a device runtime only
warns) and the glibc/GLIBCXX floor (printed, not compared against a
threshold). Read those as information, not as a pass/fail verdict.

`EXPECT_PROVIDERS=all` (the default) requires both libraries and
`mc_copy_kernel.co`. Use `dfe` or `ahe` to check a single-provider package.
The gate checks every library present. AHE always requires the kernel file.
The ABI smoke test checks the same four required AHE callbacks as the loader
(`create`, `submit`, `sync`, `destroy`) without submitting device work.
Mapped host allocation callbacks remain optional.

Three gaps are worth knowing about:

- **ABI header source.** The C smoke test in `plugins/verify_release.sh`
  uses the DFE and AHE version macros and struct sizes directly from
  `mooncake-common/include/ext/mooncake_private_ext_abi.h`. The Store include
  path remains available for compatibility. The gate uses the working tree
  header while `scripts/build_wheel.sh` copies binaries from `BUILD_DIR`. A stale
  build directory can therefore pass the handshake and still ship a host that
  was compiled against an older ABI. Rebuild `BUILD_DIR` from the same revision
  before bundling, or load the plugin with the host that actually ends up in
  the wheel.
- **AHE dependencies resolve on the packaging machine.** The gate runs `ldd`
  and an `RTLD_NOW` load over the AHE library before
  `scripts/build_wheel.sh` extends `LD_LIBRARY_PATH` with the build-tree
  libraries. The packaging machine must resolve the DTK/HIP runtime directly.
  If it cannot, the gate fails for an environment reason, not a bad artifact.
- **The gate never runs the plugin inside the real host.** It verifies the
  provider in isolation. Confirming that the installed host logs
  `dfe_provider=loaded` (and AHE loads on a HIP machine) is a separate step;
  see `private/TEST_GUIDE.md`.
