"""uv itself, for a test to run: the release MODULE.bazel pins (`uv.configure`), as rules_python's toolchain resolves it
for the platform the test runs on.

rules_python keeps its own `current_toolchain` target private to rules_python; the toolchain type is public, so this
rule resolves it and hands on the one file, the uv binary.
"""

_UV_TOOLCHAIN_TYPE = "@rules_python//python/uv:uv_toolchain_type"

def _uv_binary_impl(ctx):
    uv = ctx.toolchains[_UV_TOOLCHAIN_TYPE].uv_toolchain_info.uv[DefaultInfo].files_to_run.executable
    return [DefaultInfo(files = depset([uv]), runfiles = ctx.runfiles(files = [uv]))]

uv_binary = rule(
    implementation = _uv_binary_impl,
    toolchains = [_UV_TOOLCHAIN_TYPE],
    doc = "The pinned uv binary for the target platform, as a file a test reads through its runfiles.",
)
