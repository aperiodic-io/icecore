"""The SDK's wheel carries the codec (../codec) built for the platform it builds on, beside
icecore_codec.py, where icecore_codec loads it: a wheel per OS and CPU (results/sdk-codec.md),
tagged py3-none-<platform> (the library is C, not built against Python). CI builds and tests
them with cibuildwheel (pyproject.toml, ci.yml's `wheels`); `pip install clients/python` builds
one here, with cargo. The sdist carries the codec's source as codec/, a crate of its own: a wheel builds from it
with cargo (and the C compiler zstd's build takes) alone."""
import os
import re
import shutil
import subprocess
import sys

from setuptools import Distribution, setup
from setuptools.command.bdist_wheel import bdist_wheel
from setuptools.command.build_py import build_py
from setuptools.command.sdist import sdist

LIB = {"darwin": "libicecore_codec.dylib", "win32": "icecore_codec.dll"}.get(sys.platform, "libicecore_codec.so")
HERE = os.path.dirname(os.path.abspath(__file__))
# an sdist's own copy, else the repository's (clients/codec in icecore, codec/ in its mirror)
CODEC = os.path.join(HERE, "codec", "Cargo.toml")
if not os.path.exists(CODEC):
    CODEC = os.path.join(HERE, "..", "codec", "Cargo.toml")
# the release profile clients/codec/build.sh builds with
PROFILE = {"DEBUG": "0", "STRIP": "true", "LTO": "true", "CODEGEN_UNITS": "1", "PANIC": "abort", "OPT_LEVEL": "3"}


class BuildPy(build_py):
    def run(self):
        super().run()
        target = os.path.abspath(os.path.join(self.build_lib, "..", "codec"))
        env = dict(os.environ, **{f"CARGO_PROFILE_RELEASE_{k}": v for k, v in PROFILE.items()})
        subprocess.run(["cargo", "rustc", "--release", "--manifest-path", CODEC, "--features", "abi", "--crate-type", "cdylib",
                        "--target-dir", target], env=env, check=True)
        self.copy_file(os.path.join(target, "release", LIB), os.path.join(self.build_lib, LIB))


def standalone(text, ws, lints=""):
    """A crate's Cargo.toml without its workspace: the [package] fields it takes from the
    workspace written in (`ws`), and its `[lints] workspace = true` replaced by the workspace's
    lint tables (`lints`: the check-cfg of `cfg(kani)`, without which `-D warnings` fails the
    build). A dependency's `dep.workspace = true` is not a package field, and is left as it is."""
    end = text.find("\n[", text.index("[package]"))
    end = len(text) if end < 0 else end
    package = re.sub(r"(?m)^(\w+)\.workspace = true$", lambda m: f'{m[1]} = "{ws[m[1]]}"', text[:end])
    return re.sub(r"\[lints\]\nworkspace = true\n?", lambda _: lints, package + text[end:])


class Sdist(sdist):
    """The codec's crate as codec/, its Cargo.toml made standalone: the workspace's fields
    written in, its lints dropped."""

    def make_release_tree(self, base_dir, files):
        super().make_release_tree(base_dir, files)
        codec = os.path.dirname(os.path.abspath(CODEC))
        toml = open(CODEC).read()
        root, ws, lints = codec, {}, ""
        while not ws and os.path.dirname(root) != root:
            root = os.path.dirname(root)
            if os.path.exists(os.path.join(root, "Cargo.toml")):
                workspace = open(os.path.join(root, "Cargo.toml")).read()
                section = workspace.partition("[workspace.package]")[2]
                ws = dict(re.findall(r'(?m)^(\w+) = "([^"]*)"', section.partition("\n[")[0]))
                lints = "".join(f"[lints.{m[1]}]\n{m[2]}\n" for m in
                                re.finditer(r"(?ms)^\[workspace\.lints\.(\w+)\]\n(.*?)\n*(?=^\[|\Z)", workspace))

        out = os.path.join(base_dir, "codec")
        shutil.copytree(os.path.join(codec, "src"), os.path.join(out, "src"))
        with open(os.path.join(out, "Cargo.toml"), "w") as f:
            f.write(standalone(toml, ws, lints) + "\n[workspace]\n")
        if os.path.exists(os.path.join(root, "Cargo.lock")):  # (the versions the repository tests)
            shutil.copy(os.path.join(root, "Cargo.lock"), out)
        # (the toolchain the repository builds with: rustup reads it from where cargo runs, the
        # sdist's root, and a runner with no default toolchain otherwise has none to choose)
        pinned = os.path.join(root, "rust-toolchain.toml")
        if os.path.exists(pinned):
            channel = re.search(r'(?m)^channel = "([^"]+)"', open(pinned).read())[1]
            with open(os.path.join(base_dir, "rust-toolchain.toml"), "w") as f:
                f.write(f'[toolchain]\nchannel = "{channel}"\nprofile = "minimal"\n')


class Platform(Distribution):
    """Not pure: installed to platlib, in a wheel of the platform"""

    def has_ext_modules(self):
        return True


class Wheel(bdist_wheel):
    def get_tag(self):
        return "py3", "none", super().get_tag()[2]


setup(distclass=Platform, cmdclass={"build_py": BuildPy, "bdist_wheel": Wheel, "sdist": Sdist})
