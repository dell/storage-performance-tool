#!/usr/bin/env python3
"""Make the files of a release from executables that are already built.

    package.py pack TARGET EXECUTABLE DIRECTORY   one archive, on the platform of TARGET
    package.py sums DIRECTORY                     SHA256SUMS of the archives of all platforms

`pack` runs the executable, so that only a release build of this commit for
TARGET becomes an archive, and checks that it needs nothing that its users may
lack. `sums` checks that all archives are such builds. `--preview` takes any
other build too. Equal executables give equal archives. `spt update` and the
download of workers expect these names.
"""

import argparse
import gzip
import hashlib
import json
import pathlib
import re
import subprocess
import sys
import zipfile

# The archives of a release and the features in them, besides those that all have.
PLATFORMS = {
    "x86_64-unknown-linux-gnu": "linux-amd64.gz",
    "aarch64-unknown-linux-gnu": "linux-arm64.gz",
    "x86_64-apple-darwin": "darwin-amd64.gz",
    "aarch64-apple-darwin": "darwin-arm64.gz",
    "x86_64-pc-windows-msvc": "windows-amd64.zip",
}
EVERYWHERE = {"dummy-mock", "fs", "js", "s3", "s3-aws", "s3-tables"}
ON_LINUX = {"s3-rdma", "worker-session"}

# The oldest systems that an archive runs on. MACOSX_DEPLOYMENT_TARGET of the
# build and the image of build-linux.sh have to be as old.
GLIBC = (2, 28)
GCC = (8,)
MACOS = (11, 0)
LINUX_LIBRARIES = {"libc.so.6", "libm.so.6", "libgcc_s.so.1", "libdl.so.2", "libpthread.so.0", "librt.so.1",
                   "ld-linux-x86-64.so.2", "ld-linux-aarch64.so.1"}


def fail(text):
    sys.exit(f"package.py: {text}")


def output(*command):
    return subprocess.run(command, check=True, stdout=subprocess.PIPE, text=True, timeout=60).stdout


def numbers(text):
    return tuple(int(n) for n in text.split("."))


def head():
    """The commit that a release is made from."""
    return output("git", "-C", str(pathlib.Path(__file__).parent), "rev-parse", "HEAD").strip()


def check_linux(path):
    """A newer library of C than GLIBC, or any other one, would stop the executable at its start."""
    dynamic = output("readelf", "--dynamic", "--wide", str(path))
    needed = set(re.findall(r"\(NEEDED\).*\[(.+)\]", dynamic))
    if not needed or needed - LINUX_LIBRARIES:
        fail(f"{path} needs the libraries {sorted(needed)}")
    if found := re.search(r"\((?:RPATH|RUNPATH)\).*", dynamic):
        fail(f"{path} looks for libraries in a place of its own: {found[0]}")
    for name, most in (("GLIBC", GLIBC), ("GCC", GCC)):
        versions = re.findall(rf"\b{name}_(\w[\w.]*)", output("readelf", "--version-info", "--wide", str(path)))
        newest = max((numbers(v) if v[0].isdigit() else (999,) for v in versions), default=None)
        if not newest or newest > most:
            fail(f"{path} needs {name} {newest}, releases are for {most}. Build it with scripts/build-linux.sh")


def check_macos(path):
    libraries = re.findall(r"^\t(.+?) \(compatibility", output("otool", "-L", str(path)), re.M)
    if not libraries or not all(name.startswith(("/usr/lib/", "/System/Library/")) for name in libraries):
        fail(f"{path} needs the libraries {libraries}")
    oldest = re.findall(r"^ *(?:minos|version) ([0-9.]+)$", output("vtool", "-show-build", str(path)), re.M)
    if not oldest or numbers(oldest[0]) > MACOS:
        fail(f"{path} needs macOS {oldest}, releases are for {MACOS}. Set MACOSX_DEPLOYMENT_TARGET")


def check_windows(path):
    # Windows itself has no such library, and nothing tells the user which package does.
    if found := re.search(rb"(?i)(vcruntime|msvcp)\d+\w*\.dll", path.read_bytes()):
        fail(f"{path} needs {found[0].decode()}. Build it with RUSTFLAGS=-Ctarget-feature=+crt-static")


def features(target):
    return EVERYWHERE | (ON_LINUX if "linux" in target else set())


def check_build(build, target, preview):
    if build["target"] != target:
        fail(f"this is a build for {build['target']}, not {target}")
    expected = features(target)
    if set(build["features"]) != expected:
        fail(f"the build has the features {build['features']}, expected {sorted(expected)}")
    if not preview and (build["development"] or build["source_dirty"] is not False or build["revision"] != head()):
        fail(f"releases need a build with SPT_BUILD_RELEASE=true of a clean checkout of {head()}")


def unpacked(archive):
    if archive.suffix != ".zip":
        return gzip.decompress(archive.read_bytes())
    with zipfile.ZipFile(archive) as file:
        (name,) = file.namelist()
        return file.read(name)


def pack(options):
    target, path = options.target, options.executable
    build = json.loads(output(str(path.resolve()), "version", "--json"))
    check_build(build, target, options.preview)
    {"linux": check_linux, "apple": check_macos, "pc": check_windows}[target.split("-")[1].replace("unknown", "linux")](path)
    name = f"spt-{build['version']}-{PLATFORMS[target]}"
    options.directory.mkdir(parents=True, exist_ok=True)
    archive = options.directory / name
    data = path.read_bytes()
    if name.endswith(".zip"):
        entry = zipfile.ZipInfo(name.removesuffix(".zip") + ".exe")
        entry.external_attr, entry.compress_type = 0o100755 << 16, zipfile.ZIP_DEFLATED
        with zipfile.ZipFile(archive, "w") as file:
            file.writestr(entry, data, compresslevel=9)
    else:
        archive.write_bytes(gzip.compress(data, 9, mtime=0))
    print(f"{archive}: {archive.stat().st_size} bytes, {len(data)} unpacked, commit {build['revision']}")


def sums(options):
    """`spt update` takes a file by its line here, so a missing or foreign one stops the release."""
    found = {path.name: path for path in options.directory.iterdir() if path.name.startswith("spt-")}
    versions = {name.removesuffix(f"-{suffix}")[4:] for name in found for suffix in PLATFORMS.values()
                if name.endswith(f"-{suffix}")}
    expected = {f"spt-{version}-{suffix}" for version in versions for suffix in PLATFORMS.values()}
    if len(versions) != 1 or set(found) != expected:
        fail(f"expected one archive of the same version for each platform, found {sorted(found)}")
    if not options.preview:
        # Each comes from a computer of its own, and only some of them could run here.
        for target, suffix in PLATFORMS.items():
            name = f"spt-{min(versions)}-{suffix}"
            executable = unpacked(found[name])
            for kind, wanted in (
                ("build", {f"{min(versions)} {target} {head()} development=false dirty=false"}),
                ("feature", features(target)),
            ):
                marks = re.findall(rb"spt-%s-mark ([^;]{1,200});" % kind.encode(), executable)
                marks = {mark.decode(errors="replace") for mark in marks}
                if marks != wanted:
                    fail(f"{name} has the {kind} marks {sorted(marks)}, not {sorted(wanted)}")
    lines = [f"{hashlib.sha256(found[name].read_bytes()).hexdigest()}  {name}\n" for name in sorted(expected)]
    (options.directory / "SHA256SUMS").write_text("".join(lines), newline="\n")
    print("".join(lines), end="")


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    commands = parser.add_subparsers(required=True)
    command = commands.add_parser("pack")
    command.add_argument("--preview", action="store_true", help="take a development build too")
    command.add_argument("target", choices=PLATFORMS)
    command.add_argument("executable", type=pathlib.Path)
    command.add_argument("directory", type=pathlib.Path)
    command.set_defaults(run=pack)
    command = commands.add_parser("sums")
    command.add_argument("--preview", action="store_true", help="take archives of other builds too")
    command.add_argument("directory", type=pathlib.Path)
    command.set_defaults(run=sums)
    options = parser.parse_args()
    options.run(options)


if __name__ == "__main__":
    main()
