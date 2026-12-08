"""Verify the tested MongoEco distributions before requesting PyPI approval."""

import hashlib
import runpy
import sys
import tarfile
import zipfile

from email.parser import BytesHeaderParser
from pathlib import Path


def verify_release(root: Path, tag: str) -> None:
    version = runpy.run_path(str(root / "src/mongoeco/_version.py"))["__version__"]
    if tag != f"v{version}":
        msg = f"Tag {tag!r} does not match MongoEco {version}"
        raise ValueError(msg)

    stem = f"mongoeco-{version}"
    dist = root / "dist"
    wheel = dist / f"{stem}-py3-none-any.whl"
    sdist = dist / f"{stem}.tar.gz"
    if set(dist.iterdir()) != {wheel, sdist}:
        msg = f"Expected exactly {wheel.name} and {sdist.name} in dist/"
        raise ValueError(msg)

    # Reproduce the main build's sha256sum format using only the two expected paths.
    lines = []
    for path in (wheel, sdist):
        with path.open("rb") as stream:
            digest = hashlib.file_digest(stream, "sha256").hexdigest()
        lines.append(f"{digest}  dist/{path.name}")
    manifest = root / "artifact-manifest/SHA256SUMS"
    if sorted(manifest.read_text().splitlines()) != sorted(lines):
        msg = "Distribution files do not match the SHA-256 manifest from main"
        raise ValueError(msg)

    with zipfile.ZipFile(wheel) as archive:
        wheel_info = archive.read(f"{stem}.dist-info/METADATA")
    with tarfile.open(sdist, "r:gz") as archive:
        member = archive.getmember(f"{stem}/PKG-INFO")
        if not member.isfile():
            msg = "Expected a regular PKG-INFO file in the sdist"
            raise ValueError(msg)
        with archive.extractfile(member) as stream:
            sdist_info = stream.read()
    for path, data in ((wheel, wheel_info), (sdist, sdist_info)):
        metadata = BytesHeaderParser().parsebytes(data)
        if metadata.get_all("Name") != ["mongoeco"] or metadata.get_all("Version") != [
            version
        ]:
            msg = f"Package metadata in {path.name} does not match {stem}"
            raise ValueError(msg)


if __name__ == "__main__":
    verify_release(Path.cwd(), sys.argv[1])
