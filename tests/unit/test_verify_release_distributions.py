import hashlib
import io
import tarfile
import zipfile

import pytest

from scripts.verify_release_distributions import verify_release


def make_release(root, *, wheel_version="1.0", sdist_version="1.0"):
    version_file = root / "src/mongoeco/_version.py"
    version_file.parent.mkdir(parents=True)
    version_file.write_text('__version__ = "1.0"\n')
    dist = root / "dist"
    dist.mkdir()
    wheel = dist / "mongoeco-1.0-py3-none-any.whl"
    with zipfile.ZipFile(wheel, "w") as archive:
        archive.writestr(
            "mongoeco-1.0.dist-info/METADATA",
            f"Name: mongoeco\nVersion: {wheel_version}\n",
        )
    sdist = dist / "mongoeco-1.0.tar.gz"
    info = f"Name: mongoeco\nVersion: {sdist_version}\n".encode()
    member = tarfile.TarInfo("mongoeco-1.0/PKG-INFO")
    member.size = len(info)
    with tarfile.open(sdist, "w:gz") as archive:
        archive.addfile(member, io.BytesIO(info))
    manifest = root / "artifact-manifest/SHA256SUMS"
    manifest.parent.mkdir()
    manifest.write_text(
        "".join(
            f"{hashlib.sha256(path.read_bytes()).hexdigest()}  dist/{path.name}\n"
            for path in (wheel, sdist)
        )
    )
    return wheel, sdist, manifest


def test_promotes_the_exact_tested_pair(tmp_path):
    make_release(tmp_path)
    verify_release(tmp_path, "v1.0")
    with pytest.raises(ValueError, match="Tag"):
        verify_release(tmp_path, "v1.1")


@pytest.mark.parametrize("kind", ["wheel", "sdist"])
def test_version_inside_each_distribution_must_match(tmp_path, kind):
    make_release(tmp_path, **{f"{kind}_version": "0.9"})
    with pytest.raises(ValueError, match="metadata"):
        verify_release(tmp_path, "v1.0")


@pytest.mark.parametrize("kind", ["wheel", "sdist"])
def test_modified_distribution_is_rejected(tmp_path, kind):
    wheel, sdist, _ = make_release(tmp_path)
    path = wheel if kind == "wheel" else sdist
    path.write_bytes(path.read_bytes() + b"changed")
    with pytest.raises(ValueError, match="SHA-256"):
        verify_release(tmp_path, "v1.0")


@pytest.mark.parametrize("missing", [True, False])
def test_incomplete_or_extra_distribution_is_rejected(tmp_path, missing):
    wheel, _, _ = make_release(tmp_path)
    if missing:
        wheel.unlink()
    else:
        (wheel.parent / "other.whl").touch()
    with pytest.raises(ValueError, match="exactly"):
        verify_release(tmp_path, "v1.0")


def test_manifest_must_cover_both_files(tmp_path):
    _, _, manifest = make_release(tmp_path)
    manifest.write_text(manifest.read_text().splitlines()[0] + "\n")
    with pytest.raises(ValueError, match="SHA-256"):
        verify_release(tmp_path, "v1.0")
