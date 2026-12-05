"""Inspect a built production image from the host, without adding test tools."""
import json
import subprocess
import sys
import tarfile

# Docker adds these mount points and markers when it creates a container.
ENGINE_FILES = {".dockerenv", "dev/console", "etc/hostname", "etc/hosts", "etc/resolv.conf"}


def inspect(image, platform):
    platform_args = ["--platform", platform] if platform else []
    metadata = json.loads(subprocess.check_output(["docker", "image", "inspect", *platform_args, image]))[0]
    if platform:
        assert platform == f"{metadata['Os']}/{metadata['Architecture']}", "unexpected platform"
    config = metadata["Config"]
    binary = "usr/local/bin/pulse"
    assert config["User"] == "65532:65532", config["User"]
    assert config["Entrypoint"] == ["/" + binary], config["Entrypoint"]
    container = subprocess.check_output(["docker", "create", *platform_args, image], text=True).strip()
    try:
        executables = []
        with subprocess.Popen(["docker", "export", container], stdout=subprocess.PIPE) as export:
            with tarfile.open(fileobj=export.stdout, mode="r|") as filesystem:
                for item in filesystem:
                    if item.isfile() or item.islnk():
                        assert not item.mode & 0o6000, f"setuid/setgid file: {item.name}"
                        assert not any(k.endswith("security.capability") for k in item.pax_headers), item.name
                        if item.mode & 0o111 and item.name not in ENGINE_FILES:
                            executables.append(item.name)
                        if item.name == binary:
                            assert item.uid == 0 and not item.mode & 0o222, "writable Pulse binary"
            assert export.wait() == 0, "docker export failed"
        assert executables == [binary], f"executables: {executables}"
    finally:
        subprocess.run(["docker", "rm", "-v", container], check=True, stdout=subprocess.DEVNULL)


if __name__ == "__main__":
    inspect(sys.argv[1], sys.argv[2] if len(sys.argv) > 2 else None)
