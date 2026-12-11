"""Read and replace plaintext history without treating a bad file as absent."""

import json
import os
import re
from stat import S_ISREG
from pathlib import Path
from tempfile import NamedTemporaryFile


def read_bytes(path):
    path = Path(path)
    try:
        info = path.lstat()
    except FileNotFoundError:
        return None
    if not S_ISREG(info.st_mode):
        raise ValueError(f"Historical data must be a regular file: {path}")
    return path.read_bytes()


def valid_slug(value):
    return isinstance(value, str) and re.fullmatch(r"[a-z0-9][a-z0-9_-]*", value) is not None


def read_json(path):
    raw = read_bytes(path)
    if raw is None:
        return None, None
    value = json.loads(raw)
    if isinstance(value, dict) and "ct" in value:
        # Retain the existing explicit, read-only legacy migration path.
        if not os.environ.get("PRICE_DATA_SECRET"):
            raise ValueError(f"Encrypted history requires the legacy reader: {path}")
        import crypto_price
        value = crypto_price.load_json(os.fspath(path))
        if raw != read_bytes(path):
            raise RuntimeError(f"Historical data changed while reading: {path}")
    if not isinstance(value, dict):
        raise ValueError(f"Historical data must be an object: {path}")
    return raw, value


def json_bytes(document):
    return json.dumps(document, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode("utf-8")


def staging_file(path, content):
    path.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=path.parent, prefix="." + path.name + ".", suffix=".tmp", delete=False) as handle:
        temp = Path(handle.name)
        try:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        except BaseException:
            handle.close()
            temp.unlink(missing_ok=True)
            raise
    return temp


def replace_documents(updates):
    """Validate the read set and stage every replacement before changing a path."""
    staged = {}
    originals = {}
    replaced = []
    preserve = set()
    try:
        for name, (before, after) in updates.items():
            file = Path(name)
            if before != read_bytes(file):
                raise RuntimeError(f"Historical data changed before replacement: {file}")
            if before == after:
                continue
            staged[file] = staging_file(file, after) if after is not None else None
            if before is not None:
                originals[file] = staging_file(file, before)
        for name, (before, after) in updates.items():
            file = Path(name)
            if file not in staged:
                continue
            if before != read_bytes(file):
                raise RuntimeError(f"Historical data changed before replacement: {file}")
            if after is None:
                file.unlink()
            elif before is None:
                os.link(staged[file], file)
            else:
                os.replace(staged[file], file)
            replaced.append((file, after))
        for name, (_, after) in updates.items():
            if read_bytes(name) != after:
                raise RuntimeError(f"Historical data changed during replacement: {name}")
    except BaseException:
        conflicts = []
        for file, after in reversed(replaced):
            try:
                if read_bytes(file) != after:
                    raise RuntimeError("file changed after replacement")
                if file in originals:
                    if after is None:
                        os.link(originals[file], file)
                    else:
                        os.replace(originals[file], file)
                else:
                    file.unlink()
            except (OSError, RuntimeError, ValueError):
                backup = originals.get(file)
                if backup is not None:
                    preserve.add(backup)
                conflicts.append(f"{file} (original: {backup})" if backup else str(file))
        if conflicts:
            raise RuntimeError(f"Historical replacement interrupted; manual recovery required: {conflicts}")
        raise
    finally:
        for file in (*staged.values(), *originals.values()):
            if file is not None and file not in preserve:
                file.unlink(missing_ok=True)
