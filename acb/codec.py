"""Small, strict primitives shared at the file boundary."""

import hashlib
import json
from pathlib import Path
from typing import Any


def require(condition: bool, message: str) -> None:
    if not condition:
        raise ValueError(message)


def line(obj: Any) -> bytes:
    return (json.dumps(obj, ensure_ascii=False, allow_nan=False, sort_keys=True,
                       separators=(",", ":")) + "\n").encode("utf-8")


def sha(raw: bytes) -> str:
    return hashlib.sha256(raw).hexdigest()


def digest(obj: Any) -> str:
    return sha(line(obj))


def _object(pairs):
    result = {}
    for key, value in pairs:
        require(key not in result, "duplicate JSON key")
        result[key] = value
    return result


def _invalid_number(_):
    raise ValueError("only integers are allowed")


def parse(raw: bytes):
    return json.loads(raw.decode("utf-8"), object_pairs_hook=_object,
                      parse_float=_invalid_number, parse_constant=_invalid_number)


def read_file(path: Path, limit: int = 16_777_216) -> bytes:
    require(path.is_file() and not path.is_symlink() and not path.is_junction()
            and path.stat().st_nlink == 1 and path.stat().st_size <= limit,
            "expected a bounded independent file")
    with path.open("rb") as stream:
        raw = stream.read(limit + 1)
    require(len(raw) <= limit, "file too large")
    return raw


def inventory(path: Path, names: set[str]) -> None:
    require(path.is_dir() and not path.is_symlink() and not path.is_junction()
            and {entry.name for entry in path.iterdir()} == names, "unexpected file inventory")


def fields(obj, names: str) -> None:
    require(type(obj) is dict and obj.keys() == set(names.split()), "unexpected fields")


def natural(n) -> bool:
    return type(n) is int and n >= 0
