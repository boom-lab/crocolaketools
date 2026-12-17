#!/usr/bin/env python3

## @file snapshots.py
#
# Dated snapshots of a dataset and the `current` link that publishes one.
#
# Layout of a dataset folder:
#
#   <root>/snapshots/<YYYY-MM-DD>/   one folder per run, written by the converter
#   <root>/current -> snapshots/<YYYY-MM-DD>
#
# Readers use <root>/current. publish() repoints it in one rename, so a reader
# sees either the previous snapshot or the new one, never a half-written run.
#
## @date Fri 11 Dec 2026

##########################################################################
import os
import re
import shutil
from pathlib import Path
from typing import Optional, Union
##########################################################################

SNAPSHOTS_DIR = "snapshots"
CURRENT = "current"

#: Name of a snapshot folder written by a run.
SNAPSHOT_NAME_RE = re.compile(r"\d{4}-\d{2}-\d{2}")

class SnapshotError(RuntimeError):
    """Raised when a dataset folder is not in the layout an operation needs."""

def dataset_root(snapshot_dir: Union[str, Path]) -> Path:
    """Return <root> for <root>/snapshots/<date>, checking the layout."""
    snapshot_dir = Path(os.path.abspath(snapshot_dir))
    if snapshot_dir.parent.name != SNAPSHOTS_DIR:
        raise SnapshotError(
            f"{snapshot_dir} is not in a {SNAPSHOTS_DIR}/ folder; expected "
            f"<dataset>/{SNAPSHOTS_DIR}/<YYYY-MM-DD>."
        )
    if not SNAPSHOT_NAME_RE.fullmatch(snapshot_dir.name):
        raise SnapshotError(
            f"{snapshot_dir.name} is not a snapshot name; expected YYYY-MM-DD."
        )
    return snapshot_dir.parent.parent

def dated_snapshots(root: Union[str, Path]) -> list[Path]:
    """Return <root>/snapshots/<YYYY-MM-DD> folders, oldest first.

    Folders with other names (e.g. 2026-11-06_pre-fill-value-fix) are left out.
    """
    snapdir = Path(root) / SNAPSHOTS_DIR
    if not snapdir.is_dir():
        return []
    return sorted(p for p in snapdir.iterdir()
                  if p.is_dir() and SNAPSHOT_NAME_RE.fullmatch(p.name))

def published_snapshot(root: Union[str, Path]) -> Optional[Path]:
    """Return the snapshot <root>/current points at, or None if it is no link."""
    current = Path(root) / CURRENT
    if not current.is_symlink():
        return None
    return Path(os.path.realpath(current))

def publish(snapshot_dir: Union[str, Path]) -> Optional[Path]:
    """Point <root>/current at snapshot_dir; return what it pointed at before.

    The link is relative (snapshots/<date>), so the dataset folder can move.
    It is created under a temporary name and renamed over `current`, which
    replaces the link in one step. Refuses if `current` is a real folder: run
    the migration (migrate_to_symlink) first, otherwise the old layout would
    keep writing into it.
    """
    snapshot_dir = Path(os.path.abspath(snapshot_dir))
    root = dataset_root(snapshot_dir)
    if snapshot_dir.is_symlink() or not snapshot_dir.is_dir():
        raise SnapshotError(f"{snapshot_dir} is not a folder.")
    if not any(snapshot_dir.glob("*.parquet")):
        raise SnapshotError(f"{snapshot_dir} holds no .parquet files; not publishing it.")

    current = root / CURRENT
    if current.exists() and not current.is_symlink():
        raise SnapshotError(
            f"{current} is a folder, not a link. Migrate it first "
            f"(migrate_crocolake_current to-symlink)."
        )
    previous = published_snapshot(root)

    tmp = root / f".{CURRENT}.tmp-{os.getpid()}"
    if tmp.is_symlink() or tmp.exists():
        tmp.unlink()
    os.symlink(os.path.join(SNAPSHOTS_DIR, snapshot_dir.name), tmp)
    try:
        os.replace(tmp, current)
    except BaseException:
        tmp.unlink(missing_ok=True)
        raise
    return previous

def check_not_published_link(outdir: Union[str, Path]) -> None:
    """Raise if outdir is a link to a snapshot, such as `current`.

    Converters overwrite their output folder. Through the link, that would
    overwrite the published snapshot. Write to snapshots/<date> and publish.
    Links to anything else (e.g. to scratch storage) are allowed.
    """
    path = Path(os.path.abspath(outdir))
    if path.is_symlink() and Path(os.path.realpath(path)).parent.name == SNAPSHOTS_DIR:
        raise SnapshotError(
            f"Output folder {path} is a link (to {os.readlink(path)}); writing "
            f"through it would overwrite that snapshot. Point outdir_pq at "
            f"{SNAPSHOTS_DIR}/${{RUN_DATE}}/ and publish with publish_crocolake."
        )

def _listing(folder: Path) -> dict[str, int]:
    """Return {relative path: size} of the files under folder (links not followed)."""
    listing = {}
    for dirpath, _, filenames in os.walk(folder):
        for name in filenames:
            path = Path(dirpath) / name
            listing[str(path.relative_to(folder))] = path.lstat().st_size
    return listing

def migrate_to_symlink(root: Union[str, Path], date: Optional[str] = None,
                       apply: bool = False) -> list[str]:
    """Replace the folder <root>/current with a link to a snapshot.

    date given: snapshots/<date> becomes the target. If it exists, it must hold
    the same files, with the same sizes, as current/; if it does not, current/
    is moved there.
    date not given: the newest dated snapshot holding the same files as
    current/ becomes the target; there must be one.

    current/ is not deleted: it is renamed current.pre-migration, for the
    caller to remove once the new layout has run. Returns the actions, which
    are only printed unless apply is True.
    """
    root = Path(os.path.abspath(root))
    current = root / CURRENT
    if current.is_symlink():
        return [f"{current} is already a link to {os.readlink(current)}; nothing to do"]
    if not current.is_dir():
        raise SnapshotError(f"{current} does not exist.")
    kept = root / f"{CURRENT}.pre-migration"
    if kept.exists() or kept.is_symlink():
        raise SnapshotError(f"{kept} exists; remove it or move it away first.")

    listing = _listing(current)
    if not listing:
        raise SnapshotError(f"{current} is empty; nothing to migrate.")

    if date is None:
        matches = [s for s in dated_snapshots(root) if _listing(s) == listing]
        if not matches:
            raise SnapshotError(
                f"No snapshot in {root / SNAPSHOTS_DIR} holds the same files as "
                f"{current}; give the date to move current/ to."
            )
        target = matches[-1]
    else:
        if not SNAPSHOT_NAME_RE.fullmatch(date):
            raise SnapshotError(f"{date} is not a date written YYYY-MM-DD.")
        target = root / SNAPSHOTS_DIR / date

    actions = []
    if target.exists():
        if _listing(target) != listing:
            raise SnapshotError(
                f"{target} exists and does not hold the same files as {current}."
            )
        actions.append(f"rename {current} -> {kept}")
    else:
        actions.append(f"move {current} -> {target}")
    actions.append(f"link {current} -> {SNAPSHOTS_DIR}/{target.name}")

    if apply:
        if target.exists():
            os.rename(current, kept)
        else:
            target.parent.mkdir(parents=True, exist_ok=True)
            os.rename(current, target)
        os.symlink(os.path.join(SNAPSHOTS_DIR, target.name), current)
    return actions

def migrate_to_directory(root: Union[str, Path], date: Optional[str] = None,
                         apply: bool = False) -> list[str]:
    """Replace the link <root>/current with a folder copied from a snapshot.

    The rollback to v1.1.5, which writes into current/ and copies it to
    snapshots/. The copy comes from snapshots/<date>, or by default from the
    snapshot current points at. The copy is made under a temporary name first;
    the link is removed only once the copy is complete. Returns the actions,
    which are only printed unless apply is True.
    """
    root = Path(os.path.abspath(root))
    current = root / CURRENT
    if not current.is_symlink():
        if current.is_dir():
            return [f"{current} is already a folder; nothing to do"]
        raise SnapshotError(f"{current} does not exist.")

    if date is None:
        source = Path(os.path.realpath(current))
    else:
        source = root / SNAPSHOTS_DIR / date
    if not source.is_dir():
        raise SnapshotError(f"{source} is not a folder.")

    tmp = root / f".{CURRENT}.copy"
    if tmp.exists() or tmp.is_symlink():
        raise SnapshotError(f"{tmp} exists, left by an earlier attempt; remove it first.")

    actions = [f"copy {source} -> {tmp}",
               f"remove link {current} (-> {os.readlink(current)})",
               f"rename {tmp} -> {current}"]
    if apply:
        shutil.copytree(source, tmp, symlinks=True)
        current.unlink()
        os.rename(tmp, current)
    return actions
