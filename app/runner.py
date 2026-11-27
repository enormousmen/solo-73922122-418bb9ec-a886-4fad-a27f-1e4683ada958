"""Test runner: materialise *the files of one exact commit* and run its QA.

Every job gets a fresh temporary directory populated from ``git archive
<sha>`` of the built-in repository.  Two concurrent jobs therefore read two
different commits' files and can never observe each other's working tree.

Archive transfer is deliberately bounded:

* ``git archive`` writes straight into a pipe; the runner only ever holds a
  small fixed-size buffer in memory (the tar stream is never fully buffered);
* no full ``.tar`` copy is written to disk — members are streamed one by one
  into the job's own temporary directory and the tar metadata is consumed in
  bounded chunks;
* extraction runs alongside ``git archive`` in its own process group, which is
  killed on failure or when the configurable *preparation* deadline expires,
  before the temporary directory is removed;
* the QA script only starts after ``git archive`` exited 0 and every archive
  member was extracted successfully.
"""
from __future__ import annotations

import os
import random
import shutil
import signal
import subprocess
import sys
import tarfile
import tempfile
import threading
import time
from dataclasses import dataclass, field
from typing import List, Optional


# Fixed in-memory ceiling for the archive transfer / extraction path.  It is
# a module constant on purpose: callers cannot raise it per job.
ARCHIVE_BUFFER_LIMIT = 256 * 1024


@dataclass
class RunnerResult:
    kind: str  # pass | fail | skip | error
    output: str = ""
    read_files: List[dict] = field(default_factory=list)
    duration: float = 0.0
    workdir: str = ""
    # ``error`` means workspace preparation failed (archive transfer /
    # extraction / deadline) and QA never ran; ``qa`` means QA really ran and
    # reported a non-result outcome.  The page shows them differently.
    failure_stage: Optional[str] = None


class PreparationError(Exception):
    """Raised when a commit's workspace could not be prepared."""


# --------------------------------------------------------------------------- #
# Bounded streaming helpers
# --------------------------------------------------------------------------- #
class _BoundedReader:
    """Read-only adapter that never pulls more than ``limit`` bytes at once.

    ``tarfile`` asks for whole member payloads; this keeps the buffer handed
    to the tar parser at a fixed size no matter how large a file is.
    """

    def __init__(self, raw, limit: int = ARCHIVE_BUFFER_LIMIT):
        self._raw = raw
        self._limit = int(limit)

    def read(self, size: int = -1) -> bytes:
        if size is None or size < 0 or size > self._limit:
            size = self._limit
        return self._raw.read(size)


class _Sink:
    """Drain a pipe in bounded chunks (keeps only a small prefix)."""

    def __init__(self, raw, limit: int = ARCHIVE_BUFFER_LIMIT, keep: int = 16 * 1024):
        self._raw = raw
        self._limit = int(limit)
        self._keep = int(keep)
        self.chunks: List[bytes] = []
        self.size = 0
        self.overflow = False
        self.thread = threading.Thread(target=self._pump, daemon=True)

    def start(self) -> "_Sink":
        self.thread.start()
        return self

    def _pump(self) -> None:
        try:
            while True:
                chunk = self._raw.read(self._limit)
                if not chunk:
                    return
                if self.size < self._keep:
                    self.chunks.append(chunk)
                    self.size += len(chunk)
                else:
                    self.overflow = True
        except (ValueError, OSError):
            return

    def join(self, timeout: float) -> None:
        self.thread.join(timeout)

    def text(self) -> str:
        body = b"".join(self.chunks).decode("utf-8", "replace")
        if self.overflow:
            body += "\n[runner] stderr truncated"
        return body


class _Extractor:
    """Extract a git-archive tar stream member by member with a hard budget.

    ``max_member_bytes`` / ``max_total_bytes`` bound what a hostile or
    unexpectedly large commit can put on disk.  The preparation ``deadline``
    is checked before every member and every read chunk, and a watchdog thread
    can cancel it when the deadline passes.
    """

    def __init__(
        self,
        stream,
        dest: str,
        *,
        deadline: float,
        buffer_limit: int = ARCHIVE_BUFFER_LIMIT,
        max_member_bytes: int = 512 * 1024 * 1024,
        max_total_bytes: int = 1024 * 1024 * 1024,
    ):
        self.stream = stream
        self.dest = dest
        self.deadline = deadline
        self.buffer_limit = min(int(buffer_limit), ARCHIVE_BUFFER_LIMIT)
        self.max_member_bytes = max_member_bytes
        self.max_total_bytes = max_total_bytes
        self.extracted = 0
        self._cancel = threading.Event()

    def cancel(self) -> None:
        self._cancel.set()

    # ------------------------------------------------------------------
    def _check_deadline(self) -> None:
        if self._cancel.is_set():
            raise PreparationError("workspace preparation cancelled")
        if time.monotonic() > self.deadline:
            raise PreparationError("workspace preparation timed out")

    def run(self) -> None:
        try:
            with tarfile.open(fileobj=_BoundedReader(self.stream, self.buffer_limit),
                              mode="r|") as tf:
                for member in tf:
                    self._check_deadline()
                    self._extract_member(tf, member)
        except (ValueError, EOFError, OSError) as exc:
            # A watchdog may close the pipe underneath a blocked read; report
            # that as the deadline cancellation it is rather than as an
            # opaque "I/O operation on closed file".
            if self._cancel.is_set() or time.monotonic() > self.deadline:
                raise PreparationError("workspace preparation cancelled") from exc
            raise

    def _extract_member(self, tf: tarfile.TarFile, member: tarfile.TarInfo) -> None:
        target = self._safe_target(member.name)
        if member.isdir():
            os.makedirs(target, mode=0o755, exist_ok=True)
            return
        if member.isreg():
            if member.size > self.max_member_bytes:
                raise PreparationError(
                    f"member {member.name!r} is {member.size} bytes, over the "
                    f"{self.max_member_bytes}-byte per-file limit"
                )
            if self.extracted + member.size > self.max_total_bytes:
                raise PreparationError(
                    f"archive exceeds the {self.max_total_bytes}-byte "
                    "extraction budget"
                )
            os.makedirs(os.path.dirname(target) or self.dest, exist_ok=True)
            src = tf.extractfile(member)
            if src is None:  # pragma: no cover - regular files always have data
                raise PreparationError(f"cannot read member {member.name!r}")
            written = 0
            with open(target, "wb") as out:
                while True:
                    self._check_deadline()
                    chunk = src.read(self.buffer_limit)
                    if not chunk:
                        break
                    written += len(chunk)
                    self.extracted += len(chunk)
                    if written > self.max_member_bytes:
                        raise PreparationError(
                            f"member {member.name!r} exceeds the per-file limit"
                        )
                    if self.extracted > self.max_total_bytes:
                        raise PreparationError(
                            f"archive exceeds the {self.max_total_bytes}-byte "
                            "extraction budget"
                        )
                    out.write(chunk)
            if written != member.size:
                raise PreparationError(
                    f"member {member.name!r} truncated: expected "
                    f"{member.size} bytes, got {written}"
                )
            try:
                os.chmod(target, 0o644)
            except OSError:  # pragma: no cover - platform dependent
                pass
            return
        if member.issym():
            # Symlinks become plain files so a hostile member can never make
            # the QA process read outside its own temporary directory.
            payload = member.linkname.encode("utf-8", "surrogateescape")
            os.makedirs(os.path.dirname(target) or self.dest, exist_ok=True)
            with open(target, "wb") as out:
                out.write(payload)
            self.extracted += len(payload)
            return
        if member.islnk():
            # Hard links resolve inside the extracted tree only.
            link_target = self._safe_target(member.linkname)
            os.makedirs(os.path.dirname(target) or self.dest, exist_ok=True)
            if not os.path.exists(link_target):
                raise PreparationError(
                    f"hard-link member {member.name!r} points at missing "
                    f"{member.linkname!r}"
                )
            shutil.copyfile(link_target, target)
            self.extracted += os.path.getsize(target)
            return
        # Devices, FIFOs and other special members have no business in a
        # source archive: refuse instead of silently skipping them.
        raise PreparationError(
            f"unsupported tar member type {member.type!r} for {member.name!r}"
        )

    def _safe_target(self, name: str) -> str:
        if not name or name.startswith("/") or "\x00" in name:
            raise PreparationError(f"unsafe archive member name {name!r}")
        norm = os.path.normpath(name)
        if norm in (".", "..") or norm.startswith("../") or os.path.isabs(norm):
            raise PreparationError(f"unsafe archive member name {name!r}")
        target = os.path.join(self.dest, norm)
        root = os.path.realpath(self.dest)
        if os.path.commonpath([root, os.path.realpath(target)]) != root:
            raise PreparationError(f"archive member escapes the workspace: {name!r}")
        return target


class GitArchiveRunner:
    def __init__(
        self,
        repo_path: str,
        work_root: str = "/tmp/gsb-bisect/work",
        *,
        delay_min: float = 0.0,
        delay_max: float = 0.0,
        timeout: int = 60,
        prepare_timeout: float = 30.0,
        archive_buffer_limit: int = ARCHIVE_BUFFER_LIMIT,
        max_member_bytes: int = 512 * 1024 * 1024,
        max_total_bytes: int = 1024 * 1024 * 1024,
    ):
        self.repo_path = repo_path
        self.work_root = work_root
        self.delay_min = float(delay_min)
        self.delay_max = float(delay_max)
        self.timeout = timeout
        # Separate, configurable deadline for *preparing the workspace* —
        # distinct from the QA execution timeout above.
        self.prepare_timeout = float(prepare_timeout)
        # The in-memory transfer buffer can be lowered for tests but never
        # raised above the module-wide ceiling.
        self.archive_buffer_limit = min(int(archive_buffer_limit),
                                        ARCHIVE_BUFFER_LIMIT)
        self.max_member_bytes = int(max_member_bytes)
        self.max_total_bytes = int(max_total_bytes)
        os.makedirs(self.work_root, exist_ok=True)

    # ------------------------------------------------------------- internals
    def _prepare(self, sha: str, dest: str, deadline: float) -> int:
        """Stream ``git archive <sha>`` into ``dest`` within ``deadline``.

        Returns the number of extracted bytes.  Raises PreparationError on any
        failure (non-zero git exit, malformed/truncated archive, deadline).
        """
        proc = subprocess.Popen(
            ["git", "-C", self.repo_path, "archive", "--format=tar", sha],
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            start_new_session=True,
        )
        assert proc.stdout is not None and proc.stderr is not None
        stderr = _Sink(proc.stderr).start()
        extractor = _Extractor(
            proc.stdout, dest, deadline=deadline,
            buffer_limit=self.archive_buffer_limit,
            max_member_bytes=self.max_member_bytes,
            max_total_bytes=self.max_total_bytes,
        )
        killed = threading.Event()

        def _kill() -> None:
            killed.set()
            extractor.cancel()
            _kill_group(proc, proc.stdout)

        timer = threading.Timer(max(0.0, deadline - time.monotonic()), _kill)
        timer.daemon = True
        timer.start()
        try:
            extractor.run()
            # Extraction consumed the end-of-archive marker; git may still be
            # flushing padding.  Give it the rest of the preparation budget.
            remaining = max(0.0, deadline - time.monotonic())
            try:
                rc = proc.wait(timeout=remaining)
            except subprocess.TimeoutExpired:
                killed.set()
                _kill_group(proc, proc.stdout)
                raise PreparationError(
                    f"workspace preparation timed out after "
                    f"{self.prepare_timeout:g}s"
                ) from None
            if killed.is_set():
                raise PreparationError(
                    f"workspace preparation timed out after "
                    f"{self.prepare_timeout:g}s"
                )
            if rc != 0:
                stderr.join(2)
                raise PreparationError(
                    f"git archive {sha} failed (exit {rc}): "
                    f"{stderr.text().strip()}"
                )
            return extractor.extracted
        except PreparationError as exc:
            _kill_group(proc, proc.stdout)
            if killed.is_set() and "timed out" not in str(exc):
                raise PreparationError(
                    f"workspace preparation timed out after "
                    f"{self.prepare_timeout:g}s (cancelled mid-extraction)"
                ) from exc
            raise
        except (tarfile.TarError, EOFError, OSError) as exc:
            _kill_group(proc, proc.stdout)
            try:
                rc = proc.wait(timeout=2)
            except subprocess.TimeoutExpired:  # pragma: no cover
                rc = None
            stderr.join(1)
            if rc is not None and rc != 0:
                # A non-zero git exit is the root cause; the tar parser only
                # tripped over the truncated/empty stream.
                raise PreparationError(
                    f"git archive {sha} failed (exit {rc}): "
                    f"{stderr.text().strip()}"
                ) from exc
            raise PreparationError(f"extracting archive failed: {exc}") from exc
        finally:
            timer.cancel()
            _kill_group(proc, proc.stdout)
            try:
                proc.stdout.close()
            except OSError:  # pragma: no cover
                pass
            stderr.join(1)
            try:
                proc.stderr.close()
            except OSError:  # pragma: no cover
                pass
            try:
                proc.wait(timeout=2)
            except subprocess.TimeoutExpired:  # pragma: no cover
                pass

    @staticmethod
    def _parse_read_files(output: str) -> List[dict]:
        files: List[dict] = []
        seen = set()
        for line in output.splitlines():
            if line.startswith("READ "):
                rel = line[5:].strip()
                if rel and rel not in seen:
                    seen.add(rel)
                    files.append({"path": rel})
        return files

    def _run_qa(self, dest: str, output_parts: List[str]) -> RunnerResult:
        checker = os.path.join(dest, "qa", "run_check.py")
        if not os.path.exists(checker):
            return RunnerResult(
                kind="error",
                output="\n".join(output_parts)
                + "\n[runner] qa/run_check.py missing at this commit",
                failure_stage="qa",
            )
        env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "LANG": "C.UTF-8",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        proc = subprocess.run(
            [sys.executable, "-I", checker],
            cwd=dest, env=env, capture_output=True,
            text=True, timeout=self.timeout,
        )
        out = (proc.stdout or "") + (proc.stderr or "")
        output_parts.append(f"$ python -I qa/run_check.py   # exit {proc.returncode}")
        output_parts.append(out.strip())
        read_files = self._parse_read_files(out)
        kind = {0: "pass", 77: "skip"}.get(proc.returncode, "fail")
        failure_stage = None
        if proc.returncode not in (0, 1, 77):
            kind = "error"
            failure_stage = "qa"
        return RunnerResult(
            kind=kind, output="\n".join(output_parts),
            read_files=read_files, failure_stage=failure_stage,
        )

    # --------------------------------------------------------------- main API
    def __call__(self, sha: str) -> RunnerResult:
        return self.run(sha)

    def run(self, sha: str) -> RunnerResult:
        started = time.time()
        deadline = time.monotonic() + self.prepare_timeout
        short = sha[:10]
        dest = tempfile.mkdtemp(prefix=f"qa-{short}-", dir=self.work_root)
        output_parts: List[str] = [
            f"$ # isolated checkout of {sha}",
            f"$ git -C {self.repo_path} archive {sha} | stream-extract -C {dest}",
        ]
        try:
            # --- preparation phase (bounded memory, no tar copy on disk) ---
            prepared_bytes = self._prepare(sha, dest, deadline)
            output_parts.append(
                f"[runner] extracted commit files into {dest} "
                f"({prepared_bytes} bytes streamed; no tar copy kept)"
            )

            # --- QA phase: only after a complete, successful extraction ----
            if self.delay_max > 0:
                hi = max(self.delay_max, self.delay_min)
                time.sleep(random.uniform(self.delay_min, hi))

            result = self._run_qa(dest, output_parts)
            result.duration = round(time.time() - started, 3)
            result.workdir = dest
            if result.kind == "error":
                result.output += (
                    "\n[runner] QA 阶段出错；本次实测记为出错（未知），"
                    "不可据此推断其他提交"
                )
            return result
        except PreparationError as exc:
            output_parts.append(f"[runner] 准备阶段失败：{exc}")
            return RunnerResult(
                kind="error",
                output="\n".join(output_parts),
                duration=round(time.time() - started, 3),
                failure_stage="error",
            )
        except subprocess.TimeoutExpired:
            return RunnerResult(
                kind="error",
                output="\n".join(output_parts)
                + f"\n[runner] QA timed out after {self.timeout}s",
                duration=round(time.time() - started, 3),
                workdir=dest,
                failure_stage="qa",
            )
        except Exception as exc:  # noqa: BLE001
            return RunnerResult(
                kind="error",
                output="\n".join(output_parts)
                + f"\n[runner] {type(exc).__name__}: {exc}",
                duration=round(time.time() - started, 3),
                workdir=dest,
                failure_stage="error",
            )
        finally:
            # Worker processes are already dead / reaped at this point, so the
            # slot can be returned only after the temporary dir is gone.
            shutil.rmtree(dest, ignore_errors=True)


def _kill_group(proc: subprocess.Popen, stdout=None) -> None:
    """Terminate git and its children, then reap the process.

    Signalling a child is not always permitted (the sandbox denies SIGTERM to
    processes it did not raise through a normal fork on every platform), so
    closing the archive pipe is the reliable fallback: git dies with EPIPE /
    SIGPIPE as soon as nothing drains its stdout.
    """
    if proc.poll() is not None:
        return
    try:
        os.killpg(proc.pid, signal.SIGTERM)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.terminate()
        except (ProcessLookupError, PermissionError, OSError):
            pass
    try:
        proc.wait(timeout=1)
        return
    except subprocess.TimeoutExpired:
        pass
    # Close the read end so a blocked git archive writer fails immediately.
    if stdout is not None:
        try:
            stdout.close()
        except OSError:  # pragma: no cover
            pass
    try:
        os.killpg(proc.pid, signal.SIGKILL)
    except (ProcessLookupError, PermissionError, OSError):
        try:
            proc.kill()
        except (ProcessLookupError, PermissionError, OSError):
            pass
    try:
        proc.wait(timeout=2)
    except subprocess.TimeoutExpired:  # pragma: no cover
        pass


class GlobalSlotGate:
    """Process-wide cap on actually executing tests.

    Every session already caps itself at two in-flight jobs; this wrapper makes
    the literal "at most two tests run at the same time" guarantee hold even
    if several rounds are created through the API concurrently.
    """

    def __init__(self, inner, slots: int = 2):
        self.inner = inner
        self.semaphore = threading.BoundedSemaphore(slots)
        self.slots = slots

    def __call__(self, sha: str) -> RunnerResult:
        with self.semaphore:
            return self.inner(sha)
