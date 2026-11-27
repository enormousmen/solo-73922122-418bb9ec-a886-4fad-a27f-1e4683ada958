"""Workspace-preparation failure semantics for :class:`GitArchiveRunner`.

Covers: bounded in-memory transfer (no full tar buffering), no tar copy on
disk, preparation deadline, kill + cleanup before the slot is returned, the
difference between preparation errors and QA errors, and the built-in
big-file preset.
"""
from __future__ import annotations

import os
import time

import pytest

from app.engine import BisectSession, InlineExecutor
from app.fixture import BIGDATA_SIZE, build_builtin_repo
from app.history import load_graph, validate_pair
from app.runner import (
    ARCHIVE_BUFFER_LIMIT, GitArchiveRunner, GlobalSlotGate, PreparationError,
)


@pytest.fixture(scope="module")
def repo(tmp_path_factory):
    path = tmp_path_factory.mktemp("prep-builtin") / "history-repo"
    build_builtin_repo(str(path), force=True)
    return str(path)


@pytest.fixture(scope="module")
def graph(repo):
    return load_graph(repo)


@pytest.fixture(scope="module")
def shas(repo):
    out = {}
    with open(os.path.join(repo, "BUILTIN_SHAS"), encoding="utf-8") as fh:
        for line in fh:
            k, v = line.split()
            out[k] = v
    return out


# --------------------------------------------------------- buffer ceiling
def test_buffer_limit_is_a_fixed_ceiling(tmp_path):
    """Callers cannot raise the in-memory transfer buffer above the ceiling."""
    r = GitArchiveRunner("unused", str(tmp_path), archive_buffer_limit=1 << 40)
    assert r.archive_buffer_limit == ARCHIVE_BUFFER_LIMIT
    r2 = GitArchiveRunner("unused", str(tmp_path), archive_buffer_limit=4096)
    assert r2.archive_buffer_limit == 4096


def test_big_commit_is_streamed_with_bounded_reads(repo, shas, tmp_path, monkeypatch):
    """git archive is consumed through a pipe in fixed-size reads.

    The adapter that feeds the tar parser is instrumented: no read may return
    more than the configured buffer, the archive is much larger than that
    buffer (so buffering it all at once would have shown up), and git is
    launched writing to a pipe.
    """
    from app import runner as runner_mod

    reads = []
    real_read = runner_mod._BoundedReader.read

    def recording_read(self, size=-1):
        data = real_read(self, size)
        reads.append(len(data))
        return data

    monkeypatch.setattr(runner_mod._BoundedReader, "read", recording_read)

    popen_kwargs = []
    real_popen = runner_mod.subprocess.Popen

    def recording_popen(*a, **kw):
        popen_kwargs.append(kw)
        return real_popen(*a, **kw)

    monkeypatch.setattr(runner_mod.subprocess, "Popen", recording_popen)

    r = GitArchiveRunner(repo, str(tmp_path / "w"), delay_min=0, delay_max=0,
                         archive_buffer_limit=32 * 1024)
    res = r.run(shas["x1"])
    assert res.kind == "fail", res.output
    assert popen_kwargs and popen_kwargs[0]["stdout"] is runner_mod.subprocess.PIPE
    assert reads, "expected reads through the bounded adapter"
    assert max(reads) <= 32 * 1024, f"unbounded read: {max(reads)}"
    # 4 MiB artifact must have been streamed in many bounded chunks.
    assert sum(reads) >= BIGDATA_SIZE
    assert len([n for n in reads if n]) > 50


def test_no_tar_file_is_ever_written(repo, shas, tmp_path, monkeypatch):
    """Every file the job creates is an extracted member, never an archive."""
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    created = []
    real_open = open

    def guarded_open(path, mode="r", *a, **kw):
        if isinstance(path, (str, os.PathLike)) and "w" in str(mode):
            created.append(str(path))
        return real_open(path, mode, *a, **kw)

    monkeypatch.setattr("builtins.open", guarded_open)
    res = r.run(shas["l1"])
    monkeypatch.undo()
    assert res.kind == "pass", res.output
    assert created, "expected extraction writes"
    assert not any(str(p).endswith(".tar") for p in created)
    # Only files that exist inside that commit were materialised.
    assert all(os.path.basename(p) not in ("bigdata.tar", "archive.tar")
               for p in created)
    assert any(os.path.basename(p) == "bigdata.bin" for p in created)


def test_workdir_is_removed_after_every_job(repo, shas, tmp_path):
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    res = r.run(shas["x1"])
    assert res.kind == "fail"
    assert os.listdir(work) == [], "temporary directory must be cleaned up"


# ------------------------------------------------------ preparation failure
def test_git_archive_failure_is_a_preparation_error(repo, tmp_path):
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    res = r.run("0" * 40)  # commit does not exist -> git archive exits non-zero
    assert res.kind == "error"
    assert res.failure_stage == "error"
    assert "git archive" in res.output
    assert os.listdir(work) == [], "failed preparation must still clean up"


def test_extraction_failure_is_a_preparation_error(repo, shas, tmp_path):
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    # A good commit, but an extraction budget of one byte is impossible.
    r.max_total_bytes = 1
    res = r.run(shas["l1"])
    assert res.kind == "error"
    assert res.failure_stage == "error"
    assert "准备阶段失败" in res.output
    assert os.listdir(work) == []


def test_preparation_timeout_kills_and_cleans(repo, shas, tmp_path):
    """A deadline that expires while git streams must kill and clean up."""
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0,
                         prepare_timeout=0.0)
    started = time.time()
    res = r.run(shas["x1"])
    elapsed = time.time() - started
    assert res.kind == "error"
    assert res.failure_stage == "error"
    assert "timed out" in res.output
    assert elapsed < 10, "preparation deadline must stop the job promptly"
    assert os.listdir(work) == []


def test_preparation_cancellation_frees_the_git_process(repo, shas, tmp_path,
                                                        monkeypatch):
    """The git archive process is gone (and reaped) after a deadline kill.

    Signals may be denied in sandboxes, so the runner also closes the archive
    pipe; either way the process must not survive the job.
    """
    from app import runner as runner_mod

    spawned = []
    real_popen = runner_mod.subprocess.Popen

    def recording_popen(*a, **kw):
        p = real_popen(*a, **kw)
        spawned.append(p)
        return p

    monkeypatch.setattr(runner_mod.subprocess, "Popen", recording_popen)
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0,
                         prepare_timeout=0.0)
    res = r.run(shas["x1"])
    assert res.kind == "error" and res.failure_stage == "error"
    assert spawned
    for p in spawned:
        assert p.returncode is not None, "git archive must be reaped"
    assert os.listdir(work) == []


def test_qa_stage_error_is_distinguished_from_preparation_error(repo, shas, tmp_path):
    """A commit whose QA exits with an unexpected code is a QA error, not a
    preparation error; it must never be treated as pass/fail evidence."""
    from app import runner as runner_mod

    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    real_run = runner_mod.subprocess.run

    class FakeProc:
        returncode = 42
        stdout = ""
        stderr = "boom"

    def fake_run(cmd, *a, **kw):
        return FakeProc()

    runner_mod.subprocess.run = fake_run
    try:
        res = r.run(shas["l1"])
    finally:
        runner_mod.subprocess.run = real_run
    assert res.kind == "error"
    assert res.failure_stage == "qa"
    assert "QA" in res.output
    assert os.listdir(work) == []


def test_preparation_error_returns_slot_and_does_not_stop_other_job(
    repo, shas, tmp_path
):
    """One commit fails preparation; the other parallel job still measures.

    The errored commit is recorded as an unknown (error) fact, no deduction is
    made from it and QA never runs for it.
    """
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    graph = load_graph(repo)
    bad, good, err = validate_pair(graph, "bigfiles-bad", "baseline-good")
    assert err is None

    broken = shas["l2"]
    measured = []

    def selective(sha):
        if sha == broken:
            raise PreparationError("simulated archive failure")
        measured.append(sha)
        return r(sha)

    s = BisectSession(graph, bad, good, selective, executor=InlineExecutor())
    s.start()
    snap = s.snapshot()
    assert s.status in ("complete", "conflict") or s.inflight
    # The failure is an error, not a pass/fail conclusion.
    assert s.facts[broken].kind == "error"
    assert s.facts[broken].failure_stage == "error"
    assert measured, "the other job must have run"
    assert snap["counts"]["prep_errors"] >= 1
    # No deduction leaks from an errored commit.
    assert s.inflight == set() or all(k != broken for k in s.inflight)
    # The error fact is not a "tested pass".
    assert snap["counts"]["passed"] <= 1


def test_prepare_timeout_then_engine_continues(repo, shas, tmp_path):
    """End-to-end: a preparation timeout is an error; the round still ends."""
    work = tmp_path / "w"
    slow = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0,
                            prepare_timeout=0.0)
    graph = load_graph(repo)
    bad, good, err = validate_pair(graph, "bigfiles-bad", "baseline-good")
    s = BisectSession(graph, bad, good, slow, executor=InlineExecutor()).start()
    snap = s.snapshot()
    assert s.status in ("complete", "conflict")
    assert snap["counts"]["prep_errors"] >= 1
    assert snap["counts"]["prep_errors"] + snap["counts"]["passed"] + \
        snap["counts"]["failed"] >= 1
    for jobs in s.jobs.values():
        for j in jobs:
            assert j.failure_stage in (None, "error", "qa")
    assert os.listdir(work) == []


# ---------------------------------------------------------- big-file preset
def test_bigfile_preset_two_parallel_jobs_with_large_archives(
    repo, graph, shas, tmp_path
):
    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    bad, good, err = validate_pair(graph, "bigfiles-bad", "baseline-good")
    assert err is None
    s = BisectSession(graph, bad, good, r, executor=InlineExecutor()).start()
    snap = s.snapshot()
    assert s.status == "complete"
    assert snap["counts"]["tested"] == 2
    assert snap["counts"]["passed"] == 1
    assert snap["counts"]["failed"] == 1
    assert snap["counts"]["prep_errors"] == 0
    assert [c for c in snap["candidates"]] == [shas["l2"]]
    kinds = {j["sha"]: j["kind"] for j in snap["jobs"]}
    assert kinds[shas["l1"]] == "pass"
    assert kinds[shas["l2"]] == "fail"


def test_bigfile_archives_are_really_large(repo, shas, tmp_path):
    r = GitArchiveRunner(repo, str(tmp_path / "w"), delay_min=0, delay_max=0)
    res = r.run(shas["l1"])
    assert res.kind == "pass", res.output
    assert any(f["path"] == "assets/bigdata.bin" for f in res.read_files)
    assert f"size={BIGDATA_SIZE}" in res.output


def test_global_gate_still_caps_two_with_big_archives(repo, tmp_path):
    import threading

    work = tmp_path / "w"
    r = GitArchiveRunner(repo, str(work), delay_min=0, delay_max=0)
    active = 0
    peak = 0
    lock = threading.Lock()

    def counting_inner(sha):
        nonlocal active, peak
        with lock:
            active += 1
            peak = max(peak, active)
        try:
            return r(sha)
        finally:
            with lock:
                active -= 1

    gate = GlobalSlotGate(counting_inner, slots=2)

    shas = dict(l.split() for l in open(
        os.path.join(repo, "BUILTIN_SHAS"), encoding="utf-8"))
    targets = [shas["l1"], shas["l2"], shas["x1"]]
    threads = [threading.Thread(target=gate, args=(s,)) for s in targets]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=120)
    assert peak <= 2
    assert os.listdir(work) == []
