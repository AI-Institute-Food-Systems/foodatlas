"""Tests for BioBERT device selection on a shared, busy GPU node."""

from __future__ import annotations

import pytest
import torch
from src.pipeline.filtering.biobert import model

_MIB = 1024 * 1024


def _fake_gpus(monkeypatch: pytest.MonkeyPatch, free_mib: list[int | None]) -> None:
    """GPUs with the given free MiB; None is a GPU too full to probe."""

    def mem_get_info(index: int) -> tuple[int, int]:
        if free_mib[index] is None:
            raise RuntimeError("CUDA error: out of memory")
        return free_mib[index] * _MIB, 24564 * _MIB

    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "device_count", lambda: len(free_mib))
    monkeypatch.setattr(torch.cuda, "mem_get_info", mem_get_info)


def test_full_gpu_that_fails_the_probe_is_skipped(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _fake_gpus(monkeypatch, [None, 7000, 4800, None])
    assert model._select_device() == torch.device("cuda:1")


def test_all_gpus_full_raises_no_free_gpu(monkeypatch: pytest.MonkeyPatch) -> None:
    _fake_gpus(monkeypatch, [None, 600, None, 1000])
    with pytest.raises(model.NoFreeGPUError):
        model._select_device()


def test_other_cuda_errors_still_raise(monkeypatch: pytest.MonkeyPatch) -> None:
    def broken(index: int) -> tuple[int, int]:
        raise RuntimeError("CUDA error: device-side assert triggered")

    monkeypatch.setattr(torch.cuda, "is_available", lambda: True)
    monkeypatch.setattr(torch.cuda, "device_count", lambda: 2)
    monkeypatch.setattr(torch.cuda, "mem_get_info", broken)
    with pytest.raises(RuntimeError, match="device-side assert"):
        model._select_device()
