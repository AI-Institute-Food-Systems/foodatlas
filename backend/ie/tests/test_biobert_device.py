"""Tests for BioBERT on a shared, busy GPU node: device selection and
out-of-memory handling during inference."""

from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import patch

import pytest
import torch
from src.pipeline.filtering.biobert import model

_MIB = 1024 * 1024


def _fake_gpus(monkeypatch: pytest.MonkeyPatch, free_mib: list[int | None]) -> None:
    """GPUs with the given free MiB; None is a GPU too full to probe."""

    def mem_get_info(index: int) -> tuple[int, int]:
        free = free_mib[index]
        if free is None:
            raise RuntimeError("CUDA error: out of memory")
        return free * _MIB, 24564 * _MIB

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


class _FakeModel:
    """A model whose 'GPU' fits at most `fits` sentences per batch.

    Fails loudly after `max_calls` so a retry loop that never shrinks the batch
    makes a test fail instead of hang.
    """

    def __init__(self, fits: int, error: Exception | None = None) -> None:
        self.fits = fits
        self.error = error
        self.batch_sizes: list[int] = []

    def eval(self) -> None:
        return None

    def to(self, _device: torch.device) -> _FakeModel:
        return self

    def __call__(
        self, input_ids: torch.Tensor, attention_mask: torch.Tensor
    ) -> SimpleNamespace:
        n = int(input_ids.shape[0])
        self.batch_sizes.append(n)
        assert len(self.batch_sizes) <= 50, "retry loop never ends"
        if self.error is not None:
            raise self.error
        if n > self.fits:
            raise torch.OutOfMemoryError("CUDA out of memory")
        logits = torch.stack([torch.zeros(n), input_ids[:, 0].float()], dim=1)
        return SimpleNamespace(logits=logits)


def _runner_with(fake: _FakeModel, batch_size: int) -> model.BioBERTRunner:
    def tokenize(sentences: list[str], **_: object) -> dict[str, torch.Tensor]:
        n = len(sentences)
        return {
            "input_ids": torch.tensor([[i, 0] for i in range(n)]),
            "attention_mask": torch.ones(n, 2, dtype=torch.long),
        }

    with (
        patch("torch.cuda.is_available", return_value=False),
        patch.object(model, "AutoTokenizer") as tokenizer_cls,
        patch.object(model, "AutoModelForSequenceClassification") as model_cls,
    ):
        tokenizer_cls.from_pretrained.return_value = tokenize
        model_cls.from_pretrained.return_value = fake
        return model.BioBERTRunner("fake_dir", batch_size=batch_size)


def _expected_probs(n: int) -> list[float]:
    logits = torch.stack([torch.zeros(n), torch.arange(n).float()], dim=1)
    probs: list[float] = torch.softmax(logits, dim=-1)[:, 1].tolist()
    return probs


def test_out_of_memory_halves_the_batch_and_keeps_every_result() -> None:
    fake = _FakeModel(fits=3)
    probs = _runner_with(fake, batch_size=8).infer([f"s{i}" for i in range(10)])
    assert probs == pytest.approx(_expected_probs(10))
    assert fake.batch_sizes == [8, 4, 2, 2, 2, 2, 2]


def test_halving_reaches_single_sentences_when_only_one_fits() -> None:
    fake = _FakeModel(fits=1)
    probs = _runner_with(fake, batch_size=512).infer(["s0", "s1", "s2"])
    assert probs == pytest.approx(_expected_probs(3))
    # Halving starts from the rows that failed (3), not from the configured 512.
    assert fake.batch_sizes == [3, 1, 1, 1]


def test_a_failing_pair_is_split_into_single_sentences() -> None:
    fake = _FakeModel(fits=1)
    probs = _runner_with(fake, batch_size=2).infer(["s0", "s1", "s2", "s3"])
    assert probs == pytest.approx(_expected_probs(4))
    assert fake.batch_sizes == [2, 1, 1, 1, 1]


def test_smaller_batch_size_carries_over_to_the_next_call() -> None:
    fake = _FakeModel(fits=2)
    runner = _runner_with(fake, batch_size=8)
    runner.infer([f"s{i}" for i in range(8)])
    fake.batch_sizes.clear()
    runner.infer([f"s{i}" for i in range(4)])
    assert fake.batch_sizes == [2, 2]


def test_out_of_memory_at_batch_size_one_still_raises() -> None:
    runner = _runner_with(_FakeModel(fits=0), batch_size=4)
    with pytest.raises(torch.OutOfMemoryError):
        runner.infer(["s0", "s1"])


def test_other_errors_during_inference_are_not_retried() -> None:
    fake = _FakeModel(fits=10, error=RuntimeError("CUDA error: illegal memory"))
    with pytest.raises(RuntimeError, match="illegal memory"):
        _runner_with(fake, batch_size=8).infer(["s0", "s1"])
    assert fake.batch_sizes == [2]


def test_batch_size_below_one_is_refused() -> None:
    with pytest.raises(ValueError, match="at least 1"):
        _runner_with(_FakeModel(fits=1), batch_size=0)
