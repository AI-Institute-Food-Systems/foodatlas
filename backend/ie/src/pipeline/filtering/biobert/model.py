"""BioBERT inference runner -- returns class-1 probabilities."""

from __future__ import annotations

import logging
from typing import Any

import torch
import torch.nn.functional as F
from torch.utils.data import Dataset as TorchDataset
from transformers import AutoModelForSequenceClassification, AutoTokenizer

log = logging.getLogger(__name__)


# BioBERT + inference headroom; a GPU with less free than this is unusable.
_MIN_FREE_MIB = 2500


class NoFreeGPUError(RuntimeError):
    """Raised when no CUDA device has enough free memory (all GPUs busy)."""


def _gpu_free_mib() -> list[int]:
    """Free memory (MiB) per CUDA device, index-aligned."""
    return [_device_free_mib(i) for i in range(torch.cuda.device_count())]


def _device_free_mib(index: int) -> int:
    # A GPU too full for CUDA to open a context on fails the probe itself
    # with "out of memory"; that GPU is simply full, and the other GPUs must
    # still be considered (a shared node often has one GPU packed solid).
    try:
        free_bytes, _ = torch.cuda.mem_get_info(index)
    except RuntimeError as e:
        if "out of memory" not in str(e):
            raise
        return 0
    return free_bytes // (1024 * 1024)


def _select_device() -> torch.device:
    """Pick the CUDA device with the most free memory (CPU if no GPU).

    Blindly using ``cuda`` (== cuda:0) OOMs when another process occupies
    GPU 0 — common on a shared cluster. Picking the emptiest GPU avoids that;
    if none has enough free memory, raise so the caller can wait and retry.
    """
    if not torch.cuda.is_available():
        return torch.device("cpu")
    free = _gpu_free_mib()
    best_idx = max(range(len(free)), key=free.__getitem__)
    if free[best_idx] < _MIN_FREE_MIB:
        msg = (
            f"No GPU has >= {_MIN_FREE_MIB} MiB free "
            f"(per-GPU free MiB: {free}). All GPUs busy."
        )
        raise NoFreeGPUError(msg)
    log.info("Selected cuda:%d (%d MiB free)", best_idx, free[best_idx])
    return torch.device(f"cuda:{best_idx}")


class _SentenceDataset(TorchDataset):
    """Simple dataset wrapping tokenizer encodings."""

    def __init__(self, encodings: dict[str, torch.Tensor]) -> None:
        self.encodings = encodings

    def __len__(self) -> int:
        return int(self.encodings["input_ids"].shape[0])

    def __getitem__(self, idx: int) -> dict[str, torch.Tensor]:
        return {k: v[idx] for k, v in self.encodings.items()}


class BioBERTRunner:
    """Run inference with a fine-tuned BioBERT classifier.

    Returns the softmax probability for the positive class (label=1)
    for each input sentence.
    """

    def __init__(
        self,
        model_dir: str,
        batch_size: int = 64,
        max_length: int = 512,
    ) -> None:
        if batch_size < 1:
            msg = f"batch_size must be at least 1, got {batch_size}"
            raise ValueError(msg)
        self._batch_size = batch_size
        self._max_length = max_length
        self._device = _select_device()
        log.info("Loading BioBERT from %s on %s", model_dir, self._device)

        self._tokenizer: Any = AutoTokenizer.from_pretrained(
            model_dir,
            use_fast=True,
        )
        self._model: Any = self._load_inference_model(model_dir)

    def _load_inference_model(self, model_dir: str) -> Any:
        model = AutoModelForSequenceClassification.from_pretrained(model_dir)
        model.eval()
        model.to(self._device)
        return model

    def infer(self, sentences: list[str]) -> list[float]:
        """Return class-1 probabilities for each sentence.

        Args:
            sentences: Raw sentence text (no prompt formatting needed).

        Returns:
            Probability of label=1 for each sentence.
        """
        encodings = self._tokenizer(
            sentences,
            truncation=True,
            max_length=self._max_length,
            padding=True,
            return_tensors="pt",
        )
        total = int(encodings["input_ids"].shape[0])

        probs: list[float] = []
        with torch.no_grad():
            while len(probs) < total:
                start = len(probs)
                batch = {
                    k: v[start : start + self._batch_size] for k, v in encodings.items()
                }
                try:
                    probs.extend(self._positive_probs(batch))
                except torch.OutOfMemoryError:
                    failed_size = int(batch["input_ids"].shape[0])
                    if failed_size == 1:
                        raise
                    self._shrink_batch_below(failed_size)

        return probs

    def _positive_probs(self, batch: dict[str, torch.Tensor]) -> list[float]:
        device_batch = {k: v.to(self._device) for k, v in batch.items()}
        logits = self._model(**device_batch).logits
        probs: list[float] = F.softmax(logits, dim=-1)[:, 1].cpu().tolist()
        return probs

    def _shrink_batch_below(self, failed_size: int) -> None:
        # The GPU is shared: other users' jobs can leave less memory than a full
        # batch needs. Retry the same rows at half the size that failed instead
        # of failing the stage; padding is fixed per call, so results don't
        # depend on it. The smaller size is kept for later calls — the GPU stays
        # shared, so growing back would only run out of memory again.
        self._batch_size = failed_size // 2
        if self._device.type == "cuda":
            torch.cuda.empty_cache()
        log.warning("GPU out of memory; retrying with batch size %d", self._batch_size)
