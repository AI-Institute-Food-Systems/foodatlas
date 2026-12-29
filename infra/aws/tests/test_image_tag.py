"""Tests for the image tag lookup."""

from __future__ import annotations

import aws_cdk as cdk
import pytest

from stacks.image_tag import require_image_tag


def test_returns_the_tag_from_context() -> None:
    app = cdk.App(context={"api_image_tag": "abc123"})
    assert require_image_tag(app, "api_image_tag") == "abc123"


def test_missing_tag_is_an_error() -> None:
    with pytest.raises(ValueError, match="--context api_image_tag="):
        require_image_tag(cdk.App(), "api_image_tag")
