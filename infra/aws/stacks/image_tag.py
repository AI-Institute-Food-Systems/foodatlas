"""Image tags for the ECS task definitions, read from CDK context."""

from __future__ import annotations

from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from constructs import Construct


def require_image_tag(scope: Construct, context_key: str) -> str:
    """Return the tag set with ``--context <context_key>=<git sha>``.

    There is no default: the ECR repositories are immutable, so a moving tag
    such as ``latest`` cannot be deployed.
    """
    tag = scope.node.try_get_context(context_key)
    if not tag:
        msg = f"Set the image tag to deploy: --context {context_key}=<git sha>"
        raise ValueError(msg)
    return str(tag)
