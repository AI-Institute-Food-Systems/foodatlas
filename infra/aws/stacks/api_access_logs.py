"""Access logs for the API load balancer, kept in a private S3 bucket for 90 days.

CDK's ``log_access_logs`` needs a concrete region to look up the legacy
per-region AWS account, and CI synthesizes without one. The region-independent
log delivery service principal replaces that lookup.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

import aws_cdk as cdk
from aws_cdk import Duration, RemovalPolicy
from aws_cdk import aws_iam as iam
from aws_cdk import aws_s3 as s3

if TYPE_CHECKING:
    from aws_cdk import aws_elasticloadbalancingv2 as elbv2

ACCESS_LOG_RETENTION_DAYS = 90


def enable_access_logs(
    stack: cdk.Stack, load_balancer: elbv2.ApplicationLoadBalancer
) -> s3.Bucket:
    """Create the log bucket and turn on access logs for ``load_balancer``."""
    bucket = s3.Bucket(
        stack,
        "ApiAccessLogBucket",
        # Load balancer logs support SSE-S3 only, not KMS.
        encryption=s3.BucketEncryption.S3_MANAGED,
        block_public_access=s3.BlockPublicAccess.BLOCK_ALL,
        enforce_ssl=True,
        removal_policy=RemovalPolicy.RETAIN,
        lifecycle_rules=[
            s3.LifecycleRule(
                id="expire-access-logs",
                expiration=Duration.days(ACCESS_LOG_RETENTION_DAYS),
                abort_incomplete_multipart_upload_after=Duration.days(7),
            ),
        ],
    )
    bucket.add_to_resource_policy(
        iam.PolicyStatement(
            principals=[
                iam.ServicePrincipal("logdelivery.elasticloadbalancing.amazonaws.com")
            ],
            actions=["s3:PutObject"],
            resources=[bucket.arn_for_objects(f"AWSLogs/{stack.account}/*")],
            conditions={
                "ArnLike": {
                    "aws:SourceArn": stack.format_arn(
                        service="elasticloadbalancing",
                        resource="loadbalancer",
                        resource_name="*",
                    )
                }
            },
        )
    )

    load_balancer.set_attribute("access_logs.s3.enabled", "true")
    load_balancer.set_attribute("access_logs.s3.bucket", bucket.bucket_name)
    # AWS test-writes to the bucket when logging is turned on, so the policy
    # must exist first.
    if bucket.policy is not None:
        load_balancer.node.add_dependency(bucket.policy)
    return bucket
