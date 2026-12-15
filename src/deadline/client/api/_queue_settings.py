# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

from __future__ import annotations

from typing import Any

from ...job_attachments.models import JobAttachmentS3Settings


def _job_attachment_settings_from_queue(queue: dict[str, Any]) -> JobAttachmentS3Settings:
    """Build job attachment settings from a GetQueue response.

    Reads only the fields the settings use, so fields the service adds later are ignored.
    """
    settings = queue["jobAttachmentSettings"]
    return JobAttachmentS3Settings(
        s3BucketName=settings["s3BucketName"],
        rootPrefix=settings["rootPrefix"],
    )
