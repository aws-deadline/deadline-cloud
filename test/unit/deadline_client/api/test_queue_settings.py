# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import pytest

from deadline.client.api._queue_settings import _job_attachment_settings_from_queue
from deadline.job_attachments.models import JobAttachmentS3Settings


@pytest.mark.parametrize(
    "extra_settings",
    [
        pytest.param({}, id="known-fields"),
        # The service may add fields to the queue's job attachment settings later.
        pytest.param({"someNewField": {"nested": [1]}}, id="new-field"),
    ],
)
def test_job_attachment_settings_from_queue(extra_settings):
    queue = {
        "queueId": "queue-0123456789abcdef0123456789abcdef",
        "jobAttachmentSettings": {
            "s3BucketName": "my-bucket",
            "rootPrefix": "my-prefix",
            **extra_settings,
        },
    }

    assert _job_attachment_settings_from_queue(queue) == JobAttachmentS3Settings(
        s3BucketName="my-bucket", rootPrefix="my-prefix"
    )


def test_job_attachment_settings_from_queue_requires_bucket_name():
    with pytest.raises(KeyError, match="s3BucketName"):
        _job_attachment_settings_from_queue({"jobAttachmentSettings": {"rootPrefix": "my-prefix"}})
