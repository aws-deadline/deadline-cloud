# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""A collapsed page section whose content is drawn as one box."""

from __future__ import annotations

from typing import Optional

from qtpy.QtWidgets import QGroupBox, QVBoxLayout, QWidget  # type: ignore

from .._style import _TITLE_GAP, CONTAINER_PROPERTY, flatten_group_boxes
from .expandable_section import ExpandableSection


def collapsed_section(title: str, content: QWidget, parent: Optional[QWidget] = None):
    """A collapsed section: a header that opens one box holding content.

    Group boxes in content are drawn flat, so the section reads as one box like
    the always-open boxes on the page.
    """
    section = ExpandableSection(title, disable_content_paddings=True, parent=parent)
    flatten_group_boxes(content)
    content_layout = QWidget.layout(content)
    if content_layout is not None:
        content_layout.setContentsMargins(0, 0, 0, 0)
    container = QGroupBox(section)
    container.setProperty(CONTAINER_PROPERTY, True)
    QVBoxLayout(container).addWidget(content)
    # The same gap below the header as below a box title.
    container.setContentsMargins(0, _TITLE_GAP, 0, 0)
    section.set_content(container)
    return section
