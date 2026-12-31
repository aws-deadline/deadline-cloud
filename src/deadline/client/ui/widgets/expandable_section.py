# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
Expandable section widget — a clickable header that toggles content visibility.
Similar to Cloudscape's ExpandableSection component.
"""

from __future__ import annotations

from qtpy.QtCore import Qt, QSize, Signal  # type: ignore
from qtpy.QtGui import QIcon  # type: ignore
from qtpy.QtWidgets import QToolButton, QVBoxLayout, QWidget  # type: ignore

from .._style import SECTION_HEADER_PROPERTY, resource_path

# With a background set, the style sheet draws the button itself; the macOS style
# would draw the title at reduced opacity, dimmer than the labels around it.
_HEADER_RULES = "border: none; padding: 0px; background: transparent;"


class ExpandableSection(QWidget):
    """A collapsible section with a toggle arrow and title.

    The arrow and title act as a single clickable header. Clicking toggles
    the visibility of the content widget.

    Example::

        section = ExpandableSection("Parameters (5)")
        section.set_content(my_table_widget)
        layout.addWidget(section)
    """

    toggled = Signal(bool)

    def __init__(
        self,
        title: str = "",
        expanded: bool = False,
        disable_content_paddings: bool = False,
        parent=None,
    ):
        super().__init__(parent)
        self._layout = QVBoxLayout(self)
        self._layout.setContentsMargins(0, 0, 0, 0)
        self._layout.setSpacing(0)
        self._disable_content_paddings = disable_content_paddings

        self._header = QToolButton()
        self._header.setStyleSheet(f"QToolButton {{ {_HEADER_RULES} }}")
        self._header.setProperty(SECTION_HEADER_PROPERTY, True)
        self._header.setToolButtonStyle(Qt.ToolButtonTextBesideIcon)
        # A chevron the height of the text, so it lines up with the title.
        chevron_size = self._header.fontMetrics().height()
        self._header.setIconSize(QSize(chevron_size, chevron_size))
        self._header.setCheckable(True)
        self._header.setChecked(expanded)
        self._update_chevron()
        if title:
            self.set_title(title)
        self._header.toggled.connect(self._on_toggled)
        self._layout.addWidget(self._header)

        self._content: QWidget | None = None

    def set_title(self, title: str):
        """Update the section header text."""
        # The leading space separates the text from the arrow; the accessible name
        # is the title alone so assistive tech and UI tests see the plain title.
        self._header.setText(f" {title}")
        self._header.setAccessibleName(title)

    def set_header_style(self, qss: str):
        """Set custom stylesheet on the header button."""
        self._header.setStyleSheet(f"QToolButton {{ {_HEADER_RULES} {qss} }}")

    def set_content(self, widget: QWidget):
        """Set the content widget that will be shown/hidden."""
        old = self._content
        if old is not None:
            self._layout.removeWidget(old)
        self._content = widget
        if not self._disable_content_paddings:
            widget.setContentsMargins(16, 4, 0, 0)
        widget.setVisible(self._header.isChecked())
        self._layout.addWidget(widget)

    def is_expanded(self) -> bool:
        return self._header.isChecked()

    def set_expanded(self, expanded: bool):
        self._header.setChecked(expanded)

    def _update_chevron(self) -> None:
        name = "chevron_down.svg" if self._header.isChecked() else "chevron_right.svg"
        self._header.setIcon(QIcon(resource_path(name)))

    def _on_toggled(self, checked: bool):
        self._update_chevron()
        if self._content is not None:
            self._content.setVisible(checked)
        self.toggled.emit(checked)
