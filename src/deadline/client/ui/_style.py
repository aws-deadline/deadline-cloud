# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""Spacing and the style sheet shared by the job submitter's widgets.

A few defaults keep the page consistent across Qt styles (macOS, Windows, Fusion
and DCC styles): the spacing constants for layouts, and one style sheet, set on
the dialog, for group boxes, inputs and section headers. Colors come from the
palette, so the page follows a host application's light or dark theme.
"""

from __future__ import annotations

from pathlib import Path
from typing import Optional, TypeVar

from qtpy.QtCore import Qt  # type: ignore
from qtpy.QtGui import QFont, QFontMetrics, QPalette  # type: ignore
from qtpy.QtWidgets import (  # type: ignore
    QBoxLayout,
    QFormLayout,
    QGridLayout,
    QGroupBox,
    QLabel,
    QVBoxLayout,
    QWidget,
)

# Between rows of a form, and between controls in a row.
SPACING = 8
# Between the sections of the page.
SECTION_SPACING = 12
# Around the dialog's content. The page, the AWS profile box and the buttons
# all line up on it.
GUTTER = 12

# A title's gap to the frame of its box.
_TITLE_GAP = 4

_RESOURCES = Path(__file__).parent / "resources"

# Set on a section header (ExpandableSection's button) so it matches box titles.
SECTION_HEADER_PROPERTY = "deadlineSectionHeader"
# Set on an untitled box that holds a section's content, so it has no title margin.
CONTAINER_PROPERTY = "deadlineContainer"
# Set on hint text (captions, placeholders) so the style sheet mutes it.
MUTED_PROPERTY = "deadlineMuted"
# Set by flatten_group_boxes on the boxes it draws without frames.
_FRAMELESS_PROPERTY = "deadlineFrameless"


def resource_path(name: str) -> str:
    return str(_RESOURCES / name)


def configure_form(form: QFormLayout) -> QFormLayout:
    """Give a form the standard spacing; fields grow to the width of the page."""
    form.setFieldGrowthPolicy(QFormLayout.AllNonFixedFieldsGrow)
    # Left on every platform, like the page's other label columns.
    form.setLabelAlignment(Qt.AlignLeft | Qt.AlignVCenter)
    form.setHorizontalSpacing(SPACING)
    form.setVerticalSpacing(SPACING)
    return form


_Layout = TypeVar("_Layout", QBoxLayout, QGridLayout)


def configure_box(layout: _Layout, *, margins: bool = False) -> _Layout:
    """Give a box or grid layout the standard spacing, and no margins unless asked."""
    layout.setSpacing(SPACING)
    if not margins:
        layout.setContentsMargins(0, 0, 0, 0)
    return layout


def _scaled(font: QFont, factor: float) -> QFont:
    """The font at factor times its size, whether it's sized in points or pixels."""
    scaled = QFont(font)
    # Host applications sometimes size fonts in pixels; pointSizeF() is then -1.
    if font.pointSizeF() > 0:
        scaled.setPointSizeF(font.pointSizeF() * factor)
    elif font.pixelSize() > 0:
        scaled.setPixelSize(max(1, round(font.pixelSize() * factor)))
    return scaled


def _css_font_size(font: QFont) -> str:
    if font.pointSizeF() > 0:
        return f"{font.pointSizeF()}pt"
    return f"{max(1, font.pixelSize())}px"


def caption(text: str, parent: Optional[QWidget] = None) -> QLabel:
    """A small, muted label for hints, such as the ends of the priority slider."""
    label = QLabel(text, parent)
    label.setFont(_scaled(label.font(), 0.85))
    label.setProperty(MUTED_PROPERTY, True)
    # For use outside the submitter's style sheet, which sets the color itself.
    palette = label.palette()
    palette.setColor(QPalette.WindowText, palette.color(QPalette.PlaceholderText))
    label.setPalette(palette)
    return label


def _mix(palette: QPalette, amount: float) -> str:
    """The window color moved amount of the way toward the text color, as CSS.

    Following the palette keeps boxes and borders subtle in both light and dark
    themes, the way native group boxes are.
    """
    window = palette.color(QPalette.Window)
    text = palette.color(QPalette.WindowText)
    r, g, b = (
        round(w + (t - w) * amount)
        for w, t in (
            (window.red(), text.red()),
            (window.green(), text.green()),
            (window.blue(), text.blue()),
        )
    )
    return f"rgb({r}, {g}, {b})"


def style_sheet(font: QFont, palette: QPalette) -> str:
    """The submitter's style sheet, sized for the given font and colored from the palette."""
    fill = _mix(palette, 0.05)
    border = _mix(palette, 0.15)
    disabled_text = _mix(palette, 0.45)
    muted_text = _mix(palette, 0.6)
    bold = QFont(font)
    bold.setBold(True)
    # Titles sit in the box's top margin, so the margin holds the title and its gap.
    title_height = QFontMetrics(bold).height() + _TITLE_GAP
    up = Path(resource_path("spin_up.svg")).as_posix()
    down = Path(resource_path("spin_down.svg")).as_posix()
    return f"""
QGroupBox {{
    font-weight: bold;
    background: {fill};
    border: 1px solid {border};
    border-radius: 6px;
    margin-top: {title_height}px;
}}
QGroupBox[{CONTAINER_PROPERTY}="true"] {{ margin-top: 0px; }}
QGroupBox::title {{
    subcontrol-origin: margin;
    subcontrol-position: top left;
    padding: 0px 0px {_TITLE_GAP}px 0px;
}}
/* A subheading: more space above than below, so it reads with the rows under it. */
QGroupBox[{_FRAMELESS_PROPERTY}="titled"] {{
    background: transparent;
    border: none;
    margin-top: {title_height + _TITLE_GAP}px;
}}
QGroupBox[{_FRAMELESS_PROPERTY}="titled"]::title {{ padding-top: {_TITLE_GAP}px; }}
QGroupBox[{_FRAMELESS_PROPERTY}="untitled"] {{
    background: transparent;
    border: none;
    margin: 0px;
    padding: 0px;
}}

QLabel[{MUTED_PROPERTY}="true"] {{ color: {muted_text}; }}

QToolButton[{SECTION_HEADER_PROPERTY}="true"] {{
    color: palette(window-text);
    font-weight: bold;
    font-size: {_css_font_size(font)};
    border: none;
    padding: 0px;
}}

QLineEdit, QAbstractSpinBox, QComboBox, QPlainTextEdit, QTextEdit {{
    padding: 3px 6px;
    border: 1px solid {border};
    border-radius: 4px;
    background: palette(base);
}}
QLineEdit:focus, QAbstractSpinBox:focus, QComboBox:focus, QPlainTextEdit:focus,
QTextEdit:focus {{
    border-color: palette(highlight);
}}
QLineEdit:disabled, QAbstractSpinBox:disabled, QComboBox:disabled {{
    background: {fill};
    color: {disabled_text};
}}
QAbstractSpinBox {{ padding-right: 18px; }}
QAbstractSpinBox::up-button, QAbstractSpinBox::down-button {{
    subcontrol-origin: border;
    width: 16px;
    border: none;
    background: transparent;
}}
QAbstractSpinBox::up-button {{ subcontrol-position: top right; }}
QAbstractSpinBox::down-button {{ subcontrol-position: bottom right; }}
QAbstractSpinBox::up-arrow {{ image: url("{up}"); width: 8px; height: 5px; }}
QAbstractSpinBox::down-arrow {{ image: url("{down}"); width: 8px; height: 5px; }}
QAbstractSpinBox::up-arrow:disabled, QAbstractSpinBox::down-arrow:disabled {{ image: none; }}
"""


def flatten_group_boxes(content: QWidget) -> None:
    """Draw the group boxes in content without frames, keeping titles and grouping.

    Used inside a collapsed section, which already draws one box around its content.
    """
    for group in content.findChildren(QGroupBox):
        if group.property(_FRAMELESS_PROPERTY):
            continue
        group.setFlat(True)
        # Without a frame, a box's margins read as stray indent and padding: its
        # rows sit flush with its title, or with the groups around it if untitled.
        # QWidget.layout(): some widgets shadow layout() with a layout attribute.
        group_layout = QWidget.layout(group)
        if group_layout is not None:
            group_layout.setContentsMargins(0, 0, 0, 0)
        group.setProperty(_FRAMELESS_PROPERTY, "titled" if group.title() else "untitled")
        # Style sheet property selectors only apply when a widget is polished.
        group.style().unpolish(group)
        group.style().polish(group)


def collapsed_section(title: str, content: QWidget, parent: Optional[QWidget] = None):
    """A collapsed section: a header that opens one box holding content.

    Group boxes in content are drawn flat, so the section reads as one box like
    the always-open boxes on the page.
    """
    from .widgets.expandable_section import ExpandableSection

    section = ExpandableSection(title, disable_content_paddings=True, parent=parent)
    flatten_group_boxes(content)
    content_layout = QWidget.layout(content)
    if content_layout is not None:
        content_layout.setContentsMargins(0, 0, 0, 0)
    container = QGroupBox()
    container.setProperty(CONTAINER_PROPERTY, True)
    QVBoxLayout(container).addWidget(content)
    # The same gap below the header as below a box title.
    container.setContentsMargins(0, _TITLE_GAP, 0, 0)
    section.set_content(container)
    return section
