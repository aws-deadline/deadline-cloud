# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
UI widgets for the host requirements tab.
"""

from __future__ import annotations

import re
from logging import getLogger
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Union

from qtpy.QtCore import QEvent, QSize, Qt  # type: ignore
from .._style import CONTAINER_PROPERTY, SECTION_SPACING, SPACING, caption, configure_box
from .._utils import tr
from qtpy.QtGui import (  # type: ignore
    QBrush,
    QDoubleValidator,
    QIcon,
    QIntValidator,
    QRegularExpressionValidator,
    QStandardItem,
    QValidator,
)
from qtpy.QtWidgets import (  # type: ignore
    QComboBox,
    QDoubleSpinBox,
    QFrame,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QListView,
    QListWidget,
    QListWidgetItem,
    QPushButton,
    QSizePolicy,
    QSpacerItem,
    QSpinBox,
    QStyle,
    QToolTip,
    QVBoxLayout,
    QWidget,
)

from .radio_button_widget import HoverRadioButton

from deadline.client.exceptions import NonValidInputError

from ..dataclasses import CustomRequirements, HardwareRequirements, HostRequirements, OsRequirements

logger = getLogger(__name__)

MAX_INT_VALUE = (2**31) - 1
MIN_INT_VALUE = -(2**31) + 1
DECIMAL_VALUE = 2
LABEL_FIXED_WIDTH: int = 150
BUTTON_FIXED_WIDTH: int = 150

ATTRIBUTE = "Attribute"
AMOUNT = "Amount"
PLACEHOLDER_TEXT = "-"
INFO_ICON_PATH = str(Path(__file__).parent.parent / "resources" / "info.svg")
CUSTOM_REQUIREMENT_TOOL_TIP = (
    "<html>"
    "<p>"
    "<b>Custom worker requirements</b><br>"
    "With this feature, you can define your own custom worker "
    "capabilities. There are two kinds of worker capabilities you can add."
    "</p>"
    "<ul>"
    "<li><b>Amount</b> - you can define the quantity of something that the worker needs to have for "
    "a step to run. For example, you might define the number of licenses required.</li>"
    "<li><b>Attribute</b> - You can define a property or attribute the worker needs for a step to run. "
    "The attributes are always defined as a set of strings. For example, for a software configuration, "
    "you might define it as 'SoftwareConfig = Option1'.</li>"
    "</ul>"
    "</html>"
)

CUSTOM_CAPABILITY_NAME_REGEX = "^(\\.[a-zA-Z][a-zA-Z0-9]{0,63})+$"
ATTRIBUTE_CAPABILITY_VALUE_REGEX = "^[a-zA-Z_]([a-zA-Z0-9_\\-]{0,99})$"

ATTRIBUTE_CAPABILITY_PREFIX = "attr."
AMOUNT_CAPABILITY_PREFIX = "amount."

RESERVED_FIRST_IDENTIFIERS = ["worker", "job", "step", "task"]

# An attribute name needs to be <= 100 characters. Each Identifier must start with a letter or underscore and can
# be a maximum of 64 characters long. Periods separate each Identifier.
IDENTIFIER_REGEX = "[a-zA-Z_][a-zA-Z0-9_]{0,63}"

ATTRIBUTE_CAPABILITY_NAME_REGEX = rf"^({IDENTIFIER_REGEX})(\.{IDENTIFIER_REGEX})*$"
AMOUNT_CAPABILITY_NAME_REGEX = rf"^({IDENTIFIER_REGEX})(\.{IDENTIFIER_REGEX})*$"


class AddIcon(QIcon):
    def __init__(self):
        file_path = str(Path(__file__).parent.parent / "resources" / "add.svg")
        super().__init__(file_path)


def _stretched(size_hint: QSize) -> QSize:
    """A list item size hint that takes the list's width instead of the widget's."""
    return QSize(0, size_hint.height())


class HostRequirementsWidget(QWidget):  # pylint: disable=too-few-public-methods
    """
    UI Elements that hold host requirements settings across all job types.

    Args:
        parent: The parent Qt Widget.
    """

    def __init__(
        self, requirements: Optional[HostRequirements] = None, parent: Optional[QWidget] = None
    ):
        super().__init__(parent)
        layout = QVBoxLayout(self)

        self.mode_selection_box = OverrideRequirementsWidget(self)
        layout.addWidget(self.mode_selection_box)

        self.os_requirements_box = OSRequirementsWidget(self)
        self.os_requirements_box.setEnabled(False)
        layout.addWidget(self.os_requirements_box)

        self.hardware_requirements_box = HardwareRequirementsWidget(self)
        self.hardware_requirements_box.setEnabled(False)
        layout.addWidget(self.hardware_requirements_box)

        self.custom_requirements_box = CustomRequirementsWidget(self)
        self.custom_requirements_box.setEnabled(False)
        layout.addWidget(self.custom_requirements_box)

        layout.addItem(QSpacerItem(0, 0, QSizePolicy.Minimum, QSizePolicy.Expanding))
        configure_box(layout)
        layout.setSpacing(SECTION_SPACING)
        self._align_row_labels()

        self.mode_selection_box.use_custom_button.toggled.connect(
            self._on_mode_selection_use_custom_button_toggled
        )
        if requirements is not None:
            self.set_requirements(requirements)

    def _align_row_labels(self):
        """Line up the OS and hardware rows' fields, which sit in separate boxes."""
        labels = [
            self.os_requirements_box.os_row.label,
            self.os_requirements_box.cpu_row.label,
        ] + [row.label for row in self.hardware_requirements_box.rows]
        width = max(label.sizeHint().width() for label in labels)
        for label in labels:
            label.setMinimumWidth(width)

    def changeEvent(self, event):
        # The labels were measured in the font this widget had when built, which a
        # parent's font replaces once the widget is added to the dialog.
        if event.type() == QEvent.FontChange:
            self._align_row_labels()
        super().changeEvent(event)

    def _on_mode_selection_use_custom_button_toggled(self, state):
        """
        Enable all settings when use_custom_button is selected. Otherwise disable all settings.
        """
        self.os_requirements_box.setEnabled(state)
        self.hardware_requirements_box.setEnabled(state)
        self.custom_requirements_box.setEnabled(state)

    def _is_custom_requirements_selected(self) -> bool:
        return self.mode_selection_box.use_custom_button.isChecked()

    def get_requirements(self) -> Optional[Dict[str, Any]]:
        """
        Returns a list of OpenJD parameter definition dicts with values filled from the widget.
        If requirement settings are not enabled, then return None.

        host_requirements: dict[str, Any] = {
           "amounts": [ <AmountRequirement>, ... ], # @optional
           "attributes": [ <AttributeRequirement>, ... ] # @optional
        }
        """
        if not self._is_custom_requirements_selected():
            return None

        os_requirements = self.os_requirements_box.get_requirements()
        hardware_requirements = self.hardware_requirements_box.get_requirements()
        custom_requirements = self.custom_requirements_box.get_requirements()

        requirements: Dict[str, Union[List[str], List[int]]] = {}
        if os_requirements:
            requirements.setdefault("attributes", []).extend(os_requirements)  # type: ignore
        if hardware_requirements:
            requirements.setdefault("amounts", []).extend(hardware_requirements)  # type: ignore
        if custom_requirements["amounts"]:
            requirements.setdefault("amounts", []).extend(custom_requirements["amounts"])  # type: ignore
        if custom_requirements["attributes"]:
            requirements.setdefault("attributes", []).extend(custom_requirements["attributes"])  # type: ignore

        return requirements

    def set_requirements(self, requirements: HostRequirements):
        if requirements.custom_requirements:
            self.custom_requirements_box.set_requirements(requirements.custom_requirements)
        if requirements.os_requirements:
            self.os_requirements_box.set_requirements(requirements.os_requirements)
        if requirements.hardware_requirements:
            self.hardware_requirements_box.set_requirements(requirements.hardware_requirements)
        self.mode_selection_box.use_default_button.setChecked(False)
        self.mode_selection_box.use_custom_button.setChecked(True)


class OverrideRequirementsWidget(QGroupBox):  # pylint: disable=too-few-public-methods
    """
    UI elements to hold top level selection between using all workers or selected workers that meet requirements.

    Args:
        parent: The parent Qt Widget.
    """

    def __init__(self, parent: Optional[QWidget] = None):
        super().__init__("", parent)
        self.layout = configure_box(QVBoxLayout(self))
        self._build_ui()

    def _build_ui(self):
        # Use Fleet Default button
        self.use_default_button = HoverRadioButton(tr("Run on all available worker hosts"))
        self.use_default_button.setChecked(True)

        # Use customized settings button + tip
        self.use_custom_button = HoverRadioButton(
            tr("Run on worker hosts that meet the following requirements")
        )
        self.use_custom_button_tip = QHBoxLayout()
        self.custom_button_tip_text = caption(tr("All fields below are optional"), self)
        self.custom_button_tip_text.setWordWrap(True)
        self.custom_button_tip_text.setSizePolicy(QSizePolicy.Expanding, QSizePolicy.Minimum)

        # Indent the tip to the radio button's text.
        style = self.use_custom_button.style()
        indent = style.pixelMetric(
            QStyle.PM_ExclusiveIndicatorWidth, None, self.use_custom_button
        ) + style.pixelMetric(QStyle.PM_RadioButtonLabelSpacing, None, self.use_custom_button)
        self.use_custom_button_tip.setContentsMargins(indent, 0, 0, 0)
        self.use_custom_button_tip.addWidget(self.custom_button_tip_text)

        self.layout.addWidget(self.use_default_button)
        self.layout.addWidget(self.use_custom_button)
        self.layout.addLayout(self.use_custom_button_tip)


class OSRequirementsWidget(QGroupBox):
    """
    UI elements to hold OS settings.

    Args:
        parent: The parent Qt Widget.
    """

    OS_ROW_OPTIONS = ["linux", "macos", "windows"]
    CPU_ROW_OPTIONS = ["x86_64", "arm64"]

    def __init__(self, parent: Optional[QWidget] = None):
        super().__init__("", parent=parent)
        self.layout = configure_box(QVBoxLayout(self))
        self._build_ui()

    def _build_ui(self):
        self.os_row = OSRequirementRowWidget(tr("Operating system"), self.OS_ROW_OPTIONS)
        self.cpu_row = OSRequirementRowWidget(tr("CPU architecture"), self.CPU_ROW_OPTIONS)

        self.layout.addWidget(self.os_row)
        self.layout.addWidget(self.cpu_row)

    def get_requirements(self) -> List[Dict[str, Any]]:
        """
        Returns a list of OpenJD parameter definition dicts with
        a "value" key filled from the widget.

        Set the following capabilities according to OpenJD spec.
        - attr.worker.os.family
        - attr.worker.cpu.arch
        """

        # TODO: currently only supports "AnyOf" from the UI
        requirements: List[dict] = []
        if self.os_row.combo_box.checkedItems():
            requirements.append(
                {
                    "name": "attr.worker.os.family",
                    "anyOf": self.os_row.combo_box.checkedItems(),
                }
            )
        if self.cpu_row.combo_box.checkedItems():
            requirements.append(
                {
                    "name": "attr.worker.cpu.arch",
                    "anyOf": self.cpu_row.combo_box.checkedItems(),
                }
            )
        return requirements

    def set_requirements(self, requirements: OsRequirements):
        self.os_row.combo_box.setChecked(requirements.operating_systems)  # type: ignore
        self.cpu_row.combo_box.setChecked(requirements.cpu_archs)  # type: ignore


class HardwareRequirementsWidget(QGroupBox):  # pylint: disable=too-few-public-methods
    """
    UI elements to hold list of hardware requirements.

    Args:
        parent: The parent Qt Widget.
    """

    def __init__(self, parent: Optional[QWidget] = None):
        super().__init__(tr("Hardware requirements"), parent)
        self.layout = configure_box(QVBoxLayout(self))
        self._build_ui()

    def _build_ui(self):
        # Build a custom row widget for each selectable option
        self.cpu_row = HardwareRequirementsRowWidget("vCPUs", self)
        self.memory_row = HardwareRequirementsRowWidget(tr("Memory (GiB)"), self)
        self.gpu_row = HardwareRequirementsRowWidget(tr("GPUs"), self)
        self.gpu_memory_row = HardwareRequirementsRowWidget(tr("GPU memory (GiB)"), self)
        self.scratch_space_row = HardwareRequirementsRowWidget(tr("Scratch space"), self)

        self.rows = [
            self.cpu_row,
            self.memory_row,
            self.gpu_row,
            self.gpu_memory_row,
            self.scratch_space_row,
        ]
        for row in self.rows:
            self.layout.addWidget(row)

    def get_requirements(self) -> List[Dict[str, Any]]:
        """
        Returns a list of OpenJD parameter definition dicts with
        a "value" key filled from the widget.

        Set the following capabilities according to OpenJD spec.
        - amount.worker.vcpu
        - amount.worker.memory
        - amount.worker.gpu
        - amount.worker.gpu.memory
        - amount.worker.disk.scratch
        """
        requirements: List[Dict[str, Any]] = []
        self.cpu_row.add_requirement(requirements, "amount.worker.vcpu")
        # Memory capability has UI unit in GiB but template unit in MiB, so setting scaling factor to 1024
        self.memory_row.add_requirement(requirements, "amount.worker.memory", 1024)
        self.gpu_row.add_requirement(requirements, "amount.worker.gpu")
        # GPU Memory capability has UI unit in GiB but template unit in MiB, so set scaling factor to 1024
        self.gpu_memory_row.add_requirement(requirements, "amount.worker.gpu.memory", 1024)
        # Disk Scratch capability has unit in GiB
        self.scratch_space_row.add_requirement(requirements, "amount.worker.disk.scratch")
        return requirements

    def set_requirements(self, requirements: HardwareRequirements):
        self.cpu_row.clear()
        self.memory_row.clear()
        self.gpu_row.clear()
        self.gpu_memory_row.clear()
        self.scratch_space_row.clear()

        self.cpu_row.minimum = requirements.cpu_min
        self.cpu_row.maximum = requirements.cpu_max

        self.memory_row.minimum = requirements.memory_min // 1024
        self.memory_row.maximum = requirements.memory_max // 1024

        self.gpu_row.minimum = requirements.acceleration_min
        self.gpu_row.maximum = requirements.acceleration_max

        self.gpu_memory_row.minimum = requirements.acceleration_memory_min // 1024
        self.gpu_memory_row.maximum = requirements.acceleration_memory_max // 1024

        self.scratch_space_row.minimum = requirements.scratch_space_min
        self.scratch_space_row.maximum = requirements.scratch_space_max


class CustomRequirementsWidget(QGroupBox):
    """
    UI elements to hold custom host requirements.

    Args:
        parent: The parent Qt Widget.
    """

    def __init__(self, parent: Optional[QWidget] = None):
        super().__init__(tr("Custom host requirements"), parent)
        self.layout = configure_box(QVBoxLayout(self))
        self.attribute_index_numbers: set[int] = set()
        self.amount_index_numbers: set[int] = set()
        self._build_ui()

    def _build_ui(self):
        # Add a label that will display tool tip when hovered above
        self.info = QLabel(
            f"<html><img src={INFO_ICON_PATH} width='10' height='10'> "
            f"<a href='#'>{tr('More info')}</a></html>",
            self,
        )
        self.info.setToolTip(CUSTOM_REQUIREMENT_TOOL_TIP)
        # Touch screens and keyboards can't hover, so a click shows the tip too.
        self.info.linkActivated.connect(self._show_info)

        self.info_row = QHBoxLayout()
        self.info_row.setAlignment(Qt.AlignLeft)
        self.info_row.addWidget(self.info)

        # Create a list widget for placing custom capability items
        # - no frame & no background
        # - disable directly selecting list items
        # - no scroll bars
        self.list_widget = QListWidget(self)
        # Each item gets this on every side, so cards end up SPACING apart.
        self.list_widget.setSpacing(SPACING // 2)
        self.list_widget.setSelectionMode(QListView.NoSelection)
        self.list_widget.viewport().setAutoFillBackground(False)
        self.list_widget.setFrameStyle(QFrame.NoFrame)
        self.list_widget.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.list_widget.setVerticalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.list_widget.setSizeAdjustPolicy(QListWidget.AdjustToContents)
        self.resize_list_to_fit()

        # Add a row with Add Amount and Add Attribute buttons
        self.add_amount_button = QPushButton(tr("Add amount"))
        self.add_attr_button = QPushButton(tr("Add attribute"))

        self.buttons_row = QHBoxLayout()
        configure_box(self.buttons_row)
        self.buttons_row.setAlignment(Qt.AlignLeft)
        self.buttons_row.addWidget(self.add_amount_button)
        self.buttons_row.addWidget(self.add_attr_button)

        self.add_amount_button.clicked.connect(self._add_new_custom_amount)
        self.add_attr_button.clicked.connect(self._add_new_custom_attr)

        self.layout.addLayout(self.info_row)
        self.layout.addWidget(self.list_widget)
        self.layout.addLayout(self.buttons_row)

    def _show_info(self, _link: str):
        QToolTip.showText(self.info.mapToGlobal(self.info.rect().bottomLeft()), self.info.toolTip())

    def _add_new_custom_amount(self):  # type: ignore
        # Return type CustomAmountWidget is not yet defined
        return self._add_new_item(AMOUNT)

    def _add_new_custom_attr(self):  # type: ignore
        # Return type CustomAttributeWidget is not yet defined
        return self._add_new_item(ATTRIBUTE)

    def _add_new_item(self, type):
        list_item = QListWidgetItem(self.list_widget)

        if type == ATTRIBUTE:
            new_attribute_number = max(self.attribute_index_numbers, default=0) + 1
            item = CustomAttributeWidget(list_item, new_attribute_number, self)
            self.attribute_index_numbers.add(new_attribute_number)
        elif type == AMOUNT:
            new_amount_number = max(self.amount_index_numbers, default=0) + 1
            item = CustomAmountWidget(list_item, new_amount_number, self)
            self.amount_index_numbers.add(new_amount_number)
        else:
            raise NonValidInputError(f"Unexpected item type when adding new item: {type}")

        list_item.setSizeHint(_stretched(item.sizeHint()))

        self.list_widget.addItem(list_item)
        self.list_widget.setItemWidget(list_item, item)
        self.resize_list_to_fit()
        return item

    def remove_widget_item(self, custom_capability_widget):
        # remove the ListWidgetItem from list
        if custom_capability_widget.capability_type == ATTRIBUTE:
            self.attribute_index_numbers.remove(custom_capability_widget.item_number)
        elif custom_capability_widget.capability_type == AMOUNT:
            self.amount_index_numbers.remove(custom_capability_widget.item_number)
        else:
            raise NonValidInputError(
                f"Unexpected item type when removing item: {custom_capability_widget.capability_type}"
            )

        item = custom_capability_widget.list_item
        self.list_widget.takeItem(self.list_widget.indexFromItem(item).row())

        self.resize_list_to_fit()

    def resize_list_to_fit(self):
        # Resize the list widget to based on the size of the contents
        if self.list_widget.count() == 0:
            self.list_widget.setFixedHeight(0)
        else:
            current_height = 0
            for i in range(self.list_widget.count()):
                widget = self.list_widget.itemWidget(self.list_widget.item(i))
                if widget is not None:
                    current_height += (
                        self.list_widget.item(i).sizeHint().height()
                        + 2 * self.list_widget.spacing()
                    )

            self.list_widget.setFixedHeight(current_height + 2 * self.list_widget.frameWidth())

    def get_requirements(self) -> Dict[str, List]:
        """
        Returns two lists of OpenJD parameter definition dicts
        for both amounts and attributes requirements.
        """
        requirements: Dict[str, Any] = {"amounts": [], "attributes": []}
        for i in range(self.list_widget.count()):
            widget = self.list_widget.itemWidget(self.list_widget.item(i))
            widget_requirement = widget.get_requirement()
            if widget_requirement:
                if isinstance(widget, CustomAmountWidget):
                    requirements["amounts"].append(widget_requirement)
                elif isinstance(widget, CustomAttributeWidget):
                    requirements["attributes"].append(widget_requirement)
                else:
                    logger.warning(
                        f"Widget requirement is not a valid expected type: {type(widget)}"
                    )

        return requirements

    def set_requirements(self, requirements: CustomRequirements):
        self.list_widget.clear()

        for requirement in requirements.amounts:
            amount_widget: CustomAmountWidget = self._add_new_custom_amount()
            amount_widget.name = requirement.name
            amount_widget.minimum = requirement.min
            amount_widget.maximum = requirement.max

        for requirement in requirements.attributes:
            attribute_widget: CustomAttributeWidget = self._add_new_custom_attr()
            attribute_widget.name = requirement.name
            attribute_widget.option = requirement.option
            attribute_widget.values = requirement.values


class CustomCapabilityWidget(QGroupBox):
    """
    UI element to hold a single custom requirement, either Attribute or Amount.
    """

    def __init__(
        self,
        capability_type: str,
        list_item: QListWidgetItem,
        item_number: int,
        parent: CustomRequirementsWidget,
    ):
        super().__init__(parent)
        self._parent: CustomRequirementsWidget = parent
        self.capability_type = capability_type
        self.list_item = list_item
        self.item_number = item_number

        # A card with a frame and no title, holding a title row of its own.
        self.setProperty(CONTAINER_PROPERTY, True)
        self.layout = configure_box(QVBoxLayout(self))
        self.layout.setContentsMargins(SPACING, SPACING, SPACING, SPACING)
        self.title_label = QLabel(f"{capability_type} {item_number}")
        self.title_label.setStyleSheet("font-weight: bold")

        self.delete_button = QPushButton(tr("Remove"))
        self.delete_button.clicked.connect(self._delete)

        self.title_row = QHBoxLayout()
        configure_box(self.title_row)
        self.title_row.addWidget(self.title_label)
        self.title_row.addStretch()
        self.title_row.addWidget(self.delete_button)

        self.layout.addLayout(self.title_row)

    def _delete(self):
        self._parent.remove_widget_item(self)
        self.setParent(None)
        self.deleteLater()


class CustomAmountWidget(CustomCapabilityWidget):
    """
    UI element to hold a single custom attribute.
    """

    def __init__(
        self, list_item: QListWidgetItem, item_number: int, parent: Optional[QWidget] = None
    ):
        if not parent or not isinstance(parent, CustomRequirementsWidget):
            raise TypeError("CustomAmountWidget parent must be a CustomRequirementsWidget")
        super().__init__(AMOUNT, list_item, item_number, parent)
        self._build_ui()

    def _build_ui(self):
        # Name / Value
        self.name_label = QLabel(tr("Name"))
        self.name_line_edit = QLineEdit()
        self.name_line_edit.setValidator(QRegularExpressionValidator(AMOUNT_CAPABILITY_NAME_REGEX))
        assert (100 - len(AMOUNT_CAPABILITY_PREFIX)) > 0
        self.name_line_edit.setMaxLength(100 - len(AMOUNT_CAPABILITY_PREFIX))

        # Create layout with min/max spinbox
        self.min_label = QLabel(tr("Min"))
        self.min_label.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
        self.max_label = QLabel(tr("Max"))
        self.max_label.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
        self.min_spin_box = OptionalDoubleSpinBox(
            min=0, max=MAX_INT_VALUE, decimal=DECIMAL_VALUE, parent=self
        )
        self.max_spin_box = OptionalDoubleSpinBox(
            min=0, max=MAX_INT_VALUE, decimal=DECIMAL_VALUE, parent=self
        )

        self.min_max_row = QHBoxLayout()
        configure_box(self.min_max_row)
        self.min_max_row.addWidget(self.min_label)
        self.min_max_row.addWidget(self.min_spin_box)
        self.min_max_row.addWidget(self.max_label)
        self.min_max_row.addWidget(self.max_spin_box)

        self.name_column = QHBoxLayout()
        configure_box(self.name_column)
        self.name_column.addWidget(self.name_label)
        self.name_column.addWidget(self.name_line_edit, 1)

        self.value_column = QVBoxLayout()
        configure_box(self.value_column)
        self.value_column.addLayout(self.min_max_row)

        # Name [        ]  Min [    ]  Max [    ]
        # The spin boxes' size hints fit their huge range; share the row by stretch instead.
        for spin_box in (self.min_spin_box, self.max_spin_box):
            spin_box.setSizePolicy(QSizePolicy.Ignored, QSizePolicy.Fixed)
            spin_box.setMinimumWidth(spin_box.fontMetrics().horizontalAdvance("0000000"))
        self.min_max_row.setStretch(1, 1)
        self.min_max_row.setStretch(3, 1)
        self.columns = QHBoxLayout()
        configure_box(self.columns)
        self.columns.addLayout(self.name_column, 1)
        self.columns.addLayout(self.value_column, 1)
        self.layout.addLayout(self.columns)

    @property
    def name(self) -> str:
        return self.name_line_edit.text()

    @name.setter
    def name(self, name: str):
        self.name_line_edit.setText(name)

    @property
    def minimum(self) -> Optional[float]:
        if self.min_spin_box.has_input():
            return self.min_spin_box.value()
        return None

    @minimum.setter
    def minimum(self, minimum: int):
        self.min_spin_box.setValue(minimum)

    @property
    def maximum(self) -> Optional[float]:
        if self.max_spin_box.has_input():
            return self.max_spin_box.value()
        return None

    @maximum.setter
    def maximum(self, maximum: int):
        self.max_spin_box.setValue(maximum)

    def get_requirement(self) -> Dict[str, Any]:
        """
        Returns an OpenJD parameter definition dict with
        a "value" key filled from the widget.

        An amount capability is prefixed with "amount.worker.".
        """
        requirement: Dict[str, Any] = {}
        if self.name_line_edit.text():
            if self.name[-1] == ".":
                raise NonValidInputError("Your requirement name cannot end with a period.")

            requirement = {"name": AMOUNT_CAPABILITY_PREFIX + self.name}
            minimum = self.minimum
            maximum = self.maximum

            if minimum is not None and maximum is not None:
                requirement["min"] = minimum
                requirement["max"] = maximum

                if minimum > maximum:
                    raise NonValidInputError(
                        "Please make sure that the custom amounts in the custom host requirement options have valid min/max ranges!"
                    )
            elif minimum is not None:
                requirement["min"] = minimum
            elif maximum is not None:
                requirement["max"] = maximum

            parsed_name_match = re.match(AMOUNT_CAPABILITY_NAME_REGEX, self.name)

            if parsed_name_match and parsed_name_match.group(1) in RESERVED_FIRST_IDENTIFIERS:
                raise NonValidInputError(
                    "Please make sure that the first identifier in your name is not a reserved identifier. "
                    + str(RESERVED_FIRST_IDENTIFIERS)
                )
        else:
            raise NonValidInputError(
                "Please fill out all custom amount names in the custom host requirement options!"
            )
        return requirement


class CustomAttributeWidget(CustomCapabilityWidget):
    """
    UI element to hold a single custom attribute.
    """

    ANY_OF = "anyOf"
    ALL_OF = "allOf"

    def __init__(
        self, list_item: QListWidgetItem, item_number: int, parent=CustomRequirementsWidget
    ):
        super().__init__(ATTRIBUTE, list_item, item_number, parent)
        self._build_ui()

    def _build_ui(self):
        # Name / Value / All / Any
        self.name_label = QLabel(tr("Name"))
        self.value_label = QLabel(tr("Value(s)"))
        self.all_of_button = HoverRadioButton(tr("All"))
        self.all_of_button.setChecked(True)
        self.any_of_button = HoverRadioButton(tr("Any"))
        self.name_line_edit = QLineEdit()
        assert (100 - len(ATTRIBUTE_CAPABILITY_PREFIX)) > 0
        self.name_line_edit.setMaxLength(100 - len(ATTRIBUTE_CAPABILITY_PREFIX))
        self.name_line_edit.setValidator(
            QRegularExpressionValidator(ATTRIBUTE_CAPABILITY_NAME_REGEX)
        )
        self.add_value_button = None

        self.top_row = QHBoxLayout()
        configure_box(self.top_row)
        self.top_row.addWidget(self.value_label)

        self.top_row.addStretch()
        self.top_row.addWidget(self.all_of_button)
        self.top_row.addWidget(self.any_of_button)

        # Create a list widget for placing custom attribute values
        self.value_list_widget = QListWidget(self)
        self.value_list_widget.setSelectionMode(QListView.NoSelection)
        self.value_list_widget.viewport().setAutoFillBackground(False)
        self.value_list_widget.setFrameStyle(QFrame.NoFrame)
        self.value_list_widget.setHorizontalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.value_list_widget.setVerticalScrollBarPolicy(Qt.ScrollBarAlwaysOff)
        self.value_list_widget.setSizeAdjustPolicy(QListWidget.AdjustToContents)

        self.name_column = QHBoxLayout()
        configure_box(self.name_column)
        self.name_column.addWidget(self.name_label)
        self.name_column.addWidget(self.name_line_edit, 1)

        self.value_column = QVBoxLayout()
        configure_box(self.value_column)
        self.value_column.addLayout(self.top_row)
        self.value_column.addWidget(self.value_list_widget)

        self.columns_widget = QWidget(self)
        self.value_column_widget = QWidget(self.columns_widget)
        self.value_column_widget.setLayout(self.value_column)
        self.columns = QVBoxLayout()
        configure_box(self.columns)
        self.columns.addLayout(self.name_column)
        self.columns.addWidget(self.value_column_widget)

        self.columns_widget.setLayout(self.columns)
        self.layout.addWidget(self.columns_widget)
        self._add_value()

    def _add_value(self):  # type: ignore
        # Return type CustomAttributeValueWidget is not yet defined
        value_list_item = QListWidgetItem(self.value_list_widget)
        value = CustomAttributeValueWidget(value_list_item, self)
        value_list_item.setSizeHint(value.sizeHint())
        self.value_list_widget.addItem(value_list_item)
        self.value_list_widget.setItemWidget(value_list_item, value)
        self._resize_value_list_to_fit(1)
        self._move_add_button_to_last_item()
        self._set_remove_button_for_first_item()
        return value

    def remove_value_item(self, value):
        # remove the ListWidgetItem from value_list_item
        self.value_list_widget.takeItem(self.value_list_widget.indexFromItem(value).row())
        self._resize_value_list_to_fit(-1)
        self._move_add_button_to_last_item()
        self._set_remove_button_for_first_item()

    def _resize_value_list_to_fit(self, item_count_change: int):
        # Resize the list widget as well as parents to based on the size of the contents
        self.value_column_widget.setFixedHeight(
            self.value_column_widget.height()
            + item_count_change
            * self.value_list_widget.itemWidget(self.value_list_widget.item(0)).height()
        )
        self.columns_widget.adjustSize()
        self.adjustSize()
        self.list_item.setSizeHint(_stretched(self.sizeHint()))
        self._parent.resize_list_to_fit()

    def _move_add_button_to_last_item(self):
        # Add value button
        if self.add_value_button is not None:
            self.add_value_button.setParent(None)

        else:
            self.add_value_button = QPushButton(tr("Add"))
            self.add_value_button.setStyleSheet("border-width: 0px")
            self.add_value_button.setToolTip(
                "Add a new value to evaluate against for this attribute"
            )
            self.add_value_button.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)

            self.add_value_button.clicked.connect(self._add_value)

        last_item = self.value_list_widget.itemWidget(
            self.value_list_widget.item(self.value_list_widget.count() - 1)
        )
        last_item.layout.insertWidget(last_item.layout.count() - 2, self.add_value_button)

    def _set_remove_button_for_first_item(self):
        if self.value_list_widget.count() == 1:
            first_item = self.value_list_widget.itemWidget(self.value_list_widget.item(0))
            first_item.remove_button.setEnabled(False)
            first_item.remove_button.unsetCursor()

        if self.value_list_widget.count() >= 2:
            first_item = self.value_list_widget.itemWidget(self.value_list_widget.item(0))
            first_item.remove_button.setEnabled(True)

    @property
    def name(self) -> str:
        return self.name_line_edit.text()

    @name.setter
    def name(self, name: str):
        self.name_line_edit.setText(name)

    @property
    def option(self) -> Literal[ANY_OF, ALL_OF]:  # type: ignore
        return self.ANY_OF if self.any_of_button.isChecked() else self.ALL_OF

    @option.setter
    def option(self, option: Literal[ANY_OF, ALL_OF]):  # type: ignore
        if option == self.ANY_OF:
            self.all_of_button.setChecked(False)
            self.any_of_button.setChecked(True)
        else:
            self.all_of_button.setChecked(True)
            self.any_of_button.setChecked(False)

    @property
    def values(self) -> List[str]:
        values = []
        for i in range(self.value_list_widget.count()):
            value: CustomAttributeValueWidget = self.value_list_widget.itemWidget(
                self.value_list_widget.item(i)
            )
            if value.line_edit.text():
                values.append(value.line_edit.text())
            else:
                raise ValueError("All values must have input")
        return values

    @values.setter
    def values(self, values: List[str]):
        value_widgets_by_value = {}
        for i in range(self.value_list_widget.count()):
            value_widget: CustomAttributeValueWidget = self.value_list_widget.itemWidget(
                self.value_list_widget.item(i)
            )
            if value_widget.line_edit.text():
                value_widgets_by_value[value_widget.line_edit.text()] = value_widget
            else:
                value_widgets_by_value["EMPTY"] = value_widget

        has_only_empty_value = False
        if (
            len(value_widgets_by_value.keys()) == 1
            and list(value_widgets_by_value.keys())[0] == "EMPTY"
        ):
            has_only_empty_value = True

        for value in values:
            if has_only_empty_value:
                value_widget = value_widgets_by_value["EMPTY"]
                value_widget.line_edit.setText(value)
                value_widgets_by_value[value] = value_widget
                del value_widgets_by_value["EMPTY"]
                has_only_empty_value = False
            if value in value_widgets_by_value:
                value_widget = value_widgets_by_value[value]
                value_widget.line_edit.setText(value)
            else:
                value_widget = self._add_value()
                value_widget.line_edit.setText(value)

    def get_requirement(self) -> Dict[str, Any]:
        """
        Return an OpenJD parameter definition dict with
        a "value" key filled from the widget, and a list of values.

        An attribute capability is prefixed with "attr.worker".
        """
        requirement: Dict[str, Any] = {}
        requirements_are_valid = True

        if self.name_line_edit.text():
            if self.name[-1] == ".":
                raise NonValidInputError("Your requirement name cannot end with a period.")

            parsed_name_match = re.match(AMOUNT_CAPABILITY_NAME_REGEX, self.name)
            if parsed_name_match and parsed_name_match.group(1) in RESERVED_FIRST_IDENTIFIERS:
                raise NonValidInputError(
                    "Please make sure that the first identifier in your name is not a reserved identifier. "
                    + str(RESERVED_FIRST_IDENTIFIERS)
                )

            try:
                values = self.values
            except ValueError:
                values = []
                requirements_are_valid = False
            if values:
                requirement = {
                    "name": ATTRIBUTE_CAPABILITY_PREFIX + self.name_line_edit.text(),
                    f"{self.option}": values,
                }
        else:
            requirements_are_valid = False

        if not requirements_are_valid:
            raise NonValidInputError(
                "Please fill out all custom attribute names and values in the custom host requirements options!"
            )

        return requirement


class CustomAttributeValueWidget(QWidget):
    """
    UI element to hold a single custom attribute value.
    """

    def __init__(self, value_list_item: QListWidgetItem, parent: CustomAttributeWidget):
        super().__init__(parent)
        self._parent: CustomAttributeWidget = parent
        self.value_list_item = value_list_item

        self.line_edit = QLineEdit()
        self.line_edit.setMaxLength(100)
        self.line_edit.setValidator(QRegularExpressionValidator(ATTRIBUTE_CAPABILITY_VALUE_REGEX))

        self.remove_button = QPushButton(tr("Remove"))
        self.remove_button.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)
        self.remove_button.clicked.connect(self._remove)

        self.layout = configure_box(QHBoxLayout(self))
        self.layout.addWidget(self.line_edit, 1)
        self.layout.addWidget(self.remove_button)
        self.layout.addStretch()

    def _remove(self):
        self._parent.remove_value_item(self.value_list_item)
        self.setParent(None)
        self.deleteLater()


class OSRequirementRowWidget(QWidget):
    """
    UI element to hold a single row of OS requirement components.

    Args:
        label: the name of the requirement
        items: selectable options to display inside a comboBox
        parent: The parent Qt Widget
    """

    def __init__(self, label: str, items: List[str], parent: Optional[QWidget] = None):
        super().__init__(parent)
        self.layout = configure_box(QHBoxLayout(self))
        self._build_ui(label, items)

    def _build_ui(self, label: str, items: List[str]):
        self.label = QLabel(label)
        self.combo_box = OptionalMultiSelectComboBox(items, parent=self)
        self.layout.addWidget(self.label)
        self.layout.addWidget(self.combo_box)


class HardwareRequirementsRowWidget(QWidget):
    """
    UI element to hold a single row of hardware requirement components.

    Args:
        label: the name of the requirement
        parent: The parent Qt Widget
    """

    def __init__(self, label: str, parent: Optional[QWidget] = None):
        super().__init__(parent)
        self.layout = configure_box(QHBoxLayout(self))
        self._build_ui(label)

    def _build_ui(self, label: str):
        self.label = QLabel(label)

        # Create "Min" label, and set label to fixed width
        self.min_label = QLabel("Min")
        self.min_label.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)

        # Create "Max" label, and set label to fixed width
        self.max_label = QLabel("Max")
        self.max_label.setSizePolicy(QSizePolicy.Fixed, QSizePolicy.Fixed)

        # Create spin box for "Min"
        self.min_spin_box = OptionalSpinBox(min=0, max=100000, parent=self)

        # Create spin box for "Max"
        self.max_spin_box = OptionalSpinBox(min=0, max=100000, parent=self)

        self.layout.addWidget(self.label)
        self.layout.addWidget(self.min_label)
        self.layout.addWidget(self.min_spin_box)
        self.layout.addWidget(self.max_label)
        self.layout.addWidget(self.max_spin_box)

    def add_requirement(self, requirements: List, name: str, scaling_factor: int = 1):
        """
        Create a dict based on whether inputs have been received for the components in the row widget,
        then append the dict to an existing list of requirements.

        Args:
            requirements: the list of requirements to append to
            name: the name of the capability
            scaling_factor: for some of the amount capabilities, the unit displayed on the UI is different
                then the unit used within template, so use this factor to scale the input values.
        """
        if self.min_spin_box.has_input() or self.max_spin_box.has_input():
            requirement = {"name": name}
            if self.min_spin_box.has_input():
                requirement["min"] = self.min_spin_box.value() * scaling_factor
            if self.max_spin_box.has_input():
                requirement["max"] = self.max_spin_box.value() * scaling_factor
            requirements.append(requirement)

    def clear(self):
        self.min_spin_box.setValue(self.min_spin_box.no_input_value)
        self.max_spin_box.setValue(self.max_spin_box.no_input_value)

    @property
    def minimum(self):
        return self.min_spin_box.value()

    @minimum.setter
    def minimum(self, minimum_value: int):
        if minimum_value == self.min_spin_box.no_input_value:
            self.min_spin_box.setValue(self.min_spin_box.no_input_value)
        else:
            self.min_spin_box.setValue(minimum_value)

    @property
    def maximum(self):
        return self.max_spin_box.value()

    @maximum.setter
    def maximum(self, maximum_value: int):
        if maximum_value == self.max_spin_box.no_input_value:
            self.max_spin_box.setValue(self.max_spin_box.no_input_value)
        else:
            self.max_spin_box.setValue(maximum_value)


class OptionalComboBox(QComboBox):
    """
    A custom QComboBox that always have a grayed out placeholder option.
    """

    def __init__(self, items: List[str], parent: Optional[QWidget] = None):
        super().__init__(parent)
        self.addItem(PLACEHOLDER_TEXT)
        self.setItemData(0, QBrush(Qt.gray), Qt.TextColorRole)
        self.addItems(items)

    def has_input(self) -> bool:
        return self.currentText() != PLACEHOLDER_TEXT


class OptionalMultiSelectComboBox(QComboBox):
    """
    A custom QComboBox that always have a grayed out placeholder option and supports multiselect.
    """

    def __init__(self, items: List[str], parent: Optional[QWidget] = None):
        super().__init__(parent=parent)
        # Use QListView so check indicators render on macOS
        self.setView(QListView(self))
        self.model().itemChanged.connect(self.handleModelChanged)
        self.setPlaceholderText("-")
        self.addItems(items)
        self._updateLineEdit()

    def handleModelChanged(self, item):
        self._updateLineEdit()

    def _updateLineEdit(self):
        text = ", ".join(self.checkedItems())
        self.setPlaceholderText(text or "-")

    def setChecked(self, items: List[str]):  # type: ignore
        for item in items:
            for i in range(self.model().rowCount()):
                model_item = self.model().item(i)
                if model_item.text().lstrip(" ") == item:
                    model_item.setData(Qt.Checked, Qt.CheckStateRole)

    def checkedItems(self):
        items = []
        for i in range(self.model().rowCount()):
            item = self.model().item(i)
            if item.checkState() == Qt.Checked:
                items.append(item.text().lstrip(" "))
        return items

    def addItems(self, items):
        for item in items:
            model_item = QStandardItem("    " + item)
            model_item.setFlags(Qt.ItemIsUserCheckable | Qt.ItemIsEnabled)
            model_item.setData(Qt.Unchecked, Qt.CheckStateRole)
            self.model().appendRow([model_item])


class OptionalSpinBox(QSpinBox):
    """
    A custom QSpinBox that set min - 1 value as "-" to represent value not set.
    """

    def __init__(
        self, min: int = MIN_INT_VALUE, max: int = MAX_INT_VALUE, parent: Optional[QWidget] = None
    ) -> None:
        super().__init__(parent)
        self.min = min
        self.max = max
        self.no_input_value = min - 1
        # Set the range to include min-1 as a valid value
        self.setRange(self.no_input_value, MAX_INT_VALUE)
        self.setValue(self.no_input_value)

    def validate(self, input: str, pos: int) -> QValidator.State:
        """
        Override validate function to treat empty string "" as acceptable.
        """
        if input == "" or input == PLACEHOLDER_TEXT:
            return QValidator.Acceptable
        else:
            # Override the range that can be accepted by the validator by actual min/max values.
            validator = QIntValidator()
            validator.setBottom(self.min)
            validator.setTop(self.max)
            return validator.validate(input, pos)  # type: ignore[return-value]

    def valueFromText(self, text: str) -> int:
        """
        Override valueFromText function to return no-input-value if input string is empty or placeholder.
        """
        if text == "" or text == PLACEHOLDER_TEXT:
            return self.no_input_value
        else:
            return super().valueFromText(text)

    def textFromValue(self, val: int) -> str:
        """
        Override textFromValue function to return placeholder text if value is no-input-value.
        """
        if val == self.no_input_value:
            return PLACEHOLDER_TEXT
        else:
            return super().textFromValue(val)

    def wheelEvent(self, event):
        """
        Override wheelEvent to disable scrolling from accidentally gaining focus and changing the numbers.
        """
        event.ignore()

    def has_input(self) -> bool:
        """
        Custom function to indicate whether the SpinBox has received input.
        """
        return self.no_input_value != self.value()

    def stepBy(self, steps: int) -> None:
        current_value: int = self.value()
        result_value = self.value() + steps
        if (
            result_value == self.no_input_value
            or result_value > self.maximum()
            or result_value < self.minimum()
        ):
            # If result value is not a valid value, do not go to that value
            return

        if (
            current_value == self.no_input_value and steps == 1
        ):  # We should allow the user to increment from null value to a valid value
            super().setValue(max(self.min, 0))
        else:
            super().stepBy(steps)


class OptionalDoubleSpinBox(QDoubleSpinBox):
    """
    A custom QDoubleSpinBox that set min - 1 value as "-" to represent value not set.
    """

    def __init__(
        self,
        min: int = MIN_INT_VALUE,
        max: int = MAX_INT_VALUE,
        decimal: int = DECIMAL_VALUE,
        parent: Optional[QWidget] = None,
    ) -> None:
        super().__init__(parent)
        self.min = min
        self.max = max
        self.no_input_value = min - 1
        self.decimal = decimal
        # Set the range to include min-1 as a valid value
        self.setRange(self.no_input_value, MAX_INT_VALUE)
        self.setValue(self.no_input_value)
        self.setDecimals(decimal)

    def validate(self, input: str, pos: int) -> QValidator.State:
        """
        Override validate function to treat empty string "" as acceptable.
        """
        if input == "" or input == PLACEHOLDER_TEXT:
            return QValidator.Acceptable
        else:
            # Override the range that can be accepted by the validator by actual min/max values.
            validator = QDoubleValidator()
            validator.setBottom(self.min)
            validator.setTop(self.max)
            validator.setDecimals(self.decimal)
            return validator.validate(input, pos)  # type: ignore[return-value]

    def valueFromText(self, text: str) -> float:
        """
        Override valueFromText function to return no-input-value if input string is empty or placeholder.
        """
        if text == "" or text == PLACEHOLDER_TEXT:
            return self.no_input_value
        else:
            return super().valueFromText(text)

    def textFromValue(self, val: float) -> str:
        """
        Override textFromValue function to return placeholder text if value is no-input-value.
        """
        if val == self.no_input_value:
            return PLACEHOLDER_TEXT
        else:
            return super().textFromValue(val)

    def wheelEvent(self, event):
        """
        Override wheelEvent to disable scrolling from accidentally gaining focus and changing the numbers.
        """
        event.ignore()

    def has_input(self) -> bool:
        """
        Custom function to indicate whether the SpinBox has received input.
        """
        return self.no_input_value != self.value()

    def stepBy(self, steps: int) -> None:
        current_value: int = self.value()
        result_value = self.value() + steps
        if (
            result_value == self.no_input_value
            or result_value > self.maximum()
            or result_value < self.minimum()
        ):
            # If result value is not a valid value, do not go to that value
            return

        if (
            current_value == self.no_input_value and steps == 1
        ):  # We should allow the user to increment from null value to a valid value
            super().setValue(max(self.min, 0))
        else:
            super().stepBy(steps)
