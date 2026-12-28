# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
A UI Widget containing the render setup tab
"""

from __future__ import annotations

from logging import getLogger
from typing import Any, Dict, List, Optional

from qtpy.QtCore import QEvent, QObject, Qt, Signal  # type: ignore
from qtpy.QtWidgets import (  # type: ignore
    QApplication,
    QComboBox,
    QFormLayout,
    QGroupBox,
    QHBoxLayout,
    QLabel,
    QLineEdit,
    QSizePolicy,
    QSlider,
    QSpacerItem,
    QSpinBox,
    QVBoxLayout,
    QWidget,
)

from .expandable_section import ExpandableSection
from .radio_button_widget import HoverRadioButton

from ...api._queue_parameters import (
    _DEADLINE_CLOUD_V2_CHANNEL,
    _apply_deadline_cloud_v2_channel_migration,
)
from ...config import config_file, get_setting
from .._utils import tr
from ..controllers import DeadlineUIController
from ._deadline_list_combo_boxes import (
    DeadlineFarmListComboBoxController,
    DeadlineQueueListComboBoxController,
    DeadlineStorageProfileListComboBoxController,  # noqa: F401  # kept importable from this public module
)
from .openjd_parameters_widget import OpenJDParametersWidget

_logger = getLogger(__name__)

# Vertical gap between the boxes on the submitter page.
_SECTION_SPACING = 12


# Job priority runs from 0 to 100 (default 50). The level name shown next to
# the value: 0-19 Lowest, 20-39 Low, 40-60 Medium (50 shows Default),
# 61-80 High, 81-100 Highest.
def _is_default_setting(value: int, setting_name: str) -> bool:
    defaults = {get_setting(setting_name), config_file.get_setting_default(setting_name)}
    return str(value) in defaults


def _priority_level_name(priority: int) -> str:
    if priority == 50:
        return tr("Default")
    if priority < 20:
        return tr("Lowest")
    if priority < 40:
        return tr("Low")
    if priority <= 60:
        return tr("Medium")
    if priority <= 80:
        return tr("High")
    return tr("Highest")


class _UnfocusedWheelPassThrough(QObject):
    """Event filter: a control only takes scroll-wheel input once it has focus.

    Without focus, the wheel event goes to the control's parent instead, so
    scrolling the submitter page while the pointer passes over a slider, spin box,
    or combo box scrolls the page rather than silently changing the value.
    """

    def eventFilter(self, watched, event) -> bool:
        if event.type() == QEvent.Wheel and isinstance(watched, QWidget) and not watched.hasFocus():
            parent = watched.parentWidget()
            if parent is not None:
                QApplication.sendEvent(parent, event)
            return True
        return super().eventFilter(watched, event)


def _guard_wheel(guard: QObject, *controls: QWidget) -> None:
    """Make each control take wheel input only after it is clicked or tabbed into."""
    for control in controls:
        control.setFocusPolicy(Qt.StrongFocus)
        control.installEventFilter(guard)


class SharedJobSettingsWidget(QWidget):  # pylint: disable=too-few-public-methods
    """
    Widget that holds Job setup shared across all job types.


    Signals:
        parameter_changed: This is sent whenever a parameter value in the widget changes. The message
            is a copy of the parameter definition with the "value" key containing the new value.

    Args:
        initial_settings: dataclass containing the job-specific settings.
        initial_shared_parameter_values: (dict[str, Any]): A dict of parameter values {<name>, <value>, ...}
            to override default queue parameter values from the queue. For example,
            a Rez queue environment may have a default "" for the RezPackages parameter, but a Maya
            submitter would override that default with "maya-2023" or similar.
        use_deadline_cloud_v2_channel (bool): When True, prepend the "deadline-cloud-v2" Conda
            channel ahead of the default "deadline-cloud" channel in the CondaChannels queue
            parameter as it loads, keeping "deadline-cloud" as a fallback. Defaults to False.
        parent: The parent Qt Widget.
    """

    parameter_changed = Signal(dict)

    # Emitted when the queue parameter validity state changes. The payload is True only
    # when the queue's parameters loaded and every one of them holds a valid value.
    valid_parameters = Signal(bool)

    def __init__(
        self,
        *,
        initial_settings: Any,
        initial_shared_parameter_values: dict[str, Any],
        use_deadline_cloud_v2_channel: bool = False,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(parent=parent)
        layout = QVBoxLayout(self)
        # Gaps between the boxes come from explicit _SECTION_SPACING spacers only.
        layout.setSpacing(0)

        # This is a dictionary {<name>: <value>} containing values to
        # override the queue parameter defaults.
        self.initial_shared_parameter_values = initial_shared_parameter_values

        self.use_deadline_cloud_v2_channel = use_deadline_cloud_v2_channel

        self.shared_job_properties_box = SharedJobPropertiesWidget(
            initial_settings=initial_settings, parent=self
        )
        layout.addWidget(self.shared_job_properties_box)

        # Breathing room between the Job Properties container and the sections below it.
        layout.addSpacing(_SECTION_SPACING)
        # Position for the submitter's job-specific settings, set with
        # set_job_specific_settings_widget, directly below Job Properties.
        self._sections_layout = layout
        self._job_specific_settings_index = layout.count()

        # The farm and queue selectors show as rows in Job Properties, below Priority.
        # DeadlineCloudSettingsWidget still owns their behavior; its own box stays hidden.
        self.deadline_cloud_settings_box = DeadlineCloudSettingsWidget(parent=self)
        self.shared_job_properties_box.add_rows_after_priority(
            [
                (
                    self.deadline_cloud_settings_box.farm_box_label,
                    self.deadline_cloud_settings_box.farm_box,
                ),
                (
                    self.deadline_cloud_settings_box.queue_box_label,
                    self.deadline_cloud_settings_box.queue_box,
                ),
            ]
        )
        self.deadline_cloud_settings_box.hide()
        # The farm/queue selectors sit near the top of a long scrolling page, and a
        # wheel-driven change persists a new default farm/queue.
        _guard_wheel(
            self.shared_job_properties_box._wheel_guard,
            self.deadline_cloud_settings_box.farm_box.box,
            self.deadline_cloud_settings_box.queue_box.box,
        )

        self.queue_parameters_box = OpenJDParametersWidget(
            async_loading_state="Loading Queue Environments...", parent=self
        )
        # Separates the queue parameters from the job-specific settings above them;
        # collapsed along with an empty queue parameters box.
        self._queue_parameters_spacer = QSpacerItem(
            0, _SECTION_SPACING, QSizePolicy.Minimum, QSizePolicy.Fixed
        )
        layout.addItem(self._queue_parameters_spacer)
        layout.addWidget(self.queue_parameters_box)
        self.queue_parameters_box.parameter_changed.connect(
            lambda message: self.parameter_changed.emit(message)
        )
        # Re-evaluate submit readiness whenever a queue parameter value becomes (in)valid.
        # The queue's parameters are only valid if the queue itself loaded.
        self.queue_parameters_box.valid_parameters.connect(
            lambda valid: self.valid_parameters.emit(valid and self.is_queue_valid())
        )

        # Track current farm/queue IDs for change detection
        self.farm_id = get_setting("defaults.farm_id")
        self.queue_id = get_setting("defaults.queue_id")
        self.__valid_queue = False

        # Connect to the controller for queue parameters
        self._controller = DeadlineUIController.getInstance()
        self._controller.queue_parameters_updated.connect(
            self._handle_queue_parameters_update, Qt.QueuedConnection
        )
        self._controller.queue_parameters_loading.connect(
            self._handle_queue_parameters_loading, Qt.QueuedConnection
        )
        self._controller.operation_failed.connect(
            self._handle_operation_failed, Qt.QueuedConnection
        )

        # Start initial load
        self._start_load_queue_parameters()

        # Set any "deadline:*" parameters, like deadline:priority.
        # The queue parameters will be set asynchronously by the background thread.
        for name, value in initial_shared_parameter_values.items():
            if name.startswith("deadline:"):
                self.set_parameter_value({"name": name, "value": value})

    def set_job_specific_settings_widget(self, widget: QWidget) -> None:
        """Show the submitter's job-specific settings below Job Properties."""
        self._sections_layout.insertWidget(self._job_specific_settings_index, widget)

    def refresh_ui(self, job_settings: Any, load_new_bundle: bool = False):
        # Refresh the job settings in the UI
        self.shared_job_properties_box.refresh_ui(job_settings)

        if load_new_bundle:
            # Update the initial shared parameter values corresponding to the new job bundle
            self.initial_shared_parameter_values = {}
            for parameter in job_settings.parameters:
                if "default" in parameter or "value" in parameter:
                    self.initial_shared_parameter_values[parameter["name"]] = parameter.get(
                        "value", parameter.get("default")
                    )
        self.refresh_queue_parameters(load_new_bundle)

    def refresh_queue_parameters(self, load_new_bundle: bool = False):
        """
        If the default queue id or job bundle has changed, refresh the queue parameters.
        """
        farm_id = get_setting("defaults.farm_id")
        queue_id = get_setting("defaults.queue_id")
        if not farm_id or not queue_id:
            self._rebuild_queue_parameters_box(async_loading_state="")
            return  # If the user has not selected a farm or queue ID, don't try to load
        if (
            self.queue_parameters_box.async_loading_state
            or queue_id != self.queue_id
            or load_new_bundle
        ):
            self._rebuild_queue_parameters_box(
                async_loading_state="Reloading Queue Environments..."
            )
            self._start_load_queue_parameters()

    def _rebuild_queue_parameters_box(self, **kwargs) -> None:
        self.queue_parameters_box.rebuild_ui(**kwargs)
        # An empty box would still take the layout's spacing above and below it.
        layout = QWidget.layout(self.queue_parameters_box)
        items = [layout.itemAt(i) for i in range(layout.count())] if layout else []
        has_content = any(item is not None and item.widget() is not None for item in items)
        self.queue_parameters_box.setVisible(has_content)
        self._queue_parameters_spacer.changeSize(
            0, _SECTION_SPACING if has_content else 0, QSizePolicy.Minimum, QSizePolicy.Fixed
        )
        self._sections_layout.invalidate()

    def _handle_queue_parameters_loading(self, is_loading: bool) -> None:
        """Handle loading state changes from the controller."""
        if is_loading:
            self._rebuild_queue_parameters_box(async_loading_state="Loading Queue Environments...")

    def _handle_operation_failed(self, operation_name: str, error: BaseException) -> None:
        """Handle operation failures from the controller."""
        if operation_name == "get_queue_parameters":
            self.__valid_queue = False
            self.valid_parameters.emit(False)
            self._rebuild_queue_parameters_box(
                async_loading_state="Error loading queue environments: {}\n\nError traceback: {}".format(
                    "Invalid queue parameters", error
                )
            )

    def _start_load_queue_parameters(self):
        """
        Triggers the controller to load queue parameters.
        """
        self.farm_id = farm_id = get_setting("defaults.farm_id")
        self.queue_id = queue_id = get_setting("defaults.queue_id")
        if not self.farm_id or not self.queue_id:
            # If the user has not selected a farm or queue ID, don't bother loading
            return
        self._controller.refresh_queue_parameters(farm_id=farm_id, queue_id=queue_id)

    def is_queue_valid(self) -> bool:
        return self.__valid_queue

    def invalid_parameter_names(self) -> list[str]:
        """Names of queue parameters whose current value fails the parameter's constraints."""
        return self.queue_parameters_box.invalid_parameter_names()

    def _handle_queue_parameters_update(self, queue_parameters: List) -> None:
        """Handle queue parameters update from the controller."""
        self.__valid_queue = True
        self.valid_parameters.emit(True)
        # Migrate channels before applying submitter overrides, so an explicit override wins.
        # Remember the pre-migration CondaChannels default so it can be restored if overridden.
        original_conda_default: Optional[str] = None
        if self.use_deadline_cloud_v2_channel:
            for parameter in queue_parameters:
                if parameter["name"] == "CondaChannels" and "default" in parameter:
                    original_conda_default = parameter["default"]
                    break
            _apply_deadline_cloud_v2_channel_migration(queue_parameters)
        # Apply the initial queue parameter values (an explicit override wins over the migration).
        for parameter in queue_parameters:
            name = parameter["name"]
            if name in self.initial_shared_parameter_values:
                override = self.initial_shared_parameter_values[name]
                if self.use_deadline_cloud_v2_channel and name == "CondaChannels":
                    # The override wins; restore the pre-migration default too, so no migrated
                    # default leaks into the submitted definition alongside the override value.
                    if original_conda_default is not None:
                        parameter["default"] = original_conda_default
                    if _DEADLINE_CLOUD_V2_CHANNEL not in str(override).split():
                        _logger.debug(
                            "deadline-cloud-v2 channel requested, but an explicit CondaChannels "
                            "value (bundle, --parameter, or pre-GUI hook) takes precedence; leaving "
                            "Conda channels unchanged."
                        )
                parameter["value"] = override
        self._rebuild_queue_parameters_box(parameter_definitions=queue_parameters)

    def update_settings(self, settings):
        self.shared_job_properties_box.update_settings(settings)

    def get_parameters(self):
        """
        Returns a list of OpenJD parameter definition dicts with
        a "value" key filled from the widget.
        """
        queue_parameters = self.queue_parameters_box.get_parameters()
        deadline_shared_job_parameters = self.shared_job_properties_box.get_parameters()

        return queue_parameters + deadline_shared_job_parameters

    def set_parameter_value(self, parameter: dict[str, Any]):
        """
        Given an OpenJD parameter definition with a "value" key,
        set the parameter value in the widget.

        If the parameter value cannot be set, raises a KeyError.
        """
        if parameter["name"].startswith("deadline:"):
            self.shared_job_properties_box.set_parameter_value(parameter)
        else:
            self.queue_parameters_box.set_parameter_value(parameter)


class SharedJobPropertiesWidget(QGroupBox):  # pylint: disable=too-few-public-methods
    """
    UI element to hold top level description components of the submission

    The settings object should be a dataclass with:
      - `name: str`        The name of the Job to submit.
      - `description: str`  The description of the Job to submit.
    """

    def __init__(self, *, initial_settings, parent: Optional[QWidget] = None):
        super().__init__(tr("Job Properties"), parent=parent)

        self._build_ui()
        self.refresh_ui(initial_settings)

    def _build_ui(self):
        self.layout = QFormLayout(self)
        self.layout.setFieldGrowthPolicy(QFormLayout.AllNonFixedFieldsGrow)

        self.sub_name_edit = QLineEdit()
        self.sub_name_edit.setMaxLength(128)
        self.layout.addRow("Name", self.sub_name_edit)

        self.desc_label = QLabel(tr("Description"))
        self.desc_edit = QLineEdit()
        self.desc_edit.setMaxLength(2048)
        self.layout.addRow(self.desc_label, self.desc_edit)

        # Priority: a slider (right = higher) kept in sync with a spin box for exact
        # entry, plus a read-only level name so dragging shows what the value means.
        self.priority_box_label = QLabel(tr("Priority"))
        self.priority_box_label.setToolTip(
            tr(
                "Higher priority jobs are scheduled before lower priority jobs in the same queue. "
                "Running tasks are not interrupted."
            )
        )
        self.priority_slider = QSlider(Qt.Horizontal, parent=self)
        self.priority_slider.setRange(0, 100)
        self.priority_slider.setPageStep(10)
        self.priority_slider.setTickPosition(QSlider.TicksBelow)
        self.priority_slider.setTickInterval(10)
        self.priority_box = QSpinBox(parent=self)
        self.priority_box.setRange(0, 100)
        self._wheel_guard = _UnfocusedWheelPassThrough(self)
        _guard_wheel(self._wheel_guard, self.priority_slider, self.priority_box)
        self.priority_level_label = QLabel(parent=self)
        # Fixed width so the slider doesn't shift as the level text changes length.
        self.priority_level_label.setMinimumWidth(
            max(
                self.priority_level_label.fontMetrics().horizontalAdvance(
                    _priority_level_name(value)
                )
                for value in (0, 20, 40, 50, 61, 81)
            )
        )
        self.priority_slider.valueChanged.connect(self.priority_box.setValue)
        self.priority_box.valueChanged.connect(self.priority_slider.setValue)
        self.priority_box.valueChanged.connect(self._update_priority_level_label)
        self._update_priority_level_label(self.priority_box.value())
        priority_layout = QHBoxLayout()
        priority_layout.addWidget(self.priority_slider, stretch=1)
        priority_layout.addWidget(self.priority_box)
        priority_layout.addWidget(self.priority_level_label)
        self.layout.addRow(self.priority_box_label, priority_layout)
        # Rows added with add_rows_after_priority go here.
        self._next_row_after_priority = self.layout.rowCount()

        self.max_failed_tasks_count_box_label = QLabel(tr("Maximum failed tasks count"))
        self.max_failed_tasks_count_box_label.setToolTip(
            "Maximum number of tasks that can fail before the job will be marked as failed."
        )
        self.max_failed_tasks_count_box = QSpinBox(parent=self)
        self.max_failed_tasks_count_box.setRange(0, 2147483647)

        self.max_retries_per_task_box_label = QLabel(tr("Maximum retries per task"))
        self.max_retries_per_task_box_label.setToolTip(
            "Maximum number of times that a task will retry before it's marked as failed."
        )
        self.max_retries_per_task_box = QSpinBox(parent=self)
        self.max_retries_per_task_box.setRange(0, 2147483647)

        # Worker limit: a cap on how many workers run the job at once. Worded as a
        # limit so a bigger number doesn't read as "faster".
        self.max_worker_count_box_label = QLabel(tr("Worker limit"))
        self.max_worker_count_box_label.setToolTip(
            tr(
                "Caps how many workers can run this job at once. "
                "It doesn't add workers or make the job faster."
            )
        )
        self.max_worker_count_box = QSpinBox()
        self.max_worker_count_box.setRange(1, 2147483647)
        self.max_worker_count_box.setMinimumWidth(80)
        self.max_worker_count_box.setMaximumWidth(120)
        self.unlimited_max_worker_count = HoverRadioButton(tr("Use all available workers"))
        self.limited_max_worker_count = HoverRadioButton(tr("Limit workers to"))
        self.limited_max_worker_count.toggled.connect(
            self.limited_max_worker_count_radio_button_toggled
        )
        limited_row = QHBoxLayout()
        limited_row.addWidget(self.limited_max_worker_count)
        limited_row.addWidget(self.max_worker_count_box)
        limited_row.addStretch(1)
        self.max_worker_count_layout = QVBoxLayout()
        self.max_worker_count_layout.addWidget(self.unlimited_max_worker_count)
        self.max_worker_count_layout.addLayout(limited_row)

        self.initial_status_box_label = QLabel(tr("Initial state"))
        self.initial_status_box = QComboBox(parent=self)
        self.initial_status_box.addItems(["READY", "SUSPENDED"])

        # Settings most artists don't need to change are collapsed by default. The
        # section opens on its own when a value differs from the default, so a
        # non-default setting is never hidden from the user.
        self.additional_properties_section = ExpandableSection(
            tr("Additional job properties"), parent=self
        )
        additional_properties_content = QWidget()
        additional_properties_layout = QFormLayout(additional_properties_content)
        additional_properties_layout.setFieldGrowthPolicy(QFormLayout.AllNonFixedFieldsGrow)
        additional_properties_layout.addRow(self.initial_status_box_label, self.initial_status_box)
        additional_properties_layout.addRow(
            self.max_failed_tasks_count_box_label, self.max_failed_tasks_count_box
        )
        additional_properties_layout.addRow(
            self.max_retries_per_task_box_label, self.max_retries_per_task_box
        )
        additional_properties_layout.addRow(
            self.max_worker_count_box_label, self.max_worker_count_layout
        )
        self.additional_properties_section.set_content(additional_properties_content)
        self.layout.addRow(self.additional_properties_section)

    def add_rows_after_priority(self, rows: List[tuple[QWidget, QWidget]]) -> None:
        """Insert (label, field) rows directly below Priority, in order."""
        for label, field in rows:
            self.layout.insertRow(self._next_row_after_priority, label, field)
            self._next_row_after_priority += 1

    def _update_priority_level_label(self, value: int):
        self.priority_level_label.setText(_priority_level_name(value))

    def _expand_additional_properties_if_non_default(self):
        """Open the Additional job properties section if any setting in it isn't the default.

        A failed-task or retry value counts as default if it matches either the
        workstation's configured setting or the built-in default, since submitters
        often hard-code the built-in value.
        """
        if (
            self.initial_status_box.currentText() != "READY"
            or self.limited_max_worker_count.isChecked()
            or not _is_default_setting(
                self.max_failed_tasks_count_box.value(), "settings.max_failed_tasks_count"
            )
            or not _is_default_setting(
                self.max_retries_per_task_box.value(), "settings.max_retries_per_task"
            )
        ):
            self.additional_properties_section.set_expanded(True)

    def limited_max_worker_count_radio_button_toggled(self, state):
        """
        Enable the worker limit spin box when the "Limit workers to" radio button is selected.
        """
        self.max_worker_count_box.setEnabled(state)

    def _has_compatible_attr(self, obj, attr_name, expected_type):
        """
        Determine if attribute exists and if the type is correct.
        """
        # DCCs can have anything in the settings object since they define their own dataclass to pass in.
        # Changing what we look for below may cause breaking changes in usage of this library.
        return isinstance(getattr(obj, attr_name, None), expected_type)

    def refresh_ui(self, settings: Any):
        self.sub_name_edit.setText(settings.name)
        self.desc_edit.setText(settings.description)

        # Set all fields with type checking
        self.initial_status_box.setCurrentText(
            settings.initial_status
            if self._has_compatible_attr(settings, "initial_status", str)
            else "READY"
        )
        self.max_failed_tasks_count_box.setValue(
            settings.max_failed_tasks_count
            if self._has_compatible_attr(settings, "max_failed_tasks_count", int)
            else int(get_setting("settings.max_failed_tasks_count"))
        )
        self.max_retries_per_task_box.setValue(
            settings.max_retries_per_task
            if self._has_compatible_attr(settings, "max_retries_per_task", int)
            else int(get_setting("settings.max_retries_per_task"))
        )
        self.priority_box.setValue(
            settings.priority if self._has_compatible_attr(settings, "priority", int) else 50
        )

        has_limited_max_worker_count = (
            (settings.max_worker_count > 0)
            if self._has_compatible_attr(settings, "max_worker_count", int)
            else False
        )
        self.unlimited_max_worker_count.setChecked(not has_limited_max_worker_count)
        self.limited_max_worker_count.setChecked(has_limited_max_worker_count)
        self.max_worker_count_box.setEnabled(has_limited_max_worker_count)
        if has_limited_max_worker_count:
            self.max_worker_count_box.setValue(settings.max_worker_count)
        self._expand_additional_properties_if_non_default()

    def set_parameter_value(self, parameter: dict[str, Any]):
        """
        Given an OpenJD parameter definition with a "value" key,
        set the parameter value in the widget.

        If the parameter value cannot be set, raises a KeyError.
        """
        parameter_name = parameter["name"]
        if parameter_name == "deadline:targetTaskRunStatus":
            self.initial_status_box.setCurrentText(parameter["value"])
        elif parameter_name == "deadline:maxFailedTasksCount":
            self.max_failed_tasks_count_box.setValue(parameter["value"])
        elif parameter_name == "deadline:maxRetriesPerTask":
            self.max_retries_per_task_box.setValue(parameter["value"])
        elif parameter_name == "deadline:priority":
            self.priority_box.setValue(parameter["value"])
        elif parameter_name == "deadline:maxWorkerCount":
            if parameter["value"] == -1:
                self.unlimited_max_worker_count.setChecked(True)
                self.limited_max_worker_count.setChecked(False)
                self.max_worker_count_box.setEnabled(False)
            else:
                self.unlimited_max_worker_count.setChecked(False)
                self.limited_max_worker_count.setChecked(True)
                self.max_worker_count_box.setEnabled(True)
                self.max_worker_count_box.setValue(parameter["value"])
        else:
            raise KeyError(parameter_name)
        self._expand_additional_properties_if_non_default()

    def get_parameters(self):
        """
        Returns a list of OpenJD parameter definition dicts with
        a "value" key filled from the widget.
        """
        job_parameters = [
            {
                "name": "deadline:targetTaskRunStatus",
                "type": "STRING",
                "userInterface": {
                    "control": "DROPDOWN_LIST",
                    "label": "Initial state",
                },
                "allowedValues": ["READY", "SUSPENDED"],
                "value": self.initial_status_box.currentText(),
            },
            {
                "name": "deadline:maxFailedTasksCount",
                "description": "Maximum number of Tasks that can fail before the Job will be marked as failed.",
                "type": "INT",
                "userInterface": {
                    "control": "SPIN_BOX",
                    "label": "Maximum failed tasks count",
                },
                "minValue": 0,
                "value": self.max_failed_tasks_count_box.value(),
            },
            {
                "name": "deadline:maxRetriesPerTask",
                "description": "Maximum number of times that a task will retry before it's marked as failed.",
                "type": "INT",
                "userInterface": {
                    "control": "SPIN_BOX",
                    "label": "Maximum retries per task",
                },
                "minValue": 0,
                "value": self.max_retries_per_task_box.value(),
            },
            {
                "name": "deadline:priority",
                "type": "INT",
                "value": self.priority_box.value(),
            },
        ]
        if not self.unlimited_max_worker_count.isChecked():
            job_parameters.append(
                {
                    "name": "deadline:maxWorkerCount",
                    "type": "INT",
                    "value": self.max_worker_count_box.value(),
                }
            )
        return job_parameters

    def update_settings(self, settings):
        """
        Update a given instance of scene settings with updated values.
        """
        # TODO: Extract sticky settings from per-DCC implementation to centralized.
        settings.name = self.sub_name_edit.text()
        settings.description = self.desc_edit.text()

        # Set all fields with type checking
        if self._has_compatible_attr(settings, "initial_status", str):
            settings.initial_status = self.initial_status_box.currentText()

        if self._has_compatible_attr(settings, "max_failed_tasks_count", int):
            settings.max_failed_tasks_count = self.max_failed_tasks_count_box.value()

        if self._has_compatible_attr(settings, "max_retries_per_task", int):
            settings.max_retries_per_task = self.max_retries_per_task_box.value()

        if self._has_compatible_attr(settings, "priority", int):
            settings.priority = self.priority_box.value()

        # Handle `max_worker_count` based on UI selection:
        # Preserve unlimited worker setting by using -1 instead of overriding with spin box value
        if self._has_compatible_attr(settings, "max_worker_count", int):
            if self.unlimited_max_worker_count.isChecked():
                settings.max_worker_count = -1  # -1 denotes no max worker count limits.
            else:
                settings.max_worker_count = self.max_worker_count_box.value()


class DeadlineCloudSettingsWidget(QGroupBox):
    """
    UI component for the AWS Deadline Cloud settings shown on the Shared job
    settings tab.

    Hosts editable farm and queue selectors. Selecting a resource persists it
    to the config file immediately (there is no Apply button on this tab) and
    cascades: choosing a farm reloads the queue list. The storage profile is a
    workstation setting, chosen in the Settings dialog.

    Signals:
        selection_changed: Emitted after a farm or queue selection is persisted,
            so the parent dialog can reload queue parameters and refresh the
            Submit button state.
    """

    # Emitted after a farm/queue selection is persisted to config.
    selection_changed = Signal()

    def __init__(self, *, parent: Optional[QWidget] = None):
        super().__init__(tr("Job submission settings"), parent=parent)
        self.deadline_settings: Dict[str, Any] = {"counter": -1}
        self.layout = QFormLayout(self)
        self.layout.setFieldGrowthPolicy(QFormLayout.AllNonFixedFieldsGrow)
        # Keep the farm/queue selectors visually close together, and trim the
        # top/bottom padding inside the group box (~50% of the default 11px) so there
        # isn't excess space above and below the selectors.
        self.layout.setVerticalSpacing(4)
        margins = self.layout.contentsMargins()
        self.layout.setContentsMargins(margins.left(), 6, margins.right(), 6)

        # Track the AWS profile so refresh_setting_controls can detect a profile switch
        # and re-derive the farm/queue selection from the new profile (clearing a stale
        # selection, or selecting the new profile's default) instead of keeping the old.
        self._current_aws_profile = get_setting("defaults.aws_profile_name")

        self._controller = DeadlineUIController.getInstance()

        self._build_ui()

    def _set_enabled_with_label(self, prop_name: str, enabled: bool):
        """Sets the enabled status of a control and its label"""
        getattr(self, prop_name).setEnabled(enabled)
        getattr(self, prop_name + "_label").setEnabled(enabled)

    def _build_ui(self):
        """
        Build the UI for the Deadline settings
        """
        self.farm_box_label = QLabel(tr("Farm"))
        self.farm_box = DeadlineFarmListComboBoxController(parent=self)
        self.layout.addRow(self.farm_box_label, self.farm_box)

        self.queue_box_label = QLabel(tr("Queue"))
        self.queue_box = DeadlineQueueListComboBoxController(parent=self)
        self.layout.addRow(self.queue_box_label, self.queue_box)

        # Route genuine selections (user picks + lone-resource auto-select) to the
        # controller, which is the single owner of persistence and cascading. These
        # do NOT fire on programmatic display-sync (refresh_selected_id), so syncing
        # the combo to the stored value can't re-trigger a selection.
        self.farm_box.user_selected.connect(self._controller.select_farm)
        self.queue_box.user_selected.connect(self._controller.select_queue)

        # The controller emits selection_changed after it persists a farm/queue, so
        # the host dialog can reload queue parameters + refresh the Submit button.
        self._controller.selection_changed.connect(self.selection_changed, Qt.QueuedConnection)

    def refresh_setting_controls(self, deadline_authorized):
        """
        Refreshes the controls for UI items that depend on the AWS Deadline Cloud API
        for their values.

        Args:
            deadline_authorized (bool): Should be the result of a call to
                    api.check_deadline_available, for example from
                    an AWS Deadline Cloud Status Widget.
        """
        config = config_file.read_config()

        # Align the controller's cascade ids with what's persisted, so the queue
        # list fetch below uses the current farm (this refresh wasn't driven
        # through select_*).
        self._controller.sync_selection_state(config)

        # Detect an AWS profile switch. Farm/queue settings are profile-scoped,
        # so the combos must reflect the NEW profile. The combos apply the unified
        # selection rule on each list update (stored default, else lone resource, else
        # <none>); here we only need to drop the previous profile's stale list contents
        # so they don't linger when the new profile can't be listed (e.g. not logged
        # in yet).
        new_profile = get_setting("defaults.aws_profile_name", config=config)
        profile_changed = new_profile != self._current_aws_profile
        self._current_aws_profile = new_profile

        for box in (self.farm_box, self.queue_box):
            box.set_config(config)
            if profile_changed:
                box.clear_list()
            box.refresh_selected_id()
        if deadline_authorized:
            self.farm_box.refresh_list()
            self.queue_box.refresh_list()
