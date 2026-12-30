# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""GUI tests for SharedJobPropertiesWidget using pytest-qt."""

from dataclasses import dataclass
from unittest.mock import patch

import pytest

from qtpy.QtCore import QPoint, QPointF, Qt  # type: ignore[attr-defined]
from qtpy.QtGui import QWheelEvent  # type: ignore[attr-defined]
from qtpy.QtWidgets import QApplication, QLabel, QLineEdit

from deadline.client.ui.widgets.shared_job_settings_tab import (
    SharedJobPropertiesWidget,
)


@dataclass
class MockSettings:
    submitter_name: str = "Test"
    name: str = "Test Job"
    description: str = "A test"
    initial_status: str = "READY"
    max_failed_tasks_count: int = 20
    max_retries_per_task: int = 5
    priority: int = 50
    max_worker_count: int = -1


@dataclass
class MinimalSettings:
    """Settings missing optional attributes to test fallback behavior."""

    name: str = "Minimal Job"
    description: str = "Minimal"


@pytest.fixture(autouse=True)
def mock_config():
    with patch("deadline.client.ui.widgets.shared_job_settings_tab.get_setting") as mock:
        mock.side_effect = lambda name: {
            "settings.max_failed_tasks_count": "20",
            "settings.max_retries_per_task": "5",
        }.get(name, "")
        yield mock


@pytest.fixture
def default_settings():
    return MockSettings()


@pytest.fixture
def widget(qtbot, default_settings):
    w = SharedJobPropertiesWidget(initial_settings=default_settings)
    qtbot.addWidget(w)
    return w


class TestWidgetCreation:
    def test_creates_with_default_settings(self, qtbot, default_settings):
        """Widget creates successfully and populates from initial settings."""
        w = SharedJobPropertiesWidget(initial_settings=default_settings)
        qtbot.addWidget(w)

        assert w.sub_name_edit.text() == "Test Job"
        assert w.desc_edit.text() == "A test"
        assert w.priority_box.value() == 50
        assert w.initial_status_box.currentText() == "READY"
        assert w.max_failed_tasks_count_box.value() == 20
        assert w.max_retries_per_task_box.value() == 5

    def test_name_max_length(self, widget):
        """Name field enforces 128 character max length."""
        assert widget.sub_name_edit.maxLength() == 128

    def test_description_max_length(self, widget):
        """Description field enforces 2048 character max length."""
        assert widget.desc_edit.maxLength() == 2048

    def test_priority_range(self, widget):
        """Priority spinbox has range 0-100."""
        assert widget.priority_box.minimum() == 0
        assert widget.priority_box.maximum() == 100

    def test_max_failed_tasks_range(self, widget):
        """Max failed tasks spinbox has range 0-2147483647."""
        assert widget.max_failed_tasks_count_box.minimum() == 0
        assert widget.max_failed_tasks_count_box.maximum() == 2147483647

    def test_max_retries_range(self, widget):
        """Max retries spinbox has range 0-2147483647."""
        assert widget.max_retries_per_task_box.minimum() == 0
        assert widget.max_retries_per_task_box.maximum() == 2147483647

    def test_max_worker_count_spinbox_range(self, widget):
        """Max worker count spinbox has range 1-2147483647."""
        assert widget.max_worker_count_box.minimum() == 1
        assert widget.max_worker_count_box.maximum() == 2147483647

    def test_initial_status_options(self, widget):
        """Initial status combo has READY and SUSPENDED."""
        items = [
            widget.initial_status_box.itemText(i) for i in range(widget.initial_status_box.count())
        ]
        assert items == ["READY", "SUSPENDED"]


class TestRefreshUI:
    def test_populates_all_fields(self, widget):
        """refresh_ui populates every field from a complete settings object."""
        settings = MockSettings(
            name="New Job",
            description="New description",
            initial_status="SUSPENDED",
            max_failed_tasks_count=10,
            max_retries_per_task=3,
            priority=75,
            max_worker_count=8,
        )
        widget.refresh_ui(settings)

        assert widget.sub_name_edit.text() == "New Job"
        assert widget.desc_edit.text() == "New description"
        assert widget.initial_status_box.currentText() == "SUSPENDED"
        assert widget.max_failed_tasks_count_box.value() == 10
        assert widget.max_retries_per_task_box.value() == 3
        assert widget.priority_box.value() == 75
        assert widget.limited_max_worker_count.isChecked()
        assert widget.max_worker_count_box.value() == 8
        assert widget.max_worker_count_box.isEnabled()

    def test_unlimited_max_worker_count(self, widget):
        """refresh_ui with max_worker_count=-1 selects unlimited radio."""
        settings = MockSettings(max_worker_count=-1)
        widget.refresh_ui(settings)

        assert widget.unlimited_max_worker_count.isChecked()
        assert not widget.limited_max_worker_count.isChecked()
        assert not widget.max_worker_count_box.isEnabled()

    def test_handles_missing_attributes(self, qtbot):
        """refresh_ui falls back to defaults when settings lack attributes."""
        settings = MinimalSettings()
        w = SharedJobPropertiesWidget(initial_settings=settings)
        qtbot.addWidget(w)

        assert w.sub_name_edit.text() == "Minimal Job"
        assert w.desc_edit.text() == "Minimal"
        # Falls back to defaults
        assert w.initial_status_box.currentText() == "READY"
        assert w.max_failed_tasks_count_box.value() == 20  # from mock get_setting
        assert w.max_retries_per_task_box.value() == 5  # from mock get_setting
        assert w.priority_box.value() == 50  # hardcoded default
        assert w.unlimited_max_worker_count.isChecked()

    def test_refresh_updates_existing_widget(self, widget):
        """refresh_ui updates an already-populated widget to new values."""
        new_settings = MockSettings(
            name="Updated",
            description="Updated desc",
            priority=99,
            initial_status="SUSPENDED",
            max_failed_tasks_count=100,
            max_retries_per_task=10,
            max_worker_count=4,
        )
        widget.refresh_ui(new_settings)

        assert widget.sub_name_edit.text() == "Updated"
        assert widget.desc_edit.text() == "Updated desc"
        assert widget.priority_box.value() == 99
        assert widget.initial_status_box.currentText() == "SUSPENDED"
        assert widget.max_failed_tasks_count_box.value() == 100
        assert widget.max_retries_per_task_box.value() == 10
        assert widget.limited_max_worker_count.isChecked()
        assert widget.max_worker_count_box.value() == 4


class TestGetParameters:
    def test_returns_correct_parameter_list(self, widget):
        """get_parameters returns parameter dicts with correct names and values."""
        params = widget.get_parameters()

        param_names = [p["name"] for p in params]
        assert "deadline:targetTaskRunStatus" in param_names
        assert "deadline:maxFailedTasksCount" in param_names
        assert "deadline:maxRetriesPerTask" in param_names
        assert "deadline:priority" in param_names

    def test_parameter_values_match_widget(self, widget):
        """get_parameters values match current widget state."""
        params = widget.get_parameters()
        param_map = {p["name"]: p["value"] for p in params}

        assert param_map["deadline:targetTaskRunStatus"] == "READY"
        assert param_map["deadline:maxFailedTasksCount"] == 20
        assert param_map["deadline:maxRetriesPerTask"] == 5
        assert param_map["deadline:priority"] == 50

    def test_parameter_types(self, widget):
        """get_parameters includes correct type fields."""
        params = widget.get_parameters()
        param_map = {p["name"]: p for p in params}

        assert param_map["deadline:targetTaskRunStatus"]["type"] == "STRING"
        assert param_map["deadline:maxFailedTasksCount"]["type"] == "INT"
        assert param_map["deadline:maxRetriesPerTask"]["type"] == "INT"
        assert param_map["deadline:priority"]["type"] == "INT"

    def test_unlimited_excludes_max_worker_count(self, widget):
        """When unlimited is selected, maxWorkerCount is NOT in parameters."""
        # Default settings have max_worker_count=-1, so unlimited is selected
        params = widget.get_parameters()
        param_names = [p["name"] for p in params]
        assert "deadline:maxWorkerCount" not in param_names

    def test_limited_includes_max_worker_count(self, widget):
        """When limited is selected, maxWorkerCount IS in parameters."""
        settings = MockSettings(max_worker_count=10)
        widget.refresh_ui(settings)

        params = widget.get_parameters()
        param_map = {p["name"]: p["value"] for p in params}
        assert "deadline:maxWorkerCount" in param_map
        assert param_map["deadline:maxWorkerCount"] == 10


class TestSetParameterValue:
    def test_set_target_task_run_status(self, widget):
        """set_parameter_value sets initial status via deadline:targetTaskRunStatus."""
        widget.set_parameter_value({"name": "deadline:targetTaskRunStatus", "value": "SUSPENDED"})
        assert widget.initial_status_box.currentText() == "SUSPENDED"

    def test_set_max_failed_tasks_count(self, widget):
        """set_parameter_value sets max failed tasks via deadline:maxFailedTasksCount."""
        widget.set_parameter_value({"name": "deadline:maxFailedTasksCount", "value": 42})
        assert widget.max_failed_tasks_count_box.value() == 42

    def test_set_max_retries_per_task(self, widget):
        """set_parameter_value sets max retries via deadline:maxRetriesPerTask."""
        widget.set_parameter_value({"name": "deadline:maxRetriesPerTask", "value": 7})
        assert widget.max_retries_per_task_box.value() == 7

    def test_set_priority(self, widget):
        """set_parameter_value sets priority via deadline:priority."""
        widget.set_parameter_value({"name": "deadline:priority", "value": 80})
        assert widget.priority_box.value() == 80

    def test_set_max_worker_count_unlimited(self, widget):
        """set_parameter_value with -1 selects unlimited worker count."""
        # First set to limited
        widget.set_parameter_value({"name": "deadline:maxWorkerCount", "value": 5})
        assert widget.limited_max_worker_count.isChecked()

        # Now set to unlimited
        widget.set_parameter_value({"name": "deadline:maxWorkerCount", "value": -1})
        assert widget.unlimited_max_worker_count.isChecked()
        assert not widget.limited_max_worker_count.isChecked()
        assert not widget.max_worker_count_box.isEnabled()

    def test_set_max_worker_count_positive(self, widget):
        """set_parameter_value with positive value selects limited and sets spinbox."""
        widget.set_parameter_value({"name": "deadline:maxWorkerCount", "value": 12})
        assert widget.limited_max_worker_count.isChecked()
        assert not widget.unlimited_max_worker_count.isChecked()
        assert widget.max_worker_count_box.isEnabled()
        assert widget.max_worker_count_box.value() == 12

    def test_unknown_parameter_raises_key_error(self, widget):
        """set_parameter_value raises KeyError for an unknown parameter name."""
        with pytest.raises(KeyError):
            widget.set_parameter_value({"name": "deadline:unknownParam", "value": "x"})


class TestUpdateSettings:
    def test_writes_values_back(self, widget):
        """update_settings writes all widget values into the settings object."""
        widget.sub_name_edit.setText("Written Name")
        widget.desc_edit.setText("Written Desc")
        widget.initial_status_box.setCurrentText("SUSPENDED")
        widget.max_failed_tasks_count_box.setValue(15)
        widget.max_retries_per_task_box.setValue(8)
        widget.priority_box.setValue(90)
        widget.limited_max_worker_count.setChecked(True)
        widget.max_worker_count_box.setValue(6)

        settings = MockSettings()
        widget.update_settings(settings)

        assert settings.name == "Written Name"
        assert settings.description == "Written Desc"
        assert settings.initial_status == "SUSPENDED"
        assert settings.max_failed_tasks_count == 15
        assert settings.max_retries_per_task == 8
        assert settings.priority == 90
        assert settings.max_worker_count == 6

    def test_unlimited_worker_count_writes_negative_one(self, widget):
        """update_settings writes -1 for max_worker_count when unlimited is selected."""
        widget.unlimited_max_worker_count.setChecked(True)

        settings = MockSettings(max_worker_count=10)
        widget.update_settings(settings)

        assert settings.max_worker_count == -1

    def test_skips_missing_attributes(self, widget):
        """update_settings does not crash on settings missing optional attributes."""
        widget.sub_name_edit.setText("Updated Name")
        widget.desc_edit.setText("Updated Desc")

        settings = MinimalSettings()
        widget.update_settings(settings)

        # name and description are always written
        assert settings.name == "Updated Name"
        assert settings.description == "Updated Desc"
        # MinimalSettings lacks optional attrs; verify no exception and no new attrs
        assert not hasattr(settings, "initial_status")
        assert not hasattr(settings, "max_failed_tasks_count")


class TestRadioButtonToggle:
    def test_limited_enables_spinbox(self, widget):
        """Selecting "Limit workers to" enables the worker limit spinbox."""
        widget.limited_max_worker_count.setChecked(True)
        assert widget.max_worker_count_box.isEnabled()

    def test_unlimited_disables_spinbox(self, widget):
        """Selecting "Use all available workers" disables the worker limit spinbox."""
        # First select limited to enable the spinbox
        widget.limited_max_worker_count.setChecked(True)
        assert widget.max_worker_count_box.isEnabled()

        # Then switch to unlimited
        widget.unlimited_max_worker_count.setChecked(True)
        assert not widget.max_worker_count_box.isEnabled()

    def test_toggle_back_and_forth(self, widget):
        """Toggling between limited and unlimited enables/disables the spinbox."""
        widget.limited_max_worker_count.setChecked(True)
        assert widget.max_worker_count_box.isEnabled()

        widget.unlimited_max_worker_count.setChecked(True)
        assert not widget.max_worker_count_box.isEnabled()

        widget.limited_max_worker_count.setChecked(True)
        assert widget.max_worker_count_box.isEnabled()


class TestPrioritySlider:
    def test_slider_and_spinbox_stay_in_sync(self, widget):
        """Moving the slider updates the spin box, and typing a value moves the slider."""
        widget.priority_slider.setValue(70)
        assert widget.priority_box.value() == 70

        widget.priority_box.setValue(15)
        assert widget.priority_slider.value() == 15

    def test_slider_range_matches_spinbox(self, widget):
        assert widget.priority_slider.minimum() == 0
        assert widget.priority_slider.maximum() == 100

    def test_low_and_high_captions_mark_the_ends(self, widget):
        """Low and High label the slider's ends, in place of a readout of the value."""
        assert widget.priority_low_label.text() == "Low"
        assert widget.priority_high_label.text() == "High"
        widget.show()
        low = widget.priority_low_label.geometry()
        high = widget.priority_high_label.geometry()
        slider = widget.priority_slider.geometry()
        assert low.left() <= slider.left() + 1
        assert high.right() >= slider.right() - 1
        assert low.bottom() <= slider.top()

    def test_captions_are_smaller_than_labels(self, widget):
        caption_size = widget.priority_low_label.font().pointSizeF()
        assert caption_size < widget.priority_box_label.font().pointSizeF()

    def _wheel_up(self, widget):
        center = QPointF(widget.rect().center())
        global_pos = QPointF(widget.mapToGlobal(widget.rect().center()))
        event = QWheelEvent(
            center,
            global_pos,
            QPoint(0, 0),
            QPoint(0, 120),
            Qt.MouseButton.NoButton,
            Qt.KeyboardModifier.NoModifier,
            Qt.ScrollPhase.NoScrollPhase,
            False,
        )
        QApplication.sendEvent(widget, event)
        return event

    @pytest.mark.parametrize("control", ["priority_slider", "priority_box"])
    def test_wheel_ignored_without_focus(self, widget, control):
        """Scrolling over an unfocused priority control doesn't change priority."""
        target = getattr(widget, control)
        target.clearFocus()
        self._wheel_up(target)
        assert widget.priority_box.value() == 50

    def test_unfocused_wheel_scrolls_the_page(self, qtbot, widget):
        """Scrolling over an unfocused priority control scrolls the page instead."""
        from qtpy.QtWidgets import QScrollArea

        page = QScrollArea()
        qtbot.addWidget(page)
        page.setWidget(widget)
        page.resize(widget.sizeHint().width(), 60)
        page.show()
        bar = page.verticalScrollBar()
        bar.setValue(bar.maximum())
        assert bar.value() > 0
        widget.priority_slider.clearFocus()
        try:
            event = self._wheel_up(widget.priority_slider)
            assert event.isAccepted()
            assert bar.value() < bar.maximum()
            assert widget.priority_box.value() == 50
        finally:
            # The fixture owns the widget; don't let the scroll area delete it.
            page.takeWidget()

    def test_unfocused_wheel_outside_a_scroll_area_is_left_to_the_parent(self, widget):
        widget.priority_slider.clearFocus()
        event = self._wheel_up(widget.priority_slider)
        assert not event.isAccepted()
        assert widget.priority_box.value() == 50

    def test_wheel_changes_value_with_focus(self, qtbot, widget):
        widget.show()
        widget.activateWindow()
        widget.priority_slider.setFocus()
        qtbot.waitUntil(widget.priority_slider.hasFocus)
        self._wheel_up(widget.priority_slider)
        assert widget.priority_box.value() != 50


class TestAdditionalJobProperties:
    def test_collapsed_by_default(self, widget):
        assert not widget.additional_properties_section.is_expanded()

    def test_holds_advanced_rows(self, widget):
        """Failed tasks, retries, and worker limit live in the section."""
        content = widget.additional_properties_section._content
        assert content is not None
        for control in (
            widget.max_failed_tasks_count_box,
            widget.max_retries_per_task_box,
            widget.max_worker_count_box,
            widget.unlimited_max_worker_count,
        ):
            assert content.isAncestorOf(control)

    def test_initial_state_is_in_job_properties(self, widget):
        """Initial state stays visible: it decides whether the job starts at all."""
        content = widget.additional_properties_section._content
        assert not content.isAncestorOf(widget.initial_status_box)
        row, _role = widget.layout.getWidgetPosition(widget.initial_status_box)
        priority_row, _role = widget.layout.getWidgetPosition(widget.priority_box_label)
        assert row == priority_row + 1

    def test_suspended_initial_state_keeps_it_collapsed(self, qtbot):
        w = SharedJobPropertiesWidget(initial_settings=MockSettings(initial_status="SUSPENDED"))
        qtbot.addWidget(w)
        assert not w.additional_properties_section.is_expanded()

    @pytest.mark.parametrize(
        "overrides",
        [
            {"max_worker_count": 4},
            {"max_failed_tasks_count": 3},
            {"max_retries_per_task": 9},
        ],
    )
    def test_refresh_ui_expands_for_non_default(self, qtbot, overrides):
        w = SharedJobPropertiesWidget(initial_settings=MockSettings(**overrides))
        qtbot.addWidget(w)
        assert w.additional_properties_section.is_expanded()

    @pytest.mark.parametrize(
        "parameter",
        [
            {"name": "deadline:maxWorkerCount", "value": 2},
            {"name": "deadline:maxFailedTasksCount", "value": 1},
            {"name": "deadline:maxRetriesPerTask", "value": 0},
        ],
    )
    def test_set_parameter_value_expands_for_non_default(self, widget, parameter):
        widget.set_parameter_value(parameter)
        assert widget.additional_properties_section.is_expanded()

    def test_default_values_keep_it_collapsed(self, widget):
        widget.set_parameter_value({"name": "deadline:priority", "value": 90})
        widget.set_parameter_value({"name": "deadline:targetTaskRunStatus", "value": "READY"})
        assert not widget.additional_properties_section.is_expanded()


class TestWorkerLimitWording:
    def test_labels(self, widget):
        assert widget.max_worker_count_box_label.text() == "Worker limit"
        assert widget.unlimited_max_worker_count.text() == "Use all available workers"
        assert widget.limited_max_worker_count.text() == "Limit workers to"
        assert "doesn't add workers" in widget.max_worker_count_box_label.toolTip()

    def test_spinbox_disabled_when_unlimited(self, widget):
        assert widget.unlimited_max_worker_count.isChecked()
        assert not widget.max_worker_count_box.isEnabled()
        assert not widget.max_worker_count_box.isHidden()

    def test_radio_indicators_line_up_with_the_fields(self, widget):
        from qtpy.QtWidgets import QStyle, QStyleOptionButton

        widget.additional_properties_section.set_expanded(True)
        widget.show()
        field_left = widget.max_retries_per_task_box.mapTo(widget, QPoint(0, 0)).x()
        for radio in (widget.unlimited_max_worker_count, widget.limited_max_worker_count):
            option = QStyleOptionButton()
            radio.initStyleOption(option)
            indicator = radio.style().subElementRect(
                QStyle.SubElement.SE_RadioButtonIndicator, option, radio
            )
            assert radio.mapTo(widget, indicator.topLeft()).x() == field_left


class TestAddRows:
    def test_rows_append_below_initial_state_in_order(self, widget):
        first, second = QLabel("First"), QLabel("Second")
        widget.add_rows([(first, QLineEdit()), (second, QLineEdit())])

        def row_of(label):
            row, _role = widget.layout.getWidgetPosition(label)
            return row

        initial_state_row = row_of(widget.initial_status_box_label)
        assert row_of(first) == initial_state_row + 1
        assert row_of(second) == initial_state_row + 2


class TestAdditionalPropertiesDefaults:
    def test_builtin_default_counts_as_default(self, qtbot, mock_config):
        """A studio config of 10 failed tasks doesn't flag a submitter's hard-coded 20."""
        mock_config.side_effect = lambda name: {
            "settings.max_failed_tasks_count": "10",
            "settings.max_retries_per_task": "2",
        }.get(name, "")
        w = SharedJobPropertiesWidget(
            initial_settings=MockSettings(max_failed_tasks_count=20, max_retries_per_task=5)
        )
        qtbot.addWidget(w)
        assert not w.additional_properties_section.is_expanded()

    def test_configured_default_counts_as_default(self, qtbot, mock_config):
        mock_config.side_effect = lambda name: {
            "settings.max_failed_tasks_count": "10",
            "settings.max_retries_per_task": "2",
        }.get(name, "")
        w = SharedJobPropertiesWidget(
            initial_settings=MockSettings(max_failed_tasks_count=10, max_retries_per_task=2)
        )
        qtbot.addWidget(w)
        assert not w.additional_properties_section.is_expanded()


class TestStandaloneJobProperties:
    def test_additional_properties_are_laid_out_on_their_own(self, widget):
        """Used without SharedJobSettingsWidget, the section is the box's last row."""
        row, _role = widget.layout.getWidgetPosition(widget.additional_properties_section)
        assert row == widget.layout.rowCount() - 1
