# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

import logging
from unittest.mock import MagicMock, patch

import pytest

try:
    from deadline.client.ui.widgets.shared_job_settings_tab import SharedJobSettingsWidget
    from deadline.client.ui.dataclasses import JobBundleSettings
except ImportError:
    # The tests in this file should be skipped if Qt UI related modules cannot be loaded
    pytest.importorskip("deadline.client.ui.widgets.shared_job_settings_tab", exc_type=ImportError)


@pytest.fixture(scope="function")
def shared_job_settings_tab(qtbot, temp_job_bundle_dir) -> SharedJobSettingsWidget:
    initial_settings = JobBundleSettings(input_job_bundle_dir=temp_job_bundle_dir, name="test-name")
    widget = SharedJobSettingsWidget(
        initial_settings=initial_settings,
        initial_shared_parameter_values=dict(),
    )
    qtbot.addWidget(widget)
    return widget


@pytest.mark.parametrize(
    "override, expected_value, expected_default, expect_precedence_log, reason",
    [
        (
            None,
            "deadline-cloud-v2 deadline-cloud conda-forge",
            "deadline-cloud-v2 deadline-cloud",
            False,
            "no override: the migration prepends v2 to both the value and the default",
        ),
        (
            "my-channel deadline-cloud",
            "my-channel deadline-cloud",
            "deadline-cloud",
            True,
            "explicit override wins; the migrated default is restored so no stale v2 leaks, and "
            "the defeated v2 preference is logged",
        ),
        (
            "deadline-cloud-v2 my-channel",
            "deadline-cloud-v2 my-channel",
            "deadline-cloud",
            False,
            "override already lists v2: it still wins and the default is restored, but there is no "
            "defeated-preference log since v2 is present",
        ),
    ],
)
def test_v2_channel_precedence(
    qtbot,
    temp_job_bundle_dir,
    caplog,
    override,
    expected_value,
    expected_default,
    expect_precedence_log,
    reason,
):
    """With use_deadline_cloud_v2_channel True, the migration prepends v2 to the queue's
    CondaChannels unless an explicit override (bundle, --parameter, or pre-GUI hook, all delivered
    via initial_shared_parameter_values) is present, in which case the override wins and the
    migrated default is restored."""
    initial_settings = JobBundleSettings(input_job_bundle_dir=temp_job_bundle_dir, name="test-name")
    widget = SharedJobSettingsWidget(
        initial_settings=initial_settings,
        initial_shared_parameter_values=(
            {"CondaChannels": override} if override is not None else {}
        ),
        use_deadline_cloud_v2_channel=True,
    )
    qtbot.addWidget(widget)

    queue_parameters = [
        {
            "name": "CondaChannels",
            "default": "deadline-cloud",
            "value": "deadline-cloud conda-forge",
        }
    ]
    with (
        patch.object(widget.queue_parameters_box, "rebuild_ui") as mock_rebuild,
        caplog.at_level(logging.DEBUG, logger="deadline.client.ui.widgets.shared_job_settings_tab"),
    ):
        widget._handle_queue_parameters_update(queue_parameters)

    rebuilt = mock_rebuild.call_args.kwargs["parameter_definitions"]
    conda_channels = next(p for p in rebuilt if p["name"] == "CondaChannels")
    assert conda_channels["value"] == expected_value, reason
    assert conda_channels["default"] == expected_default, reason
    assert ("takes precedence" in caplog.text) is expect_precedence_log, reason


def test_v2_channel_migration_not_applied_when_deactivated(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    """By default (flag off), the queue's CondaChannels is passed through unchanged."""
    queue_parameters = [{"name": "CondaChannels", "value": "deadline-cloud conda-forge"}]
    with patch.object(shared_job_settings_tab.queue_parameters_box, "rebuild_ui") as mock_rebuild:
        shared_job_settings_tab._handle_queue_parameters_update(queue_parameters)

    rebuilt = mock_rebuild.call_args.kwargs["parameter_definitions"]
    conda_channels = next(p for p in rebuilt if p["name"] == "CondaChannels")
    assert conda_channels["value"] == "deadline-cloud conda-forge"


def test_name_should_be_truncated_to_openjd_spec_128_chars(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    expected_max_job_name_length = 128
    invalid_str = "a" * (expected_max_job_name_length + 1)
    shared_job_settings_tab.shared_job_properties_box.sub_name_edit.setText(invalid_str)
    assert (
        shared_job_settings_tab.shared_job_properties_box.sub_name_edit.text()
        == invalid_str[:expected_max_job_name_length]
    )


def test_description_should_be_truncated_to_openjd_spec_2048_chars(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    expected_max_job_description_length = 2048
    invalid_str = "a" * (expected_max_job_description_length + 1)
    shared_job_settings_tab.shared_job_properties_box.desc_edit.setText(invalid_str)
    assert (
        shared_job_settings_tab.shared_job_properties_box.desc_edit.text()
        == invalid_str[:expected_max_job_description_length]
    )


def test_priority_should_be_integer_within_range(shared_job_settings_tab: SharedJobSettingsWidget):
    shared_job_settings_tab.shared_job_properties_box.priority_box.setValue(-1)
    assert shared_job_settings_tab.shared_job_properties_box.priority_box.value() == 0

    shared_job_settings_tab.shared_job_properties_box.priority_box.setValue(101)
    assert shared_job_settings_tab.shared_job_properties_box.priority_box.value() == 100


def test_initial_state_should_be_allowed_enums(shared_job_settings_tab: SharedJobSettingsWidget):
    shared_job_settings_tab.shared_job_properties_box.initial_status_box.setCurrentText("Invalid")
    assert (
        shared_job_settings_tab.shared_job_properties_box.initial_status_box.currentText()
        == "READY"
    )


def test_max_failed_tasks_count_should_be_integer_within_range(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    shared_job_settings_tab.shared_job_properties_box.max_failed_tasks_count_box.setValue(-1)
    assert shared_job_settings_tab.shared_job_properties_box.max_failed_tasks_count_box.value() == 0


def test_max_retries_per_task_should_be_integer_within_range(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    shared_job_settings_tab.shared_job_properties_box.max_retries_per_task_box.setValue(-1)
    assert shared_job_settings_tab.shared_job_properties_box.max_retries_per_task_box.value() == 0


def test_max_worker_count_should_be_integer_within_range(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    shared_job_settings_tab.shared_job_properties_box.max_worker_count_box.setValue(-1)
    assert shared_job_settings_tab.shared_job_properties_box.max_worker_count_box.value() == 1


def test_valid_parameters_payload_reflects_queue_parameter_validity(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    """The forwarded valid_parameters payload is True only when the queue loaded and every
    queue parameter holds a valid value, so consumers can trust the bool rather than re-query."""
    validity = MagicMock()
    shared_job_settings_tab.valid_parameters.connect(validity)

    shared_job_settings_tab._handle_queue_parameters_update(
        [{"name": "Frames", "type": "RANGE_EXPR", "default": "1-10"}]
    )
    assert shared_job_settings_tab.is_queue_valid()
    assert validity.call_args.args[0] is True

    frames = shared_job_settings_tab.queue_parameters_box.controls["Frames"]
    frames.edit_control.setText("1-10,")
    assert shared_job_settings_tab.invalid_parameter_names() == ["Frames"]
    assert validity.call_args.args[0] is False

    frames.edit_control.setText("1-10,15")
    assert shared_job_settings_tab.invalid_parameter_names() == []
    assert validity.call_args.args[0] is True

    # A parameter change while the queue failed to load never reports valid.
    shared_job_settings_tab._handle_operation_failed("get_queue_parameters", RuntimeError("boom"))
    shared_job_settings_tab.queue_parameters_box.rebuild_ui(
        parameter_definitions=[{"name": "Frames", "type": "RANGE_EXPR", "default": "1-10"}]
    )
    assert not shared_job_settings_tab.invalid_parameter_names()
    assert validity.call_args.args[0] is False


_CONDA_PACKAGES = {
    "name": "CondaPackages",
    "type": "STRING",
    "default": "",
    "userInterface": {"control": "LINE_EDIT", "groupLabel": "Queue Environment: Conda"},
}


def test_queue_parameters_box_hidden_without_parameters(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    """A queue with no environment parameters leaves no empty gap on the page."""
    shared_job_settings_tab._handle_queue_parameters_update([])

    assert shared_job_settings_tab.queue_parameters_box.isHidden()
    assert shared_job_settings_tab._queue_parameters_spacer.sizeHint().height() == 0


def test_queue_parameters_box_shown_with_parameters(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    shared_job_settings_tab._handle_queue_parameters_update([])
    shared_job_settings_tab._handle_queue_parameters_update([dict(_CONDA_PACKAGES)])

    assert not shared_job_settings_tab.queue_parameters_box.isHidden()
    assert shared_job_settings_tab._queue_parameters_spacer.sizeHint().height() > 0
    assert "CondaPackages" in shared_job_settings_tab.queue_parameters_box.controls


def test_queue_parameters_box_shown_while_loading(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    shared_job_settings_tab._handle_queue_parameters_update([])
    shared_job_settings_tab._handle_queue_parameters_loading(True)

    assert not shared_job_settings_tab.queue_parameters_box.isHidden()


def test_queue_environment_error_is_a_warning(shared_job_settings_tab: SharedJobSettingsWidget):
    """A failed load says what failed, as a warning rather than a loading hint."""
    from qtpy.QtWidgets import QLabel

    from deadline.client.ui._utils import tr

    shared_job_settings_tab._handle_operation_failed("get_queue_parameters", RuntimeError("boom"))
    box = shared_job_settings_tab.queue_parameters_box
    # Through tr(): other tests can leave a translation installed.
    expected = tr("Couldn't load queue environments: {error}").format(error="boom")
    assert box.async_loading_state == expected
    # The previous loading label is still a child until its deleteLater() runs.
    (label,) = [w for w in box.findChildren(QLabel) if w.text() == box.async_loading_state]
    assert "border" in label.styleSheet()
    assert not box.isHidden()


def test_additional_properties_sit_below_job_properties(
    shared_job_settings_tab: SharedJobSettingsWidget,
):
    props = shared_job_settings_tab.shared_job_properties_box
    section = props.additional_properties_section
    row, _role = props.layout.getWidgetPosition(section)  # type: ignore[attr-defined]
    assert row == -1
    layout = shared_job_settings_tab.layout()
    assert layout is not None
    assert layout.indexOf(section) > layout.indexOf(props)
