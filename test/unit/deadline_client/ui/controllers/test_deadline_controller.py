# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
Tests for DeadlineUIController class.
"""

import pytest
from unittest.mock import patch
from configparser import ConfigParser

from deadline.client.config import config_file

try:
    from deadline.client.ui.controllers._deadline_controller import DeadlineUIController
    from deadline.client.ui.controllers._thread_pool import DeadlineThreadPool
    from qtpy.QtCore import Qt  # type: ignore[attr-defined]

    # Handle Qt5 vs Qt6 API differences for connection types
    try:
        _QueuedConnection = Qt.ConnectionType.QueuedConnection  # type: ignore[attr-defined]
    except AttributeError:
        _QueuedConnection = Qt.QueuedConnection  # type: ignore[attr-defined]
except ImportError:
    pytest.importorskip("deadline.client.ui.controllers._deadline_controller", exc_type=ImportError)


class TestDeadlineUIController:
    """Tests for DeadlineUIController class."""

    def setup_method(self):
        """Reset singleton and thread pool before each test."""
        DeadlineUIController.resetInstance()
        DeadlineThreadPool.reset()

    def teardown_method(self):
        """Clean up after each test."""
        DeadlineUIController.resetInstance()
        DeadlineThreadPool.shutdown(wait_for_done=True, timeout_ms=2000)
        DeadlineThreadPool.reset()

    def test_get_instance_returns_controller(self, qtbot):
        """Test that getInstance returns a DeadlineUIController."""
        controller = DeadlineUIController.getInstance()

        assert isinstance(controller, DeadlineUIController)

    def test_get_instance_is_singleton(self, qtbot):
        """Test that getInstance returns the same instance."""
        controller1 = DeadlineUIController.getInstance()
        controller2 = DeadlineUIController.getInstance()

        assert controller1 is controller2

    def test_reset_instance_clears_singleton(self, qtbot):
        """Test that resetInstance clears the singleton."""
        controller1 = DeadlineUIController.getInstance()
        DeadlineUIController.resetInstance()
        controller2 = DeadlineUIController.getInstance()

        assert controller1 is not controller2

    def test_set_config_stores_config(self, qtbot):
        """Test that set_config stores the configuration."""
        controller = DeadlineUIController.getInstance()

        config = ConfigParser()
        config["defaults"] = {"aws_profile_name": "test-profile"}

        controller.set_config(config)

        assert controller.config is not None
        assert controller.config["defaults"]["aws_profile_name"] == "test-profile"

    def test_set_config_none_clears_config(self, qtbot):
        """Test that set_config(None) clears the configuration."""
        controller = DeadlineUIController.getInstance()

        config = ConfigParser()
        controller.set_config(config)
        controller.set_config(None)

        assert controller.config is None

    def test_current_farm_id_initially_empty(self, qtbot):
        """Test that current_farm_id is initially empty."""
        controller = DeadlineUIController.getInstance()

        assert controller.current_farm_id == ""

    def test_current_queue_id_initially_empty(self, qtbot):
        """Test that current_queue_id is initially empty."""
        controller = DeadlineUIController.getInstance()

        assert controller.current_queue_id == ""

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_emits_loading_signal(self, mock_iter, qtbot):
        """Test that refresh_farms emits farms_loading signal."""
        controller = DeadlineUIController.getInstance()

        mock_iter.side_effect = lambda config=None: iter([])

        loading_states = []
        controller.farms_loading.connect(lambda x: loading_states.append(x), _QueuedConnection)

        controller.refresh_farms()

        # Wait for signals
        qtbot.waitUntil(lambda: len(loading_states) >= 2, timeout=2000)

        assert loading_states[0] is True  # Loading started
        assert loading_states[-1] is False  # Loading finished

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_appends_farms_per_region(self, mock_iter, qtbot):
        """refresh_farms streams farms via farms_appended, one emit per region."""
        controller = DeadlineUIController.getInstance()

        # Two regions complete (in this order). Each farm option is a
        # (label, farm_id, region) tuple with the label region-first.
        def fake_iter(config=None):
            yield (
                "us-west-2",
                [{"displayName": "Farm A", "farmId": "farm-a", "region": "us-west-2"}],
                None,
            )
            yield (
                "eu-west-1",
                [{"displayName": "Farm B", "farmId": "farm-b", "region": "eu-west-1"}],
                None,
            )

        mock_iter.side_effect = lambda config=None: fake_iter()

        cleared = []
        appended = []
        controller.farms_updated.connect(lambda x: cleared.append(x), _QueuedConnection)
        controller.farms_appended.connect(lambda x: appended.append(x), _QueuedConnection)

        controller.refresh_farms()

        # One clear (farms_updated([])) up front, then one append per region.
        qtbot.waitUntil(lambda: len(appended) >= 2, timeout=2000)

        assert cleared[0] == []
        # Each region produced its own append batch (incremental).
        assert len(appended) == 2
        all_options = [tuple(opt) for batch in appended for opt in batch]
        labels = {opt[0] for opt in all_options}
        assert labels == {"(us-west-2) Farm A", "(eu-west-1) Farm B"}
        # The selected farm's region can be resolved from the controller map.
        assert controller.region_for_farm("farm-a") == "us-west-2"
        assert controller.region_for_farm("farm-b") == "eu-west-1"

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_label_region_first(self, mock_iter, qtbot):
        """Farm labels are formatted region-first: '(region) displayName'."""
        controller = DeadlineUIController.getInstance()

        def fake_iter(config=None):
            yield (
                "ap-southeast-2",
                [{"displayName": "My Farm", "farmId": "farm-x", "region": "ap-southeast-2"}],
                None,
            )

        mock_iter.side_effect = lambda config=None: fake_iter()

        appended = []
        controller.farms_appended.connect(lambda x: appended.append(x), _QueuedConnection)

        controller.refresh_farms()
        qtbot.waitUntil(lambda: len(appended) >= 1, timeout=2000)

        assert tuple(appended[0][0]) == ("(ap-southeast-2) My Farm", "farm-x", "ap-southeast-2")

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_label_falls_back_to_farm_id(self, mock_iter, qtbot):
        """Farms discovered via a queue/fleet membership have no displayName; show the ID."""
        controller = DeadlineUIController.getInstance()
        mock_iter.side_effect = lambda config=None: iter(
            [("us-west-2", [{"farmId": "farm-x", "region": "us-west-2"}], None)]
        )

        appended = []
        controller.farms_appended.connect(lambda x: appended.append(x), _QueuedConnection)

        controller.refresh_farms()
        qtbot.waitUntil(lambda: len(appended) >= 1, timeout=2000)

        assert tuple(appended[0][0]) == ("(us-west-2) farm-x", "farm-x", "us-west-2")

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_failing_region_is_non_blocking(self, mock_iter, qtbot):
        """A failing region emits a warning; surviving regions' farms still append."""
        controller = DeadlineUIController.getInstance()

        def fake_iter(config=None):
            yield ("us-east-1", None, Exception("region opt-in required"))
            yield (
                "us-west-2",
                [{"displayName": "Farm A", "farmId": "farm-a", "region": "us-west-2"}],
                None,
            )

        mock_iter.side_effect = lambda config=None: fake_iter()

        appended = []
        warnings = []
        errors = []
        controller.farms_appended.connect(lambda x: appended.append(x), _QueuedConnection)
        controller.farm_region_warning.connect(
            lambda region, e: warnings.append((region, e)), _QueuedConnection
        )
        controller.operation_failed.connect(
            lambda key, e: errors.append((key, e)), _QueuedConnection
        )

        controller.refresh_farms()
        qtbot.waitUntil(lambda: len(appended) >= 1, timeout=2000)
        qtbot.waitUntil(lambda: len(warnings) >= 1, timeout=2000)
        # Let the stream finish so we can assert no hard error fired.
        qtbot.wait(200)

        # Surviving region's farm was appended.
        assert tuple(appended[0][0]) == ("(us-west-2) Farm A", "farm-a", "us-west-2")
        # Non-blocking warning for the failing region.
        assert warnings[0][0] == "us-east-1"
        # No hard failure since at least one region succeeded.
        assert errors == []

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_all_regions_fail_surfaces_error(self, mock_iter, qtbot):
        """When every region fails, operation_failed is emitted (hard error)."""
        controller = DeadlineUIController.getInstance()

        def fake_iter(config=None):
            yield ("us-east-1", None, Exception("boom"))
            yield ("us-west-2", None, Exception("boom2"))

        mock_iter.side_effect = lambda config=None: fake_iter()

        warnings = []
        errors = []
        controller.farm_region_warning.connect(
            lambda region, e: warnings.append((region, e)), _QueuedConnection
        )
        controller.operation_failed.connect(
            lambda key, e: errors.append((key, e)), _QueuedConnection
        )

        controller.refresh_farms()
        qtbot.waitUntil(lambda: len(errors) >= 1, timeout=2000)

        # A warning per failing region, plus a single terminal hard error.
        assert len(warnings) == 2
        assert errors[0][0] == "list_farms"

    @patch("deadline.client.ui.controllers._deadline_controller._iter_farms_by_region")
    def test_refresh_farms_fatal_error_emits_empty(self, mock_iter, qtbot):
        """A generator that raises outright routes through the error path."""
        controller = DeadlineUIController.getInstance()

        def fake_iter(config=None):
            raise Exception("API Error")
            yield  # pragma: no cover

        mock_iter.side_effect = lambda config=None: fake_iter()

        farms_received = []
        errors_received = []
        controller.farms_updated.connect(lambda x: farms_received.append(x), _QueuedConnection)
        controller.operation_failed.connect(
            lambda key, e: errors_received.append((key, e)), _QueuedConnection
        )

        controller.refresh_farms()

        qtbot.waitUntil(lambda: len(errors_received) > 0, timeout=2000)

        # farms_updated([]) is emitted to clear the box (once up front, once on error).
        assert farms_received[-1] == []
        assert len(errors_received) == 1

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_refresh_queues_with_no_farm_emits_empty(self, mock_api, qtbot):
        """Test that refresh_queues with no farm emits empty list."""
        controller = DeadlineUIController.getInstance()

        queues_received = []
        controller.queues_updated.connect(lambda x: queues_received.append(x), _QueuedConnection)

        controller.refresh_queues()

        # Should emit immediately without API call
        qtbot.waitUntil(lambda: len(queues_received) > 0, timeout=1000)

        assert queues_received[0] == []
        mock_api.list_queues.assert_not_called()

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_refresh_queues_fetches_for_farm(self, mock_api, qtbot):
        """Test that refresh_queues fetches queues for specified farm."""
        controller = DeadlineUIController.getInstance()

        mock_api.list_queues.return_value = {
            "queues": [
                {"displayName": "Queue 1", "queueId": "queue-1"},
            ]
        }

        queues_received = []
        controller.queues_updated.connect(lambda x: queues_received.append(x), _QueuedConnection)

        controller.refresh_queues(farm_id="farm-123")

        qtbot.waitUntil(lambda: len(queues_received) > 0, timeout=2000)

        mock_api.list_queues.assert_called_once()
        # Note: Qt signals may convert tuples to lists
        assert list(queues_received[0][0]) == ["Queue 1", "queue-1"]

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_refresh_queues_uses_selected_farm_region(self, mock_api, qtbot):
        """refresh_queues passes the farm's discovered region to api.list_queues."""
        controller = DeadlineUIController.getInstance()

        # Seed the farm->region map as if a multi-region refresh already ran.
        controller._farm_regions = {"farm-123": "eu-central-1"}
        mock_api.list_queues.return_value = {"queues": []}

        queues_received = []
        controller.queues_updated.connect(lambda x: queues_received.append(x), _QueuedConnection)

        controller.refresh_queues(farm_id="farm-123")

        qtbot.waitUntil(lambda: len(queues_received) > 0, timeout=2000)

        _, kwargs = mock_api.list_queues.call_args
        assert kwargs["farmId"] == "farm-123"
        assert kwargs["region"] == "eu-central-1"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_refresh_storage_profiles_uses_selected_farm_region(self, mock_api, qtbot):
        """refresh_storage_profiles passes the farm's region to the api call."""
        controller = DeadlineUIController.getInstance()

        controller._farm_regions = {"farm-123": "ap-northeast-1"}
        mock_api.list_storage_profiles_for_queue.return_value = {"storageProfiles": []}

        received = []
        controller.storage_profiles_updated.connect(lambda x: received.append(x), _QueuedConnection)

        controller.refresh_storage_profiles(farm_id="farm-123", queue_id="queue-1")

        qtbot.waitUntil(lambda: len(received) > 0, timeout=2000)

        _, kwargs = mock_api.list_storage_profiles_for_queue.call_args
        assert kwargs["farmId"] == "farm-123"
        assert kwargs["queueId"] == "queue-1"
        assert kwargs["region"] == "ap-northeast-1"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_refresh_storage_profiles_uses_callers_config(self, mock_api, qtbot):
        """The fetch uses the config passed in, even if another window re-points the
        controller's config before the background task runs."""
        from configparser import ConfigParser

        controller = DeadlineUIController.getInstance()
        mock_api.list_storage_profiles_for_queue.return_value = {"storageProfiles": []}
        received = []
        controller.storage_profiles_updated.connect(lambda x: received.append(x), _QueuedConnection)

        callers_config = ConfigParser()
        callers_config["defaults"] = {"aws_profile_name": "settings-profile"}
        other_config = ConfigParser()
        other_config["defaults"] = {"aws_profile_name": "submitter-profile"}

        controller.refresh_storage_profiles(
            farm_id="farm-123", queue_id="queue-1", config=callers_config
        )
        controller.set_config(other_config)
        qtbot.waitUntil(lambda: len(received) > 0, timeout=2000)

        _, kwargs = mock_api.list_storage_profiles_for_queue.call_args
        assert kwargs["config"]["defaults"]["aws_profile_name"] == "settings-profile"

    def test_region_for_farm_returns_observed_region(self, qtbot):
        """region_for_farm returns the region observed while streaming, if known."""
        controller = DeadlineUIController.getInstance()
        controller._farm_regions = {"farm-123": "eu-central-1"}

        assert controller.region_for_farm("farm-123") == "eu-central-1"

    def test_region_for_farm_unknown_farm_resolves_per_farm_not_default(self, qtbot):
        """
        When a farm wasn't observed in the current session, region_for_farm must resolve
        THAT farm's persisted region, not blindly return the default farm's region.

        defaults.farm_region is keyed per-farm (depends on defaults.farm_id), so two farms
        can have different stored regions. Selecting a non-default farm before a refresh has
        populated _farm_regions must not leak the default farm's region.
        """
        controller = DeadlineUIController.getInstance()

        config = ConfigParser()
        # Store farm-default in us-west-2, then farm-other in eu-west-1 (per-farm sections).
        config_file.set_setting("defaults.farm_id", "farm-default", config=config)
        config_file.set_setting("defaults.farm_region", "us-west-2", config=config)
        config_file.set_setting("defaults.farm_id", "farm-other", config=config)
        config_file.set_setting("defaults.farm_region", "eu-west-1", config=config)
        # Leave farm-default as the active default.
        config_file.set_setting("defaults.farm_id", "farm-default", config=config)
        controller.set_config(config)

        # The default farm resolves to its own region.
        assert controller.region_for_farm("farm-default") == "us-west-2"
        # A non-default, unobserved farm resolves to ITS region, not the default's.
        assert controller.region_for_farm("farm-other") == "eu-west-1"

    def test_region_for_farm_unknown_returns_none_when_unset(self, qtbot):
        """region_for_farm returns None for a farm with no observed or stored region."""
        controller = DeadlineUIController.getInstance()
        controller.set_config(ConfigParser())

        assert controller.region_for_farm("farm-nope") is None

    # ── Selection handlers (single source of truth) ───────────────────────────
    # select_farm/select_queue persist to config and cascade.
    # They use fresh_deadline_config so persistence hits a temp file, not real config.

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_persists_and_updates_current_farm(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """select_farm persists defaults.farm_id and updates current_farm_id."""
        from deadline.client.config import get_setting

        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}

        controller.select_farm("farm-123")

        assert controller.current_farm_id == "farm-123"
        assert get_setting("defaults.farm_id") == "farm-123"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_persists_discovered_farm_region(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """
        select_farm persists the farm's discovered region, so submission and CLI calls
        target the farm's region rather than the profile/monitor region.
        """
        from deadline.client.api._session import _resolve_region
        from deadline.client.config import get_setting

        controller = DeadlineUIController.getInstance()
        controller._farm_regions = {"farm-123": "us-east-1"}
        mock_api.list_queues.return_value = {"queues": []}

        controller.select_farm("farm-123")

        assert get_setting("defaults.farm_region") == "us-east-1"
        assert _resolve_region() == "us-east-1"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_switching_farms_across_regions_tracks_each_farm_region(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """
        Switching between farms discovered in different regions points config-resolved
        calls (submission, queue credentials, CLI) at the selected farm's region each time.
        """
        from deadline.client.api._session import _resolve_region, get_boto3_client

        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}
        controller._on_farms_region_result(
            ("us-west-2", [{"farmId": "farm-a", "displayName": "Farm A"}], None)
        )
        controller._on_farms_region_result(
            ("eu-west-1", [{"farmId": "farm-b", "displayName": "Farm B"}], None)
        )

        for farm_id, expected_region in [
            ("farm-a", "us-west-2"),
            ("farm-b", "eu-west-1"),
            ("farm-a", "us-west-2"),
        ]:
            controller.select_farm(farm_id)

            assert _resolve_region() == expected_region
            assert get_boto3_client("deadline").meta.region_name == expected_region

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_keeps_stored_region_when_farm_unobserved(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """A farm not seen in this session keeps its previously stored region."""
        from deadline.client.config import get_setting, set_setting

        set_setting("defaults.farm_id", "farm-123")
        set_setting("defaults.farm_region", "us-east-1")
        set_setting("defaults.farm_id", "farm-other")
        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}

        controller.select_farm("farm-123")

        assert get_setting("defaults.farm_region") == "us-east-1"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_clears_queue_and_storage(self, mock_api, qtbot, fresh_deadline_config):
        """select_farm clears the previous queue/storage (they belong to the old farm)."""
        from deadline.client.config import get_setting, set_setting

        set_setting("defaults.queue_id", "old-queue")
        set_setting("settings.storage_profile_id", "old-sp")
        controller = DeadlineUIController.getInstance()
        controller._current_queue_id = "old-queue"
        mock_api.list_queues.return_value = {"queues": []}

        controller.select_farm("farm-123")

        assert controller.current_queue_id == ""
        assert get_setting("defaults.queue_id") == ""
        assert get_setting("settings.storage_profile_id") == ""

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_triggers_queue_refresh(self, mock_api, qtbot, fresh_deadline_config):
        """select_farm triggers a queue-list refresh for the new farm."""
        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}

        queues_received = []
        controller.queues_updated.connect(lambda x: queues_received.append(x), _QueuedConnection)

        controller.select_farm("farm-123")

        qtbot.waitUntil(lambda: len(queues_received) > 0, timeout=2000)
        mock_api.list_queues.assert_called_once()

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_clears_dependent_data(self, mock_api, qtbot, fresh_deadline_config):
        """select_farm clears storage profiles and queue params immediately."""
        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}

        storage_profiles_received = []
        queue_params_received = []
        controller.storage_profiles_updated.connect(
            lambda x: storage_profiles_received.append(x), _QueuedConnection
        )
        controller.queue_parameters_updated.connect(
            lambda x: queue_params_received.append(x), _QueuedConnection
        )

        controller.select_farm("farm-123")

        qtbot.waitUntil(lambda: len(storage_profiles_received) > 0, timeout=1000)
        qtbot.waitUntil(lambda: len(queue_params_received) > 0, timeout=1000)
        assert storage_profiles_received[0] == []
        assert queue_params_received[0] == []

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_emits_selection_changed(self, mock_api, qtbot, fresh_deadline_config):
        """select_farm emits selection_changed so the host can reload queue params."""
        controller = DeadlineUIController.getInstance()
        mock_api.list_queues.return_value = {"queues": []}

        changed = []
        controller.selection_changed.connect(lambda: changed.append(True), _QueuedConnection)

        controller.select_farm("farm-123")

        qtbot.waitUntil(lambda: len(changed) > 0, timeout=2000)

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_queue_persists_and_updates_current_queue(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """select_queue persists defaults.queue_id and updates current_queue_id."""
        from deadline.client.config import get_setting, set_setting

        set_setting("defaults.farm_id", "farm-123")
        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        mock_api.list_storage_profiles_for_queue.return_value = {"storageProfiles": []}
        mock_api.get_queue_parameter_definitions.return_value = []

        controller.select_queue("queue-456")

        assert controller.current_queue_id == "queue-456"
        assert get_setting("defaults.queue_id") == "queue-456"

    def _queue_with_storage_profile(self, mock_api, queue_profile_ids):
        """A controller on farm-123/queue-old with sp-1 stored; the new queue has *queue_profile_ids*."""
        from deadline.client.config import set_setting

        set_setting("defaults.farm_id", "farm-123")
        set_setting("defaults.queue_id", "queue-old")
        set_setting("settings.storage_profile_id", "sp-1")
        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        controller._current_queue_id = "queue-old"
        mock_api.list_storage_profiles_for_queue.return_value = {
            "storageProfiles": [{"storageProfileId": sp_id} for sp_id in queue_profile_ids]
        }
        mock_api.get_queue_parameter_definitions.return_value = []
        return controller

    def _wait_for_storage_profile_check(self, qtbot, controller):
        qtbot.waitUntil(
            lambda: not controller._task_runner.is_running("check_queue_storage_profile"),
            timeout=2000,
        )
        qtbot.wait(50)  # let the queued on_success callback run

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_queue_keeps_storage_profile_the_new_queue_has(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        from deadline.client.config import get_setting

        controller = self._queue_with_storage_profile(mock_api, ["sp-0", "sp-1"])

        controller.select_queue("queue-new")
        assert get_setting("settings.storage_profile_id") == ""  # until confirmed

        self._wait_for_storage_profile_check(qtbot, controller)
        assert get_setting("settings.storage_profile_id") == "sp-1"
        _, kwargs = mock_api.list_storage_profiles_for_queue.call_args
        assert (kwargs["farmId"], kwargs["queueId"]) == ("farm-123", "queue-new")

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_queue_clears_storage_profile_the_new_queue_lacks(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        from deadline.client.config import get_setting

        controller = self._queue_with_storage_profile(mock_api, ["sp-other"])

        controller.select_queue("queue-new")
        self._wait_for_storage_profile_check(qtbot, controller)

        mock_api.list_storage_profiles_for_queue.assert_called_once()
        assert get_setting("settings.storage_profile_id") == ""

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_reselecting_current_queue_keeps_storage_profile(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """The queue combo emits on every pick, including the already-selected queue."""
        from deadline.client.config import get_setting

        controller = self._queue_with_storage_profile(mock_api, [])

        controller.select_queue("queue-old")

        assert get_setting("settings.storage_profile_id") == "sp-1"
        mock_api.list_storage_profiles_for_queue.assert_not_called()

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_queue_without_storage_profile_skips_check(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        from deadline.client.config import set_setting

        controller = self._queue_with_storage_profile(mock_api, ["sp-1"])
        set_setting("settings.storage_profile_id", "")

        controller.select_queue("queue-new")

        mock_api.list_storage_profiles_for_queue.assert_not_called()

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_quick_second_queue_change_still_carries_storage_profile(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """Picking another queue before the first check returns must not drop the profile."""
        from deadline.client.config import get_setting

        controller = self._queue_with_storage_profile(mock_api, ["sp-1"])

        controller.select_queue("queue-b")
        controller.select_queue("queue-c")  # the queue-b check hasn't been delivered yet

        self._wait_for_storage_profile_check(qtbot, controller)
        assert get_setting("settings.storage_profile_id") == "sp-1"
        _, kwargs = mock_api.list_storage_profiles_for_queue.call_args
        assert kwargs["queueId"] == "queue-c"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_returning_to_a_queue_with_the_profile_restores_it(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        from deadline.client.config import get_setting

        controller = self._queue_with_storage_profile(mock_api, [])
        mock_api.list_storage_profiles_for_queue.side_effect = lambda **kw: {
            "storageProfiles": [{"storageProfileId": "sp-1"}]
            if kw["queueId"] == "queue-old"
            else []
        }

        controller.select_queue("queue-lacks")
        self._wait_for_storage_profile_check(qtbot, controller)
        assert get_setting("settings.storage_profile_id") == ""

        controller.select_queue("queue-old")
        self._wait_for_storage_profile_check(qtbot, controller)
        assert get_setting("settings.storage_profile_id") == "sp-1"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_farm_drops_carried_storage_profile(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        controller = self._queue_with_storage_profile(mock_api, [])
        mock_api.list_queues.return_value = {"queues": []}
        controller.select_queue("queue-lacks")
        self._wait_for_storage_profile_check(qtbot, controller)

        controller.select_farm("farm-other")

        assert controller._carried_storage_profile_id == ""

    def test_storage_profile_check_ignored_when_persisted_queue_differs(
        self, fresh_deadline_config
    ):
        """Settings can persist another queue without going through select_queue."""
        from deadline.client.config import get_setting, set_setting

        set_setting("defaults.farm_id", "farm-123")
        set_setting("defaults.queue_id", "queue-from-settings")
        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        controller._current_queue_id = "queue-new"

        controller._on_queue_storage_profile_checked(("farm-123", "queue-new", "sp-1", True))

        assert get_setting("settings.storage_profile_id") == ""

    def test_storage_profile_check_ignored_after_queue_changes(self, fresh_deadline_config):
        from deadline.client.config import get_setting

        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        controller._current_queue_id = "queue-newer"

        controller._on_queue_storage_profile_checked(("farm-123", "queue-new", "sp-1", True))

        assert get_setting("settings.storage_profile_id") == ""

    def test_storage_profile_check_keeps_users_newer_pick(self, fresh_deadline_config):
        from deadline.client.config import get_setting, set_setting

        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        controller._current_queue_id = "queue-new"
        set_setting("settings.storage_profile_id", "sp-picked-in-settings")

        controller._on_queue_storage_profile_checked(("farm-123", "queue-new", "sp-1", True))

        assert get_setting("settings.storage_profile_id") == "sp-picked-in-settings"

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_queue_triggers_queue_params_refresh(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """select_queue triggers a queue parameters refresh."""
        from deadline.client.config import set_setting

        set_setting("defaults.farm_id", "farm-123")
        controller = DeadlineUIController.getInstance()
        controller._current_farm_id = "farm-123"
        mock_api.list_storage_profiles_for_queue.return_value = {"storageProfiles": []}
        mock_api.get_queue_parameter_definitions.return_value = [{"name": "param1"}]

        params_received = []
        controller.queue_parameters_updated.connect(
            lambda x: params_received.append(x), _QueuedConnection
        )

        controller.select_queue("queue-456")

        qtbot.waitUntil(lambda: len(params_received) > 0, timeout=2000)
        mock_api.get_queue_parameter_definitions.assert_called_once()
        assert params_received[0] == [{"name": "param1"}]

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_select_storage_profile_persists_without_cascade(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """select_storage_profile persists only; it has no dependents to cascade."""
        from deadline.client.config import get_setting

        controller = DeadlineUIController.getInstance()

        controller.select_storage_profile("sp-789")

        assert get_setting("settings.storage_profile_id") == "sp-789"
        mock_api.list_storage_profiles_for_queue.assert_not_called()
        mock_api.get_queue_parameter_definitions.assert_not_called()

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_queue_params_success_emits_load_succeeded(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """A successful fetch emits queue_parameters_load_succeeded with the parameters,
        even when the queue genuinely has zero queue parameters."""
        controller = DeadlineUIController.getInstance()
        mock_api.get_queue_parameter_definitions.return_value = []

        succeeded = []
        updated = []
        controller.queue_parameters_load_succeeded.connect(
            lambda x: succeeded.append(x), _QueuedConnection
        )
        controller.queue_parameters_updated.connect(lambda x: updated.append(x), _QueuedConnection)

        controller.refresh_queue_parameters(farm_id="farm-123", queue_id="queue-456")

        qtbot.waitUntil(lambda: len(succeeded) > 0, timeout=2000)
        assert succeeded[0] == []
        assert updated[0] == []

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_queue_params_error_does_not_emit_load_succeeded(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """A failed fetch emits queue_parameters_updated([]) but NOT load_succeeded, so
        success-only consumers can distinguish an error from an empty-but-real load."""
        controller = DeadlineUIController.getInstance()
        mock_api.get_queue_parameter_definitions.side_effect = RuntimeError("boom")

        succeeded = []
        updated = []
        controller.queue_parameters_load_succeeded.connect(
            lambda x: succeeded.append(x), _QueuedConnection
        )
        controller.queue_parameters_updated.connect(lambda x: updated.append(x), _QueuedConnection)

        controller.refresh_queue_parameters(farm_id="farm-123", queue_id="queue-456")

        qtbot.waitUntil(lambda: len(updated) > 0, timeout=2000)
        assert updated[0] == []
        assert succeeded == []

    @patch("deadline.client.ui.controllers._deadline_controller.api")
    def test_clearing_emission_does_not_emit_load_succeeded(
        self, mock_api, qtbot, fresh_deadline_config
    ):
        """refresh with no farm/queue selected clears via queue_parameters_updated([]) without
        emitting load_succeeded."""
        controller = DeadlineUIController.getInstance()

        succeeded = []
        updated = []
        controller.queue_parameters_load_succeeded.connect(
            lambda x: succeeded.append(x), _QueuedConnection
        )
        controller.queue_parameters_updated.connect(lambda x: updated.append(x), _QueuedConnection)

        controller.refresh_queue_parameters(farm_id="", queue_id="")

        qtbot.waitUntil(lambda: len(updated) > 0, timeout=2000)
        assert updated[0] == []
        assert succeeded == []
        mock_api.get_queue_parameter_definitions.assert_not_called()

    def test_shutdown_cancels_operations(self, qtbot):
        """Test that shutdown cancels pending operations."""
        controller = DeadlineUIController.getInstance()

        # Verify shutdown doesn't raise
        controller.shutdown()

    def test_cancel_all_operations(self, qtbot):
        """Test that cancel_all_operations cancels pending operations."""
        controller = DeadlineUIController.getInstance()

        # Verify cancel_all_operations doesn't raise
        controller.cancel_all_operations()
