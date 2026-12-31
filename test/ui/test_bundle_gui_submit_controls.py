# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""UI tests for ``deadline bundle gui-submit`` — dialog controls.

Exercises a representative sample of controls on the submitter page:
Priority spin box, Initial state combo, Host requirements radios,
and Job attachments section reachability.
"""

from __future__ import annotations

from helpers import SubmitterDialog


class TestSharedJobSettingsControls:
    """Priority and initial state controls exist and have expected defaults."""

    def test_priority_spin_box_is_present(self, gui_submit: SubmitterDialog) -> None:
        assert gui_submit.locator('static_text[name="Priority"]').exists(), (
            "Priority label not found"
        )
        assert any(
            (getattr(sb, "value", "") or "") == "50"
            for sb in gui_submit.elements_by_role("spin_button")
        ), "No spin_button with the default Priority value of 50 found"

    def test_initial_state_combo_is_present(self, gui_submit: SubmitterDialog) -> None:
        # In Job Properties, which is always open: no section needs expanding.
        assert gui_submit.locator('static_text[name="Initial state"]').exists(), (
            "Initial state label not found"
        )
        valid_states = {"READY", "SUSPENDED"}
        combos = gui_submit.elements_by_role("combo_box")
        assert any(
            (getattr(c, "name", None) or "") in valid_states
            or (getattr(c, "value", None) or "") in valid_states
            for c in combos
        ), f"No combo_box with Initial state value (READY/SUSPENDED) among {len(combos)} combos"


class TestHostRequirementsControls:
    """The Host requirements section exposes the two top-level radio buttons."""

    def test_default_and_custom_radios_present(self, gui_submit: SubmitterDialog) -> None:
        gui_submit.expand_section("Host requirements")
        assert gui_submit.locator('radio_button[name="Run on all available worker hosts"]').exists()
        assert gui_submit.locator(
            'radio_button[name="Run on worker hosts that meet the following requirements"]'
        ).exists()


class TestJobAttachmentsSection:
    """The Job attachments section opens and renders."""

    def test_job_attachments_section_expands(self, gui_submit: SubmitterDialog) -> None:
        gui_submit.expand_section("Job attachments")
        assert gui_submit.dialog().element().visible
        assert gui_submit.button("Add files...").exists()
