# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""GUI tests for JobAttachmentsWidget using pytest-qt."""

from unittest.mock import patch

import pytest
from qtpy.QtWidgets import QApplication, QLabel, QListWidget, QVBoxLayout, QWidget  # type: ignore

from deadline.client.ui.widgets.job_attachments_tab import (
    JobAttachmentsWidget,
    _display_path,
    _format_section_title,
)
from deadline.client.job_bundle.submission import AssetReferences

_MODULE = "deadline.client.ui.widgets.job_attachments_tab"


def _texts(list_widget: QListWidget) -> set[str]:
    return {list_widget.item(i).text() for i in range(list_widget.count())}


def _item(list_widget: QListWidget, text: str):
    matches = [
        list_widget.item(i)
        for i in range(list_widget.count())
        if list_widget.item(i).text() == text
    ]
    assert len(matches) == 1, f"{text!r} not in {_texts(list_widget)}"
    return matches[0]


class TestJobAttachmentsWidgetCreation:
    def test_creates_with_empty_asset_references(self, qtbot):
        """Widget creates successfully with empty AssetReferences."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.input_list.count() == 0
        assert widget.output_directories.count() == 0

    def test_creates_with_populated_auto_detected_attachments(self, qtbot):
        """Widget shows auto-detected attachments in the lists."""
        auto = AssetReferences(
            input_filenames={"/tmp/scene.ma", "/tmp/texture.png"},
            input_directories={"/tmp/assets"},
            output_directories={"/tmp/output"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert _texts(widget.input_list) == {"/tmp/scene.ma", "/tmp/texture.png", "/tmp/assets/"}
        assert _texts(widget.output_directories) == {"/tmp/output/"}

    def test_auto_detected_items_are_italic(self, qtbot):
        """Auto-detected items should be rendered in italic font."""
        auto = AssetReferences(input_filenames={"/tmp/auto_file.txt"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        item = widget.input_list.item(0)
        assert item.font().italic()

    def test_user_added_items_are_not_italic(self, qtbot):
        """User-added items should not be rendered in italic font."""
        added = AssetReferences(input_filenames={"/tmp/user_file.txt"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=added,
        )
        qtbot.addWidget(widget)

        item = widget.input_list.item(0)
        assert not item.font().italic()


class TestGetAssetReferences:
    def test_returns_union_of_auto_detected_and_user(self, qtbot):
        """get_asset_references() returns the union of both attachment sets."""
        auto = AssetReferences(
            input_filenames={"/tmp/auto.ma"},
            input_directories={"/tmp/auto_dir"},
            output_directories={"/tmp/auto_out"},
        )
        added = AssetReferences(
            input_filenames={"/tmp/user.ma"},
            input_directories={"/tmp/user_dir"},
            output_directories={"/tmp/user_out"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        result = widget.get_asset_references()

        assert result.input_filenames == {"/tmp/auto.ma", "/tmp/user.ma"}
        assert result.input_directories == {"/tmp/auto_dir", "/tmp/user_dir"}
        assert result.output_directories == {"/tmp/auto_out", "/tmp/user_out"}

    def test_returns_correct_union_when_auto_detected_hidden(self, qtbot):
        """get_asset_references() returns full union even when auto-detected items are hidden."""
        auto = AssetReferences(
            input_filenames={"/tmp/auto.ma"},
            input_directories={"/tmp/auto_dir"},
        )
        added = AssetReferences(
            input_filenames={"/tmp/user.ma"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        # Hide auto-detected items in all sections
        widget.input_controls.show_auto_detected.setChecked(False)
        widget.output_directories_controls.show_auto_detected.setChecked(False)

        result = widget.get_asset_references()

        # Union should still include everything regardless of visibility
        assert result.input_filenames == {"/tmp/auto.ma", "/tmp/user.ma"}
        assert result.input_directories == {"/tmp/auto_dir"}


class TestRequirePathsExist:
    def test_defaults_to_unchecked(self, qtbot):
        """get_require_paths_exist() defaults to False (unchecked)."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.get_require_paths_exist() is False

    def test_toggling_checkbox_changes_return_value(self, qtbot):
        """Checking the require_paths_exist checkbox makes get_require_paths_exist() return True."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        widget.general_settings.require_paths_exist.setChecked(True)
        assert widget.get_require_paths_exist() is True

        widget.general_settings.require_paths_exist.setChecked(False)
        assert widget.get_require_paths_exist() is False


class TestRefreshUI:
    def test_refresh_with_new_auto_detected_updates_lists(self, qtbot):
        """refresh_ui with new auto-detected attachments updates the displayed lists."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.input_list.count() == 0

        new_auto = AssetReferences(
            input_filenames={"/tmp/new_auto.ma", "/tmp/new_auto2.ma"},
        )
        widget.refresh_ui(auto_detected_attachments=new_auto, attachments=None)

        assert widget.input_list.count() == 2

    def test_refresh_preserves_user_attachments_when_only_auto_changes(self, qtbot):
        """refresh_ui with only new auto-detected preserves existing user attachments."""
        added = AssetReferences(input_filenames={"/tmp/user.ma"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=added,
        )
        qtbot.addWidget(widget)

        assert widget.input_list.count() == 1

        new_auto = AssetReferences(input_filenames={"/tmp/auto.ma"})
        widget.refresh_ui(auto_detected_attachments=new_auto, attachments=None)

        # Should now show both auto-detected and user items
        assert widget.input_list.count() == 2
        assert _texts(widget.input_list) == {"/tmp/auto.ma", "/tmp/user.ma"}


class TestShowAutoDetectedToggle:
    def test_unchecking_hides_auto_detected_items(self, qtbot):
        """Unchecking 'Show auto-detected' hides auto-detected items from list."""
        auto = AssetReferences(input_filenames={"/tmp/auto.ma"})
        added = AssetReferences(input_filenames={"/tmp/user.ma"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        # Both items should be visible initially
        assert widget.input_list.count() == 2

        # Uncheck to hide auto-detected
        widget.input_controls.show_auto_detected.setChecked(False)

        # Only user item should remain
        assert widget.input_list.count() == 1
        assert widget.input_list.item(0).text() == "/tmp/user.ma"

    def test_rechecking_shows_auto_detected_items_again(self, qtbot):
        """Re-checking 'Show auto-detected' brings auto-detected items back."""
        auto = AssetReferences(input_filenames={"/tmp/auto.ma"})
        added = AssetReferences(input_filenames={"/tmp/user.ma"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        widget.input_controls.show_auto_detected.setChecked(False)
        assert widget.input_list.count() == 1

        widget.input_controls.show_auto_detected.setChecked(True)
        assert widget.input_list.count() == 2

    def test_toggle_affects_only_its_own_section(self, qtbot):
        """Toggling show_auto_detected for inputs does not affect output directories."""
        auto = AssetReferences(
            input_filenames={"/tmp/auto_file.ma"},
            input_directories={"/tmp/auto_dir"},
            output_directories={"/tmp/auto_out"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.input_list.count() == 2
        assert widget.output_directories.count() == 1

        widget.input_controls.show_auto_detected.setChecked(False)

        assert widget.input_list.count() == 0
        assert widget.output_directories.count() == 1


class TestSectionTitles:
    def test_title_shows_non_zero_counts(self, qtbot):
        """The section title carries the auto and added counts, files and directories together."""
        auto = AssetReferences(
            input_filenames={"/tmp/auto1.ma"}, input_directories={"/tmp/auto_dir"}
        )
        added = AssetReferences(input_filenames={"/tmp/user1.ma"})
        widget = JobAttachmentsWidget(auto_detected_attachments=auto, attachments=added)
        qtbot.addWidget(widget)

        assert widget.input_files_group.title() == "Attach input files (2 auto, 1 added)"

    def test_title_without_counts_when_empty(self, qtbot):
        """Zero counts are left out; a section with no counts shows just its title."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(input_filenames={"/tmp/file.ma"}),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.input_files_group.title() == "Attach input files (1 auto)"
        assert widget.output_directories_group.title() == "Specify output directories"

    def test_title_shows_selected_count(self, qtbot):
        """Selecting items adds a selected count to the title."""
        added = AssetReferences(output_directories={"/tmp/out1", "/tmp/out2"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=added
        )
        qtbot.addWidget(widget)

        widget.output_directories.item(0).setSelected(True)

        assert (
            widget.output_directories_group.title()
            == "Specify output directories (2 added, 1 selected)"
        )

    def test_title_updates_after_refresh(self, qtbot):
        """The title counts update after refresh_ui is called."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)
        assert widget.input_files_group.title() == "Attach input files"

        new_auto = AssetReferences(input_filenames={"/tmp/a.ma", "/tmp/b.ma", "/tmp/c.ma"})
        widget.refresh_ui(auto_detected_attachments=new_auto, attachments=None)

        assert widget.input_files_group.title() == "Attach input files (3 auto)"

    def test_counts_are_not_inline_with_the_buttons(self, qtbot):
        """The controls row holds only buttons and the auto-detected toggle."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(input_filenames={"/tmp/a.ma"}),
            attachments=AssetReferences(),
        )
        qtbot.addWidget(widget)

        assert widget.input_controls.findChildren(QLabel) == []


class TestFormatSectionTitle:
    @pytest.mark.parametrize(
        "auto, added, selected, expected",
        [
            (0, 0, 0, "Title"),
            (2, 0, 0, "Title (2 auto)"),
            (0, 1, 0, "Title (1 added)"),
            (0, 0, 3, "Title (3 selected)"),
            (2, 1, 0, "Title (2 auto, 1 added)"),
            (2, 0, 1, "Title (2 auto, 1 selected)"),
            (2, 1, 3, "Title (2 auto, 1 added, 3 selected)"),
        ],
    )
    def test_omits_zero_counts(self, auto, added, selected, expected):
        assert _format_section_title("Title", auto, added, selected) == expected


class TestMergedInputList:
    def test_files_and_directories_share_one_list(self, qtbot):
        """Input files and directories, auto-detected and added, all appear in the input list."""
        auto = AssetReferences(input_filenames={"/a/auto.ma"}, input_directories={"/a/auto_dir"})
        added = AssetReferences(input_filenames={"/a/user.ma"}, input_directories={"/a/user_dir"})
        widget = JobAttachmentsWidget(auto_detected_attachments=auto, attachments=added)
        qtbot.addWidget(widget)

        assert _texts(widget.input_list) == {
            "/a/auto.ma",
            "/a/auto_dir/",
            "/a/user.ma",
            "/a/user_dir/",
        }

    def test_directories_display_with_trailing_slash(self, qtbot):
        """Directories end in "/" in the list; files and the stored paths do not change."""
        added = AssetReferences(
            input_filenames={"/a/file"},
            input_directories={"/a/dir"},
            output_directories={"/a/out"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=added
        )
        qtbot.addWidget(widget)

        assert _item(widget.input_list, "/a/dir/").font().italic() is False
        assert _item(widget.input_list, "/a/file") is not None
        assert _texts(widget.output_directories) == {"/a/out/"}
        assert widget.attachments.input_directories == {"/a/dir"}
        assert widget.attachments.output_directories == {"/a/out"}

    @pytest.mark.parametrize(
        "path, kind, expected",
        [
            ("/a/dir", "directory", "/a/dir/"),
            ("/a/dir/", "directory", "/a/dir/"),
            ("C:\\dir\\", "directory", "C:\\dir\\"),
            ("C:\\dir", "directory", "C:\\dir\\"),
            ("C:/dir", "directory", "C:/dir/"),
            ("/a/file", "file", "/a/file"),
        ],
    )
    def test_display_path(self, path, kind, expected):
        assert _display_path(path, kind) == expected

    def test_remove_selected_updates_the_matching_collection(self, qtbot):
        """Removing a directory and a file takes each out of its own set only."""
        added = AssetReferences(
            input_filenames={"/a/keep.ma", "/a/drop.ma"},
            input_directories={"/a/keep_dir", "/a/drop_dir"},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=added
        )
        qtbot.addWidget(widget)

        _item(widget.input_list, "/a/drop.ma").setSelected(True)
        _item(widget.input_list, "/a/drop_dir/").setSelected(True)
        assert widget.input_files_group.title() == "Attach input files (4 added, 2 selected)"
        widget.input_controls.remove_selected.click()

        assert widget.attachments.input_filenames == {"/a/keep.ma"}
        assert widget.attachments.input_directories == {"/a/keep_dir"}
        assert _texts(widget.input_list) == {"/a/keep.ma", "/a/keep_dir/"}
        assert widget.input_files_group.title() == "Attach input files (2 added)"

    def test_removing_a_directory_keeps_a_file_with_the_same_path(self, qtbot):
        """The same path as a file and as a directory are separate items."""
        added = AssetReferences(input_filenames={"/a/x"}, input_directories={"/a/x"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=added
        )
        qtbot.addWidget(widget)

        _item(widget.input_list, "/a/x/").setSelected(True)
        widget.input_controls.remove_selected.click()

        assert widget.attachments.input_filenames == {"/a/x"}
        assert widget.attachments.input_directories == set()

    def test_auto_detected_items_are_not_removed(self, qtbot):
        """Selected auto-detected items stay, with a warning, while added ones are removed."""
        auto = AssetReferences(input_directories={"/a/auto_dir"})
        added = AssetReferences(input_filenames={"/a/user.ma"})
        widget = JobAttachmentsWidget(auto_detected_attachments=auto, attachments=added)
        qtbot.addWidget(widget)

        widget.input_list.selectAll()
        with patch(f"{_MODULE}.QMessageBox.warning") as warning:
            widget.input_controls.remove_selected.click()

        warning.assert_called_once()
        assert "1 items" in warning.call_args.args[2]
        assert widget.auto_detected_attachments.input_directories == {"/a/auto_dir"}
        assert widget.attachments.input_filenames == set()
        assert _texts(widget.input_list) == {"/a/auto_dir/"}

    def test_add_files_and_directory(self, qtbot, tmp_path):
        """The add buttons put files and directories in their own sets and both in the list."""
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=AssetReferences()
        )
        qtbot.addWidget(widget)
        file_path = str(tmp_path / "scene.ma")
        dir_path = str(tmp_path / "textures")

        with (
            patch(f"{_MODULE}.QFileDialog.getOpenFileNames", return_value=([file_path], "")),
            patch(f"{_MODULE}.QFileDialog.getExistingDirectory", return_value=dir_path),
        ):
            widget.input_controls.add.click()
            assert widget.input_controls.add_directory is not None
            widget.input_controls.add_directory.click()

        assert widget.attachments.input_filenames == {file_path}
        assert widget.attachments.input_directories == {dir_path}
        assert _texts(widget.input_list) == {file_path, _display_path(dir_path, "directory")}
        assert widget.get_asset_references().input_directories == {dir_path}

    def test_add_output_directory(self, qtbot, tmp_path):
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=AssetReferences()
        )
        qtbot.addWidget(widget)
        dir_path = str(tmp_path / "out")

        with patch(f"{_MODULE}.QFileDialog.getExistingDirectory", return_value=dir_path):
            widget.output_directories_controls.add.click()

        assert widget.attachments.output_directories == {dir_path}
        assert widget.attachments.input_directories == set()
        assert _texts(widget.output_directories) == {_display_path(dir_path, "directory")}

    def test_output_remove_selected(self, qtbot):
        added = AssetReferences(output_directories={"/a/out1", "/a/out2"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(), attachments=added
        )
        qtbot.addWidget(widget)

        _item(widget.output_directories, "/a/out1/").setSelected(True)
        widget.output_directories_controls.remove_selected.click()

        assert widget.attachments.output_directories == {"/a/out2"}


class TestStableListHeight:
    def test_list_height_ignores_space_around_it(self, qtbot):
        """The lists keep their height however much space the enclosing page gives the widget.

        A scroll page sized to its contents (as when another section with a word-wrapped
        label expands) hands the attachments widget anything between its minimum and
        preferred height; the lists must not grow or shrink with it.
        """
        page = QWidget()
        layout = QVBoxLayout(page)
        widget = JobAttachmentsWidget(
            auto_detected_attachments=AssetReferences(input_filenames={"/a/x.ma"}),
            attachments=AssetReferences(),
        )
        layout.addWidget(widget)
        layout.addStretch(1)
        qtbot.addWidget(page)
        page.show()

        heights = set()
        for page_height in (200, widget.minimumSizeHint().height(), 2000):
            page.resize(600, page_height)
            QApplication.processEvents()
            heights.add((widget.input_list.height(), widget.output_directories.height()))

        assert len(heights) == 1
        input_height, output_height = heights.pop()
        assert input_height > output_height > 0


class TestDeduplication:
    def test_duplicate_in_both_sets_shown_once(self, qtbot):
        """If an attachment is in both auto-detected and user sets, it appears only once."""
        shared_file = "/tmp/shared.ma"
        auto = AssetReferences(input_filenames={shared_file})
        added = AssetReferences(input_filenames={shared_file})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        # _populate_attachment_lists removes duplicates from the added set
        assert widget.input_list.count() == 1
        assert widget.input_list.item(0).text() == shared_file

    def test_dedup_removes_from_added_set(self, qtbot):
        """Deduplication removes the item from the user-added set, keeping auto-detected."""
        shared_file = "/tmp/shared.ma"
        auto = AssetReferences(input_filenames={shared_file})
        added = AssetReferences(input_filenames={shared_file, "/tmp/unique_user.ma"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        # The shared file should have been removed from the added set
        assert shared_file not in widget.attachments.input_filenames
        assert "/tmp/unique_user.ma" in widget.attachments.input_filenames

    def test_dedup_across_all_sections(self, qtbot):
        """Deduplication works for input directories and output directories too."""
        shared_dir = "/tmp/shared_dir"
        shared_out = "/tmp/shared_out"
        auto = AssetReferences(
            input_directories={shared_dir},
            output_directories={shared_out},
        )
        added = AssetReferences(
            input_directories={shared_dir},
            output_directories={shared_out},
        )
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        assert _texts(widget.input_list) == {_display_path(shared_dir, "directory")}
        assert widget.output_directories.count() == 1

    def test_dedup_union_still_correct(self, qtbot):
        """get_asset_references() is correct after deduplication (no double counting)."""
        shared_file = "/tmp/shared.ma"
        auto = AssetReferences(input_filenames={shared_file, "/tmp/auto_only.ma"})
        added = AssetReferences(input_filenames={shared_file, "/tmp/user_only.ma"})
        widget = JobAttachmentsWidget(
            auto_detected_attachments=auto,
            attachments=added,
        )
        qtbot.addWidget(widget)

        result = widget.get_asset_references()
        assert result.input_filenames == {shared_file, "/tmp/auto_only.ma", "/tmp/user_only.ma"}
