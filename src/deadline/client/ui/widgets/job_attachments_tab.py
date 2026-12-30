# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

"""
UI widgets for the job attachments tab.
"""

from __future__ import annotations
import os
from dataclasses import dataclass
from logging import getLogger
from typing import Optional

from qtpy.QtCore import Qt  # type: ignore
from qtpy.QtWidgets import (  # type: ignore
    QAbstractItemView,
    QFileDialog,
    QFileIconProvider,
    QHBoxLayout,
    QCheckBox,
    QListWidget,
    QListWidgetItem,
    QPushButton,
    QVBoxLayout,
    QWidget,
    QGroupBox,
    QMessageBox,
)

from ...job_bundle.submission import AssetReferences
from .._style import SECTION_SPACING, configure_box
from .._utils import block_signals, tr

logger = getLogger(__name__)

_FILE = "file"
_DIRECTORY = "directory"
_PATH_ROLE = Qt.UserRole
_KIND_ROLE = Qt.UserRole + 1

# The lists keep a fixed height so the space other parts of the submitter take up
# (for example an expanded host requirements section) can't grow or shrink them.
_INPUT_LIST_ROWS = 8
_OUTPUT_LIST_ROWS = 4


def _display_path(path: str, kind: str) -> str:
    """Directories end in a separator so they stand out from files in a mixed list."""
    if kind == _DIRECTORY and not path.endswith(("/", "\\")):
        # The separator the path already uses, so Windows paths don't mix them.
        return path + ("\\" if "\\" in path else "/")
    return path


def _format_section_title(title: str, auto: int, added: int, selected: int) -> str:
    """The section title with its non-zero counts, e.g. "Attach input files (2 auto, 1 added)"."""
    counts = []
    if auto:
        counts.append(tr("{count} auto").format(count=auto))
    if added:
        counts.append(tr("{count} added").format(count=added))
    if selected:
        counts.append(tr("{count} selected").format(count=selected))
    if not counts:
        return title
    return tr("{title} ({counts})").format(title=title, counts=", ".join(counts))


def _set_visible_rows(list_widget: QListWidget, rows: int) -> None:
    # Measure a row like the real ones, which carry a file icon.
    probe = QListWidgetItem(QFileIconProvider().icon(QFileIconProvider.File), "X")
    list_widget.addItem(probe)
    row_height = list_widget.sizeHintForRow(0)
    list_widget.takeItem(0)
    list_widget.setFixedHeight(rows * row_height + 2 * list_widget.frameWidth())


@dataclass
class _AttachmentCollection:
    """One kind of path (file or directory) shown in a list, split into auto-detected and added."""

    kind: str
    auto_detected: set[str]
    added: set[str]


@dataclass
class _AttachmentSection:
    title: str
    group: QGroupBox
    list_widget: QListWidget
    controls: JobAttachmentsControlsWidget
    collections: list[_AttachmentCollection]


class JobAttachmentsWidget(QWidget):
    """
    The Widget for showing which files and folders will be attached, and to let the user configure more.
    The files and folders in auto_detected_attachments cannot be removed from the list, but they can
    be hidden or shown.

    Input files and input directories share one list; directories show a trailing "/".

    Args:
        auto_detected_attachments (FlatAssetReferences): The job attachments that were automatically detected
            from the input document/scene file or starting job bundle.
        attachments: (FlatAssetReferences): The job attachments that have been added to the job by the user.
    """

    def __init__(
        self,
        auto_detected_attachments: AssetReferences,
        attachments: AssetReferences,
        parent: QWidget = None,
    ) -> None:
        super().__init__(parent=parent)
        self.auto_detected_attachments = auto_detected_attachments
        self.attachments = attachments

        self._build_ui()
        self._populate_attachment_lists()

    def _build_ui(self) -> None:
        tab_layout = QVBoxLayout(self)
        configure_box(tab_layout)
        tab_layout.setSpacing(SECTION_SPACING)
        # The lists have fixed heights; keep the sections together at the top.
        tab_layout.setAlignment(Qt.AlignTop)

        # Untitled: a single checkbox doesn't need a heading.
        self.general_group = QGroupBox(self)
        tab_layout.addWidget(self.general_group)
        general_layout = QVBoxLayout(self.general_group)
        self.general_settings = JobAttachmentsGeneralWidget(self)
        general_layout.addWidget(self.general_settings)

        # Input files and input directories
        self.input_files_group = QGroupBox(tr("Attach input files"), self)
        tab_layout.addWidget(self.input_files_group)
        input_layout = QVBoxLayout(self.input_files_group)
        self.input_controls = JobAttachmentsControlsWidget(self, include_add_directory=True)
        self.input_controls.show_auto_detected.stateChanged.connect(self.show_auto_detected_change)
        self.input_controls.add.clicked.connect(self._add_input_files)
        assert self.input_controls.add_directory is not None
        self.input_controls.add_directory.clicked.connect(self._add_input_directory)
        self.input_controls.remove_selected.clicked.connect(self._remove_selected_inputs)
        self.input_list = self._build_list_widget(_INPUT_LIST_ROWS)
        input_layout.addWidget(self.input_controls)
        input_layout.addWidget(self.input_list)

        # Output directories
        self.output_directories_group = QGroupBox(tr("Specify output directories"), self)
        tab_layout.addWidget(self.output_directories_group)
        output_layout = QVBoxLayout(self.output_directories_group)
        self.output_directories_controls = JobAttachmentsControlsWidget(
            self, add_text=tr("Add directory...")
        )
        self.output_directories_controls.show_auto_detected.stateChanged.connect(
            self.show_auto_detected_change
        )
        self.output_directories_controls.add.clicked.connect(self._add_output_directory)
        self.output_directories_controls.remove_selected.clicked.connect(
            self._remove_selected_output_directories
        )
        self.output_directories = self._build_list_widget(_OUTPUT_LIST_ROWS)
        output_layout.addWidget(self.output_directories_controls)
        output_layout.addWidget(self.output_directories)

        self._sections = self._build_sections()

    def _build_list_widget(self, rows: int) -> QListWidget:
        list_widget = QListWidget(parent=self)
        list_widget.itemSelectionChanged.connect(self._update_section_titles)
        list_widget.setSortingEnabled(False)
        list_widget.setSelectionMode(QAbstractItemView.ExtendedSelection)
        list_widget.setAlternatingRowColors(True)
        _set_visible_rows(list_widget, rows)
        return list_widget

    def _build_sections(self) -> list[_AttachmentSection]:
        auto = self.auto_detected_attachments
        added = self.attachments
        return [
            _AttachmentSection(
                tr("Attach input files"),
                self.input_files_group,
                self.input_list,
                self.input_controls,
                [
                    _AttachmentCollection(_FILE, auto.input_filenames, added.input_filenames),
                    _AttachmentCollection(
                        _DIRECTORY, auto.input_directories, added.input_directories
                    ),
                ],
            ),
            _AttachmentSection(
                tr("Specify output directories"),
                self.output_directories_group,
                self.output_directories,
                self.output_directories_controls,
                [
                    _AttachmentCollection(
                        _DIRECTORY, auto.output_directories, added.output_directories
                    ),
                ],
            ),
        ]

    def refresh_ui(
        self,
        auto_detected_attachments: Optional[AssetReferences],
        attachments: Optional[AssetReferences],
    ):
        """Refresh the job attachment lists if provided"""
        if auto_detected_attachments:
            self.auto_detected_attachments = auto_detected_attachments
        if attachments:
            self.attachments = attachments
        self._sections = self._build_sections()
        self._populate_attachment_lists()

    def _populate_attachment_lists(self) -> None:
        """Fills the lists of job attachments. Removes any auto-detected attachments from the added attachments sets."""
        for section in self._sections:
            show_auto_detected = section.controls.show_auto_detected.isChecked()
            list_widget = section.list_widget
            italic_font = list_widget.font()
            italic_font.setItalic(True)
            with block_signals(list_widget):
                list_widget.clear()
                for collection in section.collections:
                    collection.added.difference_update(collection.auto_detected)
                    if show_auto_detected:
                        for path in collection.auto_detected:
                            item = self._new_item(path, collection.kind)
                            item.setFont(italic_font)
                            list_widget.addItem(item)
                    for path in collection.added:
                        list_widget.addItem(self._new_item(path, collection.kind))
                list_widget.sortItems()
        self._update_section_titles()

    @staticmethod
    def _new_item(path: str, kind: str) -> QListWidgetItem:
        icon_type = QFileIconProvider.Folder if kind == _DIRECTORY else QFileIconProvider.File
        item = QListWidgetItem(QFileIconProvider().icon(icon_type), _display_path(path, kind))
        item.setData(_PATH_ROLE, path)
        item.setData(_KIND_ROLE, kind)
        return item

    def show_auto_detected_change(self, _: int):
        # When one of the "Show Auto-detected" checkboxes changes state, re-populate the lists
        self._populate_attachment_lists()

    def _update_section_titles(self) -> None:
        """Shows each section's counts in its title."""
        for section in self._sections:
            section.group.setTitle(
                _format_section_title(
                    section.title,
                    auto=sum(len(c.auto_detected) for c in section.collections),
                    added=sum(len(c.added) for c in section.collections),
                    selected=len(section.list_widget.selectedItems()),
                )
            )

    def _remove_selected(self, section: _AttachmentSection) -> None:
        """Removes the selected items from the added attachments, never the auto-detected ones."""
        selected = [
            (item.data(_KIND_ROLE), item.data(_PATH_ROLE))
            for item in section.list_widget.selectedItems()
        ]
        unremoved_count = 0
        for collection in section.collections:
            paths = {path for kind, path in selected if kind == collection.kind}
            unremoved_count += len(collection.auto_detected.intersection(paths))
            collection.added.difference_update(paths)
        self._populate_attachment_lists()
        if unremoved_count:
            QMessageBox.warning(  # type: ignore[call-arg]
                self,
                "Some paths were not removed",
                f"The selected paths from the auto-detected list ({unremoved_count} items) were not removed.",
            )

    def _add_input_files(self) -> None:
        new_files, _ = QFileDialog.getOpenFileNames(
            self, "Select input files to attach to your job"
        )

        if new_files:
            paths = set(os.path.normpath(path) for path in new_files)
            paths.difference_update(self.auto_detected_attachments.input_filenames)
            self.attachments.input_filenames.update(paths)
            self._populate_attachment_lists()

    def _remove_selected_inputs(self) -> None:
        self._remove_selected(self._sections[0])

    def _add_input_directory(self) -> None:
        new_dir = QFileDialog.getExistingDirectory(self, "Select a directory to attach to your job")

        if new_dir:
            new_dir = os.path.normpath(new_dir)
            if new_dir not in self.auto_detected_attachments.input_directories:
                self.attachments.input_directories.add(new_dir)
                self._populate_attachment_lists()

    def _add_output_directory(self) -> None:
        new_dir = QFileDialog.getExistingDirectory(self, "Select an output directory of your job")

        if new_dir:
            new_dir = os.path.normpath(new_dir)
            if new_dir not in self.auto_detected_attachments.output_directories:
                self.attachments.output_directories.add(new_dir)
                self._populate_attachment_lists()

    def _remove_selected_output_directories(self) -> None:
        self._remove_selected(self._sections[1])

    def get_asset_references(self) -> AssetReferences:
        """
        Creates an asset_references object that can be saved as the
        asset_references.json|yaml file in a Job Bundle.
        """
        return self.auto_detected_attachments.union(self.attachments)

    def get_require_paths_exist(self) -> bool:
        """
        Returns the checkbox value of whether to allow empty paths or not.
        """
        return self.general_settings.require_paths_exist.isChecked()


class JobAttachmentsGeneralWidget(QWidget):
    """
    A Widget that contains general settings for a specific submission.
    """

    def __init__(self, parent: Optional[QWidget] = None) -> None:
        super().__init__(parent=parent)

        layout = QHBoxLayout(self)
        layout.setContentsMargins(0, 0, 0, 0)

        self.require_paths_exist = QCheckBox(tr("Require all input paths exist"), parent=self)
        layout.addWidget(self.require_paths_exist)


class JobAttachmentsControlsWidget(QWidget):
    """
    A Widget that contains buttons for the actions to add/remove files or directories
    in a job attachments list.

    Args:
        include_add_directory: Label the add button "Add files..." and add an
            "Add directory..." button beside it, for a list that holds both.
        add_text: The add button's label when there is no "Add directory..." button.
    """

    def __init__(
        self,
        parent: Optional[QWidget] = None,
        include_add_directory: bool = False,
        add_text: Optional[str] = None,
    ) -> None:
        super().__init__(parent=parent)

        layout = QHBoxLayout(self)
        configure_box(layout)

        if include_add_directory:
            add_text = tr("Add files...")
        self.add = QPushButton(add_text or tr("Add..."), parent=self)
        layout.addWidget(self.add)

        self.add_directory: Optional[QPushButton] = None
        if include_add_directory:
            self.add_directory = QPushButton(tr("Add directory..."), parent=self)
            layout.addWidget(self.add_directory)

        self.remove_selected = QPushButton(tr("Remove selected"), parent=self)
        layout.addWidget(self.remove_selected)

        layout.addStretch()

        self.show_auto_detected = QCheckBox(tr("Show auto-detected"), parent=self)
        self.show_auto_detected.setChecked(True)
        layout.addWidget(self.show_auto_detected)
