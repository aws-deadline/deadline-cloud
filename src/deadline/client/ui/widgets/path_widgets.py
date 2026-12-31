# Copyright Amazon.com, Inc. or its affiliates. All Rights Reserved.

__all__ = ["DirectoryPickerWidget", "InputFilePickerWidget", "OutputFilePickerWidget"]

import os
from typing import Any, Optional

from qtpy.QtCore import Qt, Signal
from qtpy.QtWidgets import (  # pylint: disable=import-error; type: ignore
    QFileDialog,
    QHBoxLayout,
    QLineEdit,
    QPushButton,
    QWidget,
)

from ..._path_utils import is_path_contained, is_uri
from .._utils import block_signals, tr


def _collapse_user_dir(path: str, *, path_module: Any = None) -> str:
    """Rewrite a path inside the user's home directory to the ``~`` spelling.

    Containment is by component, not by string prefix: with a home directory of
    ``C:\\Users\\bob``, ``C:\\Users\\bobby\\scene.ma`` is not inside it. Slicing by the home
    directory's length kept such a path and ate the first character of what followed, and
    where the remainder then started with a separator ``join("~", ...)`` discarded the
    ``~`` and returned an unrelated absolute path. The config dialog writes this text
    straight into ``job_history_dir`` and ``job_bundle_default_directory``, so a wrong
    answer here is persisted.
    """
    path_module = path_module or os.path
    home_dir = path_module.expanduser("~")
    if not is_path_contained(path, home_dir, path_module=path_module):
        return path
    relative = path_module.relpath(path, home_dir)
    if relative == path_module.curdir:
        return "~"
    return path_module.join("~", relative)


def _normalize_path_text(path: str, *, collapse_user_dir: bool = False) -> str:
    """The text a path picker shows for a path it is given, as opposed to one typed into it.
    A URI, which OpenJD's EXPR extension allows as a path value, is kept as it is."""
    if path and not is_uri(path):
        path = os.path.normpath(path)
        if collapse_user_dir:
            path = _collapse_user_dir(path, path_module=os.path)
    return path


def _browse_button(text: str, edit: QLineEdit) -> QPushButton:
    """A narrow button as tall as the edit it browses for."""
    button = QPushButton(text)
    # Some styles (macOS) pad push buttons for layout; take only the drawn size.
    button.setAttribute(Qt.WA_LayoutUsesWidgetRect)
    button.setFixedSize(30, edit.sizeHint().height())
    return button


class _FileWidget(QWidget):
    # Emitted when the file changes
    path_changed = Signal(str)

    def __init__(
        self,
        initial_filename: str,
        file_label: str,
        filter: str,
        selected_filter: str,
        collapse_user_dir: bool,
        parent,
    ):
        super().__init__(parent)
        self._build_ui()
        with block_signals(self.filename_edit):
            self.filename_edit.setText(initial_filename)
        self.file_label = file_label
        self.filter = filter
        self.selected_filter = selected_filter
        self.collapse_user_dir = collapse_user_dir

    def _build_ui(self):
        self.filename_edit = QLineEdit(parent=self)
        layout = QHBoxLayout()
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self.filename_edit)
        self.choose_file_button = _browse_button(tr("..."), self.filename_edit)
        layout.addWidget(self.choose_file_button)
        self.filename_edit.editingFinished.connect(self.on_filename_edited)
        self.choose_file_button.clicked.connect(self.on_choose_file)
        self.setLayout(layout)

    def text(self) -> str:
        """
        Gets the current directory value.
        """
        return self.filename_edit.text()

    def setText(self, filename):
        """Sets the current directory value"""
        filename = _normalize_path_text(filename, collapse_user_dir=self.collapse_user_dir)

        with block_signals(self.filename_edit):
            self.filename_edit.setText(filename)

        self.path_changed.emit(filename)

    def on_filename_edited(self):
        self.path_changed.emit(self.text())

    def on_choose_file(self):
        filename = self.filename_edit.text()
        # The dialog cannot browse a URI, so it starts in the current directory instead.
        filename = "." if is_uri(filename) else os.path.expanduser(filename) or "."

        filename = self.file_dialog(self, f"Choose {self.file_label}", filename)

        if filename:
            self.setText(filename)


class InputFilePickerWidget(_FileWidget):
    """
    A LineEdit + File Picker button, for choosing an input file.

    If it is in the user's home directory, the value is shortened to
    `~/<subdir...>`.

    The caller can listen to the path_changed signal to be
    notified of modifications.

    Args:
        initial_filename (str): The filename to show initially.
        file_label (str): The name of the file for GUI messages.
                For example, "Input Scene File".
        filter (str): Selects file types. E.g. "Images (*.png *.xpm *.jpg)" for
                      a single filter, or for multiple filters,
                      "Images (*.png *.xpm *.jpg);;Text files (*.txt);;XML files (*.xml)".
        selected_filter (str): Chooses which filter to show by default.
        collapse_user_dir (bool): Whether to collapse the user home directory to "~" or not.
    """

    def __init__(
        self,
        *,
        initial_filename: str,
        file_label: str,
        filter: str,
        selected_filter: str,
        collapse_user_dir: bool = False,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(
            initial_filename, file_label, filter, selected_filter, collapse_user_dir, parent
        )

    def file_dialog(self, parent, caption, dir):
        filename, selected_filter = QFileDialog.getOpenFileName(
            parent,
            caption,
            dir,
            self.filter,
            self.selected_filter,
        )
        self.selected_filter = selected_filter
        return filename


class OutputFilePickerWidget(_FileWidget):
    """
    A LineEdit + File Picker button, for choosing an output file.

    If it is in the user's home directory, the value is shortened to
    `~/<subdir...>`.

    The caller can listen to the path_changed signal to be
    notified of modifications.

    Args:
        initial_filename (str): The filename to show initially.
        file_label (str): The name of the file for GUI messages.
                For example, "Render Output Image".
        filter (str): Selects file types. E.g. "Images (*.png *.xpm *.jpg)" for
                      a single filter, or for multiple filters,
                      "Images (*.png *.xpm *.jpg);;Text files (*.txt);;XML files (*.xml)".
        selected_filter (str): Chooses which filter to show by default.
        collapse_user_dir (bool): Whether to collapse the user home directory to "~" or not.
    """

    def __init__(
        self,
        *,
        initial_filename: str,
        file_label: str,
        filter: str,
        selected_filter: str,
        collapse_user_dir: bool = False,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(
            initial_filename, file_label, filter, selected_filter, collapse_user_dir, parent
        )

    def file_dialog(self, parent, caption, dir):
        filename, selected_filter = QFileDialog.getSaveFileName(
            parent,
            caption,
            dir,
            self.filter,
            self.selected_filter,
        )
        self.selected_filter = selected_filter
        return filename


def _nearest_existing_directory(path: str) -> str:
    """Return ``path`` or its closest existing ancestor, falling back to the home directory."""
    path = os.path.abspath(path)
    while not os.path.isdir(path):
        parent = os.path.dirname(path)
        if parent == path:
            return os.path.expanduser("~")
        path = parent
    return path


class DirectoryPickerWidget(QWidget):
    """
    A LineEdit + Directory Picker button, for choosing a directory.

    If it is in the user's home directory, the value is shortened to
    `~/<subdir...>`.

    The caller can listen to the path_changed signal to be
    notified of modifications.

    Args:
        initial_directory (str): The directory to show initially.
        directory_label (str): The name of the directory for GUI messages.
                For example, "Job History Dir".
        collapse_user_dir (bool): Whether to collapse the user home directory to "~" or not.
        create_missing_directory (bool): Whether the chooser button creates a missing
                directory so the chooser can start there. If False, or if creating it
                fails, the chooser starts at the nearest existing ancestor instead.
    """

    # Emitted when the directory changes
    path_changed = Signal(str)

    def __init__(
        self,
        *,
        initial_directory: str,
        directory_label: str,
        collapse_user_dir: bool = False,
        create_missing_directory: bool = True,
        parent: Optional[QWidget] = None,
    ):
        super().__init__(parent)
        self._build_ui()
        with block_signals(self.directory_edit):
            self.directory_edit.setText(initial_directory)
        self.directory_label = directory_label
        self.collapse_user_dir = collapse_user_dir
        self.create_missing_directory = create_missing_directory

    def _build_ui(self):
        self.directory_edit = QLineEdit(parent=self)
        layout = QHBoxLayout()
        layout.setContentsMargins(0, 0, 0, 0)
        layout.addWidget(self.directory_edit)
        self.choose_directory_button = _browse_button("...", self.directory_edit)
        layout.addWidget(self.choose_directory_button)
        self.directory_edit.editingFinished.connect(self.on_directory_edited)
        self.choose_directory_button.clicked.connect(self.on_choose_directory)
        self.setLayout(layout)

    def text(self) -> str:
        """
        Gets the current directory value.
        """
        return self.directory_edit.text()

    def setText(self, directory):
        """Sets the current directory value"""
        directory = _normalize_path_text(directory, collapse_user_dir=self.collapse_user_dir)

        with block_signals(self.directory_edit):
            self.directory_edit.setText(directory)

        self.path_changed.emit(directory)

    def on_directory_edited(self):
        self.path_changed.emit(self.text())

    def on_choose_directory(self):
        directory = self.directory_edit.text()
        # The dialog cannot browse a URI, so it starts in the current directory instead.
        directory = "." if is_uri(directory) else os.path.expanduser(directory) or "."

        if not os.path.isdir(directory):
            directory = self._prepare_start_directory(directory)

        directory = QFileDialog.getExistingDirectory(
            self,
            f"Choose {self.directory_label}",
            directory,
            QFileDialog.ShowDirsOnly | QFileDialog.DontResolveSymlinks,
        )

        if directory:
            self.setText(directory)

    def _prepare_start_directory(self, directory: str) -> str:
        """Return a directory for the chooser to start in, creating ``directory`` if allowed."""
        if self.create_missing_directory:
            try:
                os.makedirs(directory)
                return directory
            except OSError:
                pass
        return _nearest_existing_directory(directory)
