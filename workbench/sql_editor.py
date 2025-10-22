"""
Advanced SQL editor with syntax highlighting and query execution.
"""

import asyncio
import re
from typing import Any, Dict, List, Optional

from PyQt6.QtCore import (
    QAbstractTableModel,
    QModelIndex,
    Qt,
    QTimer,
    QVariant,
    pyqtSignal,
)
from PyQt6.QtGui import (
    QColor,
    QFont,
    QKeySequence,
    QSyntaxHighlighter,
    QTextCharFormat,
    QTextDocument,
)
from PyQt6.QtWidgets import (
    QHBoxLayout,
    QLabel,
    QMessageBox,
    QDialog,
    QPushButton,
    QSplitter,
    QTableWidget,
    QTableWidgetItem,
    QTabWidget,
    QTextEdit,
    QVBoxLayout,
    QWidget,
)

try:
    # Try to import QScintilla for advanced editing
    from PyQt6.Qsci import QsciAPIs, QsciLexerSQL, QsciScintilla

    QSCINTILLA_AVAILABLE = True
except ImportError:
    QSCINTILLA_AVAILABLE = False

from .database import QueryResult, QueryResultType, connection_manager


class SQLSyntaxHighlighter(QSyntaxHighlighter):
    """SQL syntax highlighter for QTextEdit"""

    def __init__(self, document: QTextDocument):
        super().__init__(document)
        self.setup_highlighting_rules()

    def setup_highlighting_rules(self):
        """Setup syntax highlighting rules"""
        self.highlighting_rules = []

        # Keywords
        keyword_format = QTextCharFormat()
        keyword_format.setForeground(QColor(0, 0, 255))
        keyword_format.setFontWeight(QFont.Weight.Bold)

        keywords = [
            "SELECT",
            "FROM",
            "WHERE",
            "INSERT",
            "UPDATE",
            "DELETE",
            "CREATE",
            "DROP",
            "ALTER",
            "TABLE",
            "INDEX",
            "VIEW",
            "AND",
            "OR",
            "NOT",
            "NULL",
            "IS",
            "IN",
            "LIKE",
            "JOIN",
            "LEFT",
            "RIGHT",
            "INNER",
            "OUTER",
            "ON",
            "GROUP",
            "BY",
            "ORDER",
            "HAVING",
            "LIMIT",
            "OFFSET",
            "DISTINCT",
            "AS",
            "CASE",
            "WHEN",
            "THEN",
            "ELSE",
            "END",
            "UNION",
            "ALL",
            "EXISTS",
            "BETWEEN",
            "ASC",
            "DESC",
        ]

        for keyword in keywords:
            pattern = f"\\b{keyword}\\b"
            self.highlighting_rules.append(
                (re.compile(pattern, re.IGNORECASE), keyword_format)
            )

        # String literals
        string_format = QTextCharFormat()
        string_format.setForeground(QColor(163, 21, 21))
        self.highlighting_rules.append((re.compile(r"'[^']*'"), string_format))
        self.highlighting_rules.append((re.compile(r'"[^"]*"'), string_format))

        # Numbers
        number_format = QTextCharFormat()
        number_format.setForeground(QColor(0, 128, 0))
        self.highlighting_rules.append((re.compile(r"\b\d+\.?\d*\b"), number_format))

        # Comments
        comment_format = QTextCharFormat()
        comment_format.setForeground(QColor(128, 128, 128))
        comment_format.setFontItalic(True)

        # Single line comments
        self.highlighting_rules.append((re.compile(r"--[^\n]*"), comment_format))
        self.highlighting_rules.append((re.compile(r"#[^\n]*"), comment_format))

        # Multi-line comments
        self.highlighting_rules.append(
            (re.compile(r"/\*.*?\*/", re.DOTALL), comment_format)
        )

    def highlightBlock(self, text: str):
        """Apply highlighting to a block of text"""
        for pattern, format in self.highlighting_rules:
            for match in pattern.finditer(text):
                start, end = match.span()
                self.setFormat(start, end - start, format)


class SQLEditor(QWidget):
    """SQL editor widget with syntax highlighting"""

    query_executed = pyqtSignal(QueryResult)

    def __init__(self, connection_name: Optional[str] = None):
        super().__init__()
        self.connection_name = connection_name
        self.setup_ui()
        self.results_widget.query_executed.connect(self.execute_update_query)

    def setup_ui(self):
        """Setup the SQL editor UI"""
        layout = QVBoxLayout(self)

        # Toolbar
        toolbar_layout = QHBoxLayout()

        self.execute_btn = QPushButton("Execute")
        self.execute_btn.setShortcut(QKeySequence("Ctrl+Return"))
        self.execute_btn.clicked.connect(self.execute_query)

        self.execute_current_btn = QPushButton("Execute Current")
        self.execute_current_btn.setShortcut(QKeySequence("Ctrl+Shift+Return"))
        self.execute_current_btn.clicked.connect(self.execute_current_statement)

        self.stop_btn = QPushButton("Stop")
        self.stop_btn.setEnabled(False)

        toolbar_layout.addWidget(self.execute_btn)
        toolbar_layout.addWidget(self.execute_current_btn)
        toolbar_layout.addWidget(self.stop_btn)
        toolbar_layout.addStretch()

        # Connection selector
        self.connection_label = QLabel("No connection")
        toolbar_layout.addWidget(self.connection_label)

        layout.addLayout(toolbar_layout)

        # Main splitter
        self.splitter = QSplitter(Qt.Orientation.Vertical)
        layout.addWidget(self.splitter)

        # SQL Editor
        if QSCINTILLA_AVAILABLE:
            self.editor = QsciScintilla()
            self.setup_qscintilla_editor()
        else:
            self.editor = QTextEdit()
            self.setup_basic_editor()

        self.splitter.addWidget(self.editor)

        # Results area
        self.results_widget = SQLResultsWidget()
        self.splitter.addWidget(self.results_widget)

        # Set initial splitter sizes
        self.splitter.setSizes([400, 300])

        # Update connection display
        self.update_connection_display()

    def setup_qscintilla_editor(self):
        """Setup QScintilla editor with advanced features"""
        # Set lexer for SQL syntax highlighting
        lexer = QsciLexerSQL()
        self.editor.setLexer(lexer)

        # Configure editor
        self.editor.setFont(QFont("Consolas", 10))
        self.editor.setTabWidth(4)
        self.editor.setIndentationsUseTabs(False)
        self.editor.setAutoIndent(True)
        self.editor.setBraceMatching(QsciScintilla.BraceMatch.SloppyBraceMatch)

        # Line numbers
        self.editor.setMarginType(0, QsciScintilla.MarginType.NumberMargin)
        self.editor.setMarginWidth(0, "0000")
        self.editor.setMarginLineNumbers(0, True)

        # Current line highlighting
        self.editor.setCaretLineVisible(True)
        self.editor.setCaretLineBackgroundColor(QColor("#ffe4e1"))

        # Set up auto-completion
        api = QsciAPIs(lexer)

        # Add SQL keywords and functions for auto-completion
        sql_keywords = [
            "SELECT",
            "FROM",
            "WHERE",
            "INSERT",
            "UPDATE",
            "DELETE",
            "CREATE TABLE",
            "DROP TABLE",
            "ALTER TABLE",
            "INDEX",
            "SUM",
            "COUNT",
            "AVG",
            "MIN",
            "MAX",
            "GROUP BY",
            "ORDER BY",
            "LEFT JOIN",
            "RIGHT JOIN",
            "INNER JOIN",
            "OUTER JOIN",
        ]

        for keyword in sql_keywords:
            api.add(keyword)

        api.prepare()

        # Enable auto-completion
        self.editor.setAutoCompletionSource(QsciScintilla.AutoCompletionSource.AcsAll)
        self.editor.setAutoCompletionThreshold(2)

    def setup_basic_editor(self):
        """Setup basic QTextEdit with syntax highlighting"""
        self.editor.setFont(QFont("Consolas", 10))

        # Apply syntax highlighter
        self.highlighter = SQLSyntaxHighlighter(self.editor.document())

        # Set placeholder
        self.editor.setPlaceholderText("-- Enter your SQL query here...")

    def set_connection(self, connection_name: str):
        """Set the database connection for this editor"""
        self.connection_name = connection_name
        self.update_connection_display()

    def update_connection_display(self):
        """Update connection display"""
        if self.connection_name:
            connection = connection_manager.get_connection(self.connection_name)
            if connection and connection.is_connected:
                db_name = "Unknown"
                if hasattr(connection, "profile") and connection.profile.default_schema:
                    db_name = connection.profile.default_schema
                elif (
                    hasattr(connection, "profile")
                    and connection.profile.database_type.name == "POSTGRESQL"
                ):
                    db_name = "postgres"  # Default for PostgreSQL

                self.connection_label.setText(
                    f"Connected: {self.connection_name} ({db_name})"
                )
                self.execute_btn.setEnabled(True)
                self.execute_current_btn.setEnabled(True)
            else:
                self.connection_label.setText(f"Disconnected: {self.connection_name}")
                self.execute_btn.setEnabled(False)
                self.execute_current_btn.setEnabled(False)
        else:
            self.connection_label.setText("No connection")
            self.execute_btn.setEnabled(False)
            self.execute_current_btn.setEnabled(False)

    def get_current_text(self) -> str:
        """Get text from editor"""
        if hasattr(self.editor, "text"):  # QsciScintilla
            return self.editor.text()
        else:  # QTextEdit
            return self.editor.toPlainText()

    def set_text(self, text: str):
        """Set text in editor"""
        if hasattr(self.editor, "setText"):  # QsciScintilla
            self.editor.setText(text)
        else:  # QTextEdit
            self.editor.setPlainText(text)

    def get_selected_text(self) -> str:
        """Get selected text from editor"""
        if hasattr(self.editor, "selectedText"):  # QsciScintilla
            return self.editor.selectedText()
        else:  # QTextEdit
            cursor = self.editor.textCursor()
            return cursor.selectedText()

    def execute_query(self):
        """Execute all SQL in the editor"""
        sql = self.get_current_text().strip()
        if not sql:
            return

        self._execute_sql(sql)

    def execute_current_statement(self):
        """Execute current SQL statement"""
        selected = self.get_selected_text().strip()
        if selected:
            self._execute_sql(selected)
        else:
            # Try to find current statement
            sql = self.get_current_text().strip()
            if sql:
                self._execute_sql(sql)

    def _execute_sql(self, sql: str):
        """Execute SQL query"""
        if not self.connection_name:
            QMessageBox.warning(
                self, "No Connection", "Please select a database connection."
            )
            return

        connection = connection_manager.get_connection(self.connection_name)
        if not connection or not connection.is_connected:
            QMessageBox.warning(
                self, "Not Connected", "Database connection is not established."
            )
            return

        # Disable buttons during execution
        self.execute_btn.setEnabled(False)
        self.execute_current_btn.setEnabled(False)
        self.stop_btn.setEnabled(True)

        # Execute in thread (simplified - in real app would use proper async)
        QTimer.singleShot(100, lambda: self._execute_sql_real(sql))

    def _execute_sql_real(self, sql: str):
        """Actually execute SQL query against database"""
        try:
            connection = connection_manager.get_connection(self.connection_name)
            if not connection or not connection.is_connected:
                error_result = QueryResult(
                    result_type=QueryResultType.ERROR,
                    error_message="Database connection is not available",
                    execution_time=0.0,
                )
                self.results_widget.show_result(error_result)
                return

            # Execute the query using the real database connection
            loop = asyncio.new_event_loop()
            asyncio.set_event_loop(loop)

            try:
                result = loop.run_until_complete(
                    connection.execute_query(sql, fetch_results=True)
                )
            finally:
                loop.close()

            # Show result in UI
            self.results_widget.show_result(result, sql, self.connection_name)
            self.query_executed.emit(result)

        except Exception as e:
            error_result = QueryResult(
                result_type=QueryResultType.ERROR,
                error_message=f"Query execution failed: {str(e)}",
                execution_time=0.0,
            )
            self.results_widget.show_result(error_result)

        finally:
            # Re-enable buttons after execution
            self.execute_btn.setEnabled(True)
            self.execute_current_btn.setEnabled(True)
            self.stop_btn.setEnabled(False)

    def execute_update_query(self, sql: str):
        """Execute update query"""
        self._execute_sql_real(sql, fetch_results=False)


class ResultTableModel(QAbstractTableModel):
    """Table model for query results"""

    def __init__(self, data: List[Dict[str, Any]], columns: List[Dict[str, Any]]):
        super().__init__()
        self._data = data
        self._columns = columns

    def rowCount(self, parent=QModelIndex()):
        return len(self._data)

    def columnCount(self, parent=QModelIndex()):
        return len(self._columns)

    def data(self, index: QModelIndex, role=Qt.ItemDataRole.DisplayRole):
        if not index.isValid():
            return QVariant()

        if role == Qt.ItemDataRole.DisplayRole:
            row = self._data[index.row()]
            column_name = self._columns[index.column()]["name"]
            return str(row.get(column_name, ""))

        return QVariant()

    def headerData(
        self,
        section: int,
        orientation: Qt.Orientation,
        role=Qt.ItemDataRole.DisplayRole,
    ):
        if (
            orientation == Qt.Orientation.Horizontal
            and role == Qt.ItemDataRole.DisplayRole
        ):
            return self._columns[section]["name"]

        if (
            orientation == Qt.Orientation.Vertical
            and role == Qt.ItemDataRole.DisplayRole
        ):
            return str(section + 1)

        return QVariant()


class SQLResultsWidget(QWidget):
    """Widget for displaying SQL query results"""

    query_executed = pyqtSignal(str)

    def __init__(self):
        super().__init__()
        self.changed_rows = set()
        self.setup_ui()

    def setup_ui(self):
        """Setup results widget UI"""
        layout = QVBoxLayout(self)

        # Results tabs
        self.tab_widget = QTabWidget()
        layout.addWidget(self.tab_widget)

        # Status bar
        status_layout = QHBoxLayout()
        self.status_label = QLabel("Ready")

        # Copy button for status text
        self.copy_status_btn = QPushButton("📋")  # Copy emoji as icon
        self.copy_status_btn.setToolTip("Copy status text to clipboard")
        self.copy_status_btn.setFixedSize(24, 20)
        self.copy_status_btn.clicked.connect(self.copy_status_to_clipboard)

        self.save_button = QPushButton("Save")
        self.save_button.clicked.connect(self.save_changes)
        self.save_button.setVisible(False)
        self.save_button.setEnabled(False)

        self.row_count_label = QLabel("")
        self.execution_time_label = QLabel("")

        status_layout.addWidget(self.status_label)
        status_layout.addWidget(self.copy_status_btn)
        status_layout.addWidget(self.save_button)
        status_layout.addStretch()
        status_layout.addWidget(self.row_count_label)
        status_layout.addWidget(self.execution_time_label)

        layout.addLayout(status_layout)

    def copy_status_to_clipboard(self):
        """Copy the current status text to clipboard"""
        status_text = self.status_label.text()
        if status_text and status_text != "Ready":
            from PyQt6.QtWidgets import QApplication

            clipboard = QApplication.clipboard()
            clipboard.setText(status_text)

    def show_result(
        self, result: QueryResult, sql: str = "", connection_name: str = ""
    ):
        """Display query result"""
        self.clear_results()
        self.sql = sql
        self.connection_name = connection_name

        if result.result_type == QueryResultType.RESULTSET:
            self.show_resultset(result)
        elif result.result_type == QueryResultType.UPDATE:
            self.show_update_result(result)
        elif result.result_type == QueryResultType.ERROR:
            self.show_error(result)

    def show_resultset(self, result: QueryResult):
        """Display SELECT query results"""
        if not result.data or not result.columns:
            self.status_label.setText("Query returned no results")
            self.copy_status_btn.setVisible(True)
            return

        # Create table widget
        table = QTableWidget()
        table.setRowCount(len(result.data))
        table.setColumnCount(len(result.columns))

        # Set headers
        headers = [col["name"] for col in result.columns]
        table.setHorizontalHeaderLabels(headers)

        # Populate data
        for row_idx, row_data in enumerate(result.data):
            for col_idx, column in enumerate(result.columns):
                col_name = column["name"]
                value = row_data.get(col_name, "")
                item = QTableWidgetItem(str(value))
                table.setItem(row_idx, col_idx, item)

        # Configure table
        table.resizeColumnsToContents()
        table.setAlternatingRowColors(True)
        table.setSelectionBehavior(QTableWidget.SelectionBehavior.SelectRows)

        # Check if editable
        self.table_name = self.extract_table_name(self.sql)
        self.result = result
        self.table = table
        if self.table_name and result.primary_keys:
            table.setEditTriggers(
                QTableWidget.EditTrigger.DoubleClicked
                | QTableWidget.EditTrigger.EditKeyPressed
            )
            self.original_data = [row.copy() for row in result.data]
            self.changed_rows = set()
            table.itemChanged.connect(self.on_item_changed)
            self.save_button.setVisible(True)
        else:
            self.save_button.setVisible(False)

        # Add to tabs
        self.tab_widget.addTab(table, "Result")

        # Update status
        self.row_count_label.setText(f"{len(result.data)} rows")
        self.execution_time_label.setText(f"{result.execution_time:.3f}s")
        self.status_label.setText(
            f"Query executed successfully - {len(result.data)} rows returned"
        )
        self.copy_status_btn.setVisible(True)

    def show_update_result(self, result: QueryResult):
        """Display UPDATE/INSERT/DELETE results"""
        message = result.message or f"{result.affected_rows} rows affected"

        # Update status
        self.execution_time_label.setText(f"{result.execution_time:.3f}s")
        self.status_label.setText(f"Query executed successfully - {message}")
        self.copy_status_btn.setVisible(True)

    def show_error(self, result: QueryResult):
        """Display error message"""
        error_msg = f"Error: {result.error_message}"
        if result.error_code:
            error_msg = f"Error {result.error_code}: {result.error_message}"

        self.status_label.setText(f"Query failed - {error_msg}")
        self.copy_status_btn.setVisible(True)

        if result.execution_time:
            self.execution_time_label.setText(f"{result.execution_time:.3f}s")

    def extract_table_name(self, sql: str) -> str:
        """Extract table name from SQL query"""
        import re

        match = re.search(r"FROM\s+(\w+)", sql, re.IGNORECASE)
        if match:
            return match.group(1)
        return ""

    def on_item_changed(self, item):
        """Handle item change in table"""
        row = item.row()
        self.changed_rows.add(row)
        self.save_button.setEnabled(True)

    def save_changes(self):
        """Generate and show update SQL"""
        if not self.changed_rows:
            return

        updates = []
        for row_idx in self.changed_rows:
            original = self.original_data[row_idx]
            current = {}
            for col_idx in range(self.table.columnCount()):
                item = self.table.item(row_idx, col_idx)
                col_name = self.result.columns[col_idx]["name"]
                current[col_name] = item.text() if item else ""

            # Build WHERE
            where_parts = []
            for pk in self.result.primary_keys:
                val = original[pk]
                where_parts.append(f"{pk} = '{val}'")
            where = " AND ".join(where_parts)

            # Build SET
            set_parts = []
            for col, val in current.items():
                orig_val = str(original.get(col, ""))
                if val != orig_val:
                    set_parts.append(f"{col} = '{val}'")
            if set_parts:
                update = f"UPDATE {self.table_name} SET {', '.join(set_parts)} WHERE {where};"
                updates.append(update)

        sql_text = "\n".join(updates)

        dialog = QDialog(self)
        dialog.setWindowTitle("Confirm Updates")
        layout = QVBoxLayout(dialog)
        text_edit = QTextEdit(sql_text)
        text_edit.setReadOnly(True)
        layout.addWidget(text_edit)

        buttons = QHBoxLayout()
        execute_btn = QPushButton("Execute")
        execute_btn.clicked.connect(lambda: self.execute_updates(updates, dialog))
        cancel_btn = QPushButton("Cancel")
        cancel_btn.clicked.connect(dialog.close)
        buttons.addWidget(execute_btn)
        buttons.addWidget(cancel_btn)
        layout.addLayout(buttons)

        dialog.exec()

    def execute_updates(self, updates, dialog):
        """Execute the update queries"""
        for update in updates:
            self.query_executed.emit(update)
        dialog.close()
        self.save_button.setEnabled(False)
        self.changed_rows.clear()

    def clear_results(self):
        """Clear all results"""
        self.tab_widget.clear()
        self.row_count_label.clear()
        self.execution_time_label.clear()
        self.status_label.setText("Ready")
        self.copy_status_btn.setVisible(False)
        self.save_button.setVisible(False)
        self.save_button.setEnabled(False)
        self.changed_rows.clear()
