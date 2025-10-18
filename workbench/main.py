"""
Main application entry point for SQL Workbench.
"""

import asyncio
import logging
import sys
import urllib.request
from pathlib import Path
from typing import Optional

from PyQt6.QtCore import QRectF, Qt, QTimer, QtMsgType, qInstallMessageHandler
from PyQt6.QtGui import QColor, QFont, QFontDatabase, QIcon, QPainter, QPalette, QPixmap
from PyQt6.QtWidgets import QApplication, QMessageBox, QSplashScreen

from .config import settings
from .credentials import CredentialManager
from .gui import MainWindow


def setup_logging():
    """Setup application logging"""
    log_dir = settings.config_dir / "logs"
    log_dir.mkdir(exist_ok=True)

    log_file = log_dir / "workbench.log"

    logging.basicConfig(
        level=logging.DEBUG,
        format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
        handlers=[logging.FileHandler(log_file), logging.StreamHandler(sys.stdout)],
    )

    # Setup Qt message handler
    def qt_message_handler(mode: QtMsgType, context, message: str):
        if mode == QtMsgType.QtDebugMsg:
            logging.debug(f"Qt: {message}")
        elif mode == QtMsgType.QtWarningMsg:
            logging.warning(f"Qt: {message}")
        elif mode == QtMsgType.QtCriticalMsg:
            logging.error(f"Qt: {message}")
        elif mode == QtMsgType.QtFatalMsg:
            logging.critical(f"Qt: {message}")

    qInstallMessageHandler(qt_message_handler)


def setup_application_style(app: QApplication):
    """Setup application appearance and styling"""
    # Set application properties
    app.setApplicationName("MySQL Workbench Python")
    app.setApplicationVersion("1.0.0")
    app.setOrganizationName("MySQL Workbench Python Team")
    app.setOrganizationDomain("mysql-workbench-python.org")

    # Set default font
    # Ensure Roboto is available if requested as default
    try:
        font_name = settings.editor.font_family
        if font_name and font_name.lower() == "roboto":
            # Check for bundled font file
            fonts_dir = Path(__file__).parent / "resources" / "fonts"
            fonts_dir.mkdir(parents=True, exist_ok=True)

            # Prefer variable fonts if present (look for filenames containing 'Variable')
            registered = False
            try:
                candidates = list(fonts_dir.glob("Roboto*.ttf"))
                # Prefer variable fonts
                var_fonts = [
                    p
                    for p in candidates
                    if "Variable" in p.name or "variable" in p.name
                ]
                chosen = (
                    var_fonts[0]
                    if var_fonts
                    else (candidates[0] if candidates else None)
                )

                if chosen and chosen.exists():
                    try:
                        id_ = QFontDatabase.addApplicationFont(str(chosen))
                        if id_ != -1:
                            families = QFontDatabase.applicationFontFamilies(id_)
                            logging.info(
                                f"Registered font families from {chosen}: {families}"
                            )
                            registered = True
                    except Exception as e:
                        logging.warning(f"Failed to register Roboto font {chosen}: {e}")

                # If no local fonts found, fallback to downloading the regular Roboto TTF
                if not registered:
                    roboto_path = fonts_dir / "Roboto-Regular.ttf"
                    if not roboto_path.exists():
                        try:
                            url = "https://raw.githubusercontent.com/google/fonts/main/apache/roboto/Roboto-Regular.ttf"
                            logging.info(
                                f"Downloading Roboto font from {url} to {roboto_path}"
                            )
                            urllib.request.urlretrieve(url, str(roboto_path))
                            logging.info("Roboto font downloaded successfully")
                        except Exception as e:
                            logging.warning(f"Failed to download Roboto font: {e}")

                    if roboto_path.exists():
                        try:
                            id_ = QFontDatabase.addApplicationFont(str(roboto_path))
                            if id_ != -1:
                                families = QFontDatabase.applicationFontFamilies(id_)
                                logging.info(f"Registered font families: {families}")
                                registered = True
                        except Exception as e:
                            logging.warning(f"Failed to register Roboto font: {e}")
            except Exception as e:
                logging.debug(f"Font registration scan failed: {e}")

    except Exception:
        pass

    font = QFont(settings.editor.font_family, settings.editor.font_size)
    app.setFont(font)

    # Apply theme if specified
    # Support an optional 'material' theme that loads a QSS file
    try:
        qss_path = Path(__file__).parent / "resources" / "material.qss"
        if settings.ui.theme == "material" and qss_path.exists():
            with open(qss_path, "r", encoding="utf-8") as f:
                qss = f.read()
                app.setStyleSheet(qss)
                return

        # Support a light material variant
        qss_light_path = Path(__file__).parent / "resources" / "material_light.qss"
        if settings.ui.theme == "material_light" and qss_light_path.exists():
            with open(qss_light_path, "r", encoding="utf-8") as f:
                qss = f.read()
                app.setStyleSheet(qss)
                return
    except Exception:
        # If stylesheet fails to load, fall back to palette themes
        pass

    if settings.ui.theme == "dark":
        apply_dark_theme(app)
    elif settings.ui.theme == "light":
        apply_light_theme(app)
    # "system" theme uses default system colors


def apply_dark_theme(app: QApplication):
    """Apply dark theme to application"""
    palette = QPalette()

    # Window colors
    palette.setColor(QPalette.ColorRole.Window, QColor(53, 53, 53))
    palette.setColor(QPalette.ColorRole.WindowText, QColor(255, 255, 255))

    # Base colors (input fields)
    palette.setColor(QPalette.ColorRole.Base, QColor(25, 25, 25))
    palette.setColor(QPalette.ColorRole.AlternateBase, QColor(53, 53, 53))

    # Text colors
    palette.setColor(QPalette.ColorRole.Text, QColor(255, 255, 255))

    # Button colors
    palette.setColor(QPalette.ColorRole.Button, QColor(53, 53, 53))
    palette.setColor(QPalette.ColorRole.ButtonText, QColor(255, 255, 255))

    # Highlight colors
    palette.setColor(QPalette.ColorRole.Highlight, QColor(42, 130, 218))
    palette.setColor(QPalette.ColorRole.HighlightedText, QColor(0, 0, 0))

    app.setPalette(palette)


def apply_light_theme(app: QApplication):
    """Apply light theme to application"""
    # Light theme uses mostly default colors with some tweaks
    palette = QPalette()

    # Slightly off-white background
    palette.setColor(QPalette.ColorRole.Window, QColor(248, 248, 248))
    palette.setColor(QPalette.ColorRole.Base, QColor(255, 255, 255))

    app.setPalette(palette)


class Application(QApplication):
    """Main application class"""

    def __init__(self, argv):
        super().__init__(argv)

        self.main_window: Optional[MainWindow] = None
        self.splash: Optional[QSplashScreen] = None

        # Setup application
        setup_logging()
        setup_application_style(self)
        self.setup_application_icon()

        # Install exception handler
        sys.excepthook = self.exception_handler

    def setup_application_icon(self):
        """Setup application icon"""
        try:
            # Use the new database SVG icon
            icon_path = Path(__file__).parent / "resources" / "database_icon.svg"
            if icon_path.exists():
                # Load SVG icon and render to different sizes for proper icon display
                from PyQt6.QtSvg import QSvgRenderer

                renderer = QSvgRenderer(str(icon_path))
                if renderer.isValid():
                    icon = QIcon()

                    # Render icon at multiple sizes for different contexts
                    sizes = [16, 24, 32, 48, 64, 128, 256]
                    for size in sizes:
                        pixmap = QPixmap(size, size)
                        pixmap.fill(Qt.GlobalColor.transparent)

                        painter = QPainter(pixmap)
                        painter.setRenderHint(QPainter.RenderHint.Antialiasing)
                        painter.setRenderHint(QPainter.RenderHint.SmoothPixmapTransform)

                        # Render SVG to pixmap
                        renderer.render(painter)
                        painter.end()

                        icon.addPixmap(pixmap)

                    self.setWindowIcon(icon)
                    logging.info(f"Database application icon loaded from: {icon_path}")
                else:
                    logging.warning(f"Invalid SVG icon at: {icon_path}")
            else:
                logging.warning(f"Database icon not found at: {icon_path}")
        except Exception as e:
            logging.error(f"Failed to load application icon: {e}")

    def show_splash_screen(self):
        """Show application splash screen"""
        # Create splash screen with database icon
        splash_pixmap = QPixmap(400, 200)
        splash_pixmap.fill(QColor(42, 130, 218))

        # Load and draw the database icon
        try:
            icon_path = Path(__file__).parent / "resources" / "database_icon.svg"
            if icon_path.exists():
                # Load SVG icon
                from PyQt6.QtSvg import QSvgRenderer

                renderer = QSvgRenderer(str(icon_path))
                if renderer.isValid():
                    # Create a painter to draw on the pixmap
                    from PyQt6.QtGui import QPainter

                    painter = QPainter(splash_pixmap)
                    painter.setRenderHint(QPainter.RenderHint.Antialiasing)

                    # Calculate icon size and position (centered, taking up most of the height)
                    icon_size = min(
                        150, splash_pixmap.height() - 60
                    )  # Leave space for text
                    icon_rect = QRectF(
                        (splash_pixmap.width() - icon_size) // 2,
                        20,
                        icon_size,
                        icon_size,
                    )

                    # Draw the SVG icon
                    renderer.render(painter, icon_rect)
                    painter.end()
                    logging.info(f"Database icon loaded for splash screen: {icon_path}")
                else:
                    logging.warning(f"Invalid SVG icon at: {icon_path}")
            else:
                logging.warning(f"Database icon not found at: {icon_path}")
        except Exception as e:
            logging.error(f"Failed to load database icon for splash screen: {e}")

        self.splash = QSplashScreen(splash_pixmap)
        self.splash.setWindowFlags(
            Qt.WindowType.WindowStaysOnTopHint | Qt.WindowType.SplashScreen
        )

        # Add text to splash screen (positioned below the icon)
        self.splash.showMessage(
            """
SQL Workbench
Version 1.0.0

Loading...
            """,
            Qt.AlignmentFlag.AlignCenter | Qt.AlignmentFlag.AlignBottom,
            QColor(255, 255, 255),
        )

        self.splash.show()
        self.processEvents()

    def hide_splash_screen(self):
        """Hide splash screen"""
        if self.splash:
            self.splash.close()
            self.splash = None

    def initialize_main_window(self):
        """Initialize and show main window"""
        try:
            self.main_window = MainWindow()

            # Connect application signals
            self.aboutToQuit.connect(self.on_about_to_quit)

            # Show main window
            self.main_window.show()

            # Hide splash screen
            QTimer.singleShot(1000, self.hide_splash_screen)

            logging.info("SQL Workbench started successfully")

        except Exception as e:
            logging.critical(f"Failed to initialize main window: {e}")
            self.show_error_message(
                "Initialization Error", f"Failed to start application:\\n{e}"
            )
            return False

        return True

    def apply_theme(self, theme_name: str):
        """Apply a theme at runtime and persist selection in settings"""
        try:
            # Persist selection
            settings.ui.theme = theme_name

            # Clear existing stylesheet first
            self.setStyleSheet("")

            # Re-run setup to apply palette or qss
            setup_application_style(self)
            logging.info(f"Applied theme: {theme_name}")
        except Exception as e:
            logging.error(f"Failed to apply theme {theme_name}: {e}")

    def on_about_to_quit(self):
        """Handle application quit"""
        logging.info("Application shutting down...")

        # Clear temporary passwords from memory
        CredentialManager.clear_temporary_passwords()

        # Save settings
        if self.main_window:
            self.main_window.save_geometry()

        # Cleanup
        # In a real implementation, ensure all connections are closed

    def exception_handler(self, exc_type, exc_value, exc_traceback):
        """Global exception handler"""
        if issubclass(exc_type, KeyboardInterrupt):
            sys.__excepthook__(exc_type, exc_value, exc_traceback)
            return

        import traceback

        error_msg = "".join(
            traceback.format_exception(exc_type, exc_value, exc_traceback)
        )

        logging.critical(f"Uncaught exception: {error_msg}")

        # Show error dialog
        self.show_error_message(
            "Application Error", f"An unexpected error occurred:\\n\\n{exc_value}"
        )

    def show_error_message(self, title: str, message: str):
        """Show error message dialog"""
        msg_box = QMessageBox()
        msg_box.setIcon(QMessageBox.Icon.Critical)
        msg_box.setWindowTitle(title)
        msg_box.setText(message)
        msg_box.setStandardButtons(QMessageBox.StandardButton.Ok)
        msg_box.exec()


def check_dependencies():
    """Check if all required dependencies are available"""
    missing_deps = []

    try:
        import PyQt6
    except ImportError:
        missing_deps.append("PyQt6")

    try:
        import pymysql
    except ImportError:
        missing_deps.append("PyMySQL")

    try:
        import paramiko
    except ImportError:
        missing_deps.append("paramiko")

    try:
        from pygments import highlight
    except ImportError:
        missing_deps.append("pygments")

    if missing_deps:
        print(f"Missing required dependencies: {', '.join(missing_deps)}")
        print("Please install them using:")
        print(f"pip install {' '.join(missing_deps)}")
        return False

    return True


def main():
    """Main application entry point"""
    # Check dependencies first
    if not check_dependencies():
        sys.exit(1)

    # Set up asyncio policy for Windows
    if sys.platform == "win32":
        asyncio.set_event_loop_policy(asyncio.WindowsProactorEventLoopPolicy())

    # Create application
    app = Application(sys.argv)

    # Show splash screen
    app.show_splash_screen()

    # Initialize main window
    if not app.initialize_main_window():
        sys.exit(1)

    # Start event loop
    try:
        sys.exit(app.exec())
    except KeyboardInterrupt:
        logging.info("Application interrupted by user")
        sys.exit(0)


if __name__ == "__main__":
    main()
