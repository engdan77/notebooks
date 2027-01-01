"""
Build script for marimo notebooks.

This script exports marimo notebooks to HTML/WebAssembly format and generates
an index.html file that lists all the notebooks. It handles both regular notebooks
(from the notebooks/ directory) and apps (from the apps/ directory).

The script can be run from the command line with optional arguments:
    uv run .github/scripts/build.py [--output-dir OUTPUT_DIR]

The exported files will be placed in the specified output directory (default: _site).
"""

# /// script
# requires-python = ">=3.12"
# dependencies = [
#     "fire==0.7.0",
#     "loguru==0.7.0"
# ]
# ///

import html
import shutil
import subprocess
from typing import List, Union
from pathlib import Path

import fire

from loguru import logger

def _export_html_wasm(notebook_path: Path, output_dir: Path, as_app: bool = False) -> bool:
    """Export a single marimo notebook to HTML/WebAssembly format.

    This function takes a marimo notebook (.py file) and exports it to HTML/WebAssembly format.
    If as_app is True, the notebook is exported in "run" mode with code hidden, suitable for
    applications. Otherwise, it's exported in "edit" mode, suitable for interactive notebooks.

    Args:
        notebook_path (Path): Path to the marimo notebook (.py file) to export
        output_dir (Path): Directory where the exported HTML file will be saved
        as_app (bool, optional): Whether to export as an app (run mode) or notebook (edit mode).
                                Defaults to False.

    Returns:
        bool: True if export succeeded, False otherwise
    """
    # Convert .py extension to .html for the output file
    output_path: Path = notebook_path.with_suffix(".html")

    # Exporting without execution does not need an isolated notebook environment.
    cmd: List[str] = ["uvx", "marimo@latest", "export", "html-wasm", "--no-sandbox"]

    # Configure export mode based on whether it's an app or a notebook
    if as_app:
        logger.info(f"Exporting {notebook_path} to {output_path} as app")
        cmd.extend(["--mode", "run", "--no-show-code"])  # Apps run in "run" mode with hidden code
    else:
        logger.info(f"Exporting {notebook_path} to {output_path} as notebook")
        cmd.extend(["--mode", "edit"])  # Notebooks run in "edit" mode

    try:
        # Create full output path and ensure directory exists
        output_file: Path = output_dir / notebook_path.with_suffix(".html")
        output_file.parent.mkdir(parents=True, exist_ok=True)

        # Add notebook path and output file to command
        cmd.extend([str(notebook_path), "-o", str(output_file)])

        # Run marimo export command
        logger.debug(f"Running command: {cmd}")
        subprocess.run(cmd, capture_output=True, text=True, check=True)
        if not output_file.is_file():
            logger.error(f"Export command did not create {output_file}")
            return False
        logger.info(f"Successfully exported {notebook_path}")
        return True
    except subprocess.CalledProcessError as e:
        # Handle marimo export errors
        logger.error(f"Error exporting {notebook_path}:")
        logger.error(f"Command output: {e.stderr}")
        return False
    except Exception as e:
        # Handle unexpected errors
        logger.error(f"Unexpected error exporting {notebook_path}: {e}")
        return False


def _generate_index(output_dir: Path, notebooks_data: List[dict] | None = None, apps_data: List[dict] | None = None) -> None:
    """Generate an index.html page for the exported notebooks and apps."""
    logger.info("Generating index.html")

    index_path = output_dir / "index.html"
    output_dir.mkdir(parents=True, exist_ok=True)

    sections = []
    for title, entries in (("Apps", apps_data or []), ("Notebooks", notebooks_data or [])):
        if not entries:
            continue
        links = "\n".join(
            f'<li><a href="{html.escape(entry["html_path"], quote=True)}">{html.escape(entry["display_name"])}</a></li>'
            for entry in entries
        )
        sections.append(f"<section><h2>{title}</h2><ul>{links}</ul></section>")

    document = (
        "<!doctype html>\n"
        '<html lang="en">\n'
        "<head>\n"
        '  <meta charset="utf-8">\n'
        '  <meta name="viewport" content="width=device-width, initial-scale=1">\n'
        "  <title>Marimo notebooks</title>\n"
        "  <style>\n"
        "    body { font: 1rem/1.5 system-ui, sans-serif; max-width: 48rem; margin: 2rem auto; padding: 0 1rem; }\n"
        "    section { margin-block: 1.5rem; }\n"
        "    li { margin-block: .5rem; }\n"
        "  </style>\n"
        "</head>\n"
        "<body>\n"
        "  <h1>Marimo notebooks</h1>\n"
        + "\n".join(sections)
        + "\n</body>\n</html>\n"
    )
    index_path.write_text(document, encoding="utf-8")
    logger.info(f"Successfully generated index.html at {index_path}")


def _export(folder: Path, output_dir: Path, as_app: bool=False) -> List[dict]:
    """Export all marimo notebooks in a folder to HTML/WebAssembly format.

    This function finds all Python files in the specified folder and exports them
    to HTML/WebAssembly format using the export_html_wasm function. It returns a
    list of dictionaries containing the data needed for the template.

    Args:
        folder (Path): Path to the folder containing marimo notebooks
        output_dir (Path): Directory where the exported HTML files will be saved
        as_app (bool, optional): Whether to export as apps (run mode) or notebooks (edit mode).

    Returns:
        List[dict]: List of dictionaries with "display_name" and "html_path" for each notebook
    """
    # Check if the folder exists
    if not folder.exists():
        logger.warning(f"Directory not found: {folder}")
        return []

    # Find all Python files recursively in the folder
    notebooks = list(folder.rglob("*.py"))
    logger.debug(f"Found {len(notebooks)} Python files in {folder}")

    # Exit if no notebooks were found
    if not notebooks:
        logger.warning(f"No notebooks found in {folder}!")
        return []

    notebook_data = []
    failed_notebooks = []
    for nb in notebooks:
        if _export_html_wasm(nb, output_dir, as_app=as_app):
            notebook_data.append({
                "display_name": nb.stem.replace("_", " ").title(),
                "html_path": str(nb.with_suffix(".html")),
            })
        else:
            failed_notebooks.append(nb)

    logger.info(f"Successfully exported {len(notebook_data)} out of {len(notebooks)} files from {folder}")
    if failed_notebooks:
        failed_names = ", ".join(str(nb) for nb in failed_notebooks)
        raise RuntimeError(f"Failed to export {len(failed_notebooks)} file(s) from {folder}: {failed_names}")
    return notebook_data


def _build_health_pages(output_dir: Path) -> None:
    """Generate the data-only mobile viewer and route desktop users to WASM."""
    repo_root = Path(__file__).resolve().parents[2]
    app_source = repo_root / "apps"
    app_output = output_dir.resolve() / "apps"
    wasm_page = app_output / "daniels_health.html"
    desktop_page = app_output / "daniels_health_desktop.html"

    if not wasm_page.is_file():
        raise RuntimeError(f"Expected exported notebook at {wasm_page}")

    wasm_page.replace(desktop_page)
    mobile_data = app_output / "daniels_health_mobile.json"
    generator = repo_root / "scripts" / "generate_mobile_health_data.py"
    subprocess.run(
        [
            "uv",
            "run",
            "--script",
            str(generator),
            "--output",
            str(mobile_data),
        ],
        cwd=repo_root,
        check=True,
        text=True,
    )
    for filename in ("daniels_health_mobile.html", "daniels_health_mobile.js"):
        shutil.copyfile(app_source / filename, app_output / filename)

    router = """<!doctype html>
<html lang="sv">
<head>
  <meta charset="utf-8">
  <meta name="viewport" content="width=device-width, initial-scale=1">
  <title>Daniels hälsostatistik</title>
</head>
<body>
  <p>Öppnar rätt version av hälsostatistiken …</p>
  <noscript>
    <p><a href="./daniels_health_mobile.html">Mobilvy</a></p>
    <p><a href="./daniels_health_desktop.html">Interaktiv notebook</a></p>
  </noscript>
  <script>
    const ua = navigator.userAgent || "";
    const touchIpad = /Macintosh/i.test(ua) && navigator.maxTouchPoints > 1;
    const mobile = /iPhone|iPad|iPod|Android|Mobile|IEMobile|BlackBerry/i.test(ua) || touchIpad;
    const target = mobile ? "daniels_health_mobile.html" : "daniels_health_desktop.html";
    window.location.replace(new URL(target, window.location.href).href);
  </script>
</body>
</html>
"""
    (app_output / "daniels_health.html").write_text(router, encoding="utf-8")
    logger.info(f"Generated lightweight mobile health page in {app_output}")


def main(output_dir: Union[str, Path] = "_site") -> None:
    """Main function to export marimo notebooks.

    This function:
    1. Parses command line arguments
    2. Exports all marimo notebooks in the 'notebooks' and 'apps' directories
    3. Generates an index.html file that lists all the notebooks

    Command line arguments:
        --output-dir: Directory where the exported files will be saved (default: _site)

    Returns:
        None
    """
    logger.info("Starting marimo build process")

    # Convert output_dir explicitly to Path (not done by fire)
    output_dir: Path = Path(output_dir)
    logger.info(f"Output directory: {output_dir}")

    # Make sure the output directory exists
    output_dir.mkdir(parents=True, exist_ok=True)


    # Export notebooks from the notebooks/ directory
    notebooks_data = _export(Path("notebooks"), output_dir, as_app=False)

    # Export apps from the apps/ directory
    apps_data = _export(Path("apps"), output_dir, as_app=True)

    if any(entry["html_path"] == "apps/daniels_health.html" for entry in apps_data):
        _build_health_pages(output_dir)

    # Exit if no notebooks or apps were found
    if not notebooks_data and not apps_data:
        raise RuntimeError("No notebooks or apps found")

    # Generate the index.html file that lists all notebooks and apps
    _generate_index(output_dir=output_dir, notebooks_data=notebooks_data, apps_data=apps_data)

    logger.info(f"Build completed successfully. Output directory: {output_dir}")


if __name__ == '__main__':
    fire.Fire(main)