#!/usr/bin/env python3
"""Export Markdown documents with Mermaid diagrams to a self-contained HTML file.

Each ``mermaid`` fenced block is rendered in a headless Chromium/Chrome/Edge
browser, captured as a high-DPI PNG image, and embedded directly via Base64
``data:image/png;base64,...`` so the output HTML works offline as a single file.
"""

from __future__ import annotations

import argparse
import base64
import html
import os
import re
from pathlib import Path
from typing import Iterable

from markdown_it import MarkdownIt
from playwright.sync_api import sync_playwright
from pygments import highlight
from pygments.formatters import HtmlFormatter
from pygments.lexers import TextLexer, get_lexer_by_name
from pygments.util import ClassNotFound

MERMAID_CDN_URL = "https://cdn.jsdelivr.net/npm/mermaid@11/dist/mermaid.min.js"
BROWSER_CANDIDATES = (
    r"C:\Program Files\Google\Chrome\Application\chrome.exe",
    r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
)

MERMAID_BLOCK_RE = re.compile(
    r"(^|\n)```mermaid[ \t]*\r?\n(.*?)\r?\n```[ \t]*(?=\r?\n|$)",
    re.DOTALL,
)


def find_browser_executable() -> str | None:
    """Return the first locally installed Chrome/Edge binary, if any."""
    env_path = os.getenv("BROWSER_EXECUTABLE")
    if env_path and Path(env_path).is_file():
        return env_path
    for candidate in BROWSER_CANDIDATES:
        if Path(candidate).is_file():
            return candidate
    return None


def extract_mermaid_blocks(md_text: str) -> tuple[str, list[str]]:
    """Replace Mermaid fenced blocks with unique HTML placeholder tokens."""
    diagrams: list[str] = []

    def _replace(match: re.Match[str]) -> str:
        prefix = match.group(1)
        code = match.group(2).strip()
        index = len(diagrams)
        diagrams.append(code)
        return f"{prefix}\n<!--MERMAID_PLACEHOLDER_{index}-->\n"

    processed = MERMAID_BLOCK_RE.sub(_replace, md_text)
    return processed, diagrams


def render_mermaid_to_png_base64(
    diagrams: list[str],
    scale: float = 2.5,
) -> list[str]:
    """Render a list of Mermaid definitions into Base64-encoded PNG strings."""
    if not diagrams:
        return []

    diagram_divs = "\n".join(
        f'<div class="diagram-box" data-idx="{idx}">'
        f'<div class="mermaid">{html.escape(code)}</div>'
        f"</div>"
        for idx, code in enumerate(diagrams)
    )
    page_html = f"""<!DOCTYPE html>
<html lang="vi">
<head>
<meta charset="UTF-8" />
<style>
  * {{ box-sizing: border-box; }}
  body {{
    margin: 0;
    padding: 32px;
    background: #ffffff;
    font-family: "Segoe UI", "Inter", Arial, sans-serif;
  }}
  .diagram-box {{
    display: inline-block;
    padding: 18px 22px;
    margin-bottom: 32px;
    background: #ffffff;
    border-radius: 8px;
  }}
  .mermaid svg {{
    max-width: none !important;
    height: auto !important;
    font-family: "Segoe UI", "Inter", Arial, sans-serif !important;
  }}
</style>
</head>
<body>
{diagram_divs}
<script src="{MERMAID_CDN_URL}"></script>
<script>
  window.__mermaidDone = false;
  window.__mermaidError = null;
  (async () => {{
    try {{
      mermaid.initialize({{
        startOnLoad: false,
        theme: "base",
        securityLevel: "loose",
        themeVariables: {{
          fontFamily: '"Segoe UI", "Inter", Arial, sans-serif',
          fontSize: "17px",
          primaryColor: "#EFF6FF",
          primaryTextColor: "#0F172A",
          primaryBorderColor: "#2563EB",
          lineColor: "#475569",
          secondaryColor: "#F8FAFC",
          tertiaryColor: "#F1F5F9"
        }},
        flowchart: {{
          htmlLabels: true,
          useMaxWidth: false,
          nodeSpacing: 28,
          rankSpacing: 36,
          padding: 14,
          curve: "basis"
        }}
      }});
      await mermaid.run({{ querySelector: ".mermaid" }});
      window.__mermaidDone = true;
    }} catch (err) {{
      window.__mermaidError = String(err);
    }}
  }})();
</script>
</body>
</html>"""

    executable = find_browser_executable()
    encoded_images: list[str] = []

    with sync_playwright() as p:
        launch_kwargs: dict[str, object] = {"headless": True}
        if executable:
            launch_kwargs["executable_path"] = executable
        browser = p.chromium.launch(**launch_kwargs)
        try:
            context = browser.new_context(
                viewport={"width": 1800, "height": 1200},
                device_scale_factor=scale,
            )
            page = context.new_page()
            page.set_content(page_html, wait_until="domcontentloaded")
            page.wait_for_function(
                "window.__mermaidDone === true || window.__mermaidError !== null",
                timeout=30000,
            )
            err = page.evaluate("window.__mermaidError")
            if err:
                raise RuntimeError(f"Mermaid rendering failed: {err}")

            # Wait one frame for font metrics and bounding boxes to settle.
            page.wait_for_timeout(200)
            for idx in range(len(diagrams)):
                locator = page.locator(f'.diagram-box[data-idx="{idx}"]')
                png_bytes = locator.screenshot(type="png")
                encoded_images.append(base64.b64encode(png_bytes).decode("ascii"))
        finally:
            browser.close()

    return encoded_images


def github_slug(heading_text: str, seen_counts: dict[str, int]) -> str:
    """Generate GitHub-compatible heading IDs so TOC anchor links resolve."""
    slug = heading_text.strip().lower()
    slug = re.sub(r"[^\w\s-]", "", slug, flags=re.UNICODE)
    slug = slug.replace(" ", "-")
    count = seen_counts.get(slug, 0)
    seen_counts[slug] = count + 1
    return slug if count == 0 else f"{slug}-{count}"


def highlight_code(code: str, lang: str, _attrs: str) -> str:
    """Render fenced code blocks with Pygments syntax highlighting."""
    lang_clean = (lang or "").strip().lower()
    try:
        lexer = get_lexer_by_name(lang_clean) if lang_clean else TextLexer()
    except ClassNotFound:
        lexer = TextLexer()
    formatter = HtmlFormatter(cssclass="codehilite")
    return highlight(code, lexer, formatter)


def build_markdown_renderer() -> MarkdownIt:
    """Create a GFM-capable MarkdownIt instance with heading IDs and code highlighting."""
    md = MarkdownIt(
        "gfm-like",
        {"html": True, "typographer": False, "highlight": highlight_code},
    )
    seen_slugs: dict[str, int] = {}

    def _heading_open(self, tokens, idx, options, env):
        token = tokens[idx]
        inline_token = tokens[idx + 1] if idx + 1 < len(tokens) else None
        raw_text = inline_token.content if inline_token else ""
        # Strip inline markdown backticks/emphasis markers for slug accuracy.
        clean_text = re.sub(r"[`*_~]", "", raw_text)
        token.attrSet("id", github_slug(clean_text, seen_slugs))
        return self.renderToken(tokens, idx, options, env)

    md.add_render_rule("heading_open", _heading_open)
    return md


def wrap_tables(body_html: str) -> str:
    """Wrap HTML tables in scrollable containers for clean mobile/desktop viewing."""
    body_html = body_html.replace("<table>", '<div class="table-wrap"><table>')
    body_html = body_html.replace("</table>", "</table></div>")
    return body_html


def inline_local_images(body_html: str, base_dir: Path) -> str:
    """Find all <img src="..."> pointing to local relative files and embed them as Base64 data URIs."""
    def _replace_img(match: re.Match[str]) -> str:
        full_tag = match.group(0)
        src_match = re.search(r'src="([^"]+)"', full_tag)
        if not src_match:
            return full_tag
        src = src_match.group(1)
        if src.startswith(("http://", "https://", "data:")):
            return full_tag
        img_path = (base_dir / src).resolve()
        if not img_path.is_file():
            return full_tag
        ext = img_path.suffix.lower().lstrip(".")
        mime = {
            "jpg": "image/jpeg",
            "jpeg": "image/jpeg",
            "png": "image/png",
            "webp": "image/webp",
            "svg": "image/svg+xml",
            "gif": "image/gif",
        }.get(ext, "image/jpeg")
        b64 = base64.b64encode(img_path.read_bytes()).decode("ascii")
        return full_tag.replace(f'src="{src}"', f'src="data:{mime};base64,{b64}"')

    return re.sub(r'<img\s+[^>]*src="[^"]+"[^>]*>', _replace_img, body_html)


def extract_document_title(md_text: str, fallback: str) -> str:
    """Extract the first H1 heading as the HTML <title>."""
    for line in md_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("# "):
            return stripped[2:].strip()
    return fallback


def build_html_document(title: str, body_html: str, pygments_css: str) -> str:
    """Assemble the complete standalone HTML page with print-friendly styles."""
    escaped_title = html.escape(title)
    return f"""<!DOCTYPE html>
<html lang="vi">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>{escaped_title}</title>
  <style>
    :root {{
      --bg-page: #f1f5f9;
      --bg-card: #ffffff;
      --text-main: #0f172a;
      --text-muted: #475569;
      --border: #cbd5e1;
      --border-light: #e2e8f0;
      --accent: #1d4ed8;
      --accent-soft: #eff6ff;
      --code-bg: #f8fafc;
    }}
    * {{
      box-sizing: border-box;
    }}
    html {{
      scroll-behavior: smooth;
    }}
    body {{
      margin: 0;
      padding: 28px 16px 56px;
      background: var(--bg-page);
      color: var(--text-main);
      font-family: "Segoe UI", "Inter", -apple-system, BlinkMacSystemFont, Roboto, Arial, sans-serif;
      font-size: 15.5px;
      line-height: 1.68;
    }}
    .container {{
      max-width: 1060px;
      margin: 0 auto;
      background: var(--bg-card);
      border: 1px solid var(--border-light);
      border-radius: 12px;
      padding: 40px 52px;
      box-shadow: 0 4px 20px rgba(15, 23, 42, 0.06);
    }}
    h1, h2, h3, h4, h5 {{
      color: #0f172a;
      line-height: 1.3;
      margin-top: 1.6em;
      margin-bottom: 0.6em;
      scroll-margin-top: 20px;
    }}
    h1 {{
      margin-top: 0;
      font-size: 1.9em;
      color: #1e3a8a;
      border-bottom: 2px solid #dbeafe;
      padding-bottom: 12px;
    }}
    h2 {{
      font-size: 1.45em;
      border-bottom: 1px solid var(--border-light);
      padding-bottom: 6px;
    }}
    h3 {{
      font-size: 1.2em;
      color: #1e40af;
    }}
    h4 {{
      font-size: 1.07em;
      color: #1e293b;
    }}
    h5 {{
      font-size: 1.0em;
      color: #334155;
    }}
    p {{
      margin: 0.65em 0;
    }}
    a {{
      color: var(--accent);
      text-decoration: none;
    }}
    a:hover {{
      text-decoration: underline;
    }}
    hr {{
      border: none;
      border-top: 1px solid var(--border-light);
      margin: 26px 0;
    }}
    ul, ol {{
      padding-left: 24px;
      margin: 0.55em 0;
    }}
    li {{
      margin: 0.3em 0;
    }}
    blockquote {{
      margin: 14px 0;
      padding: 12px 16px;
      border-left: 4px solid var(--accent);
      background: var(--accent-soft);
      border-radius: 0 8px 8px 0;
      color: #1e293b;
    }}
    blockquote > p:first-child {{
      margin-top: 0;
    }}
    blockquote > p:last-child {{
      margin-bottom: 0;
    }}
    code {{
      font-family: "Cascadia Code", "JetBrains Mono", Consolas, monospace;
      font-size: 0.88em;
      background: #f1f5f9;
      color: #0f172a;
      padding: 2px 5px;
      border-radius: 4px;
    }}
    pre {{
      margin: 12px 0;
      padding: 14px 16px;
      background: var(--code-bg);
      border: 1px solid var(--border-light);
      border-radius: 8px;
      overflow-x: auto;
      line-height: 1.5;
    }}
    pre code {{
      background: transparent;
      padding: 0;
      font-size: 0.88em;
    }}
    .codehilite {{
      margin: 12px 0;
      border-radius: 8px;
      overflow-x: auto;
      background: var(--code-bg);
      border: 1px solid var(--border-light);
    }}
    .codehilite pre {{
      margin: 0;
      border: none;
      background: transparent;
    }}
    .table-wrap {{
      overflow-x: auto;
      margin: 14px 0;
    }}
    table {{
      width: 100%;
      border-collapse: collapse;
      font-size: 0.94em;
    }}
    th, td {{
      border: 1px solid var(--border);
      padding: 9px 12px;
      text-align: left;
      vertical-align: top;
    }}
    th {{
      background: #f1f5f9;
      color: #0f172a;
      font-weight: 600;
    }}
    tbody tr:nth-child(even) {{
      background: #f8fafc;
    }}
    .mermaid-figure {{
      margin: 18px 0;
      padding: 14px;
      background: #ffffff;
      border: 1px solid var(--border-light);
      border-radius: 10px;
      text-align: center;
      overflow-x: auto;
    }}
    .mermaid-figure img {{
      max-width: 100%;
      height: auto;
      display: block;
      margin: 0 auto;
    }}
    .mermaid-figure figcaption {{
      margin-top: 8px;
      font-size: 0.85em;
      color: var(--text-muted);
    }}
    .doc-figure {{
      margin: 22px 0;
      padding: 12px;
      background: #ffffff;
      border: 1px solid var(--border-light);
      border-radius: 10px;
      text-align: center;
      box-shadow: 0 3px 12px rgba(15, 23, 42, 0.05);
    }}
    .doc-figure img {{
      max-width: 100%;
      height: auto;
      display: block;
      margin: 0 auto;
      border-radius: 6px;
      border: 1px solid var(--border-light);
    }}
    .doc-figure figcaption {{
      margin-top: 10px;
      font-size: 0.9em;
      color: var(--text-muted);
      font-style: italic;
    }}
    img {{
      max-width: 100%;
      height: auto;
      border-radius: 6px;
    }}
    p > img {{
      display: block;
      margin: 18px auto;
      box-shadow: 0 3px 12px rgba(15, 23, 42, 0.06);
      border: 1px solid var(--border-light);
    }}
    {pygments_css}
    @media (max-width: 768px) {{
      body {{
        padding: 10px;
      }}
      .container {{
        padding: 20px 18px;
      }}
    }}
    @media print {{
      body {{
        background: #ffffff;
        padding: 0;
      }}
      .container {{
        max-width: 100%;
        border: none;
        box-shadow: none;
        padding: 0;
      }}
      .mermaid-figure, table, blockquote {{
        break-inside: avoid;
      }}
    }}
  </style>
</head>
<body>
  <main class="container">
    {body_html}
  </main>
</body>
</html>
"""


def convert_markdown_to_html(
    input_path: Path,
    output_path: Path,
    scale: float = 2.5,
) -> tuple[int, Path]:
    """Convert a Markdown file with Mermaid blocks into a standalone HTML file."""
    md_text = input_path.read_text(encoding="utf-8")
    processed_md, diagrams = extract_mermaid_blocks(md_text)
    png_b64_list = render_mermaid_to_png_base64(diagrams, scale=scale)

    md_renderer = build_markdown_renderer()
    body_html = md_renderer.render(processed_md)
    body_html = wrap_tables(body_html)

    for idx, png_b64 in enumerate(png_b64_list):
        placeholder = f"<!--MERMAID_PLACEHOLDER_{idx}-->"
        figure_html = (
            f'<figure class="mermaid-figure">'
            f'<img src="data:image/png;base64,{png_b64}" alt="Sơ đồ luồng {idx + 1}" />'
            f"</figure>"
        )
        body_html = body_html.replace(placeholder, figure_html)

    body_html = inline_local_images(body_html, input_path.parent)

    pygments_css = HtmlFormatter(cssclass="codehilite", style="tango").get_style_defs(
        ".codehilite"
    )
    title = extract_document_title(md_text, input_path.stem)
    full_html = build_html_document(title, body_html, pygments_css)
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text(full_html, encoding="utf-8")
    return len(diagrams), output_path


def parse_args(argv: Iterable[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Convert Markdown (+ Mermaid diagrams) into a single standalone HTML file."
    )
    parser.add_argument(
        "input_md",
        type=Path,
        help="Path to the source Markdown (.md) file.",
    )
    parser.add_argument(
        "-o",
        "--output",
        type=Path,
        default=None,
        help="Output HTML path (defaults to <input_md>.html in the same folder).",
    )
    parser.add_argument(
        "--scale",
        type=float,
        default=2.5,
        help="Device scale factor for Mermaid PNG rendering (default: 2.5).",
    )
    return parser.parse_args(list(argv) if argv is not None else None)


def main() -> int:
    args = parse_args()
    input_path: Path = args.input_md.resolve()
    if not input_path.is_file():
        raise FileNotFoundError(f"Markdown file not found: {input_path}")
    output_path: Path = (
        args.output.resolve()
        if args.output is not None
        else input_path.with_suffix(".html")
    )
    count, final_path = convert_markdown_to_html(
        input_path, output_path, scale=args.scale
    )
    size_kb = final_path.stat().st_size / 1024
    print(f"Exported {final_path} ({size_kb:.1f} KB, embedded {count} Mermaid PNGs)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
