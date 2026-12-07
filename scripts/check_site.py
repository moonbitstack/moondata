#!/usr/bin/env python3
"""Check the rules the site has to keep, with no browser in sight.

The pages are hand-written HTML; the reference page is generated. Both drift silently when
nothing watches them, so this script reads the files and asserts the properties the design and
the delivery rules depend on:

  * five pieces present, every page able to reach the repository and the other pages
  * English by default, both languages on every translated string, four stock states offered
  * the scrollbar rules that keep Chrome from falling back to its own bar
  * no single-side colour bar that a border radius would bend
  * the reference page lists every declaration the compiled interfaces publish
  * the numbers printed on the site are the numbers in moon.mod and the interfaces
  * nothing left to fill in, nothing from a template, no emoji standing in for a drawing

Usage: python3 scripts/check_site.py
"""

import html
import pathlib
import re
import sys

ROOT = pathlib.Path(__file__).resolve().parent.parent
DOCS = ROOT / "docs"
sys.path.insert(0, str(ROOT / "scripts"))
import gen_api  # noqa: E402  the reference page must agree with its generator

FAILS = []
PAGES = ["index.html", "guide.html", "api.html"]
EMOJI = re.compile("[\U0001F000-\U0001FAFF\u2728\u2764\u2b50]")
SINGLE_SIDE = re.compile(r"border-(left|right|top|bottom)\s*:\s*(?![^;]*\b0\b)")
SCROLL = re.compile(r"\b(scrollbar-width|scrollbar-color)\s*:")


def read(path):
    return pathlib.Path(path).read_text(encoding="utf-8")


def fail(where, why):
    FAILS.append(f"{where}: {why}")


def strip_tags(text):
    return re.sub(r"<[^>]+>", " ", text)


# ---------------------------------------------------------------- pages


def check_pages():
    for name in PAGES:
        path = DOCS / name
        if not path.exists():
            fail(name, "missing")
            continue
        page = read(path)

        if not re.search(r'<html\s+lang="en"', page):
            fail(name, "must open in English")
        if 'data-theme-mode=' not in page or 'data-resolved-theme=' not in page:
            fail(name, "stock state must be resolved before first paint")
        if page.count("data-theme-opt=") != 4:
            fail(name, "four stock states expected, found %d" % page.count("data-theme-opt="))
        if "assets/logo.svg" not in page:
            fail(name, "no logo")
        if 'rel="icon"' not in page:
            fail(name, "no favicon")
        if "https://github.com/moonbitstack/moondata" not in page:
            fail(name, "every page needs a way back to the repository")
        for other in PAGES:
            if name == other:
                continue
            targets = ("./", "index.html") if other == "index.html" else (other, "./" + other)
            if not any(f'href="{t}"' in page for t in targets):
                fail(name, f"does not link {other}")
        if "styles/ledger.css" not in page or "scripts/ledger.js" not in page:
            fail(name, "must load the shared stock and script")
        if re.search(r"\son[a-z]+=", page):
            fail(name, "no inline event handlers")
        if EMOJI.search(page):
            fail(name, "emoji found; draw with SVG instead")
        if "CHANGE-ME" in page or "TODO" in page:
            fail(name, "template residue")

        # Every translated string carries both languages.
        for tag in re.finditer(r"<[^>]*\bdata-en=", page):
            end = page.index(">", tag.start())
            if "data-zh=" not in page[tag.start():end]:
                fail(name, f"translated tag without Chinese: {page[tag.start():end][:70]}")
        if page.count("data-en=") != page.count("data-zh="):
            fail(name, "translation attributes are unbalanced")

    extra = [p.name for p in DOCS.glob("*.html") if p.name not in PAGES + ["api.template.html"]]
    if extra:
        fail("docs", f"pages outside the five pieces: {', '.join(extra)}")
    if not (DOCS / "api.template.html").exists():
        fail("docs", "the reference page needs its template")
    skill = DOCS / "skills" / "moondata" / "SKILL.md"
    if not skill.exists():
        fail("docs/skills", "SKILL.md missing")


# ---------------------------------------------------------------- styles


def style_blocks(css):
    """Yield (at-rule context, declarations) for each block in the sheet."""
    stack, buf = [], ""
    for line in css.splitlines():
        stripped = line.strip()
        if stripped.endswith("{"):
            stack.append(stripped[:-1].strip())
            buf = ""
            continue
        if stripped == "}":
            if stack:
                stack.pop()
            buf = ""
            continue
        buf += stripped + "\n"
        if buf.strip():
            yield " > ".join(s for s in stack if s), buf


def check_css():
    css = read(DOCS / "styles" / "ledger.css")

    if "font-variant-ligatures: no-contextual" not in css:
        fail("ledger.css", "code ligatures must stay off")
    if not re.search(r"html,\s*body\s*\{[^}]*user-select:\s*none", css, re.S):
        fail("ledger.css", "the page must not be selectable by default")
    if "user-select: text" not in css:
        fail("ledger.css", "code and inputs must stay selectable")

    for context, block in style_blocks(css):
        if SCROLL.search(block) and "not selector(::-webkit-scrollbar)" not in context:
            fail("ledger.css", "scrollbar-width/color outside the fallback @supports")
        if "border-radius" in block and SINGLE_SIDE.search(block):
            fail("ledger.css", "single-side colour bar with a radius would bend")

    if 'selector(::-webkit-scrollbar)' not in css:
        fail("ledger.css", "no custom scrollbar")

    # Nothing may set a background on the root scrollbar track that hides the page's own stock.
    if re.search(r"body\s*\{[^}]*overflow:\s*hidden", css):
        fail("ledger.css", "the page must scroll as a page")


# ---------------------------------------------------------------- reference


def check_reference():
    api = read(DOCS / "api.html")
    flat = re.sub(r"\s+", " ", html.unescape(strip_tags(api)))
    total = 0
    for mbti in sorted((ROOT / "src").rglob("pkg.generated.mbti")):
        rel = mbti.parent.relative_to(ROOT / "src").as_posix()
        if "examples" in rel.split("/") or "internal" in rel.split("/"):
            continue
        for item in gen_api.parse_mbti(mbti):
            total += 1
            first = re.sub(r"\s+", " ", item["lines"][0]).strip()
            head = first[:48]
            if head not in flat:
                fail("api.html", f"{rel}: {head} missing from the register")

    listed = api.count('<div class="decl">')
    if listed != total:
        fail("api.html", f"{listed} declarations rendered, {total} in the interfaces")

    if api.count('<section class="subschedule"') != len(
        [m for m in (ROOT / "src").rglob("pkg.generated.mbti") if "examples" not in m.parts]
    ):
        fail("api.html", "one sub-schedule per package expected")


# ---------------------------------------------------------------- numbers


def check_numbers():
    version = re.search(r'^version\s*=\s*"([^"]+)"', read(ROOT / "moon.mod"), re.M).group(1)
    packages = len(
        [
            m
            for m in (ROOT / "src").rglob("pkg.generated.mbti")
            if "examples" not in m.relative_to(ROOT / "src").parts
        ]
    )
    index = read(DOCS / "index.html")
    pairs = [
        (r'<strong id="m-ver">v([^<]+)</strong>', version),
        (r'<strong id="m-pkgs">([^<]+)</strong>', str(packages)),
        (r'<b id="cert-version">([^<]+)</b>', version),
        (r'<span id="m-ver-foot">v([^<]+)</span>', version),
    ]
    for pattern, want in pairs:
        got = re.search(pattern, index)
        if not got:
            fail("index.html", f"missing generated number {pattern}")
        elif got.group(1) != want:
            fail("index.html", f"printed {got.group(1)}, source says {want}")
    if f"v{version}" not in read(DOCS / "api.html"):
        fail("api.html", "version not carried from moon.mod")


def main():
    check_pages()
    check_css()
    check_reference()
    check_numbers()
    for line in FAILS:
        print(line)
    if FAILS:
        print(f"\n{len(FAILS)} site rule(s) broken")
        return 1
    print("site rules hold: five pieces, both languages, four stocks, ruled scrollbars, full register")
    return 0


if __name__ == "__main__":
    sys.exit(main())
