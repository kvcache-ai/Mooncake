"""Check C++ declarations against mooncake-store-p2p/AGENTS.md.

Run from the repository root with --base origin/main to check a PR.
Omit --base to audit all tracked P2P sources, including existing violations.
"""

from __future__ import annotations

import argparse
import re
import subprocess
from collections import Counter
from pathlib import Path

import tree_sitter_cpp
from tree_sitter import Language, Parser

ROOT = Path("mooncake-store-p2p")
EXTENSIONS = {".cc", ".cpp", ".cxx", ".h", ".hh", ".hpp", ".cu", ".cuh"}
SNAKE = r"[a-z][a-z0-9]*(?:_[a-z0-9]+)*"
MEMBER = SNAKE + "_"
UPPER = r"[A-Z][A-Z0-9_]*"
PASCAL = r"[A-Z][A-Za-z0-9]*"
LOWER = r"[a-z][a-z0-9_]*"
STYLES = {
    SNAKE: "snake_case",
    MEMBER: "snake_case_",
    UPPER: "UPPER_SNAKE_CASE",
    PASCAL: "PascalCase",
    LOWER: "lowercase",
}

# GoogleTest looks up these static hooks by name.
GTEST_HOOKS = {
    "SetUpTestSuite",
    "TearDownTestSuite",
}
TYPES = {"class_specifier", "struct_specifier", "enum_specifier"}
PARAMS = {"parameter_declaration", "optional_parameter_declaration"}
DECLARATIONS = {
    "declaration",
    "field_declaration",
    "function_definition",
    "for_range_loop",
} | PARAMS
CPP = Language(tree_sitter_cpp.language())
QUERY = CPP.query(
    " ".join(
        f"({kind}) @decl"
        for kind in sorted(
            TYPES
            | DECLARATIONS
            | {
                "enumerator",
                "preproc_def",
                "preproc_function_def",
                "namespace_definition",
            }
        )
    )
)
# These attributes can make a field look like a method or hide the whole class.
ANNOTATIONS = re.compile(
    rb"\b(?:SCOPED_CAPABILITY|NO_THREAD_SAFETY_ANALYSIS)\b|"
    rb"\b(?:CAPABILITY|GUARDED_BY|REQUIRES|EXCLUDES|ACQUIRE|RELEASE|"
    rb"ACQUIRE_SHARED|RELEASE_SHARED|TRY_ACQUIRE|TRY_ACQUIRE_SHARED) *\([^()\n]*\)"
)
# Parse "T Owner::*field" as "T *field". Otherwise tree-sitter-cpp can
# mistake Owner for a bit-field name and miss the actual declarator.
MEMBER_POINTER_SCOPE = re.compile(rb"\b(?:[A-Za-z_]\w*[ \t]*::[ \t]*)+(?=\*)")


def scope(node):
    """Find the effective access at a declaration, including template members."""
    child = node
    while child.parent:
        parent = child.parent
        if parent.type in (
            "compound_statement",
            "lambda_expression",
            "function_definition",
        ):
            return "local", None
        if parent.type == "field_declaration_list":
            prev = child.prev_named_sibling
            while prev and prev.type != "access_specifier":
                prev = prev.prev_named_sibling
            owner = parent.parent.type
            default = "private" if owner == "class_specifier" else "public"
            return owner, prev.text.decode() if prev else default
        child = parent
    return "global", None


def function_name(node, declarator, owner, private):
    name = declarator.child_by_field_name("declarator")
    # Check qualified definitions at the declaration where access is known.
    if not name or name.type not in ("field_identifier", "identifier"):
        return
    if owner == "local" or node.type in PARAMS:
        # Tree-sitter may parse a local's direct initialization as a prototype.
        yield name, "variable", SNAKE
        return
    ident = name.text.decode()
    if (owner == "global" and ident == "main") or (
        owner in TYPES and ident in GTEST_HOOKS
    ):
        return
    if any(
        c.type == "virtual_specifier" and c.text == b"override"
        for c in declarator.children
    ):
        return
    if private:
        yield name, "nonpublic method", MEMBER
    elif owner in TYPES:
        yield name, "public method", SNAKE
    else:
        yield name, "function", PASCAL


def namespace_names(name):
    if name.type == "nested_namespace_specifier":
        for child in name.named_children:
            yield from namespace_names(child)
    elif name.type == "namespace_identifier":
        yield name, "namespace", LOWER


def declarations(node):
    kind = node.type
    if kind not in DECLARATIONS:
        name = node.child_by_field_name("name")
        if not name:
            return
        if kind == "namespace_definition":
            yield from namespace_names(name)
        elif kind in TYPES:
            # References and forward declarations can name external types.
            if name.type == "type_identifier" and node.child_by_field_name("body"):
                yield name, "type", PASCAL
        elif kind == "enumerator":
            yield name, "enumerator", UPPER
        elif name.text not in (b"private", b"protected"):
            yield name, "macro", UPPER
        return

    # Template arguments and C linkage names follow their own contracts.
    if node.parent.type in (
        "template_parameter_list",
        "linkage_specification",
    ) or not node.child_by_field_name("type"):
        return
    owner, access = scope(node)
    private = access in ("protected", "private")
    tokens = {
        c.text
        for c in node.children
        if c.type in ("type_qualifier", "storage_class_specifier")
    }
    for d in node.children_by_field_name("declarator"):
        while d.type in (
            "pointer_declarator",
            "reference_declarator",
            "array_declarator",
            "init_declarator",
        ):
            d = d.child_by_field_name("declarator") or d.named_children[-1]
        if d.type == "function_declarator":
            yield from function_name(node, d, owner, private)
        elif d.type == "structured_binding_declarator":
            for part in d.named_children:
                if part.type == "identifier" and part.text != b"_":
                    yield part, "local", SNAKE
        elif d.type in ("field_identifier", "identifier"):
            if kind in PARAMS:
                yield d, "parameter", SNAKE
            elif (
                b"constexpr" in tokens
                or b"const" in tokens
                and (b"static" in tokens or owner == "global" or d.text.isupper())
            ):
                yield d, "constant", UPPER
            elif kind == "field_declaration" and (
                owner == "class_specifier" or private
            ):
                yield d, "member", MEMBER
            else:
                yield d, "variable", SNAKE


def violations(source):
    source = ANNOTATIONS.sub(b" ", source)
    tree = Parser(CPP).parse(MEMBER_POINTER_SCOPE.sub(b"", source))
    for decl in QUERY.captures(tree.root_node).get("decl", []):
        for name, kind, pattern in declarations(decl):
            ident = name.text.decode()
            if ident.isidentifier() and not re.fullmatch(pattern, ident):
                yield name.start_point.row + 1, kind, ident, STYLES[pattern]


def check(path, source, previous=b""):
    if not re.fullmatch(SNAKE, path.stem):
        yield 1, "filename", path.name, "snake_case"
    # Count occurrences so a second use of an existing bad name is still reported.
    known = Counter(item[1:] for item in violations(previous))
    for item in sorted(violations(source)):
        if known[item[1:]]:
            known[item[1:]] -= 1
        else:
            yield item


def git(*args):
    return subprocess.check_output(["git", *args])


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--base", help="Check new violations since the merge base with HEAD"
    )
    args = parser.parse_args()
    base = git("merge-base", args.base, "HEAD").decode().strip() if args.base else None
    tracked = set(git("ls-files", "-z", "--", str(ROOT)).decode().split("\0"))
    old = set()
    if base:
        tracked &= set(
            git(
                "diff",
                "--name-only",
                "-z",
                "--no-renames",
                "--diff-filter=AMT",
                base,
                "--",
                str(ROOT),
            )
            .decode()
            .split("\0")
        )
        old = set(
            git("ls-tree", "-r", "--name-only", "-z", base, "--", str(ROOT))
            .decode()
            .split("\0")
        )
    failed = False
    checked = 0
    for path in sorted(map(Path, tracked)):
        if path.suffix not in EXTENSIONS:
            continue
        checked += 1
        before = git("show", f"{base}:{path}") if base and str(path) in old else b""
        for line, kind, name, style in check(path, path.read_bytes(), before):
            print(f"{path}:{line}: {kind} '{name}' must use {style}")
            failed = True
    print(f"Checked {checked} P2P Store C++ files.")
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
