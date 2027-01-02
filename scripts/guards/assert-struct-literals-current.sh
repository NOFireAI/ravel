#!/usr/bin/env bash
# assert-struct-literals-current.sh <branch> [base]
# Refuse a branch whose change to a struct's field list or a function's
# parameter list breaks a struct literal or call site that landed on <base>
# after the branch forked. <base> defaults to origin/main; <branch> is any
# revision, and refs/pull/<n>/head is fetched from the base's remote.
#
# Both halves are green on their own. The branch compiles against its own
# base, and the site that landed on main was written against the shape the
# branch is about to change, so the break appears only once the merge queue
# rebases the branch, and costs a CI cycle and a review round to find. PR #2804
# made `ServerConfig.audit_pipeline` an `Option` while #2809 landed a new
# `ServerConfig { .. }` literal written against the old field set (E0308).
# PR #2842 gave `MemoryBudget::set_host_memory_gate` a third argument while
# #2841 landed six two-argument calls in tests (E0061).
#
# What counts as a shape change, read from every `.rs` file the branch changes,
# comparing the merge base with the branch:
#   - a struct with a braced field list (`struct Name {`, any visibility,
#     generics and a `where` clause allowed) whose set of fields differs: a
#     field added, removed, or its type or visibility changed. Reordering
#     fields is not a change. A braced enum variant (`Tick { .. }` inside
#     `enum Ev`) is compared the same way.
#   - a function or method (`fn name(`, any visibility) whose parameter count,
#     `self` receiver, or any parameter's type differs. Renaming a parameter
#     is not a change, and neither is the function's own visibility.
# An item is known by its file, inline modules, impl type (or trait, or enum)
# and name, so another type's function of the same name is another item. One
# that is gone from its place is compared with the new items of its name: the
# same shape there is a move and no change, another shape is a change.
# The body of an `impl Trait for Type` block is skipped, items declared inside
# its methods included: a trait method's shape is read from its `trait` block,
# which is only seen when the branch changes the file declaring it. A trait
# from a dependency is not read at all.
# Out of scope: renaming an item, a struct, variant or function that exists on
# only one side, a tuple struct, and a tuple or unit enum variant.
#
# Where a site is looked for: `.rs` files added or modified on <base> after
# the merge base, searched on <base> for `Name {` (struct; `Variant {` for a
# variant, which also finds `Enum::Variant {`) or `name(` (function; `.name(`
# and `::name(` included), each with a word boundary before the name. A file
# the branch does not touch is searched in full. A file the branch touches too
# is searched only on the lines <base> added to it after the merge base (the
# `+` lines of `git diff -U0 <merge-base> <base> -- <file>`), and a hit there
# is reported with its line number on <base>: the branch brought that file's
# older sites to its new shape, so they read as stale on <base> without being
# stale, while a line <base> added beside them was written against the old
# shape and rebases cleanly when the two edits do not touch. Declarations are
# skipped in both kinds of file: `struct Name {`, `impl Name {`, `for Name {`,
# `-> Name {` and `fn name(`.
#
# Which of those sites can reach the item:
#   - the crate. A site counts in the item's package and in every package that
#     depends on it, directly or through others, by any kind of dependency. The
#     graph is the union of the tracked Cargo.toml files on <base> and on the
#     branch; cargo is not run. A file belongs to the package of the nearest
#     Cargo.toml above it, and also to one that names it as a target or
#     compiles it by `#[path = "../.."]` or `include!`.
#   - the visibility. In another package a private, `pub(..)`-restricted or
#     `#[cfg(test)]` item has no sites, unless <base> made it visible since.
#   - the type. `Type::name(` counts for a function in an impl of that type, or
#     when Type is an alias of it (`type X = Type`, `use Type as X`) anywhere on
#     <base>; `Self::name(` inside an impl of it. `name(` counts for a free
#     function, and so does a path through a module. `.name(` counts for every
#     method, since the receiver's type is unknown. `Other::Variant {` does not
#     count for a variant of another enum.
#
# A call is reported only when its argument count is one a call written
# against an old shape of the function carries: every parameter for a
# `Type::name(` or bare `name(` call, the parameters less the receiver for a
# `.name(` call. The old shapes are the ones the branch no longer has, or all
# of them when it only added one. Arguments are counted at bracket depth on the
# call's own line, with strings blanked and a turbofish `::<..>` nested.
#
# A site this cannot classify is reported, because a false hit costs the reader
# one look and a miss costs a queue cycle:
#   - a `.name(` call of another type's method with an old argument count;
#   - a path through any type when the item is a trait's function;
#   - a path whose type is a macro variable, an alias of something unreadable,
#     or a different type that has the same name;
#   - a path through any module when the item is a free function, and a bare
#     call of a different function of the same name;
#   - `Self::` outside every impl, or in a file whose braces do not balance;
#   - a call that does not close on its line, or has a `|` (a closure) at the
#     top level of its arguments, marked "(uncounted)";
#   - a `Name {` that is a pattern match, or sits in a comment or a string;
#   - a site or an item in no known package, or in one <base> renamed;
#   - a `pub` item of a private module, a test or binary target, or a module
#     whose `#[cfg(test)]` is in another file;
#   - an item inside `macro_rules!`, whose visibility is taken as public.
# Not seen at all: a function called under a renamed import or with a turbofish
# (`name::<T>(`), a literal spelled `Self {` or with an alias, a call in a
# comment (doctests included), an alias that a macro generates, and the second
# package of a file that a `#[path]` inside an inline module with a `#[path]`
# of its own compiles there.
#
# <base> of the form <remote>/<branch>, where <remote> is a configured remote,
# is fetched in this invocation with an explicit destination refspec, so a
# stale local remote-tracking ref cannot pass the check. Any other <base> is
# used as it resolves locally.
#
# Exit codes: 0 no shape change, or no post-fork site (one line says what was
# checked, with how many post-fork files were searched in full and how many on
# their added lines); 1 a post-fork site uses a changed shape (each is printed
# with the base commit that brought it in and the changed item's package, type
# and file, then the fix); 2 the question could not be answered (git failed, an
# unknown ref, a Cargo.toml that cannot be parsed or resolved, no python3); 64
# usage.
#
# Needs git and python3, standard library only. tomllib is not used, because it
# needs Python 3.11.
set -u

usage() {
  echo "usage: assert-struct-literals-current.sh <branch> [base]" >&2
  exit 64
}

case "${1:-}" in
  '' | -h | --help) usage ;;
esac
[ "$#" -le 2 ] || usage

branch_arg=$1
base_arg=${2:-origin/main}

fail() {
  echo "guard: $*" >&2
  exit 2
}

git rev-parse --git-dir >/dev/null 2>&1 || fail "not inside a git repository"
command -v python3 >/dev/null 2>&1 || fail "python3 is not on PATH"

work=$(mktemp -d) || fail "mktemp failed"
tmp_ref=""
# shellcheck disable=SC2329  # invoked via the exit trap below
cleanup() {
  if [ -n "$tmp_ref" ]; then git update-ref -d "$tmp_ref" 2>/dev/null || true; fi
  rm -rf "$work"
}
trap cleanup 0
trap 'exit 129' HUP
trap 'exit 130' INT
trap 'exit 143' TERM

is_remote() {
  local r
  for r in $(git remote); do
    [ "$r" = "$1" ] && return 0
  done
  return 1
}

remote=""
base_rev=$base_arg
case "$base_arg" in
  */*)
    candidate=${base_arg%%/*}
    if is_remote "$candidate"; then
      remote=$candidate
      base_branch=${base_arg#*/}
      base_rev="refs/remotes/${remote}/${base_branch}"
      git fetch --quiet -- "$remote" "+refs/heads/${base_branch}:${base_rev}" >/dev/null 2>&1 ||
        fail "git fetch $remote ${base_branch} failed (no such branch on $remote?)"
    fi
    ;;
esac
base_tip=$(git rev-parse --verify --quiet "${base_rev}^{commit}") || fail "cannot resolve base '$base_arg'"

branch_rev=$branch_arg
case "$branch_arg" in
  refs/pull/*)
    [ -n "$remote" ] || remote=origin
    tmp_ref="refs/remotes/${remote}/struct-literals-check-$$"
    git fetch --quiet -- "$remote" "+${branch_arg}:${tmp_ref}" >/dev/null 2>&1 ||
      fail "git fetch $remote ${branch_arg} failed"
    branch_rev=$tmp_ref
    ;;
esac
branch_tip=$(git rev-parse --verify --quiet "${branch_rev}^{commit}") || fail "cannot resolve branch '$branch_arg'"

merge_base=$(git merge-base "$base_tip" "$branch_tip") || fail "no merge base between '$branch_arg' and '$base_arg'"
mb_short=$(git rev-parse --short "$merge_base") || fail "git rev-parse --short failed"

# Written to a file rather than captured into a variable: bash 3.2 (macOS)
# misparses the quotes of a heredoc that sits inside `$( ... )`.
cat >"$work/analyze.py" <<'PY'
import bisect
import posixpath
import re
import subprocess
import sys

CLEAN, STALE = 0, 10

branch_arg, base_arg, branch_tip, base_tip, merge_base, mb_short = sys.argv[1:7]


class CannotAnswer(Exception):
    pass


def git(*args, **kw):
    ok = kw.pop("ok", (0,))
    p = subprocess.run(("git",) + args, stdout=subprocess.PIPE, stderr=subprocess.PIPE, **kw)
    if p.returncode not in ok:
        err = p.stderr.decode("utf-8", "replace").strip().splitlines()
        raise CannotAnswer("git %s failed: %s" % (args[0], err[0] if err else "exit %d" % p.returncode))
    return p.stdout.decode("utf-8", "surrogateescape")


def blobs(specs):
    """The contents of `<rev>:<path>` or object names, in order, None for a missing one."""
    specs = list(specs)
    if not specs:
        return []
    data = "".join(s + "\n" for s in specs).encode("utf-8", "surrogateescape")
    p = subprocess.run(("git", "cat-file", "--batch"), input=data, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
    if p.returncode != 0:
        raise CannotAnswer("git cat-file --batch failed")
    out, pos, res = p.stdout, 0, []
    for _ in specs:
        end = out.index(b"\n", pos)
        head = out[pos:end]
        pos = end + 1
        if head.endswith(b" missing"):
            res.append(None)
            continue
        size = int(head.rsplit(b" ", 1)[1])
        res.append(out[pos:pos + size].decode("utf-8", "replace"))
        pos += size + 1
    return res


# --- Cargo.toml -------------------------------------------------------------
# tomllib needs Python 3.11, so this reads TOML itself.
# A value that is not a string, an array or a table is kept as its raw text.

class TomlError(Exception):
    pass


BARE = re.compile(r"[A-Za-z0-9_-]+")
SCALAR = re.compile(r"[+-]?[A-Za-z0-9_][A-Za-z0-9_+.:-]*(?: [0-9][0-9:.Z+-]*)?")
ESCAPES = {"b": "\b", "t": "\t", "n": "\n", "f": "\f", "r": "\r", "e": "\x1b", '"': '"', "\\": "\\"}


class Toml:
    def __init__(self, text):
        self.s, self.i = text.replace("\r\n", "\n"), 0

    def err(self, what):
        raise TomlError("line %d: %s" % (self.s.count("\n", 0, self.i) + 1, what))

    def peek(self):
        return self.s[self.i:self.i + 1]

    def skip(self, newlines):
        while self.i < len(self.s):
            c = self.s[self.i]
            if c in " \t" or (newlines and c == "\n"):
                self.i += 1
            elif c == "#":
                e = self.s.find("\n", self.i)
                self.i = len(self.s) if e < 0 else e
            else:
                return

    def expect(self, c):
        if self.peek() != c:
            self.err("expected %r" % c)
        self.i += 1

    def end_of_line(self):
        self.skip(False)
        if self.peek() not in ("", "\n"):
            self.err("unexpected text after a value or header")

    def string(self):
        q = self.peek()
        multi = self.s.startswith(q * 3, self.i)
        self.i += 3 if multi else 1
        if multi and self.peek() == "\n":
            self.i += 1
        out = []
        while True:
            c = self.peek()
            if c == "" or (c == "\n" and not multi):
                self.err("unterminated string")
            if multi and self.s.startswith(q * 3, self.i):
                self.i += 3
                while self.peek() == q:
                    out.append(q)
                    self.i += 1
                return "".join(out)
            if c == q and not multi:
                self.i += 1
                return "".join(out)
            self.i += 1
            if c != "\\" or q == "'":
                out.append(c)
                continue
            e = self.peek()
            m = re.compile(r"[ \t]*\n\s*").match(self.s, self.i) if multi else None
            if m:
                self.i = m.end()
                continue
            self.i += 1
            width = {"x": 2, "u": 4, "U": 8}.get(e)
            if width:
                digits = self.s[self.i:self.i + width]
                if not re.match(r"[0-9A-Fa-f]{%d}\Z" % width, digits) or int(digits, 16) > 0x10FFFF:
                    self.err("bad escape")
                out.append(chr(int(digits, 16)))
                self.i += width
            elif e in ESCAPES:
                out.append(ESCAPES[e])
            else:
                self.err("bad escape")

    def key(self):
        parts = []
        while True:
            self.skip(False)
            if self.peek() in ("'", '"') and self.peek():
                parts.append(self.string())
            else:
                m = BARE.match(self.s, self.i)
                if not m:
                    self.err("expected a key")
                parts.append(m.group())
                self.i = m.end()
            self.skip(False)
            if self.peek() != ".":
                return parts
            self.i += 1

    def value(self):
        c = self.peek()
        if c in ("'", '"') and c:
            return self.string()
        if c == "[":
            self.i += 1
            out = []
            while True:
                self.skip(True)
                if self.peek() == "]":
                    self.i += 1
                    return out
                out.append(self.value())
                self.skip(True)
                if self.peek() != "]":
                    self.expect(",")
        if c == "{":
            self.i += 1
            out = {}
            while True:
                self.skip(True)
                if self.peek() == "}":
                    self.i += 1
                    return out
                self.pair(out)
                self.skip(True)
                if self.peek() != "}":
                    self.expect(",")
        m = SCALAR.match(self.s, self.i)
        if not m:
            self.err("expected a value")
        self.i = m.end()
        return ("raw", m.group())

    def descend(self, table, parts):
        for k in parts:
            table = table.setdefault(k, {})
            if isinstance(table, list) and table and isinstance(table[-1], dict):
                table = table[-1]
            if not isinstance(table, dict):
                self.err("key %r is not a table" % k)
        return table

    def pair(self, table):
        parts = self.key()
        self.expect("=")
        self.skip(False)
        table = self.descend(table, parts[:-1])
        if parts[-1] in table:
            self.err("duplicate key %r" % parts[-1])
        table[parts[-1]] = self.value()

    def parse(self):
        root = {}
        table = root
        while True:
            self.skip(True)
            if self.i >= len(self.s):
                return root
            if self.peek() != "[":
                self.pair(table)
                self.end_of_line()
                continue
            array = self.s.startswith("[[", self.i)
            self.i += 2 if array else 1
            parts = self.key()
            self.expect("]")
            if array:
                self.expect("]")
                items = self.descend(root, parts[:-1]).setdefault(parts[-1], [])
                if not isinstance(items, list):
                    self.err("key %r is not an array of tables" % parts[-1])
                items.append({})
                table = items[-1]
            else:
                table = self.descend(root, parts)
            self.end_of_line()


# --- the crate graph --------------------------------------------------------

DEP_TABLES = ("dependencies", "dev-dependencies", "dev_dependencies", "build-dependencies", "build_dependencies")


def table(t, key, where):
    v = t.get(key, {})
    if not isinstance(v, dict):
        raise CannotAnswer("%s: %s is not a table" % (where, key))
    return v


class Graph:
    """The packages of one revision: their directories and the names they depend on."""

    def __init__(self, rev, label):
        self.files = set(git("ls-tree", "-r", "-z", "--name-only", rev).split("\0"))
        files = sorted(f for f in self.files if posixpath.basename(f) == "Cargo.toml")
        self.manifests = {}
        for f, text in zip(files, blobs("%s:%s" % (rev, f) for f in files)):
            where = "%s on %s" % (f, label)
            if text is None:
                raise CannotAnswer("cannot read %s" % where)
            try:
                self.manifests[posixpath.dirname(f)] = (where, Toml(text).parse())
            except TomlError as e:
                raise CannotAnswer("cannot parse %s: %s" % (where, e))
        self.names = {}
        self.targets = {}
        self.deps = {}
        for d, (where, m) in self.manifests.items():
            if "package" not in m:
                continue
            name = table(m, "package", where).get("name")
            if not isinstance(name, str):
                raise CannotAnswer("%s: the package has no name" % where)
            self.names[d] = name
            self.read_targets(d, name, m)
            self.deps.setdefault(name, set()).update(self.read_deps(d, where, m))

    def read_targets(self, d, name, m):
        entries = [m["lib"]] if isinstance(m.get("lib"), dict) else []
        for kind in ("bin", "test", "bench", "example"):
            if isinstance(m.get(kind), list):
                entries += [e for e in m[kind] if isinstance(e, dict)]
        for e in entries:
            if isinstance(e.get("path"), str):
                self.targets.setdefault(posixpath.normpath(posixpath.join(d, e["path"])), set()).add(name)

    def workspace_deps(self, d, where, m):
        root = table(m, "package", where).get("workspace")
        if isinstance(root, str):
            at = posixpath.normpath(posixpath.join(d, root))
            up = ["" if at == "." else at]
        else:
            up = [d]
            while up[-1]:
                up.append(posixpath.dirname(up[-1]))
        for a in up:
            if a in self.manifests and "workspace" in self.manifests[a][1]:
                w, wm = self.manifests[a]
                return table(table(wm, "workspace", w), "dependencies", w)
        raise CannotAnswer("%s: a dependency is inherited from a workspace, and no workspace was found" % where)

    def read_deps(self, d, where, m):
        out = set()
        scopes = [m]
        for cfg, t in table(m, "target", where).items():
            if not isinstance(t, dict):
                raise CannotAnswer("%s: target.%s is not a table" % (where, cfg))
            scopes.append(t)
        for scope in scopes:
            for kind in DEP_TABLES:
                for key, spec in table(scope, kind, where).items():
                    if isinstance(spec, dict) and "workspace" in spec:
                        inherited = self.workspace_deps(d, where, m)
                        if key not in inherited:
                            raise CannotAnswer("%s: %s is not in the workspace's dependencies" % (where, key))
                        spec = inherited[key]
                    renamed = spec.get("package") if isinstance(spec, dict) else None
                    out.add(renamed if isinstance(renamed, str) else key)
        return out

    def owners(self, f):
        """The package of the nearest manifest above f, and any naming f as a target."""
        out = set(self.targets.get(f, ()))
        d = posixpath.dirname(f)
        while True:
            if d in self.names:
                out.add(self.names[d])
                break
            if not d:
                break
            d = posixpath.dirname(d)
        return out


def dependents(graphs, crates):
    """crates and every package that reaches one of them through any kind of dependency."""
    rev = {}
    for g in graphs:
        for name, deps in g.deps.items():
            for dep in deps:
                rev.setdefault(dep, set()).add(name)
    seen, todo = set(crates), list(crates)
    while todo:
        for n in rev.get(todo.pop(), ()):
            if n not in seen:
                seen.add(n)
                todo.append(n)
    return seen


# --- reading Rust -----------------------------------------------------------

LITERAL = re.compile(
    r"//[^\n]*|/\*|(?<![A-Za-z0-9_])[bc]?r(#*)\"|\"|'(?:\\(?:u\{[^}\n]*\}|x[0-9A-Fa-f]{2}|[^ux\n])|[^\\'\n])'")
STRING_END = re.compile(r'(?:[^"\\]|\\.)*"', re.S)
NOT_NL = re.compile(r"[^\n]")
COMMENT_EDGE = re.compile(r"/\*|\*/")


def mask(text):
    """text with the inside of every comment, string and char literal blanked at
    the same offsets, or None when a literal or comment does not end."""
    out, pos = [], 0
    while True:
        m = LITERAL.search(text, pos)
        if not m:
            out.append(text[pos:])
            return "".join(out)
        tok = m.group()
        out.append(text[pos:m.start()])
        if tok.startswith("//"):
            end = m.end()
            out.append(" " * len(tok))
        elif tok == "/*":
            depth, end = 1, m.end()
            while depth:
                e = COMMENT_EDGE.search(text, end)
                if not e:
                    return None
                depth += 1 if e.group() == "/*" else -1
                end = e.end()
            out.append(NOT_NL.sub(" ", text[m.start():end]))
        else:
            if tok == '"':
                e = STRING_END.match(text, m.end())
                end = e.end() if e else -1
            elif tok.endswith('"'):
                close = '"' + m.group(1)
                end = text.find(close, m.end())
                end = end + len(close) if end >= 0 else -1
            else:
                end = m.end()
            if end < 0:
                return None
            out.append('"' + NOT_NL.sub(" ", text[m.start() + 1:end - 1]) + '"')
        pos = end


OPEN, CLOSE = "([{<", ")]}>"
BRACKET = re.compile(r"[()\[\]{}<>]")
WORD = r"[A-Za-z_][A-Za-z0-9_]*"
HEADER_MARK = re.compile(r"[()\[\]{};]")
TOKEN = re.compile(r"[{}]|(?<![A-Za-z0-9_#$])(?:struct|enum|fn|impl|trait|mod)(?![A-Za-z0-9_])")
NAME = re.compile(r"\s+(" + WORD + ")")
VIS = re.compile(r"(?<![A-Za-z0-9_])pub(?![A-Za-z0-9_])\s*(\(\s*(?:crate|self|super|in(?![A-Za-z0-9_])))?")
RECEIVER = re.compile(r"^&?(?:'" + WORD + r")?(?:mut)?self(?:$|:)")


def matching(s, i, pairs=OPEN):
    """The offset just past the bracket that closes the one at s[i], or None."""
    depth = 0
    for m in BRACKET.finditer(s, i):
        c = m.group()
        if c in pairs:
            depth += 1
        elif c in CLOSE and OPEN[CLOSE.index(c)] in pairs:
            depth -= 1
            if depth == 0:
                return m.end()
    return None


def drop_angles(s):
    """s without its `<..>` groups; an unbalanced `>` is dropped."""
    out, depth = [], 0
    for c in s:
        if c == "<":
            depth += 1
        elif c == ">":
            depth = max(0, depth - 1)
        elif depth == 0:
            out.append(c)
    return "".join(out)


def drop_attrs(s):
    while True:
        m = re.search(r"#!?\s*\[", s)
        if not m:
            return s
        end = matching(s, m.end() - 1, "[")
        if end is None:
            return s
        s = s[:m.start()] + " " + s[end:]


def split_top(s):
    """s split at its top-level commas, attributes and whitespace dropped."""
    out, depth, start = [], 0, 0
    s = drop_attrs(s)
    for m in re.finditer(r"[()\[\]{}<>,]", s):
        c = m.group()
        if c in OPEN:
            depth += 1
        elif c in CLOSE:
            depth -= 1
        elif depth == 0:
            out.append(s[start:m.start()])
            start = m.end()
    out.append(s[start:])
    return [t for t in (re.sub(r"\s+", "", p) for p in out) if t]


def test_only(attrs):
    """Whether a `#[cfg(..)]` in attrs holds only in a test build."""
    def holds(e):
        e = e.strip()
        m = re.match(r"(all|any)\s*\((.*)\)\Z", e, re.S)
        if not m:
            return e == "test"
        parts = [holds(p) for p in split_top(m.group(2))]
        return bool(parts) and (any(parts) if m.group(1) == "all" else all(parts))
    for m in re.finditer(r"#!?\s*\[\s*cfg\s*(?=\()", attrs):
        end = matching(attrs, m.end(), "(")
        if end and holds(attrs[m.end() + 1:end - 1]):
            return True
    return False


def head_type(t):
    """The last path segment of a type, its generics dropped: `T` for
    `&mut a::T<X>`. '?' when it has none that can be read."""
    t = drop_angles(t).strip()
    t = re.sub(r"^(?:[&*\s]|'" + WORD + r"|(?:mut|const|dyn)(?![A-Za-z0-9_]))+", "", t)
    m = re.match(r"(?:::)?\s*(?:" + WORD + r"\s*::\s*)*(" + WORD + r")\s*(?:\+.*)?\Z", t, re.S)
    return m.group(1) if m else "?"


class Item:
    """One declaration. owner is the impl type, trait or enum it belongs to,
    None for a free item, '?' when the impl's type cannot be read."""

    def __init__(self, kind, scope, owner, name, shape, visible, in_trait=False):
        self.kind, self.scope, self.owner, self.name = kind, scope, owner, name
        self.shape, self.visible, self.in_trait = shape, visible, in_trait


class Block:
    def __init__(self, kind, start, name=None, test=False, visible=False, shown=None):
        self.kind, self.start, self.end, self.name = kind, start, None, name
        self.test, self.visible, self.shown = test, visible, shown


class Source:
    """One Rust file: its masked text, items and impl and trait blocks."""

    def __init__(self, text):
        self.raw = text
        masked = mask(text)
        self.sound = masked is not None
        if masked is None:
            lines = text.split("\n")
            masked = "\n".join(line if m is None else m for line, m in zip(lines, map(mask, lines)))
        self.text = masked
        self.flat = masked.replace("->", "  ").replace("=>", "  ")
        self._scan = None

    def scan(self):
        if self._scan is None:
            self._scan = self._read()
        return self._scan

    def items(self):
        return self.scan()[0]

    def enclosing(self, pos):
        """The innermost impl or trait block around pos, None when there is none
        or the file's braces do not balance."""
        _, blocks = self.scan()
        best = None
        if self.sound:
            for b in blocks:
                if b.start < pos < b.end and (best is None or b.start > best.start):
                    best = b
        return best

    def _header_end(self, i):
        """The offset of the `{` or `;` that ends the header starting at i, or
        None when the brackets around i close first."""
        s, depth = self.flat, 0
        for m in HEADER_MARK.finditer(s, i):
            c = m.group()
            if c in "([":
                depth += 1
            elif c in ")]":
                depth -= 1
                if depth < 0:
                    return None
            elif depth == 0:
                return m.start() if c != "}" else None
        return None

    def _read(self):
        s = self.flat
        items, blocks, stack, pos = [], [], [], 0
        file_test = test_only(s[:re.match(r"(?:\s*#!\s*\[[^\]]*\])*", s).end()])
        skip_to = None
        while True:
            m = TOKEN.search(s, pos)
            if not m:
                break
            tok, at, pos = m.group(), m.start(), m.end()
            if tok == "}":
                if stack:
                    b = stack.pop()
                    b.end = at
                    if b.kind in ("impl", "trait"):
                        blocks.append(b)
                    if b is skip_to:
                        skip_to = None
                else:
                    self.sound = False
                continue
            before = s[max(s.rfind(c, 0, at) for c in "{};") + 1:at]
            test = file_test or (bool(stack) and stack[-1].test) or test_only(before)
            if tok == "{":
                macro = re.search(r"macro_rules!\s*" + WORD + r"\s*\Z", before)
                stack.append(Block("macro" if macro else "other", at, test=test))
                continue
            if tok == "impl":
                end = self._header_end(pos)
                if end is None:
                    continue
                pos = end + 1
                if s[end] == ";":
                    continue
                head = s[m.end():end]
                lead = len(head) - len(head.lstrip())
                if head[lead:lead + 1] == "<":
                    head = head[matching(head, lead, "<") or lead + 1:]
                head = re.split(r"(?<![A-Za-z0-9_])where(?![A-Za-z0-9_])", head)[0]
                flat_head, depth = list(head), 0
                for k, c in enumerate(head):
                    if c == "<":
                        depth += 1
                    if depth:
                        flat_head[k] = " "
                    if c == ">":
                        depth = max(0, depth - 1)
                f = re.search(r"(?<![A-Za-z0-9_])for(?![A-Za-z0-9_])", "".join(flat_head))
                b = Block("impl", end, head_type(head[f.end():] if f else head), test)
                stack.append(b)
                if f and skip_to is None:
                    skip_to = b
                continue
            n = NAME.match(s, pos)
            if not n:
                continue
            name, pos = n.group(1), n.end()
            attrless = drop_attrs(before)
            v = VIS.search(attrless)
            in_macro = "$" in attrless or any(b.kind == "macro" for b in stack)
            visible = in_macro or (bool(v) and not v.group(1))
            visible = visible and not test
            scope = tuple(b.shown for b in stack if b.shown)
            if tok == "fn":
                i = pos
                while s[i:i + 1].isspace():
                    i += 1
                if s[i:i + 1] == "<":
                    i = matching(s, i, "<") or i
                    while s[i:i + 1].isspace():
                        i += 1
                if s[i:i + 1] != "(":
                    continue
                end = matching(s, i, "([{")
                if end is None:
                    continue
                params = split_top(s[i + 1:end - 1])
                recv = "none"
                if params and RECEIVER.match(params[0]):
                    r = params[0].split(":")[0]
                    recv = "self" if r[0] != "&" else "&mut self" if r.endswith("mutself") else "&self"
                types = [re.sub(r"^[^:]*:", "", p) for p in params[0 if recv == "none" else 1:]]
                holder = stack[-1] if stack and stack[-1].kind in ("impl", "trait") else None
                owner = holder.name if holder else None
                in_trait = bool(holder) and holder.kind == "trait"
                if in_trait:
                    visible = holder.visible and not test
                if skip_to is None:
                    items.append(Item("F", scope, owner, name, (len(params), recv, tuple(types)), visible, in_trait))
                end = self._header_end(end)
                if end is None:
                    continue
                pos = end + 1
                if s[end] == "{":
                    stack.append(Block("fn", end, name, test, shown=name))
                continue
            end = self._header_end(pos)
            if end is None:
                continue
            pos = end + 1
            if s[end] == ";":
                continue
            if tok in ("mod", "trait"):
                stack.append(Block(tok, end, name, test, visible, name if tok == "mod" else None))
                continue
            close = matching(s, end, "{")
            if close is None:
                continue
            pos = close
            if skip_to is not None:
                continue
            if tok == "struct":
                items.append(Item("S", scope, None, name, tuple(sorted(split_top(s[end + 1:close - 1]))), visible))
                continue
            i = end + 1
            while True:
                e = re.compile(r"[({\[]").search(s, i, close - 1)
                if not e:
                    break
                i = matching(s, e.start(), "([{") or close
                w = re.search("(" + WORD + r")\s*\Z", s[max(end + 1, e.start() - 200):e.start()]) if e.group() == "{" else None
                if w:
                    fields = tuple(sorted(split_top(s[e.end():i - 1])))
                    items.append(Item("S", scope, name, w.group(1), fields, visible))
        if stack:
            self.sound = False
        return items, blocks


# --- what the branch changed ------------------------------------------------

class Changed:
    """One item whose shape differs between the merge base and the branch."""

    def __init__(self, key, olds, gone):
        self.file, self.kind, self.scope, self.owner, self.name = key
        self.in_trait = any(i.in_trait for i in olds)
        self.visible = any(i.visible for i in olds)
        shapes = gone or [i.shape for i in olds]
        if self.kind == "F":
            self.path_counts = set(s[0] for s in shapes)
            self.method_counts = set(s[0] - 1 for s in shapes if s[1] != "none")
        owner = ("(unread type)" if self.owner == "?" else self.owner,) if self.owner else ()
        self.label = "::".join(self.scope + owner + (self.name,))
        self.pattern = re.compile(r"(?<![A-Za-z0-9_])" + re.escape(self.name) + r"[ \t]*" + re.escape(self.opener))
        self.pick = "(^|[^A-Za-z0-9_])%s[[:space:]]*\\%s" % (self.name, self.opener)

    @property
    def opener(self):
        return "(" if self.kind == "F" else "{"


def by_key(sources):
    out = {}
    for f, src in sources.items():
        for i in src.items():
            out.setdefault((f, i.kind, i.scope, i.owner, i.name), []).append(i)
    return out


def minus(a, b):
    """The shapes a holds more often than b."""
    rest = list(b)
    out = []
    for s in a:
        if s in rest:
            rest.remove(s)
        else:
            out.append(s)
    return out


def changed_items(old, new, crate_of):
    out = []
    olds, news = by_key(old), by_key(new)
    added = {}
    for k in news:
        if k not in olds:
            added.setdefault((k[1], k[4]) + ((k[3],) if k[1] == "S" else ()), []).append(k)
    for k in sorted(olds, key=str):
        shapes = [i.shape for i in olds[k]]
        if k in news:
            now = [i.shape for i in news[k]]
            gone = minus(shapes, now)
            if gone or minus(now, shapes):
                out.append(Changed(k, olds[k], gone))
            continue
        # Gone from its place. The closest new item of its name is where it
        # went: the same shape there is a move, another one is a change.
        found = added.get((k[1], k[4]) + ((k[3],) if k[1] == "S" else ()), [])
        if not found:
            continue
        rank = lambda c: (crate_of(k[0]) == crate_of(c[0]), c[3] == k[3])
        best = max(map(rank, found))
        now = [i.shape for c in found if rank(c) == best for i in news[c]]
        gone = [s for s in shapes if s not in now]
        if gone:
            out.append(Changed(k, olds[k], gone))
    return out


# --- what a site names ------------------------------------------------------

def count_args(s):
    """Arguments of the call whose `(` ends just before s, None when they cannot
    be counted: the call does not close in s, or a `|` at the top level makes its
    commas ambiguous. Only a turbofish `::<` nests angle brackets, since a bare
    `<` in an argument is a comparison."""
    depth, angle, commas, cur = 1, 0, 0, 0
    for i, c in enumerate(s):
        if c in "([{":
            depth += 1
            cur = 1
        elif c in ")]}":
            depth -= 1
            if depth == 0:
                return commas + cur
        elif c == "<" and s[max(0, i - 2):i] == "::":
            angle += 1
            cur = 1
        elif c == ">" and angle:
            angle -= 1
        elif depth == 1 and not angle and c == ",":
            commas += 1
            cur = 0
        elif depth == 1 and not angle and c == "|":
            return None
        elif c not in " \t":
            cur = 1
    return None


def qualifier(s, at):
    """How the name at s[at] is reached: ("decl",), ("method",), ("bare",),
    ("path", last segment), ("qself", text inside `<..>`) or ("unknown",)."""
    i = len(s[max(0, at - 400):at].rstrip()) + max(0, at - 400)
    if s[i - 1:i] == "." and s[i - 2:i] != "..":
        return ("method",)
    if s[max(0, i - 2):i] != "::":
        if re.search(r"(?<![A-Za-z0-9_])fn\Z", s[max(0, i - 3):i]):
            return ("decl",)
        return ("bare",)
    i -= 2
    while i and s[i - 1].isspace():
        i -= 1
    if s[i - 1:i] == ">":
        depth, j = 0, i
        while j:
            j -= 1
            if s[j] == ">":
                depth += 1
            elif s[j] == "<":
                depth -= 1
                if depth == 0:
                    break
            elif s[j] in ";{}":
                return ("unknown",)
        if depth:
            return ("unknown",)
        inside, before = s[j + 1:i - 1], s[max(0, j - 200):j].rstrip()
        if not before.endswith("::"):
            # `<T>::name(`, or `Type<T>::name(` in a macro's input.
            return ("qself", before.split("\n")[-1].split(" ")[-1] + "<" + inside)
        i = len(s[:j].rstrip()[:-2].rstrip())
    m = re.search(r"\$?" + WORD + r"\Z", s[max(0, i - 200):i])
    if m:
        return ("path", m.group())
    return ("unknown",) if s[i - 1:i] in (")", "]") else ("path", "")


_base_lines = []


def base_lines():
    """(path, number, text) of every line on the base tip that can rename a type
    or compile a file from elsewhere."""
    if not _base_lines:
        out = git("grep", "-z", "-n", "-I", "-F", "-e", " as ", "-e", "type ", "-e", '"../',
                  base_tip, "--", "*.rs", ok=(0, 1))
        # Older gits end the line number with `:` under -z, newer ones with NUL.
        for m in re.finditer(r"(?m)^[^\0\n:]*:([^\0\n]*)\0([0-9]+)[\0:](.*)$", out):
            _base_lines.append((m.group(1), int(m.group(2)), m.group(3)))
    return _base_lines


class Aliases:
    """Every `type X = ..` and `use .. as X` on the base tip, by name."""

    AS = re.compile(r"(" + WORD + r")\s+as\s+(" + WORD + ")")
    TYPE = re.compile(r"(?<![A-Za-z0-9_])type\s+(" + WORD + ")")
    # A line of a `use`, or of the list inside a wrapped one; any other `as` is
    # a cast or a `<T as Trait>`.
    USE = re.compile(r"(?<![A-Za-z0-9_])(?:use|extern)(?![A-Za-z0-9_])|\A[A-Za-z0-9_\s:,{}*;#]*\Z")

    def __init__(self):
        self.heads, self.impl_heads, self.modules = {}, {}, set()
        wrapped = {}
        for f, n, line in base_lines():
            line = line.split("//")[0]
            if " as " in line and self.USE.search(line):
                for m in self.AS.finditer(line):
                    self.add(m.group(2), m.group(1), True)
                    if m.group(1)[0].islower():
                        self.modules.add(m.group(2))
            if "type" in line:
                for m in self.TYPE.finditer(line):
                    if ";" in line[m.end():]:
                        self.add_type(line, m)
                    else:
                        wrapped.setdefault(f, []).append(n)
        for numbers, text in zip(wrapped.values(), blobs("%s:%s" % (base_tip, f) for f in wrapped)):
            lines = (text or "").split("\n")
            for n in numbers:
                line = ""
                for part in lines[n - 1:n + 40]:
                    line += part.split("//")[0] + "\n"
                    if ";" in part:
                        break
                for m in self.TYPE.finditer(line):
                    self.add_type(line, m)

    def add_type(self, text, m):
        end = text.find(";", m.end())
        rest = text[m.end():end if end >= 0 else len(text)].replace("->", "  ").replace("=>", "  ")
        lead = len(rest) - len(rest.lstrip())
        if rest[lead:lead + 1] == "<":
            rest = rest[matching(rest, lead, "<") or lead:]
        if "=" in rest:
            top = re.match(r"(?:pub(?:\([^)]*\))?\s+)?\Z", text[:m.start()])
            rhs = re.split(r"(?<![A-Za-z0-9_])where(?![A-Za-z0-9_])", rest.split("=", 1)[1])[0]
            # A tuple, an array or a function pointer has no impl of its own.
            if not re.match(r"\s*(?:[(\[!]|(?:unsafe\s+)?(?:extern\s|fn\s*\())", rhs):
                self.add(m.group(1), head_type(rhs), bool(top))

    def add(self, name, head, for_impl):
        if name == head:
            return
        self.heads.setdefault(name, set()).add(head)
        if for_impl:
            self.impl_heads.setdefault(name, set()).add(head)

    @staticmethod
    def closure(table, name):
        seen, todo = {name}, [name]
        while todo:
            for h in table.get(todo.pop(), ()):
                if h not in seen:
                    seen.add(h)
                    todo.append(h)
        return seen

    def same_type(self, used, item):
        """Whether `used` at a site can be the type the item's impl names."""
        if used == item.owner:
            return True
        names = self.closure(self.heads, used)
        # An associated type often shares the name of a real type, so an indented
        # alias renames the impl's type only when it is in the item's own file.
        table = self.heads if item.local_alias else self.impl_heads
        return "?" in names or bool(names & self.closure(table, item.owner))


_aliases = []


def aliases():
    if not _aliases:
        _aliases.append(Aliases())
    return _aliases[0]


def can_name(item, src, at, how):
    """Whether the path at a site can name the item. What cannot be read can."""
    if how[0] == "unknown":
        return True
    if how[0] == "bare":
        return item.owner is None or item.kind == "S"
    if how[0] == "method":
        return item.kind == "S" or item.owner is not None
    if item.owner is None:
        # A free item: no type, `Self` or `<T>` leads to it, only a module does.
        if how[0] == "qself":
            return False
        q = how[1]
        return q != "Self" and (not q[:1].isupper() or q in aliases().modules)
    if item.in_trait or item.owner == "?":
        return True
    if how[0] == "qself":
        if "$" in how[1]:
            return True
        names = re.findall(WORD, how[1])
    else:
        if how[1].startswith("$") and how[1] != "$crate":
            return True
        names = [how[1]]
    for n in names:
        if n == "Self":
            block = src.enclosing(at)
            if block is None or block.name == "?":
                return True
            if block.kind == "trait":
                continue
            n = block.name
        if aliases().same_type(n, item):
            return True
    return False


DECLARES = re.compile(r"(?:(?<![A-Za-z0-9_])(?:struct|enum|union|trait|impl|for)\s+|->\s*)\Z")


WORD_CHARS = "".join(map(chr, list(range(48, 58)) + list(range(65, 91)) + list(range(97, 123)))) + "_"


def named_elsewhere(item, raw, at, ruled):
    """Whether the unmasked text right before raw[at] already shows a path, a
    method call or a declaration that cannot name the function. Spares masking
    most files."""
    before = raw[max(0, at - 120):at]
    if before.endswith("::"):
        rest = before[:-2].rstrip(WORD_CHARS)
        q = before[len(rest):-2]
        if not q or q == "Self" or not rest or rest[-1] in "$#":
            return False
        if q not in ruled:
            ruled[q] = not can_name(item, None, at, ("path", q))
        return ruled[q]
    if before[-1:] == "." and before[-2:-1] != ".":
        return not item.method_counts or not can_name(item, None, at, ("method",))
    return before.endswith((" fn ", "\nfn "))


def site_verdict(item, src, m, line_end):
    """None when the match is no site of the item, else "" or "uncounted"."""
    if item.kind == "S":
        line_start = src.raw.rfind("\n", 0, m.start()) + 1
        if DECLARES.search(src.raw[line_start:m.start()]):
            return None
        return "" if can_name(item, src, m.start(), qualifier(src.raw, m.start())) else None
    how = qualifier(src.text, m.start())
    if how[0] == "decl":
        return None
    counts = item.method_counts if how[0] == "method" else item.path_counts
    if not counts:
        return None
    argc = count_args(src.flat[m.end():line_end])
    if argc is not None and argc not in counts:
        return None
    if not can_name(item, src, m.start(), how):
        return None
    return "uncounted" if argc is None else ""


# --- files compiled into another package ------------------------------------

INCLUDE = re.compile(r"(?:(?<![A-Za-z0-9_])path\s*=\s*|include!\s*\(\s*)\"([^\"]+)\"")


class Owners:
    """The packages a file is compiled into, over several revisions."""

    def __init__(self, branch_sources):
        self.branch_sources, self.known, self.graphs = branch_sources, {}, None

    def load(self):
        if self.graphs is not None:
            return
        self.graphs = [Graph(base_tip, base_arg), Graph(branch_tip, branch_arg)]
        self.includes = []
        for f, _, line in base_lines():
            if '"../' in line:
                self.add_includes(f, line)
        for f, src in self.branch_sources.items():
            self.add_includes(f, src.raw)

    def add_includes(self, f, text):
        for m in INCLUDE.finditer(text):
            path = posixpath.normpath(m.group(1))
            if not path.startswith("../"):
                continue
            full = posixpath.normpath(posixpath.join(posixpath.dirname(f), path))
            # An inline module shifts what the path is relative to. When it does
            # not lead to a file, every file with its tail counts.
            exact = any(full in g.files for g in self.graphs)
            self.includes.append((f, full if exact else None, re.sub(r"^(?:\.\./)+", "", path)))

    def nearest(self, f):
        self.load()
        return set().union(*[g.owners(f) for g in self.graphs])

    def of(self, f):
        if f not in self.known:
            own = self.nearest(f)
            for includer, full, tail in self.includes:
                if own and (f == full if full else ("/" + f).endswith("/" + tail)):
                    own = own | self.nearest(includer)
            self.known[f] = own
        return self.known[f]


# --- the check --------------------------------------------------------------

def main():
    old, new, touched = {}, {}, set()
    raw = git("diff", "--raw", "-z", "--no-abbrev", "--no-renames", merge_base, branch_tip).split("\0")
    wanted = []
    for meta, f in zip(raw[0::2], raw[1::2]):
        touched.add(f)
        fields = meta.split(" ")
        if f.endswith(".rs"):
            wanted += [(side, f, sha) for side, sha in ((old, fields[2]), (new, fields[3])) if sha.strip("0")]
    for (side, f, sha), text in zip(wanted, blobs(w[2] for w in wanted)):
        if text is None:
            raise CannotAnswer("cannot read %s (%s)" % (f, sha))
        side[f] = Source(text)

    # Newest first, so a file's first commit here is the newest that touched it.
    commits, subject = {}, ""
    log = git("log", "-z", "--name-only", "--no-renames", "--format=%x01%h %s",
              "%s..%s" % (merge_base, base_tip), "--", "*.rs")
    for tok in log.split("\0"):
        tok = tok.lstrip("\n")
        if tok.startswith("\x01"):
            subject = tok[1:]
        elif tok:
            commits.setdefault(tok, []).append(subject)
    overlap = [f for f in commits if f in touched]

    owners = Owners(new)
    changed = changed_items(old, new, owners.of)

    n_structs = sum(1 for c in changed if c.kind == "S")
    n_fns = len(changed) - n_structs
    checked = (
        "checked %d struct(s) and %d function(s) changed on %s against %d .rs file(s) changed on %s since the merge "
        "base %s (%d searched in full, %d also touched by the branch and searched on the lines %s added)"
        % (n_structs, n_fns, branch_arg, len(commits), base_arg, mb_short, len(commits) - len(overlap), len(overlap),
           base_arg))
    hits = find_sites(changed, owners, old, commits, overlap) if changed and commits else []
    if not hits:
        say(sys.stdout, "guard: %s: no stale site" % checked)
        return CLEAN

    say(sys.stderr, "guard: %s changes a shape that code landed on %s after the merge base %s still uses:"
        % (branch_arg, base_arg, mb_short))
    newest = {}
    for f, ln, item, note in hits:
        if item.kind == "F":
            what = "call %s(%s" % (item.name, " (uncounted)" if note else "")
        elif item.owner:
            what = "variant %s::%s literal" % (item.owner, item.name)
        else:
            what = "struct %s literal" % item.name
        if (f, item.pick) not in newest:
            # The newest post-fork commit whose diff adds or removes a matching
            # line, else the newest that touched the file at all. With one
            # commit both are that one.
            found = ""
            if len(commits[f]) > 1:
                found = git("log", "-1", "--format=%h %s", "-G", item.pick, "%s..%s" % (merge_base, base_tip),
                            "--", ":(literal)" + f).strip("\n")
            newest[f, item.pick] = found or commits[f][0]
        crate = "/".join(sorted(item.home)) or "(no package)"
        say(sys.stderr, "guard:   %s: %s (line %d; changed on %s by %s); the changed item is %s %s in %s"
            % (f, what, ln, base_arg, newest[f, item.pick], crate, item.label, item.file))
    say(sys.stderr, "guard: %s" % checked)
    say(sys.stderr, "guard: rebase onto %s and update the site" % base_arg)
    return STALE


def say(stream, line):
    # A path or a commit subject is attacker-controlled text bound for a terminal.
    line = re.sub(r"[\x00-\x08\x0b-\x1f\x7f]", "", line)
    stream.buffer.write(line.encode("utf-8", "surrogateescape") + b"\n")


def find_sites(changed, owners, old, commits, overlap):
    owners.load()
    base = owners.graphs[0]
    files = sorted(commits)
    texts = dict(zip(files, blobs("%s:%s" % (base_tip, f) for f in files)))
    now = by_key(dict((f, Source(texts[f])) for f in overlap if texts[f] is not None and f in old))
    for item in changed:
        item.home = owners.nearest(item.file)
        # A package <base> renamed or removed has sites under a name this cannot
        # connect to it, so the item counts as being in no known package.
        item.crates = owners.of(item.file) if item.home & set(base.names.values()) else set()
        item.reach = dependents(owners.graphs, item.crates)
        item.local_alias = bool(item.owner) and bool(
            re.search(r"(?<![A-Za-z0-9_])type\s+" + re.escape(item.owner) + r"(?![A-Za-z0-9_])", old[item.file].text))
        # <base> can have widened it since. A file <base> no longer has the
        # item in says nothing, so the item counts as visible.
        if item.file in commits:
            there = now.get((item.file, item.kind, item.scope, item.owner, item.name))
            item.visible = item.visible or there is None or any(i.visible for i in there)

    hits, ruled = [], {}
    for f in files:
        if texts[f] is None:
            continue
        crates = owners.of(f)
        near = [i for i in changed
                if not crates or not i.crates or crates & i.crates or (i.visible and crates & i.reach)]
        near = [i for i in near if any(
            i.kind == "S" or not named_elsewhere(i, texts[f], m.start(), ruled.setdefault(i, {}))
            for m in i.pattern.finditer(texts[f]))]
        if not near:
            continue
        src = Source(texts[f])
        starts = [0] + [m.end() for m in re.finditer("\n", src.raw)]
        lines = added_lines(f) if f in overlap else None
        for item in near:
            for m in item.pattern.finditer(src.raw if item.kind == "S" else src.text):
                ln = bisect.bisect_right(starts, m.start())
                if lines is not None and ln not in lines:
                    continue
                end = starts[ln] - 1 if ln < len(starts) else len(src.raw)
                note = site_verdict(item, src, m, end)
                if note is not None:
                    hits.append((f, ln, item, note))
                    break
    return sorted(hits, key=lambda h: (h[0], h[1], h[2].label, h[2].file))


def added_lines(f):
    """The lines of f on <base> that <base> added after the merge base."""
    out = set()
    diff = git("diff", "-U0", "--no-color", "--no-ext-diff", "--no-renames", merge_base, base_tip, "--",
               ":(literal)" + f)
    for m in re.finditer(r"(?m)^@@ -\S+ \+(\d+)(?:,(\d+))? @@", diff):
        start = int(m.group(1))
        out.update(range(start, start + int(m.group(2) or 1)))
    return out


try:
    code = main()
    sys.stdout.flush()
    sys.stderr.flush()
except CannotAnswer as e:
    say(sys.stderr, "guard: %s" % e)
    code = 2
sys.exit(code)
PY

# 10 is a stale site, so that a Python that fails to start or dies on its own
# (exit 1) is never read as one.
rc=0
python3 -I "$work/analyze.py" "$branch_arg" "$base_arg" "$branch_tip" "$base_tip" "$merge_base" "$mb_short" || rc=$?
case "$rc" in
  0) exit 0 ;;
  10) exit 1 ;;
  2) exit 2 ;;
  *) fail "the analysis failed (python3 exited $rc)" ;;
esac
