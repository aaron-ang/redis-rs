#!/usr/bin/env python3
"""Generate src/commands/table.rs from a running Redis server.

The file holds the `Command` enum, Redis' metadata for every command in
it and for all of their subcommands (what `COMMAND INFO` and `COMMAND
DOCS` report), and each command's Redis group, which picks the module
under src/network/server/ that runs it. It also lists the ACL categories
of every command and subcommand Redis has, but for those of modules, as
ACL rules may name a command this server lacks. Run it against the Redis release
the server follows, for example:

    redis-server --port 0 --unixsocket /tmp/redis.sock &
    python3 scripts/gen_command_table.py /tmp/redis.sock

The commands are those of the `Command` enum the file already has. To add
one, name its variant after the socket, with its Redis name if that is
not the variant in lowercase:

    python3 scripts/gen_command_table.py /tmp/redis.sock HSet GeoRadiusRo=georadius_ro

It waits for the socket, and replaces src/commands/table.rs only once the
whole table is generated. The output is formatted here, as rustfmt gives
up on its long strings.
"""

import os
import pathlib
import re
import socket
import sys
import time

ROOT = pathlib.Path(__file__).resolve().parent.parent
TABLE = ROOT / "src" / "commands" / "table.rs"


class Resp3:
    """A minimal RESP3 client, enough for COMMAND INFO and COMMAND DOCS."""

    def __init__(self, path, wait=10.0):
        # Redis may not have made its socket yet.
        deadline = time.monotonic() + wait
        while True:
            self.sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
            try:
                self.sock.connect(path)
                break
            except (FileNotFoundError, ConnectionRefusedError):
                self.sock.close()
                if time.monotonic() > deadline:
                    raise
                time.sleep(0.1)
        self.buf = b""
        self.call("HELLO", "3")

    def call(self, *args):
        out = b"*%d\r\n" % len(args)
        for arg in args:
            arg = arg.encode()
            out += b"$%d\r\n%s\r\n" % (len(arg), arg)
        self.sock.sendall(out)
        return self.read()

    def line(self):
        while b"\r\n" not in self.buf:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk
        line, self.buf = self.buf.split(b"\r\n", 1)
        return line

    def exact(self, n):
        while len(self.buf) < n + 2:
            chunk = self.sock.recv(65536)
            if not chunk:
                raise EOFError("connection closed")
            self.buf += chunk
        data, self.buf = self.buf[:n], self.buf[n + 2 :]
        return data

    def read(self):
        line = self.line()
        kind, rest = line[:1], line[1:]
        if kind == b"+":
            return rest.decode()
        if kind == b"-":
            raise RuntimeError(rest.decode())
        if kind == b":":
            return int(rest)
        if kind == b"$":
            return self.exact(int(rest)).decode()
        if kind == b"=":
            # A verbatim string: drop its `txt:` format prefix.
            return self.exact(int(rest)).decode()[4:]
        if kind == b"_":
            return None
        if kind in (b"*", b"~"):
            return [self.read() for _ in range(int(rest))]
        if kind == b"%":
            items = {}
            for _ in range(int(rest)):
                key = self.read()
                items[key] = self.read()
            return items
        raise RuntimeError(f"unexpected reply type {kind!r}")


def command_variants(added):
    """The `Command` variants, in declaration order, each with the name
    Redis has for it if that is not the variant in uppercase: those of the
    table, then `added`, each placed before the first whose name sorts
    after its own."""
    source = TABLE.read_text()
    enum = re.search(r"pub enum Command \{(.*?)\n\}", source, re.DOTALL)
    if enum is None:
        raise RuntimeError(f"no `Command` enum in {TABLE}")
    body = enum.group(1)
    variants = []
    serialize = None
    for line in body.splitlines():
        line = line.strip()
        attr = re.match(r'#\[strum\(serialize = "([^"]+)"\)\]', line)
        if attr:
            serialize = attr.group(1)
            continue
        variant = re.match(r"([A-Za-z]+),", line)
        if variant:
            variants.append((variant.group(1), serialize))
            serialize = None
    for arg in added:
        variant, _, name = arg.partition("=")
        if not re.fullmatch(r"[A-Z][A-Za-z]*", variant):
            raise RuntimeError(f"not a variant name: {variant}")
        if any(v == variant for v, _ in variants):
            raise RuntimeError(f"{variant} is in the table already")
        serialize = name.upper() if name and name.upper() != variant.upper() else None
        key = redis_name((variant, serialize))
        at = next(
            (i for i, v in enumerate(variants) if redis_name(v) > key), len(variants)
        )
        variants.insert(at, (variant, serialize))
    return variants


def redis_name(variant):
    """Redis' name, in lowercase, of a `(variant, serialize)` pair."""
    name, serialize = variant
    return (serialize or name).lower()


# The `Family` variant of a Redis group, if not the group in title case.
FAMILY_NAMES = {
    "generic": "Keyspace",
    "hyperloglog": "HyperLogLog",
    "pubsub": "PubSub",
}


def family_name(group):
    """The `Family` variant, and its enum's prefix, of a Redis group."""
    if group in FAMILY_NAMES:
        return FAMILY_NAMES[group]
    return "".join(part.title() for part in group.split("-"))


def command_enums(variants, groups):
    """The `Command` enum, `Family`, an enum per family, and the functions
    that go from one to the other, as Rust lines."""
    families = sorted({family_name(g) for g in groups})
    out = [
        "/// Every command this server runs, ordered as [`COMMANDS`]. To add one,",
        "/// rerun the script with its variant name.",
        "#[derive(Debug, Clone, Copy, PartialEq, Eq, Display, EnumString, VariantArray)]",
        '#[strum(ascii_case_insensitive, serialize_all = "UPPERCASE")]',
        "pub enum Command {",
    ]
    for name, serialize in variants:
        if serialize:
            out.append(f'    #[strum(serialize = "{serialize}")]')
        out.append(f"    {name},")
    out += [
        "}",
        "",
        "/// A command as its Redis group, which picks the module that runs it,",
        "/// holding it as that group's own enum, so each module matches only its",
        "/// own commands, and the compiler checks it runs them all. Replay of",
        "/// writes is not checked so: a write needs its own `replay` arm.",
        "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
        "pub enum Family {",
    ]
    out += [f"    {f}({f}Command)," for f in families]
    out.append("}")
    for family in families:
        group = next(g for g in groups if family_name(g) == family)
        members = [v for v, g in zip(variants, groups) if family_name(g) == family]
        out += [
            "",
            f"/// The commands in Redis' `{group}` group.",
            "#[derive(Debug, Clone, Copy, PartialEq, Eq)]",
            f"pub enum {family}Command {{",
        ]
        out += [f"    {name}," for name, _ in members]
        out += [
            "}",
            "",
            f"impl From<{family}Command> for Command {{",
            f"    fn from(command: {family}Command) -> Self {{",
            "        match command {",
        ]
        out += [
            f"            {family}Command::{name} => Command::{name},"
            for name, _ in members
        ]
        out += ["        }", "    }", "}"]
    out += [
        "",
        "impl Command {",
        "    /// The command's Redis group, which picks the module that runs it.",
        "    #[must_use]",
        "    pub const fn family(self) -> Family {",
        "        match self {",
    ]
    for (name, _), group in zip(variants, groups):
        family = family_name(group)
        out.append(
            f"            Command::{name} => Family::{family}({family}Command::{name}),"
        )
    out += ["        }", "    }", "}"]
    return out


def blocking_fn(variants, blocking):
    """`Command::is_blocking`, as Rust lines."""
    names = [f"Command::{name}" for (name, _), b in zip(variants, blocking) if b]
    pattern = " | ".join(names)
    out = [
        "",
        "impl Command {",
        "    /// Whether Redis flags the command `blocking`: it may wait for other",
        "    /// clients or replicas.",
        "    #[must_use]",
        "    pub const fn is_blocking(self) -> bool {",
    ]
    if not names:
        out.append("        false")
    # As rustfmt lays it out: on one line if its arguments take at most 60
    # characters, else one per line, and the pattern split if too long.
    elif len(pattern) + len("self, ") <= 60:
        out.append(f"        matches!(self, {pattern})")
    elif len(pattern) + 12 <= WIDTH:
        out += [
            "        matches!(",
            "            self,",
            f"            {pattern}",
            "        )",
        ]
    else:
        out += ["        matches!(", "            self,"]
        out.append(f"            {names[0]}")
        out += [f"                | {n}" for n in names[1:]]
        out.append("        )")
    out += ["    }", "}"]
    return out


WIDTH = 100


class Atom:
    def __init__(self, text):
        self.text = text

    def flat(self):
        return self.text

    def lines(self, indent):
        return [self.text]


class Group:
    """Items between `open` and `close`, on one line if they fit, else one
    per line. `rest` is a struct's `..Default` tail."""

    def __init__(self, open, items, close, rest=None):
        self.open, self.items, self.close, self.rest = open, items, close, rest

    def flat(self):
        parts = [item.flat() for item in self.items]
        if self.rest:
            parts.append(self.rest)
        if not parts:
            return self.open.rstrip() + self.close.lstrip()
        return self.open + ", ".join(parts) + self.close

    def lines(self, indent):
        pad = " " * (indent + 4)
        out = [self.open.rstrip()]
        for item in self.items:
            sub = render(item, indent + 4, ",")
            out.append(pad + sub[0])
            out.extend(sub[1:])
        if self.rest:
            out.append(pad + self.rest)
        out.append(" " * indent + self.close.lstrip())
        return out


class Field:
    def __init__(self, name, value):
        self.name, self.value = name, value

    def flat(self):
        return f"{self.name}: {self.value.flat()}"

    def lines(self, indent):
        sub = self.value.lines(indent)
        return [f"{self.name}: {sub[0]}"] + sub[1:]


class Wrap:
    def __init__(self, prefix, value, suffix):
        self.prefix, self.value, self.suffix = prefix, value, suffix

    def flat(self):
        return self.prefix + self.value.flat() + self.suffix

    def lines(self, indent):
        sub = self.value.lines(indent)
        sub[0] = self.prefix + sub[0]
        sub[-1] = sub[-1] + self.suffix
        return sub


def render(node, indent, trail=""):
    """`node` as lines, the first unindented, ending with `trail`."""
    flat = node.flat()
    if indent + len(flat) + len(trail) <= WIDTH or isinstance(node, Atom):
        return [flat + trail]
    lines = node.lines(indent)
    lines[-1] += trail
    return lines


def struct(name, fields, rest=None):
    return Group(f"{name} {{ ", [Field(k, v) for k, v in fields], " }", rest)


def slice_(items):
    return Group("&[", list(items), "]")


def lit(s):
    out = ['"']
    for ch in s:
        if ch == '"':
            out.append('\\"')
        elif ch == "\\":
            out.append("\\\\")
        elif ch == "\n":
            out.append("\\n")
        elif ch == "\r":
            out.append("\\r")
        elif ch == "\t":
            out.append("\\t")
        elif ord(ch) < 0x20:
            out.append(f"\\u{{{ord(ch):x}}}")
        else:
            out.append(ch)
    out.append('"')
    return Atom("".join(out))


def some(node):
    return Wrap("Some(", node, ")")


def opt(s):
    return Atom("None") if s is None else some(lit(s))


def num(n):
    # Emitted unquoted, so only an integer reply may reach the table.
    if type(n) is not int:
        raise RuntimeError(f"expected an integer, got {n!r}")
    return Atom(str(n))


def strs(items):
    return slice_(lit(s) for s in items)


def key_spec(spec):
    begin = spec["begin_search"]
    if begin["type"] == "index":
        bs = Wrap("BeginSearch::Index(", num(begin["spec"]["index"]), ")")
    elif begin["type"] == "keyword":
        s = begin["spec"]
        bs = struct(
            "BeginSearch::Keyword",
            [("keyword", lit(s["keyword"])), ("startfrom", num(s["startfrom"]))],
        )
    elif begin["type"] == "unknown":
        bs = Atom("BeginSearch::Unknown")
    else:
        raise RuntimeError(f"begin_search {begin['type']} needs a BeginSearch variant")
    find = spec["find_keys"]
    if find["type"] == "range":
        s = find["spec"]
        fk = struct(
            "FindKeys::Range",
            [(k, num(s[k])) for k in ("lastkey", "keystep", "limit")],
        )
    elif find["type"] == "unknown":
        fk = Atom("FindKeys::Unknown")
    elif find["type"] == "keynum":
        s = find["spec"]
        fk = struct(
            "FindKeys::Keynum",
            [(k, num(s[k])) for k in ("keynumidx", "firstkey", "keystep")],
        )
    else:
        raise RuntimeError(f"find_keys {find['type']} needs a FindKeys variant")
    return struct(
        "KeySpec",
        [
            ("notes", opt(spec.get("notes"))),
            ("flags", strs(spec["flags"])),
            ("begin_search", bs),
            ("find_keys", fk),
        ],
    )


ARG_FIELDS = {
    "name",
    "type",
    "display_text",
    "key_spec_index",
    "token",
    "summary",
    "since",
    "deprecated_since",
    "flags",
    "arguments",
}


def arg(a):
    unknown = set(a) - ARG_FIELDS
    if unknown:
        raise RuntimeError(f"unknown argument fields {unknown}")
    fields = [("name", lit(a["name"])), ("kind", lit(a["type"]))]
    if "display_text" in a:
        fields.append(("display_text", opt(a["display_text"])))
    if "key_spec_index" in a:
        fields.append(("key_spec_index", some(num(a["key_spec_index"]))))
    for field in ("token", "summary", "since", "deprecated_since"):
        if field in a:
            fields.append((field, opt(a[field])))
    if "flags" in a:
        fields.append(("flags", strs(a["flags"])))
    if "arguments" in a:
        fields.append(("arguments", some(args(a["arguments"]))))
    return struct("Arg", fields, "..Arg::NONE")


def args(items):
    return slice_(arg(a) for a in items)


DOC_FIELDS = {
    "summary",
    "since",
    "group",
    "complexity",
    "doc_flags",
    "deprecated_since",
    "replaced_by",
    "history",
    "arguments",
    "subcommands",
}


def docs(d):
    unknown = set(d) - DOC_FIELDS
    if unknown:
        raise RuntimeError(f"unknown doc fields {unknown}")
    history = d.get("history")
    if history is not None:
        history = some(
            slice_(
                Group("(", [lit(since), lit(change)], ")") for since, change in history
            )
        )
    arguments = d.get("arguments")
    return struct(
        "Docs",
        [
            ("summary", opt(d.get("summary"))),
            ("since", opt(d.get("since"))),
            ("group", lit(d["group"])),
            ("complexity", opt(d.get("complexity"))),
            ("doc_flags", strs(d.get("doc_flags", []))),
            ("deprecated_since", opt(d.get("deprecated_since"))),
            ("replaced_by", opt(d.get("replaced_by"))),
            ("history", history or Atom("None")),
            ("arguments", Atom("None") if arguments is None else some(args(arguments))),
        ],
    )


def spec(info, doc):
    (name, arity, flags, first, last, step, acl, tips, key_specs, subs) = info
    sub_docs = doc.get("subcommands")
    if subs and sub_docs is None:
        raise RuntimeError(f"{name} has subcommands but no subcommand docs")
    subs = sorted(subs, key=lambda s: s[0])
    if sub_docs is None:
        subcommands = Atom("None")
    else:
        subcommands = some(slice_(spec(s, sub_docs[s[0]]) for s in subs))
    return struct(
        "CommandSpec",
        [
            ("name", lit(name)),
            ("arity", num(arity)),
            ("flags", strs(flags)),
            ("first_key", num(first)),
            ("last_key", num(last)),
            ("key_step", num(step)),
            ("acl_categories", strs(c.removeprefix("@") for c in acl)),
            ("tips", strs(tips)),
            ("key_specs", slice_(key_spec(k) for k in key_specs)),
            ("subcommands", subcommands),
            ("docs", docs(doc)),
        ],
    )


def acl_commands(redis):
    """The `ACL_COMMANDS` table: every command and subcommand Redis has,
    but for those of modules, with its ACL categories, sorted by name."""
    docs = redis.call("COMMAND", "DOCS")
    rows = []

    def add(info):
        name, acl, subs = info[0], info[6], info[9]
        rows.append((name, [c.removeprefix("@") for c in acl]))
        for sub in subs:
            add(sub)

    for info in redis.call("COMMAND"):
        if "module" not in docs[info[0]]:
            add(info)
    rows.sort()
    out = [
        "",
        "/// Every command and subcommand Redis has, but for those of modules,",
        "/// with its ACL categories without the leading `@`, sorted by name:",
        "/// what ACL rules and `ACL CAT` know.",
        "#[rustfmt::skip]",
        f"pub(super) static ACL_COMMANDS: [(&str, &[&str]); {len(rows)}] = [",
    ]
    for name, acl in rows:
        cats = ", ".join(lit(c).flat() for c in acl)
        out.append(f"    ({lit(name).flat()}, &[{cats}]),")
    out.append("];")
    return out


def main():
    redis = Resp3(sys.argv[1])
    version = redis.call("INFO", "server")
    found = re.search(r"redis_version:(\S+)", version)
    if found is None:
        raise RuntimeError("INFO server has no redis_version")
    version = found.group(1)
    variants = command_variants(sys.argv[2:])
    entries, groups, blocking = [], [], []
    for variant in variants:
        name = redis_name(variant)
        [info] = redis.call("COMMAND", "INFO", name)
        doc = redis.call("COMMAND", "DOCS", name)
        if info is None or name not in doc:
            raise RuntimeError(f"Redis has no command {name}")
        entries.append(spec(info, doc[name]))
        groups.append(doc[name]["group"])
        blocking.append("blocking" in info[2])
    out = [
        f"// @generated by scripts/gen_command_table.py from Redis {version}.",
        "// Do not edit: rerun the script instead.",
        "",
        "// The variants keep the commands' names, so may share a prefix, and",
        "// `Command::family` has an arm per command.",
        "#![allow(clippy::enum_variant_names, clippy::too_many_lines)]",
        "",
        "use strum::{Display, EnumString, VariantArray};",
        "",
        "use super::{Arg, BeginSearch, CommandSpec, Docs, FindKeys, KeySpec};",
        "",
    ]
    out += command_enums(variants, groups)
    out += blocking_fn(variants, blocking)
    out += [
        "",
        "/// Redis' metadata for each `Command`, in declaration order.",
        "#[rustfmt::skip]",
        f"pub(super) static COMMANDS: [CommandSpec; {len(entries)}] = [",
    ]
    for entry in entries:
        first, *rest = render(entry, 4, ",")
        out.append("    " + first)
        out.extend(rest)
    out.append("];")
    out += acl_commands(redis)
    # Replace the table in one step, so a failure leaves the old one.
    tmp = TABLE.with_suffix(".rs.tmp")
    tmp.write_text("\n".join(out) + "\n")
    os.replace(tmp, TABLE)


if __name__ == "__main__":
    main()
