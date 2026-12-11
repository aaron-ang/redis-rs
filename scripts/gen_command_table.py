#!/usr/bin/env python3
"""Generate src/commands/table.rs from a running Redis server.

The table holds Redis' metadata for every command in the `Command` enum
of src/types.rs, and for all of their subcommands: what `COMMAND INFO`
and `COMMAND DOCS` report. Run it against the Redis release the server
follows, for example:

    redis-server --port 0 --unixsocket /tmp/redis.sock &
    python3 scripts/gen_command_table.py /tmp/redis.sock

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


def command_names():
    """Redis' names of the `Command` variants, in declaration order."""
    source = (ROOT / "src" / "types.rs").read_text()
    body = re.search(r"pub enum Command \{(.*?)\n\}", source, re.S).group(1)
    names = []
    serialize = None
    for line in body.splitlines():
        line = line.strip()
        attr = re.match(r'#\[strum\(serialize = "([^"]+)"\)\]', line)
        if attr:
            serialize = attr.group(1)
            continue
        variant = re.match(r"([A-Za-z]+),", line)
        if variant:
            names.append((serialize or variant.group(1)).lower())
            serialize = None
    return names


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
            out.append("\\u{%x}" % ord(ch))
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
            slice_(Group("(", [lit(since), lit(change)], ")") for since, change in history)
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


def main():
    redis = Resp3(sys.argv[1])
    version = redis.call("INFO", "server")
    version = re.search(r"redis_version:(\S+)", version).group(1)
    entries = []
    for name in command_names():
        [info] = redis.call("COMMAND", "INFO", name)
        doc = redis.call("COMMAND", "DOCS", name)
        if info is None or name not in doc:
            raise RuntimeError(f"Redis has no command {name}")
        entries.append(spec(info, doc[name]))
    out = [
        f"// @generated by scripts/gen_command_table.py from Redis {version}.",
        "// Do not edit: rerun the script instead.",
        "",
        "use super::{Arg, BeginSearch, CommandSpec, Docs, FindKeys, KeySpec};",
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
    # Replace the table in one step, so a failure leaves the old one.
    tmp = TABLE.with_suffix(".rs.tmp")
    tmp.write_text("\n".join(out) + "\n")
    os.replace(tmp, TABLE)


if __name__ == "__main__":
    main()
