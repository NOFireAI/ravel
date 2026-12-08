#!/usr/bin/env python3
"""Print the row count a set of Parquet files declares in their footers.

    parquet_rows.py FILE...

Prints one integer, the sum over FILE... of FileMetaData.num_rows. Reads only
each file's footer, with the standard library: a Thrift compact-protocol walk
that keeps fields 3 (num_rows) and 4 (row_groups) and skips the rest. A file
whose num_rows differs from the sum of its row groups' num_rows, or whose
footer does not parse, is an error (exit 1), never a guessed count.
"""

import struct
import sys

STOP, TRUE, FALSE, BYTE, I16, I32, I64, DOUBLE, BINARY, LIST, SET, MAP, STRUCT = range(13)


class Reader:
    def __init__(self, buf):
        self.buf = buf
        self.pos = 0

    def byte(self):
        if self.pos >= len(self.buf):
            raise ValueError("footer ends inside a value")
        b = self.buf[self.pos]
        self.pos += 1
        return b

    def varint(self):
        shift = result = 0
        while True:
            b = self.byte()
            result |= (b & 0x7F) << shift
            if not b & 0x80:
                return result
            shift += 7
            if shift > 70:
                raise ValueError("varint too long")

    def zigzag(self):
        n = self.varint()
        return (n >> 1) ^ -(n & 1)

    def skip(self, ttype):
        if ttype in (TRUE, FALSE):
            return
        if ttype == BYTE:
            self.byte()
        elif ttype in (I16, I32, I64):
            self.varint()
        elif ttype == DOUBLE:
            self.pos += 8
        elif ttype == BINARY:
            n = self.varint()
            self.pos += n
        elif ttype in (LIST, SET):
            size, etype = self.list_header()
            for _ in range(size):
                self.skip_element(etype)
        elif ttype == MAP:
            size = self.varint()
            if size:
                kv = self.byte()
                for _ in range(size):
                    self.skip_element(kv >> 4)
                    self.skip_element(kv & 0x0F)
        elif ttype == STRUCT:
            for _fid, ftype in self.fields():
                self.skip(ftype)
        else:
            raise ValueError(f"unknown thrift type {ttype}")
        if self.pos > len(self.buf):
            raise ValueError("footer ends inside a value")

    def skip_element(self, etype):
        # A bool inside a list or map is a whole byte, unlike a bool field.
        if etype in (TRUE, FALSE):
            self.byte()
        else:
            self.skip(etype)

    def list_header(self):
        h = self.byte()
        size = h >> 4
        if size == 15:
            size = self.varint()
        return size, h & 0x0F

    def fields(self):
        last = 0
        while True:
            h = self.byte()
            ftype = h & 0x0F
            if ftype == STOP:
                return
            delta = h >> 4
            fid = last + delta if delta else self.zigzag()
            last = fid
            yield fid, ftype


def file_rows(path):
    with open(path, "rb") as f:
        f.seek(0, 2)
        size = f.tell()
        if size < 12:
            raise ValueError("too short to be Parquet")
        f.seek(size - 8)
        tail = f.read(8)
        if tail[4:] != b"PAR1":
            raise ValueError("no PAR1 trailer")
        (meta_len,) = struct.unpack("<I", tail[:4])
        if meta_len > size - 12:
            raise ValueError("footer length past the start of the file")
        f.seek(size - 8 - meta_len)
        r = Reader(f.read(meta_len))
    num_rows = None
    group_rows = None
    for fid, ftype in r.fields():
        if fid == 3 and ftype == I64:
            num_rows = r.zigzag()
        elif fid == 4 and ftype == LIST:
            n, etype = r.list_header()
            if etype != STRUCT:
                raise ValueError("row_groups is not a list of structs")
            group_rows = 0
            for _ in range(n):
                for gfid, gftype in r.fields():
                    if gfid == 3 and gftype == I64:
                        group_rows += r.zigzag()
                    else:
                        r.skip(gftype)
        else:
            r.skip(ftype)
    if num_rows is None or group_rows is None:
        raise ValueError("footer carries no num_rows or no row_groups")
    if num_rows != group_rows:
        raise ValueError(f"num_rows {num_rows} != row groups' sum {group_rows}")
    return num_rows


def main(argv):
    if len(argv) < 2:
        print("usage: parquet_rows.py FILE...", file=sys.stderr)
        return 2
    total = 0
    for path in argv[1:]:
        try:
            total += file_rows(path)
        except (OSError, ValueError) as e:
            print(f"parquet_rows.py: {path}: {e}", file=sys.stderr)
            return 1
    print(total)
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
