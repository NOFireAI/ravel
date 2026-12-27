#!/usr/bin/env python3
"""Adapts a role file of deploy/iam to the policy RustFS 1.0.0 loads, standard
library only.

usage:
  drill_iam.py adapt ROLE_FILE BUCKET OUT

Writes the adapted policy to OUT and prints what it removed, one line each:
  <Sid>\tcondition-key\t<key>
  <Sid>\tstatement\tkms

It substitutes BUCKET for my-ravel-bucket in the resources, removes the
condition keys in DROPPED_KEYS (and an operator or Condition block that leaves
empty), and drops a statement whose every action starts with kms:. Everything
else is copied. A condition key that is in neither DROPPED_KEYS nor KEPT_KEYS
is a refusal, because nobody has probed what the store does with it.

Exit codes: 0 written, 1 refused (nothing written), 64 bad usage.
"""

import json
import re
import sys

PLACEHOLDER = "arn:aws:s3:::my-ravel-bucket"
# RustFS 1.0.0 refuses a policy that holds one of these: "invalid key name".
DROPPED_KEYS = ("s3:if-none-match", "s3:if-match")
KEPT_KEYS = ("s3:prefix",)
BUCKET = re.compile(r"[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]")


class Refused(Exception):
    pass


def unique_keys(pairs):
    """Refuses a repeated JSON key, which json.load would drop unseen."""
    out = dict(pairs)
    if len(out) != len(pairs):
        raise Refused("a JSON object repeats a key: %s" % [k for k, _ in pairs])
    return out


def as_list(value):
    return value if isinstance(value, list) else [value]


def substitute(resource, bucket):
    if isinstance(resource, list):
        return [substitute(r, bucket) for r in resource]
    if resource == PLACEHOLDER or resource.startswith(PLACEHOLDER + "/"):
        return "arn:aws:s3:::" + bucket + resource[len(PLACEHOLDER) :]
    return resource


def adapt_condition(sid, condition, removed):
    out = {}
    for operator, keys in condition.items():
        kept = {}
        for key, value in keys.items():
            if key in DROPPED_KEYS:
                removed.append((sid, "condition-key", key))
            elif key in KEPT_KEYS:
                kept[key] = value
            else:
                raise Refused("statement %s: condition key %s has not been probed" % (sid, key))
        if kept:
            out[operator] = kept
    return out


def adapt(policy, bucket):
    """(adapted policy, [(sid, what, detail)])"""
    removed, statements = [], []
    for number, statement in enumerate(policy["Statement"], 1):
        sid = statement.get("Sid", "#%d" % number)
        out = dict(statement)
        if "Condition" in out:
            # Before the KMS rule, so an unknown key there is refused too.
            condition = adapt_condition(sid, out.pop("Condition"), removed)
            if condition:
                out["Condition"] = condition
        actions = as_list(statement.get("Action", []))
        if actions and all(a.startswith("kms:") for a in actions):
            removed.append((sid, "statement", "kms"))
            continue
        for field in ("Resource", "NotResource"):
            if field in out:
                out[field] = substitute(out[field], bucket)
        statements.append(out)
    return dict(policy, Statement=statements), removed


def main(argv):
    if len(argv) != 5 or argv[1] != "adapt":
        sys.stderr.write(__doc__)
        return 64
    _, _, path, bucket, out = argv
    try:
        if not BUCKET.fullmatch(bucket):
            raise Refused("%r is not a bucket name" % bucket)
        with open(path, encoding="utf-8") as f:
            policy, removed = adapt(json.load(f, object_pairs_hook=unique_keys), bucket)
        with open(out, "w", encoding="utf-8") as f:
            json.dump(policy, f, indent=2)
            f.write("\n")
    except (Refused, OSError, ValueError) as e:
        sys.stderr.write("drill_iam: refused %s: %s\n" % (path, e))
        return 1
    except (AttributeError, KeyError, TypeError) as e:
        sys.stderr.write("drill_iam: refused %s: not the shape of a role file (%r)\n" % (path, e))
        return 1
    for line in removed:
        print("\t".join(line))
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
