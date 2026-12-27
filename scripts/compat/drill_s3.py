#!/usr/bin/env python3
"""Minimal SigV4 S3 client for the compat drills, standard library only:
create a bucket, list every key of a bucket with its LastModified, read the
16-byte trailer of a data object, move one object to a file and back, delete
one, and ask whether the store allows one call.

usage:
  drill_s3.py mb BUCKET
  drill_s3.py ls BUCKET [PREFIX]    # one line per key: "<key>\t<LastModified>\t<size>"
  drill_s3.py trailer BUCKET KEY    # "<key>\t<magic>\t<version>\t<signal>"
  drill_s3.py trailer-file PATH     # the same, for a local file
  drill_s3.py get BUCKET KEY FILE   # the object's bytes into FILE
  drill_s3.py put BUCKET KEY FILE   # FILE's bytes as the object
  drill_s3.py rm BUCKET KEY         # deletes the object
  drill_s3.py probe list|get|put|delete BUCKET KEY
                                    # one call; KEY is the prefix of a list,
                                    # "" for the whole bucket

probe prints one outcome and exits 0 whichever it is:
  allowed            the call succeeded, and a list returned a key
  denied             403 with the code AccessDenied
  empty              the list succeeded and returned no key
  error <what>       anything else, a 403 with another code included

Reads S3_ENDPOINT (http://host:port), AWS_ACCESS_KEY_ID, AWS_SECRET_ACCESS_KEY
and AWS_REGION (default us-east-1). Path-style requests only. A listing that
fails or is truncated without a continuation token exits non-zero, so a
partial listing is never mistaken for a complete one.
"""

import datetime
import hashlib
import hmac
import os
import sys
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET

NS = "{http://s3.amazonaws.com/doc/2006-03-01/}"


def sign(key, msg):
    return hmac.new(key, msg.encode(), hashlib.sha256).digest()


def request(method, bucket, query, body=b"", key="", extra_headers=None):
    endpoint = os.environ["S3_ENDPOINT"].rstrip("/")
    access = os.environ["AWS_ACCESS_KEY_ID"]
    secret = os.environ["AWS_SECRET_ACCESS_KEY"]
    region = os.environ.get("AWS_REGION", "us-east-1")
    host = urllib.parse.urlparse(endpoint).netloc
    now = datetime.datetime.now(datetime.timezone.utc)
    amz_date = now.strftime("%Y%m%dT%H%M%SZ")
    day = now.strftime("%Y%m%d")
    path = "/" + bucket + ("/" + urllib.parse.quote(key, safe="/-_.~") if key else "")
    canonical_query = "&".join(
        "%s=%s"
        % (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(v, safe="-_.~"))
        for k, v in sorted(query.items())
    )
    payload_hash = hashlib.sha256(body).hexdigest()
    headers = {"host": host, "x-amz-content-sha256": payload_hash, "x-amz-date": amz_date}
    signed = ";".join(sorted(headers))
    canonical = "\n".join(
        [
            method,
            path,
            canonical_query,
            "".join("%s:%s\n" % (k, headers[k]) for k in sorted(headers)),
            signed,
            payload_hash,
        ]
    )
    scope = "%s/%s/s3/aws4_request" % (day, region)
    to_sign = "\n".join(
        ["AWS4-HMAC-SHA256", amz_date, scope, hashlib.sha256(canonical.encode()).hexdigest()]
    )
    k = sign(("AWS4" + secret).encode(), day)
    k = sign(k, region)
    k = sign(k, "s3")
    k = sign(k, "aws4_request")
    signature = hmac.new(k, to_sign.encode(), hashlib.sha256).hexdigest()
    auth = "AWS4-HMAC-SHA256 Credential=%s/%s, SignedHeaders=%s, Signature=%s" % (
        access,
        scope,
        signed,
        signature,
    )
    url = endpoint + path + ("?" + canonical_query if canonical_query else "")
    req = urllib.request.Request(url, data=body if method == "PUT" else None, method=method)
    for name, value in headers.items():
        if name != "host":
            req.add_header(name, value)
    req.add_header("Authorization", auth)
    for name, value in (extra_headers or {}).items():
        req.add_header(name, value)
    with urllib.request.urlopen(req, timeout=30) as resp:
        return resp.read()


def make_bucket(bucket):
    request("PUT", bucket, {})


def list_bucket(bucket, prefix):
    token = None
    while True:
        query = {"list-type": "2", "max-keys": "1000"}
        if prefix:
            query["prefix"] = prefix
        if token:
            query["continuation-token"] = token
        root = ET.fromstring(request("GET", bucket, query))
        for item in root.findall(NS + "Contents"):
            print(
                "%s\t%s\t%s"
                % (
                    item.findtext(NS + "Key"),
                    item.findtext(NS + "LastModified"),
                    item.findtext(NS + "Size"),
                )
            )
        if root.findtext(NS + "IsTruncated") != "true":
            return
        token = root.findtext(NS + "NextContinuationToken")
        if not token:
            raise SystemExit("listing truncated without a continuation token")


def get_object(bucket, key, path):
    body = request("GET", bucket, {}, key=key)
    with open(path, "wb") as f:
        f.write(body)


def put_object(bucket, key, path):
    with open(path, "rb") as f:
        request("PUT", bucket, {}, body=f.read(), key=key)


def trailer_line(key, tail):
    """The last 16 bytes of an RSEG/RLOG/RSPAN object: footer_len u32,
    footer_crc32c u32, version u16 LE, signal u8, reserved u8, magic [u8; 4]
    (docs/segment-format.md, docs/log-segment-format.md,
    docs/span-segment-format.md)."""
    if len(tail) != 16:
        raise SystemExit("trailer of %s: %d bytes, want 16" % (key, len(tail)))
    magic = tail[12:16].decode("ascii", "replace")
    version = int.from_bytes(tail[8:10], "little")
    return "%s\t%s\t%d\t%d" % (key, magic, version, tail[10])


def trailer(bucket, key):
    tail = request("GET", bucket, {}, key=key, extra_headers={"Range": "bytes=-16"})
    print(trailer_line(key, tail))


def probe(op, bucket, key):
    try:
        if op == "list":
            query = {"list-type": "2", "max-keys": "1"}
            if key:
                query["prefix"] = key
            root = ET.fromstring(request("GET", bucket, query))
            return "allowed" if root.find(NS + "Contents") is not None else "empty"
        request(op.upper(), bucket, {}, body=b"probe" if op == "put" else b"", key=key)
        return "allowed"
    except urllib.error.HTTPError as e:
        try:
            code = ET.fromstring(e.read()).findtext("Code")
        except ET.ParseError:
            code = None
        return "denied" if (e.code, code) == (403, "AccessDenied") else "error %s %s" % (e.code, code)
    except (OSError, ET.ParseError) as e:
        return "error %s" % " ".join(str(e).split())


def main(argv):
    try:
        if len(argv) == 3 and argv[1] == "mb":
            make_bucket(argv[2])
            return 0
        if len(argv) in (3, 4) and argv[1] == "ls":
            list_bucket(argv[2], argv[3] if len(argv) == 4 else "")
            return 0
        if len(argv) == 4 and argv[1] == "trailer":
            trailer(argv[2], argv[3])
            return 0
        if len(argv) == 3 and argv[1] == "trailer-file":
            with open(argv[2], "rb") as f:
                print(trailer_line(argv[2], f.read()[-16:]))
            return 0
        # Without a key these would act on the bucket itself.
        if len(argv) == 5 and argv[1] in ("get", "put") and argv[3]:
            (get_object if argv[1] == "get" else put_object)(*argv[2:])
            return 0
        if len(argv) == 4 and argv[1] == "rm" and argv[3]:
            request("DELETE", argv[2], {}, key=argv[3])
            return 0
        if len(argv) == 5 and argv[1] == "probe" and argv[2] in ("list", "get", "put", "delete"):
            # Without a key the other calls would act on the bucket itself.
            if argv[2] == "list" or argv[4]:
                print(probe(*argv[2:]))
                return 0
    except urllib.error.HTTPError as e:
        sys.stderr.write("drill_s3: %s %s\n" % (e.code, e.read()[:300]))
        return 1
    sys.stderr.write(__doc__)
    return 64


if __name__ == "__main__":
    sys.exit(main(sys.argv))
