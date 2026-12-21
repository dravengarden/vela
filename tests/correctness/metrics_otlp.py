"""OTLP v1 metrics protobuf fixture encoder. Field numbers from metrics.proto."""
import struct


def varint(n):
    out = bytearray()
    while n >= 128:
        out.append(128 | (n & 127))
        n >>= 7
    return bytes(out) + bytes([n])


def field(tag, data):
    if isinstance(data, str):
        data = data.encode()
    return varint(tag * 8 + 2) + varint(len(data)) + data


def uint(tag, n):
    return varint(tag * 8) + varint(n)


def fixed(tag, n, kind="Q"):
    return varint(tag * 8 + 1) + struct.pack("<" + kind, n)


def labels(tag, attrs):
    return b"".join(field(tag, field(1, k) + field(2, field(1, v))) for k, v in attrs)


def number_point(ts, start, value, attrs=()):
    point = fixed(2, start) + fixed(3, ts) + labels(7, attrs)
    if value is None:
        return point + uint(8, 1)  # FLAG_NO_RECORDED_VALUE
    if isinstance(value, int):
        return point + fixed(6, value, "q")
    return point + fixed(4, value, "d")


def histogram(ts, start, n, exponential):
    point = fixed(2, start) + fixed(3, ts) + fixed(4, 4*n) + fixed(5, 8*n, "d")
    if exponential:
        # Scale 0, positive buckets (1,2], (2,4].
        return point + field(8, field(2, varint(3*n) + varint(n)))
    return point + field(6, struct.pack("<3Q", n, 2*n, n)) + field(7, struct.pack("<2d", 1, 2))


def metric(name, points, kind=5, delta=False):
    body = b"".join(field(1, point) for point in points)
    if kind != 5:
        body += uint(2, 1 if delta else 2)
    if kind == 7:
        body += uint(3, 1)
    return field(1, name) + field(kind, body)


def request(resource, metrics):
    scope = field(1, field(1, "correctness") + field(2, "1"))
    scope += b"".join(field(2, m) for m in metrics)
    return field(1, field(1, labels(1, resource)) + field(2, scope))
