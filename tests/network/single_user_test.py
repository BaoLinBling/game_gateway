
#!/usr/bin/env python3

import argparse
import socket
import struct
import sys
import time

MAGIC = 0x12345678
VERSION = 1

CMD_LOGIN_REQ = 1001
CMD_LOGIN_RESP = 1002
CMD_RECONNECT_REQ = 1003
CMD_RECONNECT_RESP = 1004

HEADER_FORMAT = "!IHHIIII"
HEADER_SIZE = struct.calcsize(HEADER_FORMAT)
MAX_PACKET_SIZE = 64 * 1024


def encode_varint(value):
    result = bytearray()

    while value > 0x7f:
        result.append((value & 0x7f) | 0x80)
        value >>= 7

    result.append(value)
    return bytes(result)


def encode_uint64(field_number, value):
    return encode_varint(field_number << 3) + encode_varint(value)


def encode_string(field_number, value):
    data = value.encode("utf-8")

    return (
        encode_varint((field_number << 3) | 2)
        + encode_varint(len(data))
        + data
    )


def parse_varint(data, offset):
    value = 0
    shift = 0

    while offset < len(data):
        byte = data[offset]
        offset += 1

        value |= (byte & 0x7f) << shift

        if not (byte & 0x80):
            return value, offset

        shift += 7

        if shift >= 70:
            raise ValueError("invalid protobuf varint")

    raise ValueError("incomplete protobuf varint")


def parse_proto(data):
    fields = {}
    offset = 0

    while offset < len(data):
        key, offset = parse_varint(data, offset)

        field_number = key >> 3
        wire_type = key & 7

        if field_number == 0:
            raise ValueError("invalid protobuf field number")

        if wire_type == 0:
            value, offset = parse_varint(data, offset)

        elif wire_type == 1:
            if offset + 8 > len(data):
                raise ValueError("incomplete fixed64")

            value = data[offset:offset + 8]
            offset += 8

        elif wire_type == 2:
            length, offset = parse_varint(data, offset)

            if offset + length > len(data):
                raise ValueError("incomplete length-delimited field")

            value = data[offset:offset + length]
            offset += length

        elif wire_type == 5:
            if offset + 4 > len(data):
                raise ValueError("incomplete fixed32")

            value = data[offset:offset + 4]
            offset += 4

        else:
            raise ValueError(f"unsupported protobuf wire type: {wire_type}")

        fields[field_number] = value

    return fields


def checksum(payload):
    return sum(payload) & 0xffffffff


def build_packet(cmd, seq, uid, payload):
    length = HEADER_SIZE + len(payload)

    header = struct.pack(
        HEADER_FORMAT,
        MAGIC,
        VERSION,
        cmd,
        seq,
        uid,
        length,
        checksum(payload)
    )

    return header + payload


def recv_exact(sock, size):
    result = bytearray()

    while len(result) < size:
        chunk = sock.recv(size - len(result))

        if not chunk:
            raise ConnectionError("server closed connection")

        result.extend(chunk)

    return bytes(result)


def recv_packet(sock):
    raw_header = recv_exact(sock, HEADER_SIZE)

    magic, version, cmd, seq, uid, length, expected_checksum = (
        struct.unpack(HEADER_FORMAT, raw_header)
    )

    if magic != MAGIC:
        raise ValueError(f"invalid magic: {magic:#x}")

    if version != VERSION:
        raise ValueError(f"unsupported version: {version}")

    if length < HEADER_SIZE or length > MAX_PACKET_SIZE:
        raise ValueError(f"invalid packet length: {length}")

    payload = recv_exact(sock, length - HEADER_SIZE)

    if checksum(payload) != expected_checksum:
        raise ValueError("packet checksum mismatch")

    return cmd, seq, uid, payload


def connect_server(args):
    sock = socket.create_connection(
        (args.host, args.port),
        timeout=args.timeout
    )

    sock.settimeout(args.timeout)

    print(f"[TCP] connected to {args.host}:{args.port}")

    return sock


def login(sock, args):
    payload = (
        encode_uint64(1, args.uid)
        + encode_string(2, args.phone)
        + encode_string(3, args.password)
    )

    sock.sendall(
        build_packet(
            CMD_LOGIN_REQ,
            1,
            args.uid,
            payload
        )
    )

    cmd, seq, header_uid, response = recv_packet(sock)

    if cmd != CMD_LOGIN_RESP:
        raise RuntimeError(
            f"expected LOGIN_RESP={CMD_LOGIN_RESP}, got cmd={cmd}"
        )

    fields = parse_proto(response)

    ok = bool(fields.get(1, 0))
    user_id = fields.get(2, 0)
    jwt = fields.get(3, b"").decode("utf-8")
    error_code = fields.get(4, 0)

    print(
        f"[LOGIN] ok={ok} user_id={user_id} "
        f"header_uid={header_uid} err={error_code}"
    )

    if not ok or not jwt:
        raise RuntimeError("login failed; check account credentials and server logs")

    if user_id != header_uid:
        raise RuntimeError(
            f"login response UID mismatch: body={user_id}, header={header_uid}"
        )

    print(f"[LOGIN] JWT received, length={len(jwt)}")

    return jwt, user_id


def reconnect(sock, uid, jwt):
    payload = (
        encode_uint64(1, uid)
        + encode_string(2, jwt)
    )

    sock.sendall(
        build_packet(
            CMD_RECONNECT_REQ,
            2,
            uid,
            payload
        )
    )

    cmd, seq, header_uid, response = recv_packet(sock)

    if cmd != CMD_RECONNECT_RESP:
        raise RuntimeError(
            f"expected RECONNECT_RESP={CMD_RECONNECT_RESP}, got cmd={cmd}"
        )

    fields = parse_proto(response)

    ok = bool(fields.get(1, 0))
    user_id = fields.get(2, 0)
    new_jwt = fields.get(3, b"").decode("utf-8")
    error_code = fields.get(4, 0)

    print(
        f"[RECONNECT] ok={ok} user_id={user_id} "
        f"header_uid={header_uid} err={error_code}"
    )

    if not ok or not new_jwt:
        raise RuntimeError("reconnect failed")

    if user_id != uid or header_uid != uid:
        raise RuntimeError(
            f"reconnect UID mismatch: expected={uid}, "
            f"body={user_id}, header={header_uid}"
        )

    print(f"[RECONNECT] new JWT received, length={len(new_jwt)}")

    return new_jwt


def main():
    parser = argparse.ArgumentParser(
        description="Single-user Gateway login/disconnect/reconnect test"
    )

    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)

    parser.add_argument("--uid", type=int, required=True)
    parser.add_argument("--phone", required=True)
    parser.add_argument("--password", required=True)

    parser.add_argument("--timeout", type=float, default=5.0)
    parser.add_argument("--disconnect-wait", type=float, default=2.0)

    args = parser.parse_args()

    if args.uid <= 0:
        parser.error("--uid must be positive")

    sock = None
    reconnect_sock = None

    try:
        print("========== STEP 1: LOGIN ==========")

        sock = connect_server(args)

        jwt, uid = login(sock, args)

        print("========== STEP 2: NORMAL DISCONNECT ==========")

        sock.shutdown(socket.SHUT_RDWR)
        sock.close()
        sock = None

        print("[TCP] old connection closed")

        print(
            f"[WAIT] waiting {args.disconnect_wait:.1f}s "
            "for Gateway disconnect handling"
        )

        time.sleep(args.disconnect_wait)

        print("========== STEP 3: RECONNECT ==========")

        reconnect_sock = connect_server(args)

        new_jwt = reconnect(reconnect_sock, uid, jwt)

        print("========== RESULT ==========")
        print("login_success=true")
        print("normal_disconnect=sent")
        print("reconnect_success=true")
        print(f"uid={uid}")
        print(f"old_jwt_length={len(jwt)}")
        print(f"new_jwt_length={len(new_jwt)}")

        print(
            "\nKeep the new connection open for inspection. "
            "Press Ctrl+C to close it."
        )

        while True:
            time.sleep(1)

    except KeyboardInterrupt:
        print("\n[EXIT] interrupted by user")

    except Exception as exc:
        print(f"\n[FAIL] {exc}", file=sys.stderr)
        return 1

    finally:
        if sock is not None:
            sock.close()

        if reconnect_sock is not None:
            reconnect_sock.close()

    return 0


if __name__ == "__main__":
    sys.exit(main())

