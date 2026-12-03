"""Decode packed bulk-simulator skill activation blobs."""

import struct


def decodeActivations(blob):
    """Return nine lists of (skill index, metres, forcing skill ID).

    Version 1 has no activation-source metadata and reports ``None``. Version 2
    reports ``0`` for natural activations and the source skill ID for forced
    activations.
    """
    if not isinstance(blob, bytes) or len(blob) < 19 or blob[0] not in (1, 2):
        raise ValueError('expected a version-1 or version-2 skill_activations blob')
    counts = struct.unpack_from('<9H', blob, 1)
    total = sum(counts)
    flags_start = 19 + (total * 20 + 7) // 8
    sources_start = flags_start + ((total + 7) // 8 if blob[0] == 2 else 0)
    forced_count = sum(byte.bit_count() for byte in blob[flags_start:sources_start])
    if len(blob) != sources_start + 4 * forced_count:
        raise ValueError('skill_activations length does not match its counts')
    if total % 2 and blob[flags_start - 1] & 0xf0:
        raise ValueError('nonzero skill_activations padding')
    if blob[0] == 2 and total % 8 and blob[sources_start - 1] >> (total % 8):
        raise ValueError('nonzero forced-activation padding')
    runners, index = [], 0
    for count in counts:
        events = []
        for _ in range(count):
            offset, shift = divmod(index * 20, 8)
            word = int.from_bytes(blob[19 + offset:22 + offset], 'little') >> shift
            forced = 0 if blob[0] == 2 else None
            if blob[0] == 2 and blob[flags_start + index // 8] & (1 << (index % 8)):
                forced = struct.unpack_from('<I', blob, sources_start)[0]
                sources_start += 4
                if forced == 0:
                    raise ValueError('forced activation requires a nonzero source skill ID')
            events.append((word & 255, (word >> 8) & 4095, forced))
            index += 1
        runners.append(events)
    return runners
