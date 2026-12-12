"""Pure Python Blosc1 and LZ4 decoder for the hrrrzarr chunks (LZ4 with byte shuffle only)."""
import struct
import numpy as np


def lz4_block(src, out_size):
    dst = bytearray(out_size)
    i = o = 0
    n = len(src)
    while i < n:
        tok = src[i]; i += 1
        lit = tok >> 4
        if lit == 15:
            while True:
                b = src[i]; i += 1; lit += b
                if b != 255:
                    break
        if lit:
            dst[o:o + lit] = src[i:i + lit]; i += lit; o += lit
        if i >= n:
            break
        off = src[i] | (src[i + 1] << 8); i += 2
        ml = tok & 15
        if ml == 15:
            while True:
                b = src[i]; i += 1; ml += b
                if b != 255:
                    break
        ml += 4
        s = o - off
        if off >= ml:
            dst[o:o + ml] = dst[s:s + ml]
        else:
            pat = dst[s:o]
            reps = ml // off + 1
            dst[o:o + ml] = (pat * reps)[:ml]
        o += ml
    if o != out_size:
        raise ValueError(f'lz4 size {o} != {out_size}')
    return dst


def blosc_decode(buf):
    buf = memoryview(buf)
    ver, verlz, flags, ts = buf[0], buf[1], buf[2], buf[3]
    nbytes, bsize, cbytes = struct.unpack_from('<iii', buf, 4)
    if flags & 0x2:
        return bytes(buf[16:16 + nbytes])
    if flags & 0x4:
        raise NotImplementedError('bitshuffle')
    comp = (flags >> 5) & 0x7
    if comp != 1:
        raise NotImplementedError(f'compressor code {comp}')
    nblocks = nbytes // bsize + (1 if nbytes % bsize else 0)
    bstarts = struct.unpack_from(f'<{nblocks}i', buf, 16)
    out = bytearray(nbytes)
    raw = bytes(buf)
    for b in range(nblocks):
        bs = bsize if (b < nblocks - 1 or nbytes % bsize == 0) else nbytes % bsize
        split = not (flags & 0x10) and ts <= 16 and bs // ts >= 128 and b < nblocks - (1 if nbytes % bsize else 0)
        # c-blosc splits only full blocks; the leftover block is not split
        ns = ts if split else 1
        ne = bs // ns
        p = bstarts[b]
        parts = []
        for _ in range(ns):
            cs = struct.unpack_from('<i', raw, p)[0]; p += 4
            if cs == ne:
                parts.append(raw[p:p + cs])
            else:
                parts.append(bytes(lz4_block(raw[p:p + cs], ne)))
            p += cs
        blk = b''.join(parts)
        if flags & 0x1 and ts > 1:
            n = bs // ts
            a = np.frombuffer(blk[:n * ts], np.uint8).reshape(ts, n).T.tobytes()
            blk = a + blk[n * ts:]
        out[b * bsize:b * bsize + bs] = blk
    return bytes(out)
