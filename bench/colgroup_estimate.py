# Estimate how much smaller a table's pages get when stored column-grouped.
# Usage: python3 colgroup_estimate.py SRC.db TABLE DST8K.db [max_leaf_pages]
# (needs: pip install zstandard; DST8K.db is created as an 8 KiB-page copy)
import sqlite3, sys, os, zstandard
src, table, dst = sys.argv[1], sys.argv[2], sys.argv[3]
maxl = int(sys.argv[4]) if len(sys.argv) > 4 else 10**9
PS = 8192
if not os.path.exists(dst):
    s = sqlite3.connect(src); ddl = s.execute("select sql from sqlite_schema where name=?", (table,)).fetchone()[0]; s.close()
    c = sqlite3.connect(dst); c.execute(f"PRAGMA page_size={PS}"); c.execute(f"ATTACH '{src}' AS s")
    c.execute(ddl); c.execute(f"INSERT INTO main.{table} SELECT * FROM s.{table} ORDER BY rowid"); c.commit(); c.close()
data = open(dst, 'rb').read()
def page(n): return data[(n-1)*PS:n*PS]
def varint(b, i):
    v = 0
    for k in range(9):
        x = b[i+k]
        if k == 8: return (v << 8) | x, i+9
        v = (v << 7) | (x & 0x7f)
        if x < 0x80: return v, i+k+1
def leaves(n):
    p = page(n); h = 100 if n == 1 else 0; t = p[h]; nc = int.from_bytes(p[h+3:h+5], 'big')
    if t == 0x0D: yield n; return
    for i in range(nc):
        off = int.from_bytes(p[h+12+2*i:h+14+2*i], 'big'); yield from leaves(int.from_bytes(p[off:off+4], 'big'))
    yield from leaves(int.from_bytes(p[h+8:h+12], 'big'))
def size_of(st):
    if st in (0, 8, 9): return 0
    if st <= 4: return st
    if st == 5: return 6
    if st in (6, 7): return 8
    return (st-12)//2 if st % 2 == 0 else (st-13)//2
root = sqlite3.connect(dst).execute("select rootpage from sqlite_schema where name=?", (table,)).fetchone()[0]
L = list(leaves(root))[:maxl]
def split(n):
    p = page(n); nc = int.from_bytes(p[3:5], 'big'); cols = {}; cut = []
    for i in range(nc):
        off = int.from_bytes(p[8+2*i:10+2*i], 'big')
        plen, j = varint(p, off); _, j = varint(p, j); hl, k = varint(p, j); end = j + hl; pos = end; ci = 0
        while k < end:
            st, k = varint(p, k); z = size_of(st)
            cols.setdefault(ci, bytearray()).extend(p[pos:pos+z]); cut.append((pos, z)); pos += z; ci += 1
    keep = bytearray(); last = 0
    for pos, z in sorted(cut): keep += p[last:pos]; last = pos + z
    keep += p[last:]
    return bytes(keep), cols
zc = zstandard.ZstdCompressor(level=3)
raw = len(L) * PS
a = sum(len(zc.compress(page(n))) for n in L)
G = 128
b = c = 0
for g in range(0, len(L), G):
    grp = L[g:g+G]
    parts = [split(n) for n in grp]
    b += len(zc.compress(b''.join(s for s, _ in parts)))
    ncol = max(max(cs.keys(), default=-1) for _, cs in parts) + 1
    for ci in range(ncol):
        b += len(zc.compress(b''.join(bytes(cs.get(ci, b'')) for _, cs in parts)))
    samples = [page(n) for n in grp]
    try:
        d = zstandard.train_dictionary(16384, samples)
        zd = zstandard.ZstdCompressor(level=3, dict_data=d)
        c += len(d.as_bytes()) + sum(len(zd.compress(p)) for p in samples)
    except Exception as e:
        c += sum(len(zc.compress(p)) for p in samples)
print(f"{table} in {os.path.basename(src)}: {len(L)} leaf pages, {raw/2**20:.1f} MiB raw")
print(f"  each page alone (today):             {a/2**20:7.1f} MiB")
print(f"  each page + 16 KiB dictionary/1 MiB: {c/2**20:7.1f} MiB  ({a/c:.2f}x smaller)")
print(f"  column groups of 1 MiB:              {b/2**20:7.1f} MiB  ({a/b:.2f}x smaller)")
