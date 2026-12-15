package fqlite.util;

import java.util.Arrays;

/** Open-addressing set of primitive longs (no boxing): about 8-16 bytes per entry. */
public final class LongHashSet {
    private static final long EMPTY = Long.MIN_VALUE;
    private long[] table = new long[16];
    private boolean hasEmptyValue;
    private int size;

    public LongHashSet() {
        Arrays.fill(table, EMPTY);
    }

    private static int mix(long v) {
        v ^= (v >>> 33); v *= 0xff51afd7ed558ccdL; v ^= (v >>> 33);
        return (int) v;
    }

    public boolean add(long v) {
        if (v == EMPTY) { boolean r = !hasEmptyValue; hasEmptyValue = true; return r; }
        if ((size + 1) * 2 > table.length) grow();
        int mask = table.length - 1, i = mix(v) & mask;
        while (table[i] != EMPTY) {
            if (table[i] == v) return false;
            i = (i + 1) & mask;
        }
        table[i] = v; size++;
        return true;
    }

    public boolean contains(long v) {
        if (v == EMPTY) return hasEmptyValue;
        int mask = table.length - 1, i = mix(v) & mask;
        while (table[i] != EMPTY) {
            if (table[i] == v) return true;
            i = (i + 1) & mask;
        }
        return false;
    }

    public boolean isEmpty() { return size == 0 && !hasEmptyValue; }

    private void grow() {
        long[] old = table;
        table = new long[old.length * 2];
        Arrays.fill(table, EMPTY);
        size = 0;
        for (long v : old) if (v != EMPTY) add(v);
    }
}
