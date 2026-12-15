package fqlite.base;

import java.nio.charset.Charset;
import java.util.AbstractList;
import java.util.List;
import java.util.RandomAccess;

/**
 * Read-only values of a record in one byte array. A value is rebuilt when it is read.
 * Uses about (length of the values + 8 bytes per column) instead of about
 * (length + 48 bytes per column) for one SqliteElementData and one byte[] per value.
 */
final class CompactRowData extends AbstractList<SqliteElementData> implements RandomAccess {
    /* per value: its SqliteElement (shared), its Charset if it has no column, NO_COLUMN, or null for a null value */
    private static final Object NO_COLUMN = new Object();
    private final Object[] meta;
    /* value i is bytes[start(i) .. start(i + 1)]; offsets[i] < 0 (~start) if its data is null */
    private final int[] offsets;
    private final byte[] bytes;

    CompactRowData(List<SqliteElementData> values) {
        int n = values.size();
        meta = new Object[n];
        offsets = new int[n + 1];
        int total = 0;
        for (SqliteElementData d : values) {
            if (d != null && d.getBlobValue() != null)
                total += d.getBlobValue().length;
        }
        bytes = new byte[total];
        int pos = 0;
        for (int i = 0; i < n; i++) {
            offsets[i] = pos;
            SqliteElementData d = values.get(i);
            if (d == null)
                continue;
            meta[i] = d.column() != null ? d.column() : (d.charset() != null ? d.charset() : NO_COLUMN);
            byte[] b = d.getBlobValue();
            if (b == null) {
                offsets[i] = ~pos;
                continue;
            }
            System.arraycopy(b, 0, bytes, pos, b.length);
            pos += b.length;
        }
        offsets[n] = pos;
    }

    @Override
    public SqliteElementData get(int i) {
        Object m = meta[i];
        if (m == null)
            return null;
        byte[] data = null;
        if (offsets[i] >= 0) {
            data = new byte[start(i + 1) - offsets[i]];
            System.arraycopy(bytes, offsets[i], data, 0, data.length);
        }
        if (m instanceof SqliteElement) {
            SqliteElement c = (SqliteElement) m;
            return new SqliteElementData(c, data, c.charset);
        }
        return new SqliteElementData(null, data, m instanceof Charset ? (Charset) m : null);
    }

    private int start(int i) {
        int o = offsets[i];
        return o >= 0 ? o : ~o;
    }

    @Override
    public int size() {
        return meta.length;
    }
}
