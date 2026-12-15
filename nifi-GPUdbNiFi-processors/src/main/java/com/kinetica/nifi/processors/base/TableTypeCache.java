package com.kinetica.nifi.processors.base;

import java.util.LinkedHashMap;
import java.util.Map;

import com.gpudb.GPUdbException;
import com.gpudb.Type;

/**
 * The record types of the tables a processor writes to, by table name, for a
 * processor that chooses its table per FlowFile. A table's type is looked up,
 * or the table created, the first time a FlowFile names it, and reused after.
 *
 * <p>The cache holds at most a fixed number of tables, dropping the one used
 * least recently. Lookups and creation are serialized, so two FlowFiles that
 * name a new table at once create it only once.
 */
public final class TableTypeCache {

    /** The most tables whose types a cache holds. */
    public static final int DEFAULT_MAX_TABLES = 100;

    /** Looks up a table's type, creating the table if needed. */
    @FunctionalInterface
    public interface Resolver {
        /**
         * Returns the type of the named table.
         *
         * @param tableName The table
         * @return The table's type
         * @throws GPUdbException if the table cannot be found or created
         */
        Type resolve(String tableName) throws GPUdbException;
    }

    private final Map<String, Type> types;

    /** Creates a cache holding at most {@link #DEFAULT_MAX_TABLES} tables. */
    public TableTypeCache() {
        this(DEFAULT_MAX_TABLES);
    }

    /**
     * Creates a cache holding at most the given number of tables.
     *
     * @param maxTables The most tables to hold
     */
    public TableTypeCache(final int maxTables) {
        this.types = new LinkedHashMap<String, Type>(16, 0.75f, true) {
            private static final long serialVersionUID = 1L;

            @Override
            protected boolean removeEldestEntry(final Map.Entry<String, Type> eldest) {
                return size() > maxTables;
            }
        };
    }

    /**
     * Returns the named table's type, resolving it on first use.
     *
     * @param tableName The table
     * @param resolver Looks up the type, or creates the table, when it is not held
     * @return The table's type
     * @throws GPUdbException if the resolver fails; nothing is cached then
     */
    public synchronized Type get(final String tableName, final Resolver resolver) throws GPUdbException {
        Type type = types.get(tableName);
        if (type == null) {
            type = resolver.resolve(tableName);
            types.put(tableName, type);
        }
        return type;
    }

    /**
     * Drops the named table, so the next FlowFile that names it looks it up
     * again; for a write that failed because the table changed or was dropped.
     *
     * @param tableName The table
     */
    public synchronized void forget(final String tableName) {
        types.remove(tableName);
    }

    /** Drops every table. */
    public synchronized void clear() {
        types.clear();
    }

    /**
     * Returns the number of tables held.
     *
     * @return The number of tables
     */
    public synchronized int size() {
        return types.size();
    }
}
