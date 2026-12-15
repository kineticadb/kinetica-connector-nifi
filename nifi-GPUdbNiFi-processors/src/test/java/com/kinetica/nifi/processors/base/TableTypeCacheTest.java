package com.kinetica.nifi.processors.base;

import static org.junit.Assert.assertEquals;
import static org.junit.Assert.assertSame;
import static org.junit.Assert.fail;

import java.util.ArrayList;
import java.util.List;

import org.junit.Test;

import com.gpudb.GPUdbException;
import com.gpudb.Type;

/**
 * Tests the per-run cache of table types that per-FlowFile tables use.
 */
public class TableTypeCacheTest {

    private static Type typeOf(String column) {
        return new Type(new Type.Column(column, String.class));
    }

    @Test
    public void tableIsResolvedOnceThenReused() throws Exception {
        TableTypeCache cache = new TableTypeCache();
        List<String> resolved = new ArrayList<>();
        TableTypeCache.Resolver resolver = name -> {
            resolved.add(name);
            return typeOf(name);
        };

        Type first = cache.get("a", resolver);
        Type again = cache.get("a", resolver);
        cache.get("b", resolver);

        assertSame(first, again);
        assertEquals(List.of("a", "b"), resolved);
    }

    @Test
    public void leastRecentlyUsedTableIsDroppedAtTheBound() throws Exception {
        TableTypeCache cache = new TableTypeCache(2);
        List<String> resolved = new ArrayList<>();
        TableTypeCache.Resolver resolver = name -> {
            resolved.add(name);
            return typeOf(name);
        };

        cache.get("a", resolver);
        cache.get("b", resolver);
        cache.get("a", resolver);   // a is now the most recent
        cache.get("c", resolver);   // drops b
        cache.get("a", resolver);
        cache.get("b", resolver);   // resolved again

        assertEquals(2, cache.size());
        assertEquals(List.of("a", "b", "c", "b"), resolved);
    }

    @Test
    public void failedResolutionIsNotCached() throws Exception {
        TableTypeCache cache = new TableTypeCache();
        try {
            cache.get("a", name -> {
                throw new GPUdbException("no such table");
            });
            fail("expected the resolver's exception");
        } catch (GPUdbException expected) {
            // expected
        }
        assertEquals(0, cache.size());
        assertEquals("x", cache.get("a", name -> typeOf("x")).getColumn(0).getName());
    }

    @Test
    public void forgottenTableIsResolvedAgain() throws Exception {
        TableTypeCache cache = new TableTypeCache();
        cache.get("a", name -> typeOf("old"));
        cache.forget("a");
        assertEquals("new", cache.get("a", name -> typeOf("new")).getColumn(0).getName());
    }
}
