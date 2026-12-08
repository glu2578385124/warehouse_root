package com.cn.tz16.warehouse.realtime.utils;
import com.alibaba.fastjson.*;
import org.junit.Test;
import java.io.*;
import java.lang.reflect.Field;
import java.nio.charset.StandardCharsets;
import java.util.*;
import static org.junit.Assert.*;

public class DataGeneratorAreaTest {
    @Test public void generatedProvinceIdsMatchTheSourceDictionary() throws Exception {
        ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        try (InputStream input = getClass().getResourceAsStream("/areas-dictionary-sample.json")) {
            assertNotNull(input); byte[] buffer = new byte[4096]; int count;
            while ((count = input.read(buffer)) != -1) bytes.write(buffer, 0, count);
        }
        Set<Integer> expected = new TreeSet<>();
        JSONArray rows = JSON.parseArray(new String(bytes.toByteArray(), StandardCharsets.UTF_8));
        for (int i = 0; i < rows.size(); i++) {
            JSONObject row = rows.getJSONObject(i);
            if (row.getIntValue("parentId") == 0) expected.add(row.getIntValue("areaId"));
        }
        Field field = DataGenerator$.class.getDeclaredField("areaIds"); field.setAccessible(true);
        scala.collection.Iterable<?> ids = (scala.collection.Iterable<?>) field.get(DataGenerator$.MODULE$);
        scala.collection.Iterator<?> iterator = ids.iterator(); Set<Integer> actual = new TreeSet<>();
        while (iterator.hasNext()) actual.add(((Number) iterator.next()).intValue());
        assertEquals("Exclude missing IDs and city IDs from province demo orders", expected, actual);
    }
}
