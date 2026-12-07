package com.cn.tz16.warehouse.realtime.utils;

import scala.Tuple2;
import scala.collection.JavaConverters;
import scala.collection.Seq;
import scala.collection.immutable.Map$;

import java.util.List;
import java.util.stream.Collectors;

/**
 * Java Map 与 Scala 不可变 Map 互转工具。
 *
 * author: KING
 * description: map 转 MAP
 * Date:Created in 2020-09-25 15:32
 */
public class MapTranUtil {

    /**
     * 把 Java 的 Map 转成 Scala 的不可变 Map。
     *
     * CanalEntity.colMap 是 java.util.Map，而 OrderDBEntity.apply 需要
     * scala.collection.immutable.Map，这里做一次桥接。
     */
    public static <K, V> scala.collection.immutable.Map<K, V> toScalaImmutableMap(java.util.Map<K, V> jmap) {
        List<Tuple2<K, V>> tuples = jmap.entrySet().stream()
                .map(e -> Tuple2.apply(e.getKey(), e.getValue()))
                .collect(Collectors.toList());

        Seq<Tuple2<K, V>> tuple2Seq = JavaConverters.asScalaBufferConverter(tuples).asScala().toSeq();

        // 在 java 里面怎么调用 scala 方法
        @SuppressWarnings("unchecked")
        scala.collection.immutable.Map<K, V> result =
                (scala.collection.immutable.Map<K, V>) Map$.MODULE$.apply(tuple2Seq);
        return result;
    }
}
