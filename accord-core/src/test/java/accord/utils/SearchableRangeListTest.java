/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package accord.utils;

import java.util.ArrayList;
import java.util.BitSet;
import java.util.Comparator;
import java.util.List;
import java.util.function.BiConsumer;

import org.junit.jupiter.api.Test;

import accord.impl.IntKey;
import accord.primitives.Range;
import org.assertj.core.api.Assertions;

import static accord.utils.CheckpointIntervalArrayBuilder.Links.LINKS;
import static accord.utils.CheckpointIntervalArrayBuilder.Strategy.ACCURATE;
import static accord.utils.Property.qt;

@SlowTest
class SearchableRangeListTest
{
    @Test
    public void fullWorld()
    {
        int numRanges = 1000;
        List<Range> ranges = new ArrayList<>(numRanges);
        for (int i = 0; i < numRanges; i++)
            ranges.add(IntKey.range(i, i + 1));

        SearchableRangeList list = SearchableRangeList.build(ranges.toArray(new Range[0]));
        class Counter { int value;}
        BiConsumer<Integer, Integer> test = (rangeStart, rangeEnd) -> {
            Counter counter = new Counter();
            list.forEachRange(IntKey.range(rangeStart, rangeEnd), (a, b, c, d, e) -> {
                counter.value++;
            }, (a, b, c, d, start, end) -> {
                counter.value += (end - start + 1);
            }, 0, 0, 0, 0, 0);
            Assertions.assertThat(counter.value).isEqualTo(rangeEnd - rangeStart + 1);
        };
        for (int i = 0; i < numRanges; i++)
            test.accept(i, numRanges);
        for (int i = 0; i < numRanges; i++)
            test.accept(0, numRanges - i);
    }

    @Test
    public void random()
    {
        qt().check(rs -> {
            int numRanges = rs.nextInt(1000, 10000);
            List<Range> ranges = new ArrayList<>(numRanges);
            for (int i = 0; i < numRanges; i++)
            {
                int start = rs.nextInt(Integer.MIN_VALUE, Integer.MAX_VALUE - 1000);
                int offset = rs.nextInt(1, 1000);
                ranges.add(IntKey.range(start, start + offset));
            }
            ranges.sort(Comparator.comparing(Range::start));

            SearchableRangeList list = SearchableRangeList.build(ranges.toArray(new Range[0]));
            for (int i = 0; i < 1000; i++)
            {
                Range range;
                int selection = rs.nextInt(0, 3);
                switch (selection)
                {
                    case 0:
                        range = rs.pick(ranges);
                        break;
                    case 1:
                        int rangeStart = rs.nextInt(Integer.MIN_VALUE, Integer.MAX_VALUE - 1000);
                        int offset = rs.nextInt(1, 1000);
                        range = IntKey.range(rangeStart, rangeStart + offset);
                        break;
                    case 2:
                        int start = rs.nextInt(0, ranges.size());
                        int end = start + rs.nextInt(0, (ranges.size() - start));
                        range = IntKey.range(((IntKey) ranges.get(start).start()).key, ((IntKey) ranges.get(end).end()).key);
                        break;
                    default:
                        throw new IllegalStateException("Unhandled value");
                }
                List<Range> expected = new ArrayList<>();
                for (Range r : ranges)
                {
                    if (range.compareIntersecting(r) == 0)
                        expected.add(r);
                }
                List<Range> actual = new ArrayList<>(expected.size());
                list.forEachRange(range, (a, b, c, d, idx) -> {
                    actual.add(list.ranges[idx]);
                }, (a, b, c, d, start, end) -> {
                    for (int j = start; j < end; j++)
                        actual.add(list.ranges[j]);
                }, 0, 0, 0, 0, 0);

                Assertions.assertThat(actual).isEqualTo(expected);
            }
        });
    }

    /**
     * A range tenured with a scan distance just within the limit forced a checkpoint whose own tenured
     * record suppressed the backfill of the ranges behind it, so they were neither listed nor scanned.
     */
    @Test
    public void checkpointWrittenOnTenureBackfillsPriorRanges()
    {
        Range[] a = ranges(913000,2680000, 955000,2526000, 1016000,2628000, 1126000,2495000, 1135000,2532000,
                           1285000,2672000, 1416000,2571000, 1443000,2668000, 1515000,2607000, 1891000,1895000,
                           1903000,1905000, 1920000,1925000, 1934000,1937000, 1941000,1942000, 1947000,1950000,
                           1963000,1965000, 2072000,2585000, 2226000,2228000, 2230000,2233000, 2238000,2240000,
                           2247000,2249000, 2257000,2262000, 2270000,2272000, 2276000,2277000, 2297000,2299000,
                           2306000,2307000, 2323000,2324000, 2323000,2485000, 2361000,2366000, 2367000,2372000,
                           2375000,2378000, 2387000,2391000, 2414000,2416000, 2442000,2447000, 2462000,2465000,
                           2474000,2701000, 2543000,2546000, 2557000,2561000, 2593000,2595000, 2614000,2617000,
                           2635000,2640000, 2649000,2651000, 2659000,2660000, 2666000,2668000, 2670000,2672000,
                           2685000,2688000);
        assertMatchesBruteForce(a, SearchableRangeList.build(a));

        Range[] b = ranges(18481,37123, 19107,37121, 33412,37123, 35187,37121, 35190,35192, 37118,37120, 37118,37120,
                           37119,37121, 37120,37123, 37120,37152, 37123,37125, 37127,37128, 37128,37131, 37131,37134);
        assertMatchesBruteForce(b, SearchableRangeList.build(b, 2, ACCURATE, LINKS));
    }

    private static Range[] ranges(int... bounds)
    {
        Range[] ranges = new Range[bounds.length / 2];
        for (int i = 0; i < ranges.length; i++)
            ranges[i] = IntKey.range(bounds[i * 2], bounds[i * 2 + 1]);
        return ranges;
    }

    private static void assertMatchesBruteForce(Range[] ranges, SearchableRangeList list)
    {
        for (Range query : ranges)
        {
            int start = ((IntKey.Routing) query.start()).key, end = ((IntKey.Routing) query.end()).key;
            for (int key : new int[] { start + 1, end })
            {
                IntKey.Routing routing = IntKey.routing(key);
                BitSet expected = new BitSet(), actual = new BitSet();
                for (int i = 0; i < ranges.length; i++)
                {
                    if (ranges[i].contains(routing))
                        expected.set(i);
                }
                list.forEachKey(routing, (a, b, c, d, idx) -> actual.set(idx), (a, b, c, d, from, to) -> actual.set(from, to), 0, 0, 0, 0, 0);
                Assertions.assertThat(actual).describedAs("forEachKey(%d)", key).isEqualTo(expected);
            }

            BitSet expected = new BitSet(), actual = new BitSet();
            for (int i = 0; i < ranges.length; i++)
            {
                if (query.compareIntersecting(ranges[i]) == 0)
                    expected.set(i);
            }
            list.forEachRange(query, (a, b, c, d, idx) -> actual.set(idx), (a, b, c, d, from, to) -> actual.set(from, to), 0, 0, 0, 0, 0);
            Assertions.assertThat(actual).describedAs("forEachRange(%s)", query).isEqualTo(expected);
        }
    }
}
