/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *   http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 *
 */

package org.apache.qpid.server.prometheus;

import static org.apache.qpid.server.prometheus.PrometheusContentFactory.INCLUDE_DISABLED;
import static org.apache.qpid.server.prometheus.PrometheusContentFactory.INCLUDE_DISABLED_CONTEXT_VARIABLE;
import static org.apache.qpid.server.prometheus.PrometheusContentFactory.INCLUDE_METRIC;
import static org.hamcrest.CoreMatchers.equalTo;
import static org.hamcrest.CoreMatchers.is;
import static org.hamcrest.CoreMatchers.notNullValue;
import static org.hamcrest.CoreMatchers.startsWith;
import static org.hamcrest.MatcherAssert.assertThat;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

import java.io.BufferedReader;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStreamReader;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Collection;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Collectors;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import org.apache.qpid.server.model.Broker;
import org.apache.qpid.server.model.ConfiguredObject;
import org.apache.qpid.server.model.ConfiguredObjectStatistic;
import org.apache.qpid.server.model.ConfiguredObjectTypeRegistry;
import org.apache.qpid.server.model.Content;
import org.apache.qpid.server.model.Model;
import org.apache.qpid.server.model.StatisticType;
import org.apache.qpid.server.model.StatisticUnit;
import org.apache.qpid.server.model.testmodels.hierarchy.TestCar;
import org.apache.qpid.server.model.testmodels.hierarchy.TestKitCarImpl;
import org.apache.qpid.server.model.testmodels.hierarchy.TestModel;
import org.apache.qpid.test.utils.UnitTestBase;

public class PrometheusContentFactoryTest extends UnitTestBase
{
    public static final String QPID_TEST_CAR_MILEAGE_COUNT = "qpid_test_car_mileage_count";
    public static final String QPID_TEST_CAR_AGE = "qpid_test_car_age";
    public static final String PROMETHEUS_COMMENT = "#";
    private static final Map<String, String> MEMORY_POOL_METRIC_NAMES = Map.of(
            "jvmMemoryUsedCodeHeap'non-nmethods'", "qpid_broker_jvm_memory_used_code_heap_non_nmethods__bytes_total",
            "jvmMemoryUsedCodeHeap'profilednmethods'",
            "qpid_broker_jvm_memory_used_code_heap_profilednmethods__bytes_total",
            "jvmMemoryUsedCodeHeap'non-profilednmethods'",
            "qpid_broker_jvm_memory_used_code_heap_non_profilednmethods__bytes_total");

    private ConfiguredObject _root;
    private PrometheusContentFactory _prometheusContentFactory;

    @BeforeEach
    public void setUp()
    {
        final Model model = TestModel.getInstance();
        final Map<String, Object> carAttributes = new HashMap<>();
        carAttributes.put(ConfiguredObject.NAME, "MyPrometheusCar");
        carAttributes.put(ConfiguredObject.TYPE, TestKitCarImpl.TEST_KITCAR_TYPE);

        @SuppressWarnings("unchecked") final TestCar<?> car =
                model.getObjectFactory().create(TestCar.class, carAttributes, null);
        _root = car;
        _prometheusContentFactory = new PrometheusContentFactory();
    }

    @Test
    public void testCreateContent() throws Exception
    {
        final Content content = _prometheusContentFactory.createContent(_root, Map.of());
        assertThat(content, is(notNullValue()));
        Collection<String> metrics;
        try (final ByteArrayOutputStream output = new ByteArrayOutputStream())
        {
            content.write(output);
            metrics = getMetricLines(output.toByteArray());
        }
        assertThat(metrics, is(notNullValue()));

        assertThat(metrics.size(), is(equalTo(1)));
        String metric = metrics.iterator().next();
        assertThat(metric, startsWith(QPID_TEST_CAR_MILEAGE_COUNT));
    }

    @Test
    public void testCreateContentIncludeDisabled() throws Exception
    {
        final Content content = _prometheusContentFactory.createContent(_root, Map.of(INCLUDE_DISABLED, new String[]{"true"}));
        assertThat(content, is(notNullValue()));
        Collection<String> metrics;
        try (final ByteArrayOutputStream output = new ByteArrayOutputStream())
        {
            content.write(output);
            metrics = getMetricLines(output.toByteArray());
        }
        assertThat(metrics, is(notNullValue()));

        assertThat(metrics.size(), is(equalTo(2)));
        Map<String, String> metricsMap = convertMetricsToMap(metrics);
        assertThat(metricsMap.containsKey(QPID_TEST_CAR_MILEAGE_COUNT), equalTo(Boolean.TRUE));
        assertThat(metricsMap.containsKey(QPID_TEST_CAR_AGE), equalTo(Boolean.TRUE));
    }

    @Test
    public void testCreateContentIncludeDisabledUsingContextVariable() throws Exception
    {
        _root.setContextVariable(INCLUDE_DISABLED_CONTEXT_VARIABLE, "true");
        final Content content = _prometheusContentFactory.createContent(_root, Map.of());
        assertThat(content, is(notNullValue()));
        Collection<String> metrics;
        try (final ByteArrayOutputStream output = new ByteArrayOutputStream())
        {
            content.write(output);
            metrics = getMetricLines(output.toByteArray());
        }
        assertThat(metrics, is(notNullValue()));
        assertThat(metrics.size(), is(equalTo(2)));
        Map<String, String> metricsMap = convertMetricsToMap(metrics);
        assertThat(metricsMap.containsKey(QPID_TEST_CAR_MILEAGE_COUNT), equalTo(Boolean.TRUE));
        assertThat(metricsMap.containsKey(QPID_TEST_CAR_AGE), equalTo(Boolean.TRUE));
    }

    @Test
    public void testCreateContentIncludeName() throws Exception
    {
        final Map<String, String[]> filter = new HashMap<>();
        filter.put(INCLUDE_DISABLED, new String[]{"true"});
        filter.put(INCLUDE_METRIC, new String[]{QPID_TEST_CAR_AGE});
        final Content content = _prometheusContentFactory.createContent(_root, filter);
        assertThat(content, is(notNullValue()));
        Collection<String> metrics;
        try (final ByteArrayOutputStream output = new ByteArrayOutputStream())
        {
            content.write(output);
            metrics = getMetricLines(output.toByteArray());
        }
        assertThat(metrics, is(notNullValue()));

        assertThat(metrics.size(), is(equalTo(1)));
        String metric = metrics.iterator().next();
        assertThat(metric, startsWith(QPID_TEST_CAR_AGE));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testCreateContentSanitizesDisabledMetricNames(final boolean useContextVariable) throws Exception
    {
        _root = createMemoryPoolBroker();
        when(_root.getContextValue(Boolean.class, INCLUDE_DISABLED_CONTEXT_VARIABLE)).thenReturn(useContextVariable);
        final Map<String, String[]> filter = useContextVariable
                ? Map.of()
                : Map.of(INCLUDE_DISABLED, new String[]{"true"});

        final byte[] metricsBytes = createMetricBytes(filter);
        final Set<String> expectedSamples = MEMORY_POOL_METRIC_NAMES.values()
                .stream()
                .map(name -> name + " 42.0")
                .collect(Collectors.toSet());
        assertEquals(expectedSamples, new HashSet<>(getMetricLines(metricsBytes)));

        final String metrics = new String(metricsBytes, StandardCharsets.UTF_8);
        for (final String metricName : MEMORY_POOL_METRIC_NAMES.values())
        {
            assertTrue(metrics.contains("# HELP " + metricName + " Memory pool usage\n"), metrics);
            assertTrue(metrics.contains("# TYPE " + metricName + " gauge\n"), metrics);
        }
    }

    @Test
    public void testCreateContentFiltersBySanitizedMetricName() throws Exception
    {
        _root = createMemoryPoolBroker();
        final String metricName = "qpid_broker_jvm_memory_used_code_heap_non_nmethods__bytes_total";
        final Map<String, String[]> filter = Map.of(INCLUDE_DISABLED, new String[]{"true"},
                INCLUDE_METRIC, new String[]{metricName});

        final byte[] metricsBytes = createMetricBytes(filter);

        assertEquals(List.of(metricName + " 42.0"), new ArrayList<>(getMetricLines(metricsBytes)));
    }

    private Broker<?> createMemoryPoolBroker()
    {
        final Broker<?> broker = mock(Broker.class);
        final Model model = mock(Model.class);
        final ConfiguredObjectTypeRegistry registry = mock(ConfiguredObjectTypeRegistry.class);
        when(broker.getModel()).thenReturn(model);
        doReturn(Broker.class).when(broker).getCategoryClass();
        doReturn(Broker.class).when(broker).getTypeClass();
        when(model.getTypeRegistry()).thenReturn(registry);
        when(model.getChildTypes(Broker.class)).thenReturn(List.of());

        final List<ConfiguredObjectStatistic<?, ?>> statistics = new ArrayList<>();
        final Map<String, Object> values = new HashMap<>();
        for (final String statisticName : MEMORY_POOL_METRIC_NAMES.keySet())
        {
            final ConfiguredObjectStatistic<?, ?> statistic = mock(ConfiguredObjectStatistic.class);
            when(statistic.getName()).thenReturn(statisticName);
            when(statistic.getDescription()).thenReturn("Memory pool usage");
            when(statistic.getUnits()).thenReturn(StatisticUnit.BYTES);
            when(statistic.getStatisticType()).thenReturn(StatisticType.POINT_IN_TIME);
            when(statistic.isMetricDisabled()).thenReturn(true);
            statistics.add(statistic);
            values.put(statisticName, 42L);
        }
        when(registry.getStatistics(Broker.class)).thenReturn(statistics);
        when(broker.getStatistics()).thenReturn(values);
        return broker;
    }

    private byte[] createMetricBytes(final Map<String, String[]> filter) throws IOException
    {
        final Content content = _prometheusContentFactory.createContent(_root, filter);
        try (final ByteArrayOutputStream output = new ByteArrayOutputStream())
        {
            content.write(output);
            return output.toByteArray();
        }
        finally
        {
            content.release();
        }
    }

    private static Collection<String> getMetricLines(final byte[] metricsBytes) throws IOException
    {
        final List<String> results = new ArrayList<>();
        try (BufferedReader reader = new BufferedReader(new InputStreamReader(new ByteArrayInputStream(metricsBytes))))
        {
            String line;
            while ((line = reader.readLine()) != null)
            {
                if (!(line.startsWith(PROMETHEUS_COMMENT) || line.isEmpty()))
                {
                    results.add(line);
                }
            }
        }
        return results;
    }

    private Map<String, String> convertMetricsToMap(final Collection<String> metrics)
    {
        return metrics.stream().map(m -> m.split(" ")).collect(Collectors.toMap(m -> m[0], m -> m[1]));
    }

}
