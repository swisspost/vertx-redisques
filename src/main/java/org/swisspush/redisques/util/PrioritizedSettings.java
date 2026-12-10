package org.swisspush.redisques.util;

import java.util.Comparator;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.regex.Pattern;
import java.util.stream.Collectors;

/**
 * One per-queue setting category: values keyed by config name, plus a snapshot sorted by precedence
 * (highest priority first, ties broken by config name) so that lookups can return the first match.
 *
 * @param <V> type of the setting value
 */
class PrioritizedSettings<V> {

    private static final class Setting<V> {
        final String configName;
        final Pattern pattern;
        final int priority;
        final V value;

        Setting(String configName, Pattern pattern, int priority, V value) {
            this.configName = configName;
            this.pattern = pattern;
            this.priority = priority;
            this.value = value;
        }
    }

    private final Map<String, Setting<V>> byConfigName = new HashMap<>();
    private volatile List<Setting<V>> sorted = List.of();

    synchronized void put(String configName, QueueConfiguration queueConfiguration, V value) {
        byConfigName.put(configName, new Setting<>(configName, queueConfiguration.compiledPattern(),
                queueConfiguration.getPriority(), value));
        resort();
    }

    synchronized void remove(String configName) {
        if (byConfigName.remove(configName) != null) {
            resort();
        }
    }

    V find(String queueName) {
        for (Setting<V> setting : sorted) {
            if (setting.pattern.matcher(queueName).matches()) {
                return setting.value;
            }
        }
        return null;
    }

    private void resort() {
        sorted = byConfigName.values().stream()
                .sorted(Comparator.<Setting<V>>comparingInt(s -> s.priority).reversed()
                        .thenComparing(s -> s.configName))
                .collect(Collectors.toUnmodifiableList());
    }
}
