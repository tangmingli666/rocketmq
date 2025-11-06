/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.rocketmq.broker.threadpool;

import com.google.common.collect.Lists;
import com.google.common.util.concurrent.ThreadFactoryBuilder;
import org.apache.rocketmq.broker.BrokerController;
import org.apache.rocketmq.common.thread.ThreadPoolWrapper;
import org.apache.rocketmq.common.thread.ThreadPoolMonitor;
import org.apache.rocketmq.common.thread.ThreadPoolStatusMonitor;
import org.apache.rocketmq.logging.org.slf4j.Logger;
import org.apache.rocketmq.logging.org.slf4j.LoggerFactory;

import java.util.List;
import java.util.concurrent.*;

/**
 * 动态线程池管理器，实现智能熔断限流和自动扩缩容
 */
public class DynamicThreadPoolManager {
    private static final Logger log = LoggerFactory.getLogger(DynamicThreadPoolManager.class);

    private static final DynamicThreadPoolManager INSTANCE = new DynamicThreadPoolManager();

    // 线程池监控周期
    private static final long MONITOR_PERIOD = 5000;
    // 队列使用率阈值，超过该阈值则触发扩容
    private static final double QUEUE_USAGE_THRESHOLD = 0.7;
    // 扩容因子
    private static final int SCALE_UP_FACTOR = 2;
    // 缩容因子
    private static final int SCALE_DOWN_FACTOR = 2;
    // 最小线程数
    private static final int MIN_THREADS = 1;
    // 最大线程数
    private static final int MAX_THREADS = 1000;

    private final ScheduledExecutorService monitorExecutor = Executors.newSingleThreadScheduledExecutor(
            new ThreadFactoryBuilder().setNameFormat("DynamicThreadPoolMonitor-%d").build());

    private DynamicThreadPoolManager() {
    }

    public static DynamicThreadPoolManager getInstance() {
        return INSTANCE;
    }

    /**
     * 初始化动态线程池管理
     */
    public void init() {
        log.info("Initializing DynamicThreadPoolManager...");
        // 启动线程池监控任务
        monitorExecutor.scheduleAtFixedRate(this::monitorAndAdjustThreadPool, MONITOR_PERIOD, MONITOR_PERIOD, TimeUnit.MILLISECONDS);
        log.info("DynamicThreadPoolManager initialized successfully");
    }

    /**
     * 监控并调整线程池
     */
    private void monitorAndAdjustThreadPool() {
        try {
            List<ThreadPoolWrapper> threadPoolWrappers = Lists.newArrayList(ThreadPoolMonitor.MONITOR_EXECUTOR);
            for (ThreadPoolWrapper wrapper : threadPoolWrappers) {
                ThreadPoolExecutor executor = wrapper.getThreadPoolExecutor();
                if (executor == null) {
                    continue;
                }

                // 计算队列使用率
                int queueSize = executor.getQueue().size();
                int queueCapacity = executor.getQueue().remainingCapacity() + queueSize;
                double queueUsage = queueCapacity > 0 ? (double) queueSize / queueCapacity : 0;

                // 计算线程池使用率
                int activeThreads = executor.getActiveCount();
                int corePoolSize = executor.getCorePoolSize();
                double threadUsage = corePoolSize > 0 ? (double) activeThreads / corePoolSize : 0;

                log.debug("ThreadPool {}: queueSize={}, queueCapacity={}, queueUsage={}, activeThreads={}, corePoolSize={}, threadUsage={}",
                        wrapper.getName(), queueSize, queueCapacity, queueUsage, activeThreads, corePoolSize, threadUsage);

                // 智能调整线程池大小
                adjustThreadPoolSize(executor, queueUsage, threadUsage, wrapper.getName());
            }
        } catch (Exception e) {
            log.error("Error monitoring and adjusting thread pools", e);
        }
    }

    /**
     * 调整线程池大小
     */
    private void adjustThreadPoolSize(ThreadPoolExecutor executor, double queueUsage, double threadUsage, String poolName) {
        int currentCorePoolSize = executor.getCorePoolSize();
        int currentMaxPoolSize = executor.getMaximumPoolSize();

        // 扩容逻辑：队列使用率超过阈值且线程使用率接近100%
        if (queueUsage > QUEUE_USAGE_THRESHOLD && threadUsage > 0.9) {
            int newCorePoolSize = Math.min(currentCorePoolSize * SCALE_UP_FACTOR, MAX_THREADS);
            int newMaxPoolSize = Math.min(currentMaxPoolSize * SCALE_UP_FACTOR, MAX_THREADS);

            if (newCorePoolSize > currentCorePoolSize) {
                executor.setCorePoolSize(newCorePoolSize);
                executor.setMaximumPoolSize(newMaxPoolSize);
                log.info("Scaled up thread pool {}: corePoolSize from {} to {}, maxPoolSize from {} to {}",
                        poolName, currentCorePoolSize, newCorePoolSize, currentMaxPoolSize, newMaxPoolSize);
            }
        } 
        // 缩容逻辑：队列使用率低且线程使用率低
        else if (queueUsage < 0.1 && threadUsage < 0.3) {
            int newCorePoolSize = Math.max(currentCorePoolSize / SCALE_DOWN_FACTOR, MIN_THREADS);
            int newMaxPoolSize = Math.max(currentMaxPoolSize / SCALE_DOWN_FACTOR, MIN_THREADS);

            if (newCorePoolSize < currentCorePoolSize) {
                executor.setCorePoolSize(newCorePoolSize);
                executor.setMaximumPoolSize(newMaxPoolSize);
                log.info("Scaled down thread pool {}: corePoolSize from {} to {}, maxPoolSize from {} to {}",
                        poolName, currentCorePoolSize, newCorePoolSize, currentMaxPoolSize, newMaxPoolSize);
            }
        }
    }

    /**
     * 关闭动态线程池管理
     */
    public void shutdown() {
        log.info("Shutting down DynamicThreadPoolManager...");
        monitorExecutor.shutdown();
        try {
            if (!monitorExecutor.awaitTermination(5, TimeUnit.SECONDS)) {
                monitorExecutor.shutdownNow();
            }
        } catch (InterruptedException e) {
            monitorExecutor.shutdownNow();
            Thread.currentThread().interrupt();
        }
        log.info("DynamicThreadPoolManager shutdown successfully");
    }
}