import java.io.IOException;
import java.io.InputStream;
import java.io.InputStreamReader;
import java.io.Reader;
import java.nio.charset.StandardCharsets;
import java.nio.file.*;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.logging.Logger;
import java.util.logging.Level;

import org.json.JSONObject;

/**
 * UDP 转发应用主类 (无界面版本)
 * 启动时自动加载 resources 目录下的 config.json 并启动服务
 * 支持热更新配置文件
 */
public class UdpRelayApp {

    private static final Logger logger = Logger.getLogger(UdpRelayApp.class.getName());
    private static final String CONFIG_FILE_PATH = "config.json"; // 假设 config.json 在 classpath 根目录或 JAR 同目录

    public static void main(String[] args) {
        logger.info("正在启动 UDP 转发应用程序 (无界面模式)，支持热更新...");

        // --- 只保留这行：强制 JVM 使用 IPv4 栈 ---
        System.setProperty("java.net.preferIPv4Stack", "true");



        Config config = loadConfigFromResource();
        if (config == null) {
            logger.severe("无法从资源中加载初始配置文件. 退出程序.");
            System.exit(1); // 初始配置加载失败，退出程序
        }

        UdpRelayService service = new UdpRelayService(config, logger);
        service.start(); // 启动初始服务

        // 启动配置文件监听器 (热更新)
        ExecutorService watcherExecutor = Executors.newSingleThreadExecutor();
        watcherExecutor.submit(() -> {
            try {
                watchConfigFile(service);
            } catch (Exception e) {
                logger.log(Level.SEVERE, "配置文件监听器发生错误", e);
            }
        });

        logger.info("UDP 转发服务已启动. 正在监听配置文件变化. 按 Ctrl+C 停止.");

        // 保持主线程运行，监听中断信号
        try {
            Thread.currentThread().interrupted(); // 清除可能的中断状态
            while (!Thread.currentThread().isInterrupted()) {
                // 可以在这里添加其他周期性任务，例如健康检查
                Thread.sleep(10000); // 每10秒检查一次中断状态 (可选)
                // 打印当前活动规则数 (可选)
                logger.fine("当前活动规则数: " + service.getActiveRuleCount());
            }
        } catch (InterruptedException e) {
            logger.info("收到停止信号.");
            Thread.currentThread().interrupt(); // 恢复中断状态
        } finally {
            // 关闭配置文件监听器
            watcherExecutor.shutdown();
            try {
                if (!watcherExecutor.awaitTermination(5, java.util.concurrent.TimeUnit.SECONDS)) {
                    watcherExecutor.shutdownNow();
                }
            } catch (InterruptedException e) {
                watcherExecutor.shutdownNow();
                Thread.currentThread().interrupt();
            }

            // 停止服务
            try {
                service.stop();
                logger.info("UDP 转发服务已停止.");
            } catch (InterruptedException e) {
                logger.log(Level.WARNING, "在停止服务时被中断", e);
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * 监听配置文件变化并触发重载
     * @param service 要重载配置的服务实例
     */
    private static void watchConfigFile(UdpRelayService service) throws IOException {
        // 获取 config.json 文件的父目录 (通常是 resources 或 JAR 所在目录)
        Path configPath = Paths.get(CONFIG_FILE_PATH);
        Path configDir = configPath.getParent();
        if (configDir == null) {
            configDir = Paths.get("."); // 如果 config.json 在当前目录
        }

        // 创建 WatchService
        try (WatchService watcher = FileSystems.getDefault().newWatchService()) {
            configDir.register(watcher, StandardWatchEventKinds.ENTRY_MODIFY);

            logger.info("开始监听目录: " + configDir + " 中的配置文件: " + configPath.getFileName() + " 的变化");

            while (true) {
                WatchKey key;
                try {
                    key = watcher.take(); // 等待事件发生
                } catch (InterruptedException e) {
                    logger.info("配置文件监听器被中断.");
                    Thread.currentThread().interrupt();
                    return; // 退出监听循环
                }

                for (WatchEvent<?> event : key.pollEvents()) {
                    WatchEvent.Kind<?> kind = event.kind();

                    if (kind == StandardWatchEventKinds.OVERFLOW) {
                        continue; // 事件可能丢失或遗弃
                    }

                    WatchEvent<Path> ev = (WatchEvent<Path>) event;
                    Path filename = ev.context();

                    // 检查是否是 config.json 文件被修改
                    if (filename.toString().equals(configPath.getFileName().toString())) {
                        logger.info("检测到配置文件: " + filename + " 发生变化. 尝试重新加载...");
                        try {
                            // 重新从文件系统加载配置 (而不是 resources)
                            Config newConfig = loadConfigFromFile(configPath.toFile());
                            if (newConfig != null) {
                                service.reloadConfig(newConfig); // 触发服务重载
                                logger.info("配置文件重新加载成功.");
                            } else {
                                logger.severe("重新加载配置文件失败. 继续使用旧配置.");
                            }
                        } catch (Exception e) {
                            logger.log(Level.SEVERE, "重新加载配置文件时发生错误", e);
                            // 可以选择保持旧配置或采取其他措施
                        }
                    }
                }

                // 重置键，准备接收下一次事件
                boolean valid = key.reset();
                if (!valid) {
                    logger.warning("监听键不再有效. 停止监听.");
                    break; // 退出监听循环
                }
            }
        }
    }

    /**
     * 从 classpath 下的 resources 目录加载 config.json 配置文件 (初始加载)
     * @return 解析后的 Config 对象，如果加载失败则返回 null
     */
    private static Config loadConfigFromResource() {
        logger.info("从 'resources/" + CONFIG_FILE_PATH + "' 加载初始配置文件...");
        InputStream inputStream = UdpRelayApp.class.getClassLoader().getResourceAsStream(CONFIG_FILE_PATH);
        if (inputStream == null) {
            logger.log(Level.SEVERE, "在 resources 中未找到配置文件 '" + CONFIG_FILE_PATH + "'.");
            return null;
        }
        return parseConfig(inputStream, "resources/" + CONFIG_FILE_PATH);
    }

    /**
     * 从指定的文件路径加载 config.json 配置文件 (热更新加载)
     * @param file 配置文件对象
     * @return 解析后的 Config 对象，如果加载失败则返回 null
     */
    private static Config loadConfigFromFile(java.io.File file) {
        logger.info("从文件路径加载配置文件: " + file.getAbsolutePath());
        try (java.io.FileInputStream fileInputStream = new java.io.FileInputStream(file);
             Reader reader = new InputStreamReader(fileInputStream, StandardCharsets.UTF_8)) {
            return parseConfig(reader, file.getAbsolutePath());
        } catch (IOException e) {
            logger.log(Level.SEVERE, "无法从路径读取配置文件: " + file.getAbsolutePath(), e);
            return null;
        }
    }

    /**
     * 通用的 JSON 解析逻辑
     * @param input 输入流
     * @param sourceName 用于日志的源名称
     * @return 解析后的 Config 对象，如果加载失败则返回 null
     */
    private static Config parseConfig(java.io.InputStream input, String sourceName) {
        try (Reader reader = new InputStreamReader(input, StandardCharsets.UTF_8)) {
            return parseConfig(reader, sourceName);
        } catch (IOException e) {
            logger.log(Level.SEVERE, "无法从源读取配置文件: " + sourceName, e);
            return null;
        }
    }

    private static Config parseConfig(Reader reader, String sourceName) {
        try {
            StringBuilder sb = new StringBuilder();
            char[] buf = new char[1024];
            int r;
            while ((r = reader.read(buf)) != -1) {
                sb.append(buf, 0, r);
            }
            String configContent = sb.toString();
            JSONObject jsonObject = new JSONObject(configContent);
            Config config = Config.fromJson(jsonObject);
            logger.info("配置文件加载成功，来源: " + sourceName + " (" + config.getRelayRules().size() + " 条规则).");
            return config;
        } catch (Exception e) { // 捕获所有可能的解析错误
            logger.log(Level.SEVERE, "无法解析配置文件，来源: " + sourceName + ", 错误: " + e.getMessage(), e);
            return null;
        }
    }
}