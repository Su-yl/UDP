import io.netty.bootstrap.Bootstrap;
import io.netty.channel.*;
import io.netty.channel.nio.NioEventLoopGroup;
import io.netty.channel.socket.InternetProtocolFamily;
import io.netty.channel.socket.nio.NioDatagramChannel;
// import io.netty.handler.logging.LogLevel; // 注释掉，如果不再Pipeline中使用
// import io.netty.handler.logging.LoggingHandler; // 注释掉，如果不再Pipeline中使用

import java.net.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger; // Import java.util.logging.Logger
import java.util.logging.Level; // Import Level
import java.util.regex.Pattern;
import java.util.stream.Collectors;

// Lombok 注解 (仅用于 ForwardDestination)
import lombok.Getter;

/**
 * UDP 转发服务类：负责启动和停止所有转发规则相关的网络通道。
 * 该类实现了基于配置文件的多规则UDP数据转发功能，支持组播、广播和单播的接收与转发。
 */
public class UdpRelayService {

    private static final String MULTICAST_TYPE = "multicast";
    private static final String BROADCAST_TYPE = "broadcast";
    private static final String UNICAST_TYPE = "unicast";
    private static final String IPV4_WILDCARD = "0.0.0.0";
    private static final int DEFAULT_TTL = 32;

    // 手动声明 Logger
    private static final Logger log = Logger.getLogger(UdpRelayService.class.getName());

    // 从配置文件加载的转发规则
    private volatile Config config; // volatile for visibility during hot-reload
    // Netty 的事件循环组，负责处理 I/O 操作
    private final NioEventLoopGroup eventLoopGroup = new NioEventLoopGroup();

    // 存储所有用于接收数据的源通道 (按端口映射)
    private final Map<Integer, Channel> sourceChannelsByPort = new HashMap<>();
    // 存储所有用于发送数据的转发通道
    private final List<Channel> forwardChannels = new ArrayList<>();

    // 全局统计变量
    private final AtomicLong totalRecvPkts = new AtomicLong(0);  // 接收数据包总数
    private final AtomicLong totalRecvBytes = new AtomicLong(0); // 接收字节总数
    private final AtomicLong totalSentPkts = new AtomicLong(0);  // 发送数据包总数
    private final AtomicLong totalSentBytes = new AtomicLong(0); // 发送字节总数
    private final AtomicLong totalDroppedPkts = new AtomicLong(0); // 丢弃数据包总数

    /**
     * 构造函数：接收配置
     *
     * @param config 配置对象，包含所有转发规则
     * @param logger
     */
    public UdpRelayService(Config config, Logger logger) {
        this.config = config;
    }

    /**
     * 启动转发服务：为每个唯一的源端口创建源通道，并为每个规则创建转发通道。
     * 将监听同一端口的规则分组，由一个 PacketHandler 处理并转发到多个目的地。
     */
    public void start() {
        log.info("开始启动 UDP 转发服务...");
        int totalRules = config.getRelayRules().size();
        if (totalRules == 0) {
            log.warning("配置中没有找到任何转发规则。");
            return; // 如果没有规则，直接返回
        }

        // --- 按源端口对规则进行分组 ---
        Map<Integer, List<Config.RelayRule>> rulesByPort = config.getRelayRules().stream()
                .collect(Collectors.groupingBy(Config.RelayRule::getSourcePort));

        int validRulesCount = 0;
        // 使用 LinkedHashMap 保持端口顺序，便于日志输出
        Map<Integer, List<String>> successfulRulesByPort = new LinkedHashMap<>();
        Map<Integer, List<String>> failedRulesByPort = new LinkedHashMap<>();

        for (Map.Entry<Integer, List<Config.RelayRule>> entry : rulesByPort.entrySet()) {
            int sourcePort = entry.getKey();
            List<Config.RelayRule> rulesForPort = entry.getValue();
            // log.info(String.format("正在处理 %d 条规则，源端口: %d", rulesForPort.size(), sourcePort)); // 移除详细过程日志

            PortProcessingResult result = processPort(sourcePort, rulesForPort);
            if (result.successfulCount > 0) {
                validRulesCount += result.successfulCount;
                // 规则描述已在 processPort 内部构建好，包含 From 和 To 信息
                successfulRulesByPort.put(sourcePort, result.successfulRules);
            }
            if (!result.failedRules.isEmpty()) {
                // 失败的规则描述也已在 processPort 内部构建好
                failedRulesByPort.put(sourcePort, result.failedRules);
            }
        }

        // --- 启动完成后，输出总结日志 ---
        if (validRulesCount > 0) {
            log.info(String.format("=== UDP 转发服务启动完成 ==="));
            log.info(String.format("成功启动了 %d 条转发规则，涉及 %d 个端口。", validRulesCount, sourceChannelsByPort.size()));
            log.info("--- 成功的转发规则 ---");
            for (Map.Entry<Integer, List<String>> entry : successfulRulesByPort.entrySet()) {
                int port = entry.getKey();
                log.info(String.format("端口 %d: %s", port, String.join(", ", entry.getValue())));
            }
            if (!failedRulesByPort.isEmpty()) {
                log.warning("--- 启动失败的规则 ---");
                for (Map.Entry<Integer, List<String>> entry : failedRulesByPort.entrySet()) {
                    int port = entry.getKey();
                    log.warning(String.format("端口 %d: %s", port, String.join(", ", entry.getValue())));
                }
            }
        } else {
            log.warning("=== UDP 转发服务启动完成 ===");
            log.warning("没有有效的转发规则被启动。所有端口/规则均失败或被跳过。服务正在运行但无活动。");
            if (!failedRulesByPort.isEmpty()) {
                log.warning("--- 启动失败的规则 ---");
                for (Map.Entry<Integer, List<String>> entry : failedRulesByPort.entrySet()) {
                    int port = entry.getKey();
                    log.warning(String.format("端口 %d: %s", port, String.join(", ", entry.getValue())));
                }
            }
        }
    }

    /**
     * 处理单个端口及其所有相关规则
     *
     * @param sourcePort  源端口
     * @param rulesForPort 该端口上的所有规则
     * @return PortProcessingResult 包含成功/失败数量、规则描述
     */
    private PortProcessingResult processPort(int sourcePort, List<Config.RelayRule> rulesForPort) {
        List<Channel> portForwardChannels = new ArrayList<>();
        List<ForwardDestination> destinations = new ArrayList<>();
        Channel sourceChannel = null;
        List<String> successfulRules = new ArrayList<>();
        List<String> failedRules = new ArrayList<>();

        // 确定绑定地址，用于日志记录 (主要用于非组播)
        InetSocketAddress bindAddress = determineBindAddress(sourcePort, rulesForPort);
        String bindAddrStr = bindAddress.getAddress().getHostAddress(); // 获取实际绑定的IP字符串

        try {
            // --- 1. 为当前端口的所有规则创建转发通道 ---
            for (Config.RelayRule rule : rulesForPort) {
                // log.info(String.format("  - 正在处理转发规则: %s 端口 %d -> %s", rule.getSourceType(), sourcePort, rule.getForwardType())); // 移除详细过程日志

                Channel forwardChannel = createForwardChannel(rule, sourcePort);
                if (forwardChannel == null) {
                    // String ruleDesc = String.format("(%s -> %s:%d %s)", rule.getSourceType(), rule.getForwardAddress(), rule.getForwardPort(), rule.getForwardType());
                    String sourceAddrForLog = bindAddrStr; // 默认使用绑定地址
                    if (MULTICAST_TYPE.equalsIgnoreCase(rule.getSourceType())) {
                        // 如果是组播源，尝试使用组播组地址，如果未配置则使用绑定地址
                        sourceAddrForLog = rule.getMulticastGroup() != null ? rule.getMulticastGroup() : bindAddrStr;
                    }
                    // 构建规则描述
                    String sourcePart = String.format("%s:%d %s", sourceAddrForLog, sourcePort, rule.getSourceType());
                    String forwardAddrForLog = rule.getForwardAddress();
                    if (BROADCAST_TYPE.equalsIgnoreCase(rule.getForwardType())) {
                        // 如果是广播目标，固定显示广播地址
                        forwardAddrForLog = "255.255.255.255";
                    }
                    String targetPart = String.format("%s:%d %s", forwardAddrForLog, rule.getForwardPort(), rule.getForwardType());
                    String ruleDesc = String.format("From: (%s) -> To: (%s)", sourcePart, targetPart);

                    log.log(Level.SEVERE, String.format("无法为规则创建转发通道，跳过: %s", ruleDesc)); // 记录失败规则
                    failedRules.add(ruleDesc);
                    continue; // 跳过此规则，继续处理下一个
                }

                portForwardChannels.add(forwardChannel);
                forwardChannels.add(forwardChannel); // 添加到全局列表

                // 配置转发通道的网络接口和 TTL
                configureForwardChannel(forwardChannel, rule);

                // 将转发信息存储起来，传递给 PacketHandler
                destinations.add(new ForwardDestination(forwardChannel, rule.getForwardAddress(), rule.getForwardPort(), rule.getForwardType()));
                // String ruleDesc = String.format("(%s -> %s:%d %s)", rule.getSourceType(), rule.getForwardAddress(), rule.getForwardPort(), rule.getForwardType());
                String sourceAddrForLog = bindAddrStr; // 默认使用绑定地址
                if (MULTICAST_TYPE.equalsIgnoreCase(rule.getSourceType())) {
                    // 如果是组播源，尝试使用组播组地址，如果未配置则使用绑定地址
                    sourceAddrForLog = rule.getMulticastGroup() != null ? rule.getMulticastGroup() : bindAddrStr;
                }
                // 构建规则描述
                String sourcePart = String.format("%s:%d %s", sourceAddrForLog, sourcePort, rule.getSourceType());
                String forwardAddrForLog = rule.getForwardAddress();
                if (BROADCAST_TYPE.equalsIgnoreCase(rule.getForwardType())) {
                    // 如果是广播目标，固定显示广播地址
                    forwardAddrForLog = "255.255.255.255";
                }
                String targetPart = String.format("%s:%d %s", forwardAddrForLog, rule.getForwardPort(), rule.getForwardType());
                String ruleDesc = String.format("From: (%s) -> To: (%s)", sourcePart, targetPart);

                successfulRules.add(ruleDesc);
            }

            if (destinations.isEmpty()) {
                log.warning(String.format("端口 %d 没有任何有效的转发目标，跳过。", sourcePort)); // 记录端口整体失败
                // 如果转发通道创建都失败了，portForwardChannels 也是空的，cleanupChannels 无事可做
                return new PortProcessingResult(0, successfulRules, failedRules); // 没有有效的转发目标
            }

            // --- 2. 为当前端口创建一个源通道 (Source Channel) ---
            sourceChannel = createSourceChannel(sourcePort, rulesForPort, destinations);
            if (sourceChannel == null) {
                log.log(Level.SEVERE, String.format("无法为端口 %d 创建源通道，跳过。", sourcePort)); // 记录失败
                // 清理已创建的转发通道
                cleanupForwardChannels(portForwardChannels); // 修复：只清理转发通道
                // 由于源通道失败，之前标记为成功的规则现在也需要移除
                for(String ruleDesc : successfulRules) {
                    failedRules.add(ruleDesc);
                }
                successfulRules.clear();
                return new PortProcessingResult(0, successfulRules, failedRules); // 创建源通道失败
            }

            // 源通道创建成功，先加入全局映射，以便在后续失败时可以被 stop() 或 cleanup 识别
            sourceChannelsByPort.put(sourcePort, sourceChannel);

            // --- 3. 处理组播接收的网卡绑定 (如果规则中有组播) ---
            Optional<Config.RelayRule> multicastRuleOpt = rulesForPort.stream()
                    .filter(r -> MULTICAST_TYPE.equalsIgnoreCase(r.getSourceType()))
                    .findFirst();

            if (multicastRuleOpt.isPresent()) {
                Config.RelayRule multicastRule = multicastRuleOpt.get();
                if (!joinMulticastGroup(sourceChannel, multicastRule, sourcePort)) {
                    log.log(Level.SEVERE, String.format("无法为端口 %d 加入组播组，跳过。", sourcePort)); // 记录失败
                    // 清理已创建的源通道和转发通道
                    cleanupPortResources(sourceChannel, portForwardChannels, sourcePort); // 修复：调用新的清理方法
                    // 由于组播加入失败，之前标记为成功的规则现在也需要移除
                    for(String ruleDesc : successfulRules) {
                        failedRules.add(ruleDesc);
                    }
                    successfulRules.clear();
                    return new PortProcessingResult(0, successfulRules, failedRules); // 加入组播失败
                }
            }

            // log.info(String.format("已启动 %d 条转发规则，端口: %d", destinations.size(), sourcePort)); // 移除详细过程日志
            return new PortProcessingResult(successfulRules.size(), successfulRules, failedRules); // 端口处理成功

        } catch (Exception e) { // 捕获 processPort 内部可能的未预期异常
            log.log(Level.SEVERE, String.format("处理端口 %d 时发生未预期的错误: %s", sourcePort, e.getMessage()), e); // 记录失败
            // 清理已创建的源通道和转发通道
            cleanupPortResources(sourceChannel, portForwardChannels, sourcePort); // 修复：调用新的清理方法
            // 由于发生异常，之前标记为成功的规则现在也需要移除
            for(String ruleDesc : successfulRules) {
                failedRules.add(ruleDesc);
            }
            successfulRules.clear();
            return new PortProcessingResult(0, successfulRules, failedRules); // 端口处理失败
        }
    }

    // 辅助类，用于 processPort 返回结果
    private static class PortProcessingResult {
        final int successfulCount;
        final List<String> successfulRules;
        final List<String> failedRules;

        PortProcessingResult(int successfulCount, List<String> successfulRules, List<String> failedRules) {
            this.successfulCount = successfulCount;
            this.successfulRules = successfulRules;
            this.failedRules = failedRules;
        }
    }


    private Channel createForwardChannel(Config.RelayRule rule, int sourcePort) {
        Bootstrap forwardBootstrap = new Bootstrap()
                .group(eventLoopGroup)
                .channel(NioDatagramChannel.class)
                .handler(new ChannelInitializer<NioDatagramChannel>() {
                    @Override
                    protected void initChannel(NioDatagramChannel ch) {
                        // ch.pipeline().addLast(new LoggingHandler(LogLevel.INFO)); // 移除或注释掉 Pipeline 中的日志处理器
                    }
                });

        try {
            return forwardBootstrap.bind(0).sync().channel(); // 绑定到任意可用端口
        } catch (Exception e) {
            // log.log(Level.SEVERE, String.format("无法绑定转发通道，规则: %d -> %s:%d", sourcePort, rule.getForwardAddress(), rule.getForwardPort()), e); // 移至调用处记录
            return null; // 返回 null 表示创建失败
        }
    }

    private void configureForwardChannel(Channel forwardChannel, Config.RelayRule rule) {
        // 配置转发通道的发送网卡 (组播/广播)
        if ((MULTICAST_TYPE.equalsIgnoreCase(rule.getForwardType()) || BROADCAST_TYPE.equalsIgnoreCase(rule.getForwardType()))
                && rule.getForwardNetworkInterface() != null && !rule.getForwardNetworkInterface().isEmpty()) {
            try {
                NetworkInterface ni = NetworkInterface.getByName(rule.getForwardNetworkInterface());
                if (ni != null && ni.isUp()) {
                    forwardChannel.config().setOption(ChannelOption.IP_MULTICAST_IF, ni);
                    // log.info(String.format("转发通道已绑定到网络接口: %s", rule.getForwardNetworkInterface())); // 移除配置过程日志
                } else {
                    // log.warning(String.format("转发网络接口未找到或不可用: %s. 使用默认接口.", rule.getForwardNetworkInterface())); // 可选：保留警告
                }
            } catch (SocketException e) {
                // log.log(Level.WARNING, String.format("获取转发网络接口时出错: %s", e.getMessage()), e); // 可选：保留警告
            }
        }

        // 配置转发通道的 TTL (组播)
        if (MULTICAST_TYPE.equalsIgnoreCase(rule.getForwardType())) {
            forwardChannel.config().setOption(ChannelOption.IP_MULTICAST_TTL, DEFAULT_TTL);
            // log.info(String.format("转发组播通道的 TTL 已设置为: %d", DEFAULT_TTL)); // 移除配置过程日志
        }
    }

    private Channel createSourceChannel(int sourcePort, List<Config.RelayRule> rulesForPort, List<ForwardDestination> destinations) {
        boolean hasIPv4Multicast = rulesForPort.stream()
                .anyMatch(r -> MULTICAST_TYPE.equalsIgnoreCase(r.getSourceType()) &&
                        r.getMulticastGroup() != null &&
                        !r.getMulticastGroup().isEmpty() &&
                        Pattern.matches("^\\d+\\.\\d+\\.\\d+\\.\\d+$", r.getMulticastGroup()));

        Bootstrap sourceBootstrap = new Bootstrap()
                .group(eventLoopGroup)
                .option(ChannelOption.SO_REUSEADDR, true);

        // 根据是否需要 IPv4 组播来设置 ChannelFactory
        if (hasIPv4Multicast) {
            // log.info(String.format("检测到端口 %d 的 IPv4 组播规则，强制使用 IPv4 通道工厂.", sourcePort)); // 移除配置过程日志
            sourceBootstrap.channelFactory(() -> new NioDatagramChannel(InternetProtocolFamily.IPv4));
        } else {
            // log.info(String.format("端口 %d 无 IPv4 组播规则，使用默认通道工厂.", sourcePort)); // 移除配置过程日志
            sourceBootstrap.channel(NioDatagramChannel.class);
        }

        InetSocketAddress bindAddress = determineBindAddress(sourcePort, rulesForPort);

        sourceBootstrap.handler(new ChannelInitializer<NioDatagramChannel>() {
            @Override
            protected void initChannel(NioDatagramChannel ch) {
                ChannelPipeline p = ch.pipeline();
                // 选择第一个规则的 sourceType 作为该端口的标识
                String representativeSourceType = rulesForPort.get(0).getSourceType();
                // 将 sourcePort 和 representativeSourceType 传递给 PacketHandler
                p.addLast(new PacketHandler(log, destinations, totalRecvPkts, totalRecvBytes,
                        totalSentPkts, totalSentBytes, totalDroppedPkts, sourcePort, representativeSourceType));
                // 检查是否需要为广播设置 SO_BROADCAST
                if (rulesForPort.stream().anyMatch(r -> BROADCAST_TYPE.equalsIgnoreCase(r.getSourceType()))) {
                    ch.config().setOption(ChannelOption.SO_BROADCAST, true);
                }
                // p.addLast(new LoggingHandler(LogLevel.INFO)); // 移除或注释掉 Pipeline 中的日志处理器
            }
        });

        try {
            return sourceBootstrap.bind(bindAddress).sync().channel();
        } catch (Exception e) {
            // log.log(Level.SEVERE, String.format("无法绑定源通道，端口: %d, 错误: %s", sourcePort, e.getMessage()), e); // 移至调用处记录
            return null; // 返回 null 表示创建失败
        }
    }

    private InetSocketAddress determineBindAddress(int sourcePort, List<Config.RelayRule> rulesForPort) {
        // 检查是否需要为广播指定绑定地址
        Optional<Config.RelayRule> broadcastRuleOpt = rulesForPort.stream()
                .filter(r -> BROADCAST_TYPE.equalsIgnoreCase(r.getSourceType()))
                .findFirst();

        if (broadcastRuleOpt.isPresent()) {
            String bindAddrStr = broadcastRuleOpt.get().getSourceBindAddress();
            if (bindAddrStr != null && !bindAddrStr.isEmpty()) {
                // log.info(String.format("监听绑定到特定地址: %s:%d", bindAddrStr, sourcePort)); // 移除配置过程日志
                return new InetSocketAddress(bindAddrStr, sourcePort);
            }
        }
        // 默认绑定到 IPv4 通配符地址
        // log.info(String.format("监听绑定到通配符地址: %s:%d", IPV4_WILDCARD, sourcePort)); // 移除配置过程日志
        return new InetSocketAddress(IPV4_WILDCARD, sourcePort);
    }

    private boolean joinMulticastGroup(Channel sourceChannel, Config.RelayRule rule, int sourcePort) {
        if (rule.getMulticastGroup() == null || rule.getMulticastGroup().isEmpty()) {
            // log.log(Level.SEVERE, String.format("组播组必须指定，组播类型，端口: %d", sourcePort)); // 移至调用处记录
            return false; // 组播组地址无效
        }

        InetAddress multicastAddr;
        try {
            multicastAddr = InetAddress.getByName(rule.getMulticastGroup());
        } catch (UnknownHostException e) {
            // log.log(Level.SEVERE, String.format("无效的组播组地址: %s", rule.getMulticastGroup()), e); // 移至调用处记录
            return false; // 地址无效
        }

        NetworkInterface sourceNI = null;
        if (rule.getSourceNetworkInterface() != null && !rule.getSourceNetworkInterface().isEmpty()) {
            try {
                sourceNI = NetworkInterface.getByName(rule.getSourceNetworkInterface());
                if (sourceNI == null || !sourceNI.isUp()) {
                    // log.warning(String.format("源网络接口未找到或不可用: %s. 跳过组播规则，端口: %d", rule.getSourceNetworkInterface(), sourcePort)); // 移至调用处记录
                    return false; // 网络接口无效
                }
            } catch (SocketException e) {
                // log.log(Level.SEVERE, String.format("无法获取源网络接口: %s", rule.getSourceNetworkInterface()), e); // 移至调用处记录
                return false; // 获取接口失败
            }
        } else {
            // log.warning(String.format("未指定组播的源网络接口，端口: %d. 可能会失败.", sourcePort)); // 移至调用处记录
            // 可以选择在此处返回 false 以强制要求指定接口，或者继续使用默认接口
        }

        // 使用 NioDatagramChannel 的 joinGroup 方法
        if (sourceChannel instanceof NioDatagramChannel) {
            NioDatagramChannel nioChannel = (NioDatagramChannel) sourceChannel;
            ChannelFuture joinFuture;
            try {
                if (sourceNI != null) {
                    joinFuture = nioChannel.joinGroup(multicastAddr, sourceNI, (InetAddress) null);
                } else {
                    joinFuture = nioChannel.joinGroup(multicastAddr);
                }
                joinFuture.sync(); // 等待 joinGroup 操作完成
                // log.info(String.format("已加入组播组 %s，接口: %s，端口: %d", multicastAddr.getHostAddress(),
                //         (sourceNI != null ? sourceNI.getName() : "默认 (或未指定)"), sourcePort)); // 移除配置过程日志
                return true; // 加入成功
            } catch (Exception e) {
                // log.log(Level.SEVERE, String.format("无法加入组播组 %s，接口: %s，端口: %d, 错误: %s", multicastAddr.getHostAddress(),
                //         (sourceNI != null ? sourceNI.getName() : "默认"), sourcePort, e.getMessage()), e); // 移至调用处记录
                return false; // 加入失败
            }
        } else {
            // log.log(Level.SEVERE, "源通道不是 NioDatagramChannel 类型，无法加入组播组。"); // 移至调用处记录
            return false; // 通道类型不正确
        }
    }

    // 新增：专门清理端口相关资源的方法
    private void cleanupPortResources(Channel sourceChannel, List<Channel> portForwardChannels, int sourcePort) {
        // 清理转发通道
        cleanupForwardChannels(portForwardChannels);

        // 清理源通道
        if (sourceChannel != null && sourceChannel.isOpen()) {
            try {
                sourceChannel.close().sync();
                // 从全局映射中移除
                sourceChannelsByPort.remove(sourcePort); // 使用端口作为 key 更精确
            } catch (Exception e) {
                log.log(Level.WARNING, String.format("关闭源通道时出错: %s", e.getMessage()), e);
            }
        }
    }

    // 新增：专门清理转发通道列表的方法
    private void cleanupForwardChannels(List<Channel> channelsToClose) {
        for (Channel forwardCh : channelsToClose) {
            if (forwardCh != null && forwardCh.isOpen()) {
                try {
                    forwardCh.close().sync();
                    // 从全局列表中移除
                    forwardChannels.remove(forwardCh);
                } catch (Exception e) {
                    log.log(Level.WARNING, String.format("关闭转发通道时出错: %s", e.getMessage()), e);
                }
            }
        }
    }


    /**
     * 重新加载配置并重启服务 (用于热更新)
     * @param newConfig 新的配置
     */
    public synchronized void reloadConfig(Config newConfig) {
        log.info("正在重新加载配置...");
        // 停止当前服务
        try {
            stop();
        } catch (InterruptedException e) {
            log.log(Level.WARNING, "在重新加载过程中停止服务时被中断", e);
            Thread.currentThread().interrupt();
        }
        // 更新配置
        this.config = newConfig;
        // 重新启动服务
        start();
        log.info("配置已重新加载，服务已重启.");
    }

    /**
     * 停止转发服务：关闭所有源通道和转发通道，并关闭事件循环组
     * @throws InterruptedException 如果等待关闭时被中断
     */
    public void stop() throws InterruptedException {
        log.info("正在停止 UDP 转发...");
        // 关闭源通道 (按端口)
        for (Channel ch : sourceChannelsByPort.values()) {
            if (ch != null && ch.isOpen()) { // 检查通道是否为 null 或已关闭
                try {
                    ch.close().sync(); // 尝试同步关闭
                } catch (Exception e) {
                    log.warning(String.format("关闭源通道失败: %s", e.getMessage()));
                    // 记录错误，但继续关闭其他通道
                }
            }
        }
        sourceChannelsByPort.clear(); // 清空列表
        // 关闭转发通道
        for (Channel ch : forwardChannels) {
            if (ch != null && ch.isOpen()) { // 检查通道是否为 null 或已关闭
                try {
                    ch.close().sync();
                } catch (Exception e) {
                    log.warning(String.format("关闭转发通道失败: %s", e.getMessage()));
                    // 记录错误，但继续关闭其他通道
                }
            }
        }
        forwardChannels.clear(); // 清空列表
        // 注意：通常 eventLoopGroup 不在这里关闭，因为它可能被多个服务共享
        // 如果 UdpRelayService 是唯一的使用者，可以在程序完全退出时关闭
        // eventLoopGroup.shutdownGracefully().sync();
        log.info("UDP 转发已停止.");
    }

    // 提供一个方法来获取当前运行的规则数，用于 UdpRelayApp 监控
    public int getActiveRuleCount() {
        return forwardChannels.size(); // 转发通道数量通常等于有效规则数量
    }

    /**
     * 内部类：用于存储转发目标信息
     */
    @Getter // Lombok 注解，为所有字段生成 getter 方法
    public static class ForwardDestination {
        private final Channel channel;
        private final String address;
        private final int port;
        private final String type;

        public ForwardDestination(Channel channel, String address, int port, String type) {
            this.channel = channel;
            this.address = address;
            this.port = port;
            this.type = type;
        }
    }
}