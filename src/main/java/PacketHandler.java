import io.netty.buffer.ByteBuf;
import io.netty.channel.*;
import io.netty.channel.socket.DatagramPacket;
import io.netty.channel.socket.nio.NioDatagramChannel;

import java.net.InetSocketAddress;
import java.util.List;
import java.util.concurrent.atomic.AtomicLong;
import java.util.logging.Logger;

/**
 * 数据包处理器：负责接收来自源通道的数据，并将其转发到多个目标通道
 * 包含统计和背压处理逻辑
 */
public class PacketHandler extends SimpleChannelInboundHandler<DatagramPacket> {

    // 日志记录器
    private final Logger logger;
    // 转发目标列表
    private final List<UdpRelayService.ForwardDestination> destinations; // 现在可以访问 UdpRelayService 中的 public static class
    // 统计变量引用
    private final AtomicLong totalRecvPkts;
    private final AtomicLong totalRecvBytes;
    private final AtomicLong totalSentPkts;
    private final AtomicLong totalSentBytes;
    private final AtomicLong totalDroppedPkts;

    // 新增：存储源端口和源类型信息
    private final int sourcePort;
    private final String sourceType;

    // 构造函数：接收必要的信息用于转发和统计
    public PacketHandler(Logger logger, List<UdpRelayService.ForwardDestination> destinations, AtomicLong totalRecvPkts, AtomicLong totalRecvBytes, AtomicLong totalSentPkts, AtomicLong totalSentBytes, AtomicLong totalDroppedPkts, int sourcePort, String sourceType) {
        this.logger = logger;
        this.destinations = destinations;
        this.totalRecvPkts = totalRecvPkts;
        this.totalRecvBytes = totalRecvBytes;
        this.totalSentPkts = totalSentPkts;
        this.totalSentBytes = totalSentBytes;
        this.totalDroppedPkts = totalDroppedPkts;
        this.sourcePort = sourcePort; // 初始化
        this.sourceType = sourceType; // 初始化
    }

    /**
     * 当通道接收到数据包时调用此方法
     * @param ctx 通道处理器上下文
     * @param packet 接收到的 UDP 数据包
     * @throws Exception
     */
    @Override
    protected void channelRead0(ChannelHandlerContext ctx, DatagramPacket packet) throws Exception {
        // 获取数据包中的字节内容
        ByteBuf data = packet.content();
        int readableBytes = data.readableBytes();
        // 获取数据包的发送方地址
        InetSocketAddress senderAddress = packet.sender();
        String senderHost = senderAddress != null ? senderAddress.getAddress().getHostAddress() : "unknown";
        int senderPort = senderAddress != null ? senderAddress.getPort() : -1;

        // 更新接收统计
        totalRecvPkts.incrementAndGet();
        totalRecvBytes.addAndGet(readableBytes);

        // --- 改进的接收日志：使用配置的 sourcePort 和 sourceType，不显示 Data ---
        logger.info(String.format("[RECV] From %s:%d on port %d (Type: %s) - %d bytes",
                senderHost, senderPort, sourcePort, sourceType, readableBytes)); // 移除了 Data 部分

        // 遍历所有目标进行转发
        for (UdpRelayService.ForwardDestination dest : destinations) { // 使用 getter 方法
            // --- 背压处理：检查转发通道是否可写 ---
            if (!dest.getChannel().isWritable()) { // 使用 getter 方法
                // 转发通道的出站缓冲区已满，无法写入
                logger.warning(String.format("Forward channel for %s to %s:%d not writable, dropping packet from %s:%d.",
                        dest.getType(), dest.getAddress(), dest.getPort(), senderHost, senderPort)); // 使用 getter 方法
                totalDroppedPkts.incrementAndGet(); // 统计丢弃的包
                // 继续尝试转发到下一个目标
                continue;
            }

            // 创建转发的目标地址对象
            InetSocketAddress targetAddress = new InetSocketAddress(dest.getAddress(), dest.getPort()); // 使用 getter 方法

            // 将数据包写入转发通道，并指定目标地址
            // dest.getChannel() 的配置（如绑定的网卡、TTL）决定了数据如何发送
            ChannelFuture writeFuture = dest.getChannel().writeAndFlush(new DatagramPacket(data.retain(), targetAddress)); // 使用 getter 方法
            final Channel destChannel = dest.getChannel(); // 捕获 final 变量用于 lambda
            final String destType = dest.getType(); // 捕获 final 变量用于 lambda
            final String destAddr = dest.getAddress(); // 捕获 final 变量用于 lambda
            final int destPort = dest.getPort(); // 捕获 final 变量用于 lambda
            final int bytesToCount = readableBytes; // 避免在 lambda 中使用外部非 final 变量

            // 监听写入结果，更新发送统计
            writeFuture.addListener(future -> {
                if (future.isSuccess()) {
                    // 更新发送统计
                    totalSentPkts.incrementAndGet();
                    totalSentBytes.addAndGet(bytesToCount);
                    // --- 添加改进的转发成功日志：不显示 Data ---
                    logger.info(String.format("[FORWARD-SUCCESS] (%s) To %s:%d - %d bytes",
                            destType, destAddr, destPort, bytesToCount)); // 移除了 Data 部分
                } else {
                    // --- 添加改进的转发失败日志：不显示 Data ---
                    logger.severe(String.format("[FORWARD-FAIL] (%s) To %s:%d - %d bytes - Error: %s",
                            destType, destAddr, destPort, bytesToCount, future.cause().getMessage())); // 移除了 Data 部分
                    // 注意：这里没有增加 sent 统计，因为发送失败了
                    // 可选：增加丢包统计（虽然失败不完全等同于丢包，但可以作为一种计数）
                    // totalDroppedPkts.incrementAndGet(); // 取消注释如果需要
                }
            });
        }
    }

    /**
     * 当处理器链中发生异常时调用此方法
     * @param ctx 通道处理器上下文
     * @param cause 异常对象
     */
    @Override
    public void exceptionCaught(ChannelHandlerContext ctx, Throwable cause) {
        // 只记录异常消息，不记录堆栈跟踪到日志 UI
        logger.severe("Handler exception on port " + sourcePort + ": " + cause.getMessage()); // 使用配置的 sourcePort
        // cause.printStackTrace(); // 这行会打印到标准错误输出
        // ctx.close(); // 通常不需要在这里关闭 ctx，因为 forwardChannel 是共享的
    }
}