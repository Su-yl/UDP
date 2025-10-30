import java.io.IOException;
import java.net.*;

public class UnicastSender {
    public static void main(String[] args) {
        // --- 硬编码目标地址、端口和消息 ---
        String targetIp = "192.168.1.101"; // 硬编码目标IP
        int targetPort = 1113;             // 硬编码目标端口 (转发程序监听的端口)
        String message = "xxxxxxxxxxxxxxxxxxxxxxxxxxxx"; // 硬编码消息内容
        // --- 硬编码结束 ---

        // main 方法不再需要任何参数
        // if (args.length < 1) { ... } 这部分可以删除，因为不再需要参数

        try (DatagramSocket socket = new DatagramSocket()) {
            InetAddress target = InetAddress.getByName(targetIp);
            byte[] data = message.getBytes();
            DatagramPacket packet = new DatagramPacket(data, data.length, target, targetPort);
            socket.send(packet);
            System.out.printf("[UNICAST-SEND] To %s:%d - %s%n", targetIp, targetPort, message);
            // 可选：程序发送完后退出，或者循环发送
            System.out.println("Message sent. Exiting.");
            // 如果想让程序持续运行并定期发送，可以放在循环里，例如：
            /*
            while (true) {
                socket.send(packet);
                System.out.printf("[UNICAST-SEND] To %s:%d - %s%n", targetIp, targetPort, message);
                Thread.sleep(1000); // 每秒发送一次
            }
            */
        } catch (IOException e) {
            System.err.println("Error sending unicast: " + e.getMessage());
        }
    }
}