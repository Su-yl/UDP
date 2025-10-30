import java.io.IOException;
import java.net.*;

public class MulticastSender {
    public static void main(String[] args) {
        // --- 硬编码配置 ---
        // 这些值需要与您转发程序配置的 "监听组播" 的地址和端口一致
//        String multicastGroup = "FF02::1:3"; // 转发程序监听的组播地址
        String multicastGroup = "224.1.1.99"; // 转发程序监听的组播地址

        int multicastPort = 1117;             // 转发程序监听的组播端口
        String message = "Hello, this is a multicast message for unicast relay!"; // 硬编码消息
        // --- 硬编码结束 ---

        try (DatagramSocket socket = new DatagramSocket()) { // 本地端口随机
            InetAddress group = InetAddress.getByName(multicastGroup);
            byte[] data = message.getBytes();
            DatagramPacket packet = new DatagramPacket(data, data.length, group, multicastPort);
            socket.send(packet);
            System.out.printf("[MULTICAST-SEND] To %s:%d - %s%n", multicastGroup, multicastPort, message);
        } catch (IOException e) {
            System.err.println("Error sending multicast: " + e.getMessage());
            e.printStackTrace();
        }
    }
}