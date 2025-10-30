import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;

public class UnicastReceiver {
    public static void main(String[] args) {
        // --- 硬编码配置 ---
        // 这个端口需要与您转发程序配置的 "转发到单播" 的目标端口一致
        // 接收器需要运行在目标 IP 对应的机器上 (例如，如果目标是 192.168.1.101，则此程序需运行在 192.168.1.101 上)
        int listenPort = 5555; // 转发程序转发到的单播端口
        // --- 硬编码结束 ---

        try (DatagramSocket socket = new DatagramSocket(listenPort)) {
            System.out.println("[UnicastReceiver] Listening on port " + listenPort);
            System.out.println("Make sure this receiver runs on the machine configured as the unicast destination!");
            byte[] buffer = new byte[1024];

            while (true) { // 或者添加退出条件
                DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                socket.receive(packet);
                String receivedMessage = new String(packet.getData(), 0, packet.getLength());
                System.out.printf("[UNICAST-RECV] From %s:%d - %s%n",
                        packet.getAddress().getHostAddress(), packet.getPort(), receivedMessage);
            }
        } catch (IOException e) {
            System.err.println("Error in UnicastReceiver: " + e.getMessage());
            e.printStackTrace();
        }
    }
}