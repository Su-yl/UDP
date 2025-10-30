import java.io.IOException;
import java.net.DatagramPacket;
import java.net.InetAddress;
import java.net.MulticastSocket;

public class MulticastReceiver {
    public static void main(String[] args) {
        // --- 配置为您想要监听的组播地址和端口 ---
        String multicastGroup = "224.1.1.99"; // 例如，您转发程序转发到的组播地址
        int multicastPort = 6666;             // 例如，您转发程序转发到的组播端口
        // --- 配置结束 ---

        try {
            InetAddress group = InetAddress.getByName(multicastGroup);
            if (!group.isMulticastAddress()) {
                System.err.println(multicastGroup + " is not a valid multicast address.");
                return;
            }
            System.out.println("Attempting to join multicast group: " + group.getHostAddress() + " on port: " + multicastPort);

            try (MulticastSocket socket = new MulticastSocket(multicastPort)) {
                // 加入组播组
                socket.joinGroup(group);
                System.out.println("[MulticastReceiver] Successfully joined multicast group " + multicastGroup + " on port " + multicastPort);
                System.out.println("This receiver is running on machine with IP: " + InetAddress.getLocalHost().getHostAddress());

                byte[] buffer = new byte[1024];
                System.out.println("Waiting for multicast messages... (Press Ctrl+C to stop)");
                while (true) { // 或者添加退出条件
                    DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                    socket.receive(packet);
                    // (可选) 检查数据包是否确实来自组播组
                    // if (packet.getAddress().equals(group)) { ... }
                    String receivedMessage = new String(packet.getData(), 0, packet.getLength());
                    System.out.printf("[MULTICAST-RECV] From %s:%d - %s%n",
                            packet.getAddress().getHostAddress(), packet.getPort(), receivedMessage);
                }
            }
        } catch (IOException e) {
            System.err.println("Error in MulticastReceiver: " + e.getMessage());
            e.printStackTrace();
        }
    }
}