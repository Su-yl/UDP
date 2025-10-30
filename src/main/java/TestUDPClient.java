import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.UnknownHostException;

/**
 * UDP 测试客户端 (发送端)
 * 用于向转发软件的源端口发送数据
 */
public class TestUDPClient {

    public static void main(String[] args) {
        // 默认目标地址和端口，可以通过命令行参数指定
        String targetAddressStr = "127.0.0.1"; // 例如，转发软件运行的机器地址
        int targetPort = 5000; // 例如，转发规则中的 source_port
        String message = "Hello from Java UDP Client!sssssssssssss"; // 要发送的消息

        if (args.length >= 2) {
            targetAddressStr = args[0];
            try {
                targetPort = Integer.parseInt(args[1]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port number provided: " + args[1] + ". Using default port: " + targetPort);
            }
        } else if (args.length == 1) {
            System.err.println("Usage: java TestUDPClient <target_address> <target_port> [message]");
            System.err.println("Using default address: " + targetAddressStr + " and port: " + targetPort);
        }

        if (args.length >= 3) {
            message = args[2];
        }

        try {
            // 获取目标地址
            InetAddress targetAddress = InetAddress.getByName(targetAddressStr);

            // 创建要发送的消息的字节数组
            byte[] messageBytes = message.getBytes();

            // 创建一个 UDP 数据包
            DatagramPacket sendPacket = new DatagramPacket(messageBytes, messageBytes.length, targetAddress, targetPort);

            // 创建一个 UDP 套接字
            try (DatagramSocket clientSocket = new DatagramSocket()) {
                // 发送数据包
                clientSocket.send(sendPacket);
                System.out.println("Sent message: '" + message + "' to " + targetAddress.getHostAddress() + ":" + targetPort);
            } // clientSocket 自动关闭

        } catch (UnknownHostException e) {
            System.err.println("Unknown host: " + targetAddressStr);
            e.printStackTrace();
        } catch (IOException e) {
            System.err.println("Error sending message: " + e.getMessage());
            e.printStackTrace();
        }
    }
}