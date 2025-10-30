import java.io.IOException;
import java.net.DatagramPacket;
import java.net.DatagramSocket;
import java.net.InetAddress;
import java.net.SocketException;

/**
 * UDP 测试服务器 (接收端)
 * 用于接收转发软件转发过来的数据
 */
public class TestUDPServer {

    public static void main(String[] args) {
        // 默认监听端口，可以通过命令行参数指定
        int port = 5001; // 例如，转发规则中的 forward_port
        if (args.length > 0) {
            try {
                port = Integer.parseInt(args[0]);
            } catch (NumberFormatException e) {
                System.err.println("Invalid port number provided: " + args[0] + ". Using default port: " + port);
            }
        }

        // 创建一个 UDP 套接字，绑定到指定端口
        try (DatagramSocket serverSocket = new DatagramSocket(port)) {
            System.out.println("UDP Server listening on port: " + port);

            while (true) { // 无限循环，持续监听
                try {
                    // 创建一个缓冲区来接收数据
                    byte[] receiveBuffer = new byte[1024]; // 1KB 缓冲区
                    DatagramPacket receivePacket = new DatagramPacket(receiveBuffer, receiveBuffer.length);

                    // 接收数据包
                    serverSocket.receive(receivePacket);

                    // 获取发送方的地址和端口
                    InetAddress senderAddress = receivePacket.getAddress();
                    int senderPort = receivePacket.getPort();
                    int dataLength = receivePacket.getLength(); // 实际接收到的数据长度

                    // 将字节数组转换为字符串
                    String receivedMessage = new String(receivePacket.getData(), 0, dataLength);

                    // 打印接收到的数据和发送方信息
                    System.out.println("Received from " + senderAddress.getHostAddress() + ":" + senderPort + " - Data: " + receivedMessage);

                } catch (IOException e) {
                    System.err.println("Error receiving data: " + e.getMessage());
                    e.printStackTrace();
                }
            } // while loop end

        } catch (SocketException e) {
            System.err.println("Could not create socket on port " + port + ": " + e.getMessage());
            e.printStackTrace();
        }
    }
}