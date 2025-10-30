import java.io.IOException;
import java.net.*;
import java.util.Scanner;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * UDP 测试工具集合：包含单播/组播/广播的发送和接收功能。
 */
public class UdpTestTool {

    private static final ExecutorService executor = Executors.newCachedThreadPool();

    public static void main(String[] args) {
        Scanner scanner = new Scanner(System.in);
        int choice;

        System.out.println("=== UDP 测试工具 ===");

        while (true) {
            System.out.println("\n请选择要执行的操作：");
            System.out.println("1. 发送单播消息");
            System.out.println("2. 接收单播消息");
            System.out.println("3. 发送组播消息");
            System.out.println("4. 接收组播消息");
            System.out.println("5. 发送广播消息");
            System.out.println("6. 接收广播消息");
            System.out.println("0. 退出");
            System.out.print("请输入选择 (0-6): ");

            try {
                choice = Integer.parseInt(scanner.nextLine());
            } catch (NumberFormatException e) {
                System.out.println("输入无效，请输入数字 (0-6)。");
                continue;
            }

            switch (choice) {
                case 1:
                    sendUnicast(scanner);
                    break;
                case 2:
                    receiveUnicast(scanner);
                    break;
                case 3:
                    sendMulticast(scanner);
                    break;
                case 4:
                    receiveMulticast(scanner);
                    break;
                case 5:
                    sendBroadcast(scanner);
                    break;
                case 6:
                    receiveBroadcast(scanner);
                    break;
                case 0:
                    System.out.println("退出程序。");
                    executor.shutdown();
                    scanner.close();
                    return;
                default:
                    System.out.println("无效选择，请输入 0-6 之间的数字。");
            }
        }
    }

    private static void sendUnicast(Scanner scanner) {
        System.out.print("请输入目标 IP 地址 (例如 192.168.1.100): ");
        String targetIp = scanner.nextLine();
        System.out.print("请输入目标端口 (例如 5555): ");
        int targetPort = Integer.parseInt(scanner.nextLine());
        System.out.print("请输入要发送的消息: ");
        String message = scanner.nextLine();

        executor.submit(() -> {
            try (DatagramSocket socket = new DatagramSocket()) {
                InetAddress target = InetAddress.getByName(targetIp);
                byte[] data = message.getBytes();
                DatagramPacket packet = new DatagramPacket(data, data.length, target, targetPort);
                socket.send(packet);
                System.out.printf("[UNICAST-SEND] To %s:%d - %s%n", targetIp, targetPort, message);
            } catch (IOException e) {
                System.err.println("[UNICAST-SEND] Error sending unicast: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void receiveUnicast(Scanner scanner) {
        System.out.print("请输入监听端口 (例如 5555): ");
        int listenPort = Integer.parseInt(scanner.nextLine());

        executor.submit(() -> {
            try (DatagramSocket socket = new DatagramSocket(listenPort)) {
                System.out.printf("[UnicastReceiver] 开始在端口 %d 监听单播消息... (按 Enter 停止)%n", listenPort);
                byte[] buffer = new byte[1024];
                AtomicBoolean running = new AtomicBoolean(true);

                // 启动一个守护线程来监听 Enter 键，以便停止接收
                Thread stopThread = new Thread(() -> {
                    try {
                        System.in.read(); // 等待用户输入
                    } catch (IOException e) {
                        // ignore
                    }
                    running.set(false);
                    System.out.println("\n停止监听单播消息。");
                });
                stopThread.setDaemon(true);
                stopThread.start();

                while (running.get()) {
                    try {
                        socket.setSoTimeout(1000); // 设置 1 秒超时，以便检查 running 状态
                        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                        socket.receive(packet);
                        String receivedMessage = new String(packet.getData(), 0, packet.getLength());
                        System.out.printf("[UNICAST-RECV] From %s:%d - %s%n",
                                packet.getAddress().getHostAddress(), packet.getPort(), receivedMessage);
                    } catch (SocketTimeoutException e) {
                        // 超时，继续循环检查 running 状态
                    }
                }
            } catch (IOException e) {
                System.err.println("[UNICAST-RECV] Error in UnicastReceiver: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void sendMulticast(Scanner scanner) {
        System.out.print("请输入组播组地址 (例如 224.1.1.99): ");
        String multicastGroup = scanner.nextLine();
        System.out.print("请输入组播端口 (例如 9997): ");
        int multicastPort = Integer.parseInt(scanner.nextLine());
        System.out.print("请输入要发送的消息: ");
        String message = scanner.nextLine();

        executor.submit(() -> {
            try (DatagramSocket socket = new DatagramSocket()) { // 本地端口随机
                InetAddress group = InetAddress.getByName(multicastGroup);
                byte[] data = message.getBytes();
                DatagramPacket packet = new DatagramPacket(data, data.length, group, multicastPort);
                socket.send(packet);
                System.out.printf("[MULTICAST-SEND] To %s:%d - %s%n", multicastGroup, multicastPort, message);
            } catch (IOException e) {
                System.err.println("[MULTICAST-SEND] Error sending multicast: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void receiveMulticast(Scanner scanner) {
        System.out.print("请输入组播组地址 (例如 224.1.1.99): ");
        String multicastGroup = scanner.nextLine();
        System.out.print("请输入组播端口 (例如 9997): ");
        int multicastPort = Integer.parseInt(scanner.nextLine());

        executor.submit(() -> {
            try {
                InetAddress group = InetAddress.getByName(multicastGroup);
                if (!group.isMulticastAddress()) {
                    System.err.println("[MulticastReceiver] " + multicastGroup + " is not a valid multicast address.");
                    return;
                }
                System.out.printf("[MulticastReceiver] Attempting to join multicast group: %s on port: %d%n",
                        group.getHostAddress(), multicastPort);

                try (MulticastSocket socket = new MulticastSocket(multicastPort)) {
                    // 可选：指定网络接口加入组播组
                    // NetworkInterface ni = NetworkInterface.getByName("wlan2");
                    // socket.joinGroup(new InetSocketAddress(group, multicastPort), ni);
                    socket.joinGroup(group);
                    System.out.printf("[MulticastReceiver] Successfully joined multicast group %s on port %d%n",
                            multicastGroup, multicastPort);
                    System.out.printf("This receiver is running on machine with IP: %s%n",
                            InetAddress.getLocalHost().getHostAddress());

                    byte[] buffer = new byte[1024];
                    System.out.println("Waiting for multicast messages... (Press Enter to stop)");
                    AtomicBoolean running = new AtomicBoolean(true);

                    // 启动一个守护线程来监听 Enter 键，以便停止接收
                    Thread stopThread = new Thread(() -> {
                        try {
                            System.in.read(); // 等待用户输入
                        } catch (IOException e) {
                            // ignore
                        }
                        running.set(false);
                        System.out.println("\nStopping multicast receiver...");
                    });
                    stopThread.setDaemon(true);
                    stopThread.start();

                    while (running.get()) {
                        try {
                            socket.setSoTimeout(1000); // 设置 1 秒超时，以便检查 running 状态
                            DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                            socket.receive(packet);
                            String receivedMessage = new String(packet.getData(), 0, packet.getLength());
                            System.out.printf("[MULTICAST-RECV] From %s:%d - %s%n",
                                    packet.getAddress().getHostAddress(), packet.getPort(), receivedMessage);
                        } catch (SocketTimeoutException e) {
                            // 超时，继续循环检查 running 状态
                        }
                    }
                }
            } catch (IOException e) {
                System.err.println("[MULTICAST-RECV] Error in MulticastReceiver: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void sendBroadcast(Scanner scanner) {
        System.out.print("请输入目标端口 (例如 6010): ");
        int targetPort = Integer.parseInt(scanner.nextLine());
        System.out.print("请输入要发送的消息: ");
        String message = scanner.nextLine();

        executor.submit(() -> {
            try (DatagramSocket socket = new DatagramSocket()) {
                // 启用广播
                socket.setBroadcast(true);
                // 广播地址通常是网络的最后一个地址，或者使用 255.255.255.255 (受限广播)
                // 255.255.255.255 是最常用的受限广播地址
                InetAddress broadcastAddress = InetAddress.getByName("255.255.255.255");
                byte[] data = message.getBytes();
                DatagramPacket packet = new DatagramPacket(data, data.length, broadcastAddress, targetPort);
                socket.send(packet);
                System.out.printf("[BROADCAST-SEND] To %s:%d - %s%n", broadcastAddress.getHostAddress(), targetPort, message);
            } catch (IOException e) {
                System.err.println("[BROADCAST-SEND] Error sending broadcast: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }

    private static void receiveBroadcast(Scanner scanner) {
        System.out.print("请输入监听端口 (例如 6010): ");
        int listenPort = Integer.parseInt(scanner.nextLine());

        executor.submit(() -> {
            try (DatagramSocket socket = new DatagramSocket(listenPort)) {
                // 接收广播通常不需要特殊设置，监听指定端口即可
                System.out.printf("[BroadcastReceiver] 开始在端口 %d 监听广播消息... (按 Enter 停止)%n", listenPort);
                byte[] buffer = new byte[1024];
                AtomicBoolean running = new AtomicBoolean(true);

                // 启动一个守护线程来监听 Enter 键，以便停止接收
                Thread stopThread = new Thread(() -> {
                    try {
                        System.in.read(); // 等待用户输入
                    } catch (IOException e) {
                        // ignore
                    }
                    running.set(false);
                    System.out.println("\n停止监听广播消息。");
                });
                stopThread.setDaemon(true);
                stopThread.start();

                while (running.get()) {
                    try {
                        socket.setSoTimeout(1000); // 设置 1 秒超时，以便检查 running 状态
                        DatagramPacket packet = new DatagramPacket(buffer, buffer.length);
                        socket.receive(packet);
                        String receivedMessage = new String(packet.getData(), 0, packet.getLength());
                        System.out.printf("[BROADCAST-RECV] From %s:%d - %s%n",
                                packet.getAddress().getHostAddress(), packet.getPort(), receivedMessage);
                    } catch (SocketTimeoutException e) {
                        // 超时，继续循环检查 running 状态
                    }
                }
            } catch (IOException e) {
                System.err.println("[BROADCAST-RECV] Error in BroadcastReceiver: " + e.getMessage());
                e.printStackTrace();
            }
        });
    }
}